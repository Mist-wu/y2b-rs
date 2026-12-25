use super::{GATE_BATCH, backup, check_auth, refresh_download_route};
use anyhow::{Context, Result};
use chrono::Utc;
use std::{path::Path, time::Duration};
use y2b_rs::{
    Config, Database,
    monitor::Monitor,
    pipeline::{self, AiCircuitBreaker, Pipeline},
    websub,
};

const HISTORY_RETENTION_DAYS: i64 = 30;
type CriticalTaskResult = (&'static str, Result<()>);

pub(super) async fn watch(config_path: &Path, config: Config, db: Database) -> Result<()> {
    db.watch_started(Utc::now())?;
    if let Some(proxy) = &config.youtube.proxy
        && !wait_for_proxy(proxy, PROXY_READY_TIMEOUT).await
    {
        tracing::warn!("备用代理在启动等待期内不可连接，继续启动");
    }
    let recovered = db.recover_incomplete_jobs()?;
    if recovered > 0 {
        tracing::warn!(count = recovered, "已恢复服务重启前的未完成任务");
    }
    let monitor = Monitor::new(config.clone(), db.clone())?;
    let mut tasks = tokio::task::JoinSet::<CriticalTaskResult>::new();
    tasks.spawn({
        let cfg = config.clone();
        let database = db.clone();
        async move {
            (
                "download doctor",
                super::download_doctor::run(cfg, database).await,
            )
        }
    });
    tasks.spawn(async move {
        discovery_loop(
            monitor,
            config.monitor.poll_seconds,
            config.monitor.reconcile_hours,
        )
        .await;
        ("discovery", Ok(()))
    });
    tasks.spawn({
        let monitor = Monitor::new(config.clone(), db.clone())?;
        async move {
            priority_discovery_loop(monitor).await;
            ("priority discovery", Ok(()))
        }
    });
    tasks.spawn({
        let monitor = Monitor::new(config.clone(), db.clone())?;
        async move {
            gate_loop(monitor).await;
            ("gate", Ok(()))
        }
    });
    tasks.spawn({
        let maintenance_config = config.clone();
        let maintenance_db = db.clone();
        async move {
            maintenance_loop(maintenance_config, maintenance_db).await;
            ("maintenance", Ok(()))
        }
    });
    if config.websub.enabled {
        let websub_config = config.websub.clone();
        let websub_db = db.clone();
        tasks.spawn(async move { ("WebSub", websub::run(websub_config, websub_db).await) });
    }
    supervise_watch(tasks, schedule_loop(config_path, &config, &db)).await?;
    db.watch_stopped(Utc::now())
}

/// 整机重启时本服务可能早于 WARP 就绪，启动认证探测会在所有路由上失败并误开故障窗口，
/// 窗口内发布的视频随后被跳过。WARP 只在隧道连通后才监听端口，能建立连接即表示可用。
/// 上限低于 90 秒的离线判定，等待本身不会产生离线窗口。
const PROXY_READY_TIMEOUT: Duration = Duration::from_secs(60);

async fn wait_for_proxy(proxy: &str, timeout: Duration) -> bool {
    // 配置加载时已校验地址；socks5 没有 URL 默认端口，按惯例取 1080。
    let Ok(addresses) =
        reqwest::Url::parse(proxy).map(|url| url.socket_addrs(|| Some(1080)).unwrap_or_default())
    else {
        return false;
    };
    tokio::time::timeout(timeout, async {
        while tokio::net::TcpStream::connect(&addresses[..])
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .is_ok()
}

/// scheduler 在前台接收 Ctrl-C；其余关键循环进入 JoinSet。任何循环先结束（包括
/// panic）都会让 watch 返回错误，避免 systemd 眼中的“服务仍存活但功能已缺失”。
async fn supervise_watch(
    mut tasks: tokio::task::JoinSet<CriticalTaskResult>,
    scheduler: impl std::future::Future<Output = Result<()>>,
) -> Result<()> {
    tokio::pin!(scheduler);
    let result = tokio::select! {
        result = &mut scheduler => result.context("关键后台任务 scheduler 失败"),
        result = tasks.join_next() => critical_task_result(result),
    };
    tasks.shutdown().await;
    result
}

fn critical_task_result(
    result: Option<std::result::Result<CriticalTaskResult, tokio::task::JoinError>>,
) -> Result<()> {
    match result {
        Some(Ok((name, Ok(())))) => anyhow::bail!("关键后台任务 {name} 意外退出"),
        Some(Ok((name, Err(error)))) => {
            Err(error).with_context(|| format!("关键后台任务 {name} 失败"))
        }
        Some(Err(error)) => anyhow::bail!("关键后台任务异常结束: {error}"),
        None => anyhow::bail!("关键后台任务集合意外为空"),
    }
}

/// 候选闸门独立运行，逐条拉元数据不会再阻塞 RSS/Data API 等轻量发现源。
async fn gate_loop(monitor: Monitor) {
    let mut tick = skip_interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        match monitor.gate_pending_candidates(GATE_BATCH).await {
            Ok(outcome) if outcome.promoted > 0 => {
                tracing::info!(
                    promoted = outcome.promoted,
                    processed = outcome.processed,
                    "候选闸门晋级完成"
                )
            }
            Ok(_) => {}
            Err(error) => tracing::error!(error = %error, "候选闸门处理失败"),
        }
    }
}

/// 调度循环连续失败多少次（约等于秒数）后放弃并交给 systemd 重启。
const MAX_SCHEDULER_FAILURES: u32 = 60;

#[derive(Default)]
struct Workers {
    prepare: Option<tokio::task::JoinHandle<()>>,
    upload: Option<tokio::task::JoinHandle<()>>,
    subtitle: Option<tokio::task::JoinHandle<()>>,
}

/// 每秒推进准备/上传队列，并在 Ctrl-C 时收尾。
///
/// 单次数据库错误（例如外部命令短暂占用写锁）只记录并等下一秒重试：直接退出会
/// 中断正在进行的投稿，把它变成需要人工核对的 `upload_uncertain`。
async fn schedule_loop(config_path: &Path, config: &Config, db: &Database) -> Result<()> {
    let mut heartbeat = skip_interval(Duration::from_secs(30));
    let mut scheduler_tick = skip_interval(Duration::from_secs(1));
    let mut workers = Workers::default();
    let ai_circuit_breaker = AiCircuitBreaker::default();
    let mut failures = 0u32;
    let outcome = loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break Ok(()),
            _ = heartbeat.tick() => {
                if let Err(error) = db.watch_heartbeat(Utc::now()) {
                    tracing::warn!(%error, "保存心跳失败");
                }
            }
            _ = scheduler_tick.tick() => {
                match schedule_tick(config_path, config, db, &ai_circuit_breaker, &mut workers).await {
                    Ok(()) => failures = 0,
                    Err(error) => {
                        failures += 1;
                        tracing::error!(error = %format!("{error:#}"), failures, "调度失败，下一秒重试");
                        if failures >= MAX_SCHEDULER_FAILURES {
                            break Err(error.context("调度连续失败"));
                        }
                    }
                }
            }
        }
    };
    for worker in [workers.prepare, workers.upload, workers.subtitle]
        .into_iter()
        .flatten()
    {
        worker.abort();
        let _ = worker.await;
    }
    outcome
}

async fn schedule_tick(
    config_path: &Path,
    config: &Config,
    db: &Database,
    ai_circuit_breaker: &AiCircuitBreaker,
    workers: &mut Workers,
) -> Result<()> {
    reap_worker(&mut workers.prepare, "准备工作线程").await;
    reap_worker(&mut workers.upload, "上传工作线程").await;
    reap_worker(&mut workers.subtitle, "字幕工作线程").await;
    if workers.prepare.is_none()
        && !ai_circuit_breaker.is_open()
        && let Some(job) = db.claim_next_prepare_job()?
    {
        let pipeline = Pipeline::with_ai_circuit_breaker(
            reload_config(config_path, config),
            db.clone(),
            ai_circuit_breaker.clone(),
        );
        workers.prepare = Some(tokio::spawn(async move {
            if let Err(e) = pipeline.prepare_job(job).await {
                tracing::error!(error = %e, "任务准备失败");
            }
        }));
    }
    if workers.upload.is_none()
        && db.bilibili_submission_due(Utc::now())?
        && let Some(job) = db.next_ready_to_upload_job()?
    {
        let pipeline = Pipeline::new(reload_config(config_path, config), db.clone());
        workers.upload = Some(tokio::spawn(async move {
            if let Err(e) = pipeline.upload_prepared_job(job).await {
                tracing::error!(error = %e, "待上传任务失败");
            }
        }));
    }
    // CC 字幕补交独立于上传：失败已由 Pipeline 记录并安排退避重试，
    // 这里只负责不让它占住上传 worker。
    if workers.subtitle.is_none()
        && let Some(job) = db.claim_next_pending_subtitle_job(pipeline::CC_MAX_ATTEMPTS)?
    {
        let pipeline = Pipeline::new(reload_config(config_path, config), db.clone());
        workers.subtitle = Some(tokio::spawn(async move {
            let job_id = job.id.clone();
            if let Err(error) = pipeline.submit_pending_subtitle(job).await {
                tracing::error!(job_id, %error, "CC 字幕补交失败");
            }
        }));
    }
    Ok(())
}

/// 优先频道拥有独立的 RSS 发现循环，不和普通频道共享每轮名额，也不运行
/// yt-dlp 回退。每秒检查持久化到期时间，真正的网络请求仍由频道的
/// `next_poll_at` 按 `monitor.poll_seconds` 限速，避免请求耗时导致错过整轮节拍。
async fn priority_discovery_loop(monitor: Monitor) {
    let mut poll = skip_interval(Duration::from_secs(1));
    loop {
        poll.tick().await;
        match monitor.poll_priority_rss().await {
            Ok(discovered) if discovered > 0 => {
                tracing::info!(discovered, "优先频道 RSS 发现新候选")
            }
            Ok(_) => {}
            Err(error) => tracing::error!(error = %error, "优先频道 RSS 轮询失败"),
        }
    }
}

/// Data API 预测主发现、RSS 探针与每日深扫。
///
/// 两者共用一个任务而不是各占一个：它们都会拉起 yt-dlp，并发执行会在 2 GiB
/// 服务器上叠加内存压力。串行执行保持了原有的资源占用特征，同时不再阻塞调度。
async fn discovery_loop(monitor: Monitor, poll_seconds: u64, reconcile_hours: u64) {
    let data_api_enabled = monitor.has_data_api();
    // 每秒只做一次轻量到期查询；实际请求间隔由 channels.next_data_api_poll_at
    // 持久化控制，热窗 60 秒不会因为进程重启而变成无界满速。
    let mut data_api_tick = skip_interval(Duration::from_secs(1));
    let mut poll = skip_interval(Duration::from_secs(poll_seconds.max(1)));
    let reconcile_period = Duration::from_secs(reconcile_hours * 3600);
    let mut reconcile = tokio::time::interval_at(
        tokio::time::Instant::now() + reconcile_period,
        reconcile_period,
    );
    reconcile.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = data_api_tick.tick(), if data_api_enabled => {
                match monitor.poll_data_api().await {
                    Ok(discovered) if discovered > 0 => {
                        tracing::info!(discovered, "Data API 主发现发现新候选")
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(error = %error, "Data API 主发现失败，尝试 RSS/yt-dlp 降级");
                        if let Err(fallback_error) = monitor.poll_all_normal().await {
                            tracing::error!(error = %fallback_error, "Data API 降级发现失败");
                        }
                    }
                }
            }
            _ = poll.tick() => {
                let result = match monitor.data_api_primary_enabled() {
                    Ok(true) => monitor.poll_normal_rss_probes(2).await,
                    Ok(false) => monitor.poll_all_normal().await,
                    Err(error) => {
                        tracing::warn!(error = %error, "读取 Data API 配额状态失败，回落到 RSS/yt-dlp");
                        monitor.poll_all_normal().await
                    }
                };
                if let Err(e) = result {
                    tracing::error!(error = %e, "轮询失败");
                }
            }
            _ = reconcile.tick() => match monitor.deep_scan_all().await {
                Ok(n) => tracing::info!(added = n, "每日频道深扫完成"),
                Err(e) => tracing::error!(error = %e, "每日频道深扫失败"),
            },
        }
    }
}

/// 数据库备份、历史清理和认证续期。
///
/// 维护循环本身是关键任务；单次备份、清理和认证检查显式归为非关键操作，失败只
/// 记录并等待下一轮，不能让一次运维故障退出整个循环。
async fn maintenance_loop(config: Config, db: Database) {
    let mut backup_tick = skip_interval(Duration::from_secs(6 * 3600));
    let mut recovery_tick = skip_interval(Duration::from_secs(300));
    recovery_tick.tick().await;
    let mut auth_tick = skip_interval(Duration::from_secs(24 * 3600));
    loop {
        tokio::select! {
            _ = backup_tick.tick() => run_backup_and_prune(&config, &db).await,
            _ = recovery_tick.tick() => {
                if let Err(e) = async {
                    if db.auth_incident_open()? { check_auth(&config,&db).await?; }
                    refresh_download_route(&config, &db).await?;
                    anyhow::Ok(())
                }.await { tracing::warn!(error=%e,"故障恢复探测失败"); }
            }
            _ = auth_tick.tick() => {
                if let Err(e) = check_auth(&config, &db).await {
                    tracing::error!(error = %e, "认证检查失败");
                }
            }
        }
    }
}

fn skip_interval(period: Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval
}

/// 每个任务开始前读取最新配置；读取失败时沿用启动配置。
fn reload_config(path: &Path, fallback: &Config) -> Config {
    match Config::load(path) {
        Ok(config) => config,
        Err(error) => {
            tracing::warn!(
                path = %path.display(),
                error = %error,
                "重新读取配置失败，本次任务沿用启动时的配置"
            );
            fallback.clone()
        }
    }
}

/// 整库备份和历史清理都是同步的重活（拷贝整个 state.db、一个大删除事务），
/// 放到阻塞线程池执行，避免占住 tokio worker 线程数秒。
async fn run_backup_and_prune(config: &Config, db: &Database) {
    let config = config.clone();
    let db = db.clone();
    let outcome = tokio::task::spawn_blocking(move || {
        // 先清理并回收空闲页，备份才会同步变小；三者互不跳过，分别汇报。
        let prune_result = db.prune_history(HISTORY_RETENTION_DAYS);
        match db.compact_if_sparse() {
            Ok(0) => {}
            Ok(bytes) => tracing::info!(bytes, "数据库空闲页已回收"),
            Err(e) => tracing::warn!(error = %e, "数据库整理失败，下一轮重试"),
        }
        (
            config.storage.auto_backup.then(|| backup(&config, &db)),
            prune_result,
        )
    })
    .await;
    match outcome {
        Ok((backup_result, prune_result)) => {
            match backup_result {
                Some(Ok(dest)) => tracing::info!(path = %dest.display(), "备份完成"),
                Some(Err(e)) => tracing::error!(error = %e, "备份失败"),
                None => {}
            }
            match prune_result {
                Ok((ai_calls, events, stages)) => {
                    tracing::info!(
                        ai_calls,
                        events,
                        stages,
                        rss_kib = own_rss_kib(),
                        "历史清理完成"
                    )
                }
                Err(e) => tracing::error!(error = %e, "历史清理失败"),
            }
        }
        Err(e) => tracing::error!(error = %e, "备份任务异常结束"),
    }
}

/// 守护进程自身的常驻内存（KiB），随每轮维护日志输出，便于事后判断是否持续增长。
fn own_rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
            line.split_whitespace().nth(1)?.parse().ok()
        })
        .unwrap_or(0)
}

async fn reap_worker(worker: &mut Option<tokio::task::JoinHandle<()>>, name: &str) {
    if worker.as_ref().is_some_and(|handle| handle.is_finished())
        && let Some(done) = worker.take()
        && let Err(error) = done.await
    {
        tracing::error!(error = %error, worker = name, "工作线程异常");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn startup_waits_until_the_proxy_accepts_connections() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let proxy = format!("socks5h://{address}");
        assert!(!wait_for_proxy(&proxy, Duration::from_millis(100)).await);
        let late = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let listener = tokio::net::TcpListener::bind(address).await.unwrap();
            listener.accept().await.unwrap();
        });
        assert!(wait_for_proxy(&proxy, Duration::from_secs(10)).await);
        late.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "由父测试进程单独启动，验证退出码"]
    async fn critical_task_panic_child_process() {
        let mut tasks = tokio::task::JoinSet::<CriticalTaskResult>::new();
        tasks.spawn(async {
            panic!("测试强制关键后台任务 panic");
        });
        supervise_watch(tasks, std::future::pending::<Result<()>>())
            .await
            .unwrap();
    }

    #[test]
    fn critical_task_panic_makes_process_exit_nonzero() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "watch::tests::critical_task_panic_child_process",
                "--ignored",
                "--nocapture",
            ])
            .env("RUST_BACKTRACE", "0")
            .output()
            .unwrap();
        let detail = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.status.success(), "关键任务 panic 后进程仍成功退出");
        assert!(
            detail.contains("关键后台任务异常结束"),
            "进程没有报告关键任务失败: {detail}"
        );
    }
}
