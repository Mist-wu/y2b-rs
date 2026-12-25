use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde::Deserialize;
use std::time::Duration;
use tokio::process::Command;
use y2b_rs::{
    Config, Database,
    db::download_repair::{
        DownloadProfile, DownloadRoute, ROUTE_TTL_HOURS, RepairKind, RepairLease,
        repair_retry_delay,
    },
    process::run_monitored,
};

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Outcome {
    Healthy,
    Confirmed,
    Route { family: u8 },
    Proxy,
    Upgrade { digest: String },
    Wait,
}

async fn probe(
    config: &Config,
    lease: &RepairLease,
    profile: &DownloadProfile,
    mode: &str,
) -> Result<Outcome> {
    let exe = std::env::current_exe()?;
    let script = exe
        .parent()
        .context("找不到 release 目录")?
        .join("deploy/download-doctor.py");
    #[cfg(debug_assertions)]
    let script = if script.is_file() {
        script
    } else {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("deploy/download-doctor.py")
    };
    let active = profile.executable(&config.youtube.yt_dlp)?;
    // 配置校验保证对照地址不含逗号，脚本按逗号拆分为多个对照视频。
    let controls = config.youtube.control_urls().join(",");
    let mut cmd = Command::new("python3");
    cmd.arg("-I")
        .arg(script)
        .arg(mode)
        .arg(&config.youtube.yt_dlp)
        .arg(active)
        .arg(route_arg(config, profile))
        .arg(&config.youtube.cookies)
        .arg(controls)
        // 空字符串表示未配置备用代理，脚本不会尝试代理路由。
        .arg(config.youtube.proxy.as_deref().unwrap_or(""))
        .arg(&lease.request.sample.video)
        .arg(if lease.request.sample.parser {
            "parser"
        } else {
            "network"
        });
    let timeout = if mode == "confirm" { 300 } else { 720 };
    let out = run_monitored(cmd, Duration::from_secs(timeout)).await?;
    Ok(serde_json::from_str(out.stdout.trim())?)
}

/// 当前生效路由在诊断脚本里的写法：`0` 为系统默认，`4`/`6` 为地址族，`proxy` 为备用代理。
fn route_arg(config: &Config, profile: &DownloadProfile) -> String {
    match profile.effective_route() {
        DownloadRoute::Family(family) => family.to_string(),
        DownloadRoute::Proxy if config.youtube.proxy.is_some() => "proxy".into(),
        DownloadRoute::Proxy | DownloadRoute::Default => "0".into(),
    }
}

async fn handle(config: &Config, db: &Database, lease: &RepairLease) -> Result<()> {
    if lease.kind == RepairKind::Cover {
        return check_covers(config, db, lease).await;
    }
    let mut profile = db.download_profile()?;
    if !lease.confirmed {
        match probe(config, lease, &profile, "confirm").await? {
            Outcome::Healthy => {
                return db.finish_download_repair(lease, None, "下载探测正常，恢复调度", true);
            }
            Outcome::Confirmed => db.confirm_download_repair(lease)?,
            _ => anyhow::bail!("下载探测结果无效"),
        }
    }
    let message = match probe(config, lease, &profile, "repair").await? {
        Outcome::Healthy => "下载样本已恢复，重新开放调度".to_owned(),
        Outcome::Route { family } => {
            ensure!(matches!(family, 4 | 6), "地址族无效");
            profile.set_route(DownloadRoute::Family(family), Utc::now());
            format!("验证媒体样本成功，未来 {ROUTE_TTL_HOURS} 小时 yt-dlp 使用 IPv{family}")
        }
        Outcome::Proxy => {
            ensure!(config.youtube.proxy.is_some(), "未配置 youtube.proxy");
            profile.set_route(DownloadRoute::Proxy, Utc::now());
            format!(
                "直连被拒、备用代理验证媒体样本成功，未来 {ROUTE_TTL_HOURS} 小时 yt-dlp 使用备用代理"
            )
        }
        Outcome::Upgrade { digest } => {
            profile.digest = Some(digest);
            let path = profile.executable(&config.youtube.yt_dlp)?;
            format!("原片和英文字幕验证成功，启用下载器 {}", path.display())
        }
        Outcome::Wait => anyhow::bail!("尚无通过样本验证的恢复方案"),
        Outcome::Confirmed => anyhow::bail!("下载修复结果无效"),
    };
    db.finish_download_repair(lease, Some(&profile), &message, true)?;
    tracing::info!(target:"y2b_rs::download_doctor","{message}");
    Ok(())
}

async fn check_covers(config: &Config, db: &Database, lease: &RepairLease) -> Result<()> {
    let pipeline = y2b_rs::pipeline::Pipeline::new(config.clone(), db.clone());
    let control = pipeline.cover_control_id()?;
    let mut samples = vec![control.as_str(), &lease.request.sample.video];
    if let Some(other) = lease.request.other_video.as_deref() {
        samples.push(other);
    }
    samples.sort_unstable();
    samples.dedup();
    let mut failures = Vec::new();
    let mut only_missing = true;
    for video in &samples {
        if let Err(error) = pipeline.probe_cover(video).await {
            only_missing &= error
                .downcast_ref::<reqwest::Error>()
                .and_then(|e| e.status())
                .is_some_and(|status| {
                    matches!(
                        status,
                        reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::GONE
                    )
                });
            failures.push(*video);
        }
    }
    let detail = format!(
        "封面探测 {}/{} 成功，失败样本 {:?}",
        samples.len() - failures.len(),
        samples.len(),
        failures
    );
    let missing_videos_only = only_missing && !failures.contains(&control.as_str());
    if !lease.confirmed {
        if failures.len() < 2 || missing_videos_only {
            return db.finish_download_repair(
                lease,
                None,
                &format!("{detail}，未确认跨视频故障"),
                true,
            );
        }
        db.confirm_download_repair(lease)?;
    } else if failures.is_empty() || missing_videos_only {
        db.finish_download_repair(lease, None, &format!("{detail}，恢复准备任务"), true)?;
        tracing::info!(target:"y2b_rs::download_doctor","{detail}，恢复准备任务");
        return Ok(());
    }
    anyhow::bail!("{detail}")
}

pub async fn run(config: tokio::sync::watch::Receiver<Config>, db: Database) -> Result<()> {
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let current = config.borrow().clone();
        if let Err(error) = tick_once(&current, &db).await {
            tracing::error!(target:"y2b_rs::download_doctor", %error, "下载诊断状态读写失败，下次检查重试");
        }
    }
}

async fn tick_once(config: &Config, db: &Database) -> Result<()> {
    if let Some(lease) = db.claim_download_repair(Utc::now())?
        && let Err(error) = handle(config, db, &lease).await
    {
        let detail = format!(
            "{}自动诊断暂未恢复，{} 分钟后再试：{error:#}",
            lease.kind.label(),
            repair_retry_delay(lease.request.first, Utc::now()).num_minutes()
        );
        tracing::warn!(target:"y2b_rs::download_doctor","{detail}");
        db.finish_download_repair(&lease, None, &detail, false)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use y2b_rs::{
        db::{
            NewJob,
            download_repair::{DownloadStage, FailureSample},
        },
        model::TransferMode,
    };

    #[tokio::test]
    async fn cover_probe_confirms_conversion_failure_and_resumes_after_verified_repair()
    -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Database::open(&tmp.path().join("jobs.db"))?;
        let mut config = Config::default();
        config.runtime.download_dir = tmp.path().into();
        config.render.ffmpeg = "/usr/bin/false".into();
        let ids = ["aaaaaaaaaaa", "bbbbbbbbbbb", "ccccccccccc"];
        config.youtube.probe_url = format!("https://youtu.be/{}", ids[0]);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let thumbnail = format!("http://{}/cover", listener.local_addr()?);
        let router =
            axum::Router::new().route("/cover", axum::routing::get(|| async { "test cover" }));
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        for video in ids {
            let id = db
                .create_job(NewJob {
                    channel_id: None,
                    video_id: video,
                    url: &format!("https://youtu.be/{video}"),
                    title: None,
                    published: None,
                    updated: None,
                    transfer_mode: TransferMode::Direct,
                })?
                .unwrap();
            db.save_source_metadata(&id,&serde_json::from_value(serde_json::json!({"id":video,"url":video,"title":video,"thumbnail_url":thumbnail}))?)?;
        }
        let start = Utc::now() - chrono::Duration::minutes(1);
        for (channel, video) in ids[1..].iter().enumerate() {
            db.note_download_failure(
                DownloadStage::Cover,
                FailureSample {
                    channel: channel as i64,
                    video: video.to_string(),
                    at: start + chrono::Duration::seconds(channel as i64),
                    parser: false,
                },
            )?;
        }
        tick_once(&config, &db).await?;
        assert!(db.claim_next_prepare_job()?.is_none());
        let lease = db
            .claim_download_repair(Utc::now() + chrono::Duration::minutes(6))?
            .unwrap();
        assert!(lease.confirmed);
        let executable = tmp.path().join("write-jpeg");
        std::fs::write(
            &executable,
            "#!/bin/sh\nfor out do :; done\nprintf '\\377\\330\\377mock' > \"$out\"\n",
        )?;
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))?;
        config.render.ffmpeg = executable.display().to_string();
        handle(&config, &db, &lease).await?;
        assert!(!db.repair_pending(RepairKind::Cover)?);
        assert!(db.claim_next_prepare_job()?.is_some());
        server.abort();
        Ok(())
    }
}
