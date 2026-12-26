use anyhow::{Context, Result};
use std::collections::HashSet;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

/// 读取子进程输出并限制捕获大小：超过上限时只保留尾部。
///
/// yt-dlp/biliup 可能输出大量进度日志；保留尾部的投稿结果和错误，
/// 避免长任务的日志持续占用低配服务器内存。
const MAX_CAPTURE_BYTES: usize = 32 * 1024 * 1024;
const PIPE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

async fn read_capped<R: tokio::io::AsyncRead + Unpin>(
    r: &mut R,
    captured: &Mutex<Vec<u8>>,
) -> std::io::Result<()> {
    let mut chunk = [0u8; 8192];
    loop {
        let n = r.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        let mut buf = captured.lock().unwrap();
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > MAX_CAPTURE_BYTES + chunk.len() {
            keep_tail(&mut buf);
        }
    }
    keep_tail(&mut captured.lock().unwrap());
    Ok(())
}

fn keep_tail(buf: &mut Vec<u8>) {
    let excess = buf.len().saturating_sub(MAX_CAPTURE_BYTES);
    buf.drain(..excess);
}

#[derive(Debug, Clone)]
pub struct ProcessOutput {
    pub stdout: String,
    pub stderr: String,
    pub duration_ms: i64,
    pub peak_rss_kib: u64,
}

/// 子进程已经退出、且 stdout/stderr 已完整回收时的失败。
///
/// 同时保留输出，供投稿结果核对及故障诊断。
#[derive(Debug, Error)]
#[error("子进程退出码 {code:?}: {detail}")]
pub struct ProcessFailure {
    code: Option<i32>,
    detail: String,
    output: ProcessOutput,
}

impl ProcessFailure {
    pub fn output(&self) -> &ProcessOutput {
        &self.output
    }

    /// 进程自行退出时的退出码；被信号终止时为 `None`。
    pub fn code(&self) -> Option<i32> {
        self.code
    }
}

/// 直接子进程已经退出，但 stdout 未在清理宽限期内 EOF。
///
/// 后代可能尚未写完 stdout，因此仍按失败处理；已经读取到的两路输出随错误保留，
/// 供 biliup 投稿结果和其他外部命令事后核对。
#[derive(Debug, Error)]
#[error("子进程输出管道清理超时（stdout 可能不完整）: {detail}")]
pub struct ProcessDrainFailure {
    detail: String,
    output: ProcessOutput,
}

impl ProcessDrainFailure {
    pub fn output(&self) -> &ProcessOutput {
        &self.output
    }
}

/// 总超时触发时，直接子进程（及其进程组）被终止；已捕获的输出和真实耗时随错误
/// 保留，供投稿结果核对及故障诊断。
#[derive(Debug, Error)]
#[error("子进程超时: {detail}")]
pub struct ProcessTimeoutFailure {
    detail: String,
    output: ProcessOutput,
}

impl ProcessTimeoutFailure {
    pub fn output(&self) -> &ProcessOutput {
        &self.output
    }
}

type ReaderTask = tokio::task::JoinHandle<std::io::Result<()>>;

/// `run_monitored` future 被 `try_join!` 等调用方取消时，Tokio 的
/// `kill_on_drop` 只保证终止直接子进程，无法覆盖 yt-dlp PyInstaller 启动器 fork
/// 出来的后代。用独立进程组的 RAII guard 补齐取消路径，避免孤儿下载继续写
/// `.part` 并占用内存/带宽。
struct ProcessGroupGuard {
    pid: Option<u32>,
}

impl ProcessGroupGuard {
    fn new(pid: u32) -> Self {
        Self { pid: Some(pid) }
    }

    fn kill(&mut self) {
        if let Some(pid) = self.pid.take() {
            kill_process_group(pid);
        }
    }

    fn disarm(&mut self) {
        self.pid = None;
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.kill();
    }
}

/// 每次运行外部命令专用的临时目录，经 `TMPDIR` 传给子进程。
///
/// yt-dlp 是 PyInstaller onefile，启动时向临时目录解压约 85 MB；被 SIGKILL 终止时
/// 它没有机会自行清理。目录归本进程所有，因此无论正常退出、超时还是取消都能删除。
struct RunTempDir(PathBuf);

impl RunTempDir {
    fn new() -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix("y2b-run-")
            .tempdir()
            .context("创建子进程临时目录失败")?;
        Ok(Self(dir.keep()))
    }
}

impl Drop for RunTempDir {
    fn drop(&mut self) {
        // 正常退出的命令已自行清理，只剩空目录。
        if std::fs::remove_dir(&self.0).is_ok() {
            return;
        }
        // 取消路径不能等待，而刚收到 SIGKILL 的进程可能还在写入，所以放到独立线程重试。
        let path = std::mem::take(&mut self.0);
        std::thread::spawn(move || {
            for _ in 0..50 {
                match std::fs::remove_dir_all(&path) {
                    Ok(()) => return,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
                    Err(_) => std::thread::sleep(Duration::from_millis(100)),
                }
            }
            tracing::warn!(path = %path.display(), "清理子进程临时目录失败");
        });
    }
}

fn take_captured(
    stdout_capture: &Arc<Mutex<Vec<u8>>>,
    stderr_capture: &Arc<Mutex<Vec<u8>>>,
    started: Instant,
    peak: u64,
) -> ProcessOutput {
    let take = |capture: &Mutex<Vec<u8>>| {
        // 合法 UTF-8 直接接管缓冲，不再为大段输出多复制一份。
        String::from_utf8(std::mem::take(&mut *capture.lock().unwrap()))
            .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned())
    };
    ProcessOutput {
        stdout: take(stdout_capture),
        stderr: take(stderr_capture),
        duration_ms: started.elapsed().as_millis() as i64,
        peak_rss_kib: peak,
    }
}

/// 终止整个进程组并回收直接子进程。`start_kill` 是 killpg 失败时对直接子进程的
/// 兜底。先显式终止仍在运行的读取任务，不能让它们继续等待 PyInstaller 后代继承的
/// 输出管道；已完成的读取任务不能传入（JoinHandle 完成后不可再次 await）。
async fn kill_and_reap(
    process_group: &mut ProcessGroupGuard,
    child: &mut tokio::process::Child,
    mut readers: [Option<&mut ReaderTask>; 2],
) {
    process_group.kill();
    let _ = child.start_kill();
    for reader in readers.iter().flatten() {
        reader.abort();
    }
    for reader in readers.iter_mut().flatten() {
        let _ = reader.await;
    }
    let _ = child.wait().await;
}

pub async fn run_monitored(mut command: Command, timeout: Duration) -> Result<ProcessOutput> {
    run_monitored_ref(&mut command, timeout).await
}

pub(crate) async fn run_monitored_ref(
    command: &mut Command,
    timeout: Duration,
) -> Result<ProcessOutput> {
    // 必须先于子进程和进程组 guard 声明：析构顺序相反，保证先终止进程再删目录。
    let temp = RunTempDir::new()?;
    command
        .env("TMPDIR", &temp.0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // 每条外部命令独占进程组。服务器上的 yt-dlp 是 PyInstaller onefile：启动器
    // 会再 fork 真正的 Python 进程，只 kill 启动器会留下 PPID=1 的 yt-dlp/Node，
    // 继续占用数百 MiB。独立进程组允许超时时一次清掉完整后代树。
    command.as_std_mut().process_group(0);
    #[expect(clippy::disallowed_methods, reason = "唯一允许直接启动子进程的地方")]
    let mut child = command.spawn().context("启动子进程失败")?;
    let pid = child.id().context("子进程没有 PID")?;
    let mut process_group = ProcessGroupGuard::new(pid);
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let stdout_capture = Arc::new(Mutex::new(Vec::new()));
    let stderr_capture = Arc::new(Mutex::new(Vec::new()));
    let stdout_buffer = Arc::clone(&stdout_capture);
    let stderr_buffer = Arc::clone(&stderr_capture);
    let mut stdout_task =
        tokio::spawn(async move { read_capped(&mut stdout, &stdout_buffer).await });
    let mut stderr_task =
        tokio::spawn(async move { read_capped(&mut stderr, &stderr_buffer).await });
    let started = Instant::now();
    let peak_cell = Arc::new(Mutex::new(0u64));
    let peak_holder = Arc::clone(&peak_cell);
    let status = match tokio::time::timeout(timeout, async {
        let mut peak_value = 0u64;
        let mut ticker = tokio::time::interval(Duration::from_millis(500));
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    peak_value = peak_value.max(process_tree_rss(pid));
                    *peak_holder.lock().unwrap() = peak_value;
                }
                status = child.wait() => return status.context("等待子进程退出失败"),
            }
        }
    })
    .await
    {
        Ok(result) => result?,
        Err(_) => {
            let readers = [Some(&mut stdout_task), Some(&mut stderr_task)];
            kill_and_reap(&mut process_group, &mut child, readers).await;
            let peak = *peak_cell.lock().unwrap();
            let output = take_captured(&stdout_capture, &stderr_capture, started, peak);
            return Err(ProcessTimeoutFailure {
                detail: format!("{}s", timeout.as_secs()),
                output,
            }
            .into());
        }
    };
    let peak = *peak_cell.lock().unwrap();
    // 直接子进程退出并不代表管道已经关闭：PyInstaller 启动的后代可能继续持有
    // stdout/stderr。宽限期从直接子进程退出时独立起算，不能被总超时的剩余预算截短。
    let drain_deadline = tokio::time::Instant::now() + PIPE_DRAIN_TIMEOUT;
    let mut stdout_complete = false;
    let mut stderr_complete = false;
    let mut stdout_incomplete = false;
    while !stdout_complete || !stderr_complete {
        tokio::select! {
            biased;
            result = &mut stdout_task, if !stdout_complete => {
                result??;
                stdout_complete = true;
            }
            result = &mut stderr_task, if !stderr_complete => {
                result??;
                stderr_complete = true;
            }
            _ = tokio::time::sleep_until(drain_deadline) => {
                let readers = [
                    (!stdout_complete).then_some(&mut stdout_task),
                    (!stderr_complete).then_some(&mut stderr_task),
                ];
                kill_and_reap(&mut process_group, &mut child, readers).await;
                if stdout_complete {
                    tracing::warn!(
                        pid,
                        "直接子进程已退出，但后代仍持有 stderr；已终止进程组并保留完整 stdout"
                    );
                } else {
                    stdout_incomplete = true;
                }
                stdout_complete = true;
                stderr_complete = true;
            }
        }
    }
    // 直接子进程已退出，且 reader 均已完成或显式 abort；此后不会再改动捕获缓冲。
    process_group.disarm();
    let output = take_captured(&stdout_capture, &stderr_capture, started, peak);
    if stdout_incomplete {
        return Err(ProcessDrainFailure {
            detail: format!(
                "stdout:\n{}\nstderr:\n{}",
                tail(&output.stdout, 80),
                tail(&output.stderr, 80)
            ),
            output,
        }
        .into());
    }
    if !status.success() {
        return Err(ProcessFailure {
            code: status.code(),
            detail: tail(&(output.stdout.clone() + "\n" + &output.stderr), 80),
            output,
        }
        .into());
    }
    Ok(output)
}

/// 向整组发 SIGKILL。进程组 leader 即使已经退出，组内 PyInstaller/Node 后代
/// 仍保留同一个 pgid，`killpg` 依然可以清理它们。
fn kill_process_group(pid: u32) {
    if let Ok(pgid) = libc::pid_t::try_from(pid) {
        // SAFETY: killpg 只接收整数 pgid/signal；该 pgid 由刚 spawn 的子进程创建，
        // 不会命中 y2b 自身所在的进程组。
        unsafe {
            libc::killpg(pgid, libc::SIGKILL);
        }
    }
}

/// 进程树 RSS 之和（KiB）。只读 `/proc/<pid>/stat`：一个进程一次小文件读取，
/// 且线程不会被当作子进程重复计入。非 Linux 平台没有 `/proc`，返回 0。
fn process_tree_rss(root: u32) -> u64 {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return 0;
    };
    let page_kib = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(0) as u64 / 1024;
    // (pid, ppid, rss 页数)
    let processes: Vec<(u32, u32, u64)> = entries
        .flatten()
        .filter_map(|entry| {
            let pid = entry.file_name().to_str()?.parse().ok()?;
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
            // comm 可能含空格和括号，从最后一个 ')' 之后按列解析：state ppid ... rss。
            let mut fields = stat.rsplit_once(')')?.1.split_ascii_whitespace();
            let ppid = fields.nth(1)?.parse().ok()?;
            let rss = fields.nth(19)?.parse().ok()?;
            Some((pid, ppid, rss))
        })
        .collect();
    let mut wanted = HashSet::from([root]);
    let mut changed = true;
    while changed {
        changed = false;
        for (pid, ppid, _) in &processes {
            if wanted.contains(ppid) && wanted.insert(*pid) {
                changed = true;
            }
        }
    }
    processes
        .iter()
        .filter(|(pid, ..)| wanted.contains(pid))
        .map(|(.., rss)| rss * page_kib)
        .sum()
}

pub fn tail(s: &str, lines: usize) -> String {
    let v: Vec<_> = s.lines().collect();
    v[v.len().saturating_sub(lines)..].join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn assert_process_killed(pid: libc::pid_t, message: &str) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            // SAFETY: signal 0 只检查本测试创建的 PID 是否仍存在。
            let alive = unsafe { libc::kill(pid, 0) } == 0;
            if !alive {
                break;
            }
            assert!(Instant::now() < deadline, "{message}: {pid}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn timeout_kills_the_whole_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("grandchild.pid");
        let script = format!(
            "sh -c 'echo $$ > {}; exec sleep 30' & wait",
            pid_file.display()
        );
        let mut command = Command::new("sh");
        command.args(["-c", &script]);

        let error = run_monitored(command, Duration::from_millis(500))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("子进程超时"));

        let grandchild: libc::pid_t = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_process_killed(grandchild, "超时后代进程仍存活").await;
    }

    #[tokio::test]
    async fn exited_parent_with_inherited_stdout_preserves_partial_output_in_error() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("stdout-holder.pid");
        // 后代只继承 stdout；父进程退出后 stdout 无法 EOF，stderr 则已经完整。
        let script = format!(
            "printf 'partial stdout'; printf 'partial stderr' >&2; \
             sh -c 'echo $$ > {}; exec sleep 30' 2>/dev/null & exit 0",
            pid_file.display()
        );
        let mut command = Command::new("sh");
        command.args(["-c", &script]);

        let started = Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            run_monitored(command, Duration::from_secs(1)),
        )
        .await
        .expect("父进程退出后等待 stdout 发生永久挂起")
        .unwrap_err();
        let failure = error.downcast_ref::<ProcessDrainFailure>().unwrap();
        assert_eq!(failure.output().stdout, "partial stdout");
        assert_eq!(failure.output().stderr, "partial stderr");
        assert!(error.to_string().contains("partial stdout"));
        assert!(error.to_string().contains("partial stderr"));
        assert!(started.elapsed() < Duration::from_secs(5));

        let descendant: libc::pid_t = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_process_killed(descendant, "stdout 管道超时后代进程仍存活").await;
    }

    #[tokio::test]
    async fn temp_dir_is_removed_after_success_timeout_and_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let script = |name: &str, tail: &str| {
            let mut command = Command::new("sh");
            command.args([
                "-c",
                &format!(
                    r#"mkdir "$TMPDIR/_MEI1" && echo x > "$TMPDIR/_MEI1/lib" && printf %s "$TMPDIR" > '{}'; {tail}"#,
                    dir.path().join(name).display()
                ),
            ]);
            command
        };

        run_monitored(script("success", ":"), Duration::from_secs(10))
            .await
            .unwrap();
        run_monitored(script("timeout", "sleep 30"), Duration::from_secs(1))
            .await
            .unwrap_err();
        // 与 `try_join!` 的另一分支失败时相同：future 在子进程运行中途被直接丢弃。
        let cancelled = run_monitored(script("cancelled", "sleep 30"), Duration::from_secs(30));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), cancelled)
                .await
                .is_err()
        );

        for name in ["success", "timeout", "cancelled"] {
            let path = PathBuf::from(std::fs::read_to_string(dir.path().join(name)).unwrap());
            let deadline = Instant::now() + Duration::from_secs(5);
            while path.exists() {
                assert!(Instant::now() < deadline, "{name} 的临时目录未删除");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    /// 采样只在有 `/proc` 的平台生效；线程不能被当成子进程重复计入。
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn peak_rss_counts_each_process_once() {
        let mut command = Command::new("sh");
        command.args(["-c", "sleep 1.5 & sleep 1.5; wait"]);
        let out = run_monitored(command, Duration::from_secs(10))
            .await
            .unwrap();
        // sh 加两个 sleep：几百 KiB 到几 MiB，远小于按线程重复累计的量级。
        assert!(
            (200..50_000).contains(&out.peak_rss_kib),
            "peak_rss_kib={}",
            out.peak_rss_kib
        );
    }
}
