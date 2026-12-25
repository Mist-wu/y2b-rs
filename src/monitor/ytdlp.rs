//! yt-dlp 命令构造、元数据获取，以及 yt-dlp 错误的分类。

use super::Monitor;
use super::ResolvedChannel;
use super::urls::{
    canonicalize_youtube_video_url, normalize_channel_url, validate_youtube_video_id,
};
use crate::db::download_repair::{DownloadProfile, DownloadRoute, DownloadStage};
use crate::{
    config::YoutubeConfig,
    db::Database,
    model::VideoMetadata,
    process::{ProcessFailure, ProcessOutput, run_monitored, run_monitored_ref},
};
use anyhow::{Context, Result, bail};
use serde_json::Value;
use std::time::Duration;
use thiserror::Error;
use tokio::process::Command;

#[derive(Debug, Error)]
#[error("YouTube 下载失败")]
pub(crate) struct YoutubeDownloadError;

pub(crate) fn is_permanently_unavailable_source(error: &anyhow::Error) -> bool {
    const PERMANENT_MARKERS: &[&str] = &[
        "has been removed by the uploader",
        "This video has been removed",
        "Private video",
        "This video is private",
        "account associated with this video has been terminated",
        "This video is no longer available",
        // 会员专属：账号没有加入频道，重试不会改变结果。
        "Join this channel to get access to members-only content",
        "This video is available to this channel's members",
    ];
    error.chain().any(|cause| {
        let message = cause.to_string();
        PERMANENT_MARKERS
            .iter()
            .any(|marker| message.contains(marker))
    })
}
pub(crate) fn note_youtube_failure(
    db: &Database,
    stage: DownloadStage,
    channel: Option<i64>,
    video: &str,
    error: anyhow::Error,
) -> Result<anyhow::Error> {
    let text = format!("{error:#}").to_ascii_lowercase();
    if is_live_content_pending(&error)
        || exceeds_duration_limit(&error)
        || is_permanently_unavailable_source(&error)
    {
        db.reset_download_streak(stage)?;
        return Ok(error);
    }
    if let Some(channel) = channel {
        db.note_download_failure(
            stage,
            crate::db::download_repair::FailureSample {
                channel,
                video: video.to_owned(),
                parser: [
                    "n challenge",
                    "signature extraction",
                    "signature solving",
                    "nsig extraction",
                    "challenge solving",
                ]
                .iter()
                .any(|s| text.contains(s)),
                at: chrono::Utc::now(),
            },
        )?;
    }
    Ok(error.context(YoutubeDownloadError))
}

pub(super) const YOUTUBE_EXTRACTOR_ARGS: &str = "youtube:player_client=web_creator";

/// 构造带公共参数（YouTube 客户端、js 运行时、cookies）的 yt-dlp 命令，供各子命令复用。
pub(crate) fn ytdlp_command(config: &YoutubeConfig, db: &Database) -> Result<Command> {
    let profile = db.download_profile()?;
    let route = saved_route(config, &profile);
    ytdlp_command_routed(config, &profile, route)
}

/// 同一路由上不带 cookies、使用 yt-dlp 默认客户端的命令。只作为账号客户端被拒后的
/// 备用：需要登录才能看的内容必须走 `ytdlp_command`。
fn ytdlp_anonymous_command(config: &YoutubeConfig, db: &Database) -> Result<Command> {
    let profile = db.download_profile()?;
    let route = saved_route(config, &profile);
    ytdlp_base_command(config, &profile, route)
}

fn saved_route(config: &YoutubeConfig, profile: &DownloadProfile) -> DownloadRoute {
    match profile.effective_route() {
        // 配置里移除了代理时回落到直连，而不是让所有下载报错到固定期满。
        DownloadRoute::Proxy if config.proxy.is_none() => DownloadRoute::Default,
        route => route,
    }
}

/// 显式指定路由；供路由复查绕开已保存的固定值。
pub(super) fn ytdlp_command_routed(
    config: &YoutubeConfig,
    profile: &DownloadProfile,
    route: DownloadRoute,
) -> Result<Command> {
    let mut cmd = ytdlp_base_command(config, profile, route)?;
    // 2026-08 起默认的 web_safari 客户端会在服务器账号上稳定返回
    // `The page needs to be reloaded`。字幕路径曾单独指定 web_creator，导致
    // 字幕可用但元数据和原片下载仍失败。统一放在公共入口，确保发现、元数据、
    // 字幕和原片下载使用同一客户端；GVS token 由已部署的 bgutil provider 生成。
    cmd.args(["--extractor-args", YOUTUBE_EXTRACTOR_ARGS]);
    if config.cookies.exists() {
        cmd.arg("--cookies").arg(&config.cookies);
    }
    Ok(cmd)
}

fn ytdlp_base_command(
    config: &YoutubeConfig,
    profile: &DownloadProfile,
    route: DownloadRoute,
) -> Result<Command> {
    route.validate()?;
    let mut cmd = Command::new(profile.executable(&config.yt_dlp)?);
    match route {
        DownloadRoute::Default => {}
        DownloadRoute::Family(family) => {
            cmd.arg(if family == 4 { "-4" } else { "-6" });
        }
        DownloadRoute::Proxy => {
            let proxy = config.proxy.as_deref().context("未配置 youtube.proxy")?;
            cmd.arg("--proxy").arg(proxy);
        }
    }
    cmd.args(["--js-runtimes", "node"]);
    Ok(cmd)
}

/// YouTube 拒绝媒体或字幕请求（403/429），与视频本身能否观看无关。
pub(crate) fn is_youtube_refusal(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<ProcessFailure>()
        .is_some_and(|failure| {
            failure.output().stderr.lines().any(|line| {
                line.starts_with("ERROR: ")
                    && (line.contains("HTTP Error 403") || line.contains("HTTP Error 429"))
            })
        })
}

/// 先用账号客户端执行，被 YouTube 以 403/429 拒绝时改用免登录客户端再试一次。
///
/// 2026-12 起经备用代理时，账号客户端常常只放行视频开头约 60 秒，之后返回 403；
/// 同一时刻同一出口的免登录客户端可以完整下载。`configure` 在每次执行前调用一次，
/// 负责追加参数并清掉上一次留下的残片。两次都失败时返回账号客户端的错误，
/// 避免把免登录客户端特有的提示当成视频状态。
pub(crate) async fn run_ytdlp_with_fallback(
    config: &YoutubeConfig,
    db: &Database,
    timeout: Duration,
    configure: impl Fn(&mut Command) -> Result<()>,
) -> Result<ProcessOutput> {
    let start = std::time::Instant::now();
    let mut cmd = ytdlp_command(config, db)?;
    configure(&mut cmd)?;
    let error = match run_ytdlp(cmd, timeout).await {
        Err(error) if is_youtube_refusal(&error) => error,
        result => return result,
    };
    tracing::warn!("YouTube 拒绝账号客户端（403/429），改用免登录客户端重试");
    let mut cmd = ytdlp_anonymous_command(config, db)?;
    configure(&mut cmd)?;
    match run_ytdlp(cmd, timeout.saturating_sub(start.elapsed())).await {
        Ok(mut output) => {
            tracing::info!("免登录客户端重试成功");
            output.duration_ms = start.elapsed().as_millis() as i64;
            Ok(output)
        }
        Err(fallback) => {
            tracing::warn!(error = %fallback, "免登录客户端重试也失败");
            Err(error)
        }
    }
}

// 同一 URL 偶发返回此播放器错误，下一次提取可能成功。只重试单视频提取阶段，
// 不把私有/已删除、下载中途失败或进程超时当作这类错误。
fn temporary_player_error(stderr: &str) -> bool {
    stderr.lines().any(|line| {
        line.starts_with("ERROR: [youtube] ")
            && (line.ends_with(": This content isn’t available.")
                || line.ends_with(": Video unavailable. This content isn’t available.")
                || line.ends_with(": This content isn't available.")
                || line.ends_with(": Video unavailable. This content isn't available."))
    })
}

pub(crate) async fn run_ytdlp(cmd: Command, timeout: Duration) -> Result<ProcessOutput> {
    run_with_player_retries(
        cmd,
        timeout,
        &[Duration::from_secs(3), Duration::from_secs(9)],
    )
    .await
}

async fn run_with_player_retries(
    mut cmd: Command,
    timeout: Duration,
    delays: &[Duration],
) -> Result<ProcessOutput> {
    let start = std::time::Instant::now();
    let mut peak = 0;
    let mut delays = delays.iter();
    loop {
        let remaining = timeout.saturating_sub(start.elapsed());
        let error = match run_monitored_ref(&mut cmd, remaining).await {
            Ok(mut output) => {
                output.duration_ms = start.elapsed().as_millis() as i64;
                output.peak_rss_kib = peak.max(output.peak_rss_kib);
                return Ok(output);
            }
            Err(error) => error,
        };
        let Some(failure) = error.downcast_ref::<ProcessFailure>() else {
            return Err(error);
        };
        let Some(&delay) = delays.next() else {
            return Err(error);
        };
        if failure.code() != Some(1)
            || !temporary_player_error(&failure.output().stderr)
            || timeout.saturating_sub(start.elapsed()) <= delay
        {
            return Err(error);
        }
        peak = peak.max(failure.output().peak_rss_kib);
        drop(error);
        tracing::warn!(?delay, "YouTube 播放器暂时不可用，稍后重试提取");
        tokio::time::sleep(delay).await;
    }
}

pub(super) const LIVE_CONTENT_PENDING_PREFIX: &str = "直播内容尚未就绪，暂不处理";

/// 尚未就绪、需要稍后复查的 `live_status`。
///
/// - `is_live`：直播进行中，还没有完整回放
/// - `is_upcoming`：预约中，尚未开始
/// - `post_live`：直播刚结束，YouTube 仍在生成回放，此时下载会拿到残片
///
/// `was_live`（直播回放）不在此列——回放已经是完整视频，按普通视频搬运。
pub(super) const LIVE_STATUS_NOT_READY: &[&str] = &["is_live", "is_upcoming", "post_live"];

const DURATION_LIMIT_PREFIX: &str = "视频时长超过上限";

/// 只让 yt-dlp 输出流水线实际使用的元数据字段。
///
/// `--dump-single-json` 会把直播回放的 HLS fragments/formats 全部展开；线上一条
/// `post_live` 视频产生了约 74 MiB JSON，超过进程捕获上限后只剩尾部，稳定触发
/// “yt-dlp 输出不是 JSON”。yt-dlp 的对象选择输出模板可以保留所需字段，同时把
/// 输出压缩到几 KiB 以内。
const VIDEO_METADATA_TEMPLATE: &str = "%(.{_type,id,title,description,uploader,upload_date,channel,channel_id,timestamp,duration,width,height,fps,thumbnail,webpage_url,live_status})j";

/// 时长超限的视频永远不会变短，属于永久跳过（区别于直播的「稍后复查」）。
pub fn exceeds_duration_limit(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| cause.to_string().starts_with(DURATION_LIMIT_PREFIX))
}

/// 时长上限校验。`limit_seconds` 为 0 表示不限制；元数据缺少 duration 时放行
/// （拿不到时长不作为拒绝理由，保持原有行为）。
pub(super) fn validate_duration(duration: Option<f64>, limit_seconds: u64) -> Result<()> {
    if limit_seconds == 0 {
        return Ok(());
    }
    let Some(duration) = duration else {
        return Ok(());
    };
    if duration > limit_seconds as f64 {
        bail!(
            "{DURATION_LIMIT_PREFIX}: {:.0}s > {limit_seconds}s",
            duration
        )
    }
    Ok(())
}

/// yt-dlp 在元数据阶段就会拒绝未开始的直播/预约事件（不返回 JSON，直接报错）。
const LIVE_EVENT_NOT_STARTED_MARKERS: &[&str] = &[
    "This live event will begin",
    "This live stream will begin",
    "has not yet started",
    "This live event has ended",
];

pub fn is_live_content_pending(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        let message = cause.to_string();
        if message.starts_with(LIVE_CONTENT_PENDING_PREFIX) {
            return true;
        }
        contains_live_markers(&message)
    })
}

/// 检测输出文本里是否有直播/预约特征（yt-dlp 的英文错误消息或元数据字段）。
pub fn contains_live_markers(text: &str) -> bool {
    LIVE_EVENT_NOT_STARTED_MARKERS
        .iter()
        .any(|marker| text.contains(marker))
}

pub(super) fn validate_single_video(v: &Value) -> Result<()> {
    if v.get("_type").and_then(Value::as_str) == Some("playlist")
        || v.get("entries").and_then(Value::as_array).is_some()
    {
        bail!("请输入单个 YouTube 视频 URL，不支持播放列表")
    }
    let live = v.get("live_status").and_then(Value::as_str);
    if live.is_some_and(|status| LIVE_STATUS_NOT_READY.contains(&status)) {
        bail!("{LIVE_CONTENT_PENDING_PREFIX}: {live:?}")
    }
    Ok(())
}

fn extract_thumbnail_url(v: &Value) -> Option<String> {
    let thumbnails = v.get("thumbnails").and_then(Value::as_array);
    // 优先选带尺寸的项里面积最大者（yt-dlp 通常把最高清缩略图列在首位）。
    let best_sized = thumbnails.and_then(|items| {
        items
            .iter()
            .filter_map(|item| {
                let url = item.get("url")?.as_str()?;
                let width = item.get("width")?.as_u64()?;
                let height = item.get("height")?.as_u64()?;
                Some((width.saturating_mul(height), url))
            })
            .max_by_key(|(area, _)| *area)
            .map(|(_, url)| url.to_string())
    });
    if let Some(url) = best_sized {
        return Some(url);
    }
    // 退而求其次：YouTube 选中图，或缩略图列表末尾项。
    v.get("thumbnail")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| {
            thumbnails?
                .iter()
                .rev()
                .find_map(|item| item.get("url")?.as_str().map(str::to_string))
        })
}

impl Monitor {
    pub async fn resolve_channel(&self, url: &str) -> Result<ResolvedChannel> {
        let normalized_url = normalize_channel_url(url)?;
        let mut cmd = ytdlp_command(&self.config.youtube, &self.db)?;
        cmd.args([
            "--flat-playlist",
            "--playlist-items",
            "1",
            "--dump-single-json",
            "--skip-download",
            &normalized_url,
        ]);
        let out = run_monitored(cmd, Duration::from_secs(90)).await?;
        let v: Value = serde_json::from_str(out.stdout.trim()).context("yt-dlp 频道 JSON 无效")?;
        let channel_id = v
            .get("channel_id")
            .or_else(|| v.get("uploader_id"))
            .and_then(Value::as_str)
            .context("无法解析 channel_id")?
            .to_string();
        let name = v
            .get("channel")
            .or_else(|| v.get("uploader"))
            .and_then(Value::as_str)
            .unwrap_or(&channel_id)
            .to_string();
        Ok(ResolvedChannel {
            feed_url: format!("https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}"),
            channel_id,
            name,
            url: normalized_url,
        })
    }

    /// 用指定地址族请求固定视频的元数据，只判断 YouTube 是否放行该路由。
    pub async fn probe_route(&self, url: &str, route: DownloadRoute) -> Result<()> {
        let (_, canonical_url) = canonicalize_youtube_video_url(url)?;
        let profile = self.db.download_profile()?;
        let mut cmd = ytdlp_command_routed(&self.config.youtube, &profile, route)?;
        cmd.args([
            "--print",
            "%(id)s",
            "--skip-download",
            "--no-playlist",
            &canonical_url,
        ]);
        run_ytdlp(cmd, Duration::from_secs(120)).await?;
        Ok(())
    }

    pub async fn fetch_metadata(&self, url: &str) -> Result<(VideoMetadata, u64, i64)> {
        let (requested_video_id, canonical_url) = canonicalize_youtube_video_url(url)?;
        let mut cmd = ytdlp_command(&self.config.youtube, &self.db)?;
        cmd.args([
            "--print",
            VIDEO_METADATA_TEMPLATE,
            "--skip-download",
            "--no-playlist",
            &canonical_url,
        ]);
        let out = run_ytdlp(cmd, Duration::from_secs(120)).await?;
        let v: Value = match serde_json::from_str(out.stdout.trim()) {
            Ok(v) => v,
            Err(error) => {
                // yt-dlp 对直播/预约内容可能不输出 JSON（原因在 stderr）；
                // 解析失败时合并 stderr 检查直播特征，避免漏检导致反复重试。
                let merged = format!("{}\n{}", out.stdout, out.stderr);
                if contains_live_markers(&merged) {
                    bail!("{LIVE_CONTENT_PENDING_PREFIX}: yt-dlp 无 JSON 输出")
                }
                return Err(error).context("yt-dlp 输出不是 JSON");
            }
        };
        validate_single_video(&v)?;
        validate_duration(
            v.get("duration").and_then(Value::as_f64),
            self.config.youtube.max_duration_seconds,
        )?;
        // 该值会直接成为下载目录组件；即使输入 URL 已校验，也不能信任 yt-dlp 输出。
        let video_id = v
            .get("id")
            .and_then(Value::as_str)
            .context("yt-dlp 未返回 YouTube video ID")?;
        validate_youtube_video_id(video_id)?;
        anyhow::ensure!(
            video_id == requested_video_id,
            "yt-dlp 返回的 video ID 与输入 URL 不一致: {video_id} != {requested_video_id}"
        );
        let text = |key: &str| v.get(key).and_then(Value::as_str).map(str::to_string);
        Ok((
            VideoMetadata {
                id: video_id.into(),
                url: canonical_url.clone(),
                title: v["title"].as_str().unwrap_or("Untitled").into(),
                description: text("description"),
                uploader: v
                    .get("uploader")
                    .or_else(|| v.get("channel"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
                youtube_published_at: None,
                upload_date: text("upload_date"),
                channel: text("channel"),
                channel_id: text("channel_id"),
                timestamp: v.get("timestamp").and_then(Value::as_i64),
                duration: v.get("duration").and_then(Value::as_f64),
                width: v.get("width").and_then(Value::as_i64),
                height: v.get("height").and_then(Value::as_i64),
                fps: v.get("fps").and_then(Value::as_f64),
                thumbnail_url: extract_thumbnail_url(&v),
                webpage_url: Some(canonical_url),
                live_status: text("live_status"),
                default_audio_language: None,
            },
            out.peak_rss_kib,
            out.duration_ms,
        ))
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[test]
    fn retry_only_the_observed_player_error() {
        for reason in [
            "This content isn't available.",
            "Video unavailable. This content isn’t available.",
        ] {
            assert!(temporary_player_error(&format!(
                "ERROR: [youtube] id: {reason}\n"
            )));
        }
        for reason in [
            "Private video",
            "Video unavailable",
            "This video has been removed",
            "HTTP Error 403: Forbidden",
        ] {
            assert!(!temporary_player_error(&format!(
                "ERROR: [youtube] id: {reason}"
            )));
        }
        assert!(!temporary_player_error(
            "WARNING: [youtube] id: This content isn't available."
        ));
    }

    #[tokio::test]
    async fn retry_reuses_arguments_and_only_returns_successful_output() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cmd = Command::new("sh");
        cmd.current_dir(tmp.path()).args([
            "-c",
            r#"
            echo x >> calls
            if [ "$(wc -l < calls)" -lt 3 ]; then
                echo partial
                echo 'ERROR: [youtube] id: This content isn’t available.' >&2
                exit 1
            fi
            echo "$1"
        "#,
            "sh",
            "video-id",
        ]);
        let out = run_with_player_retries(cmd, Duration::from_secs(10), &[Duration::ZERO; 2])
            .await
            .unwrap();
        assert_eq!(out.stdout, "video-id\n");
        assert!(out.stderr.is_empty());
    }

    #[tokio::test]
    async fn retries_stop_at_limit_or_before_timeout_or_permanent_failure() {
        for (message, delay, expected) in [
            ("This content isn’t available.", Duration::ZERO, 3),
            ("This content isn’t available.", Duration::from_secs(20), 1),
            ("Private video", Duration::ZERO, 1),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let mut cmd = Command::new("sh");
            cmd.current_dir(tmp.path()).args([
                "-c",
                r#"echo x >> calls; echo "ERROR: [youtube] id: $1" >&2; exit 1"#,
                "sh",
                message,
            ]);
            let error = run_with_player_retries(cmd, Duration::from_secs(10), &[delay; 2])
                .await
                .unwrap_err();
            assert!(error.to_string().contains(message));
            assert_eq!(
                std::fs::read_to_string(tmp.path().join("calls"))
                    .unwrap()
                    .lines()
                    .count(),
                expected
            );
        }
    }
}
