//! yt-dlp 命令构造、元数据获取，以及 yt-dlp 错误的分类。

use super::Monitor;
use super::ResolvedChannel;
use super::urls::{
    canonicalize_youtube_video_url, normalize_channel_url, validate_youtube_video_id,
};
use crate::db::download_repair::{DownloadProfile, DownloadRoute, DownloadStage, ROUTE_TTL_HOURS};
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

/// 当前应使用的出网路由：未到期的固定路由，否则系统默认。
pub fn saved_route(config: &YoutubeConfig, profile: &DownloadProfile) -> DownloadRoute {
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

/// 与视频本身能否观看无关、换客户端或出口可能成功的失败。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RouteFailure {
    /// 403：客户端或出口 IP 被拒。
    Forbidden,
    /// 429：该出口对单个接口（多为字幕）限流，不代表整条路由不可用。
    RateLimited,
    /// 播放器返回 “This content isn’t available”。出口 IP 被限流时所有客户端都是这个结果。
    Player,
    /// 备用代理自身连不上。
    ProxyDown,
}

fn route_failure(error: &anyhow::Error) -> Option<RouteFailure> {
    let stderr = &error.downcast_ref::<ProcessFailure>()?.output().stderr;
    let errors = || stderr.lines().filter(|line| line.starts_with("ERROR: "));
    // 播放器接口被拒时 HTTP 状态只出现在 WARNING 行，最终的 ERROR 是“没有可用格式”。
    let missing_formats = errors().any(|line| {
        line.contains("Requested format is not available")
            || line.contains("No video formats found")
    });
    let http = |code: &str| {
        errors().any(|line| line.contains(code))
            || (missing_formats && stderr.lines().any(|line| line.contains(code)))
    };
    if http("HTTP Error 429") {
        Some(RouteFailure::RateLimited)
    } else if http("HTTP Error 403") {
        Some(RouteFailure::Forbidden)
    } else if temporary_player_error(stderr) {
        Some(RouteFailure::Player)
    } else if errors().any(|line| line.contains("SocksHTTP")) {
        Some(RouteFailure::ProxyDown)
    } else {
        None
    }
}

/// YouTube 拒绝了请求（403/429 或播放器拒绝），与视频本身能否观看无关。
pub(crate) fn is_youtube_refusal(error: &anyhow::Error) -> bool {
    route_failure(error).is_some_and(|failure| failure != RouteFailure::ProxyDown)
}

/// 直连各地址族在前、备用代理最后；跳过当前已在使用的路由。
pub fn fallback_routes(config: &YoutubeConfig, current: DownloadRoute) -> Vec<DownloadRoute> {
    [DownloadRoute::Family(4), DownloadRoute::Family(6)]
        .into_iter()
        .chain(config.proxy.is_some().then_some(DownloadRoute::Proxy))
        .filter(|route| *route != current)
        .collect()
}

const PLAYER_RETRY_DELAYS: [Duration; 2] = if cfg!(test) {
    [Duration::ZERO; 2]
} else {
    [Duration::from_secs(3), Duration::from_secs(9)]
};

/// 执行 yt-dlp；失败与视频本身无关时，在同一次请求内依次更换客户端和出网路由。
///
/// 每条路由先用账号客户端，403/429 时改用免登录客户端：2026-12 起经备用代理时，
/// 账号客户端常常只放行视频开头约 60 秒，之后返回 403，免登录客户端则可以完整下载。
/// 当前路由仍失败就换下一条。以前要等两个频道都失败、下载诊断确认后才切换，
/// 期间的任务会耗尽重试，诊断打开的故障窗口还会跳过窗口内发布的全部视频。
///
/// `configure` 在每次执行前调用，负责追加参数并清掉上一次留下的残片。全部失败时返回
/// 当前路由上账号客户端的错误，避免把其他客户端特有的提示当成视频状态。
pub(crate) async fn run_ytdlp_with_fallback(
    config: &YoutubeConfig,
    db: &Database,
    timeout: Duration,
    configure: impl Fn(&mut Command) -> Result<()>,
) -> Result<ProcessOutput> {
    let start = std::time::Instant::now();
    let profile = db.download_profile()?;
    let current = saved_route(config, &profile);
    let run = async |route, delays: &[Duration]| {
        let mut cmd = ytdlp_command_routed(config, &profile, route)?;
        configure(&mut cmd)?;
        let remaining = timeout.saturating_sub(start.elapsed());
        let error = match run_with_player_retries(cmd, remaining, delays).await {
            Err(error)
                if matches!(
                    route_failure(&error),
                    Some(RouteFailure::Forbidden | RouteFailure::RateLimited)
                ) =>
            {
                error
            }
            result => return result,
        };
        tracing::warn!(route = %route.label(), "YouTube 拒绝账号客户端（403/429），改用免登录客户端重试");
        // 不带 cookies、使用 yt-dlp 默认客户端；需要登录的内容仍只能靠账号客户端。
        let mut cmd = ytdlp_base_command(config, &profile, route)?;
        configure(&mut cmd)?;
        let remaining = timeout.saturating_sub(start.elapsed());
        run_with_player_retries(cmd, remaining, delays)
            .await
            .map_err(|fallback| {
                tracing::warn!(error = %fallback, "免登录客户端重试也失败");
                error
            })
    };
    let finish = |mut output: ProcessOutput| {
        output.duration_ms = start.elapsed().as_millis() as i64;
        output
    };

    let error = match run(current, &PLAYER_RETRY_DELAYS).await {
        Ok(output) => return Ok(finish(output)),
        Err(error) => error,
    };
    let Some(failure) = route_failure(&error) else {
        return Err(error);
    };
    for route in fallback_routes(config, current) {
        if start.elapsed() >= timeout {
            break;
        }
        // 备用路由只试一次，不再等待播放器偶发错误自愈。
        match run(route, &[]).await {
            Ok(output) => {
                tracing::warn!(?failure, from = %current.label(), to = %route.label(), "换用其他路由后成功");
                if failure != RouteFailure::RateLimited {
                    pin_working_route(config, db, current, route);
                }
                return Ok(finish(output));
            }
            Err(error) => {
                tracing::warn!(route = %route.label(), %error, "备用路由也失败");
            }
        }
    }
    Err(error)
}

/// 同一视频在旧路由失败、新路由成功后，让后续请求直接走新路由，到期前由维护循环复查。
/// 并行的下载或诊断可能已经改过路由，此时保留它们的结果。写入失败不影响本次下载。
fn pin_working_route(
    config: &YoutubeConfig,
    db: &Database,
    failed: DownloadRoute,
    route: DownloadRoute,
) {
    let message = format!(
        "{} 被 YouTube 拒绝或无法连接，同一视频经 {} 成功，未来 {ROUTE_TTL_HOURS} 小时 yt-dlp 使用后者",
        failed.label(),
        route.label()
    );
    let result = db.download_profile().and_then(|profile| {
        if saved_route(config, &profile) == failed {
            db.set_download_route(route, &message)?;
        }
        Ok(())
    });
    if let Err(error) = result {
        tracing::warn!(%error, "保存可用路由失败");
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
        run_with_player_retries(cmd, Duration::from_secs(120), &PLAYER_RETRY_DELAYS).await?;
        Ok(())
    }

    pub async fn fetch_metadata(&self, url: &str) -> Result<(VideoMetadata, u64, i64)> {
        let (metadata, _, peak, duration) = self.fetch_metadata_with(url, None).await?;
        Ok((metadata, peak, duration))
    }

    /// 同一次提取里再输出 `extra` 模板（单行），省去字幕流程单独的一次轨道查询。
    /// 返回元数据、`extra` 的输出、峰值内存和耗时。
    pub(crate) async fn fetch_metadata_with(
        &self,
        url: &str,
        extra: Option<&str>,
    ) -> Result<(VideoMetadata, Option<String>, u64, i64)> {
        let (requested_video_id, canonical_url) = canonicalize_youtube_video_url(url)?;
        let configure = |cmd: &mut Command| {
            cmd.args(["--print", VIDEO_METADATA_TEMPLATE]);
            if let Some(extra) = extra {
                cmd.args(["--print", extra]);
            }
            cmd.args(["--skip-download", "--no-playlist", &canonical_url]);
            Ok(())
        };
        let timeout = Duration::from_secs(120);
        let out =
            run_ytdlp_with_fallback(&self.config.youtube, &self.db, timeout, configure).await?;
        // 两个模板各输出一行 JSON；第二行可达数 MiB，不解析，原样交给字幕流程。
        let (first, rest) = match extra {
            Some(_) => out
                .stdout
                .trim()
                .split_once('\n')
                .unwrap_or((out.stdout.trim(), "")),
            None => (out.stdout.trim(), ""),
        };
        let v: Value = match serde_json::from_str(first) {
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
            (!rest.is_empty()).then(|| rest.to_owned()),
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

    const PLAYER: &str = "ERROR: [youtube] id: Video unavailable. This content isn’t available.";
    const API_403: &str = "WARNING: [youtube] id: Unable to download API page: HTTP Error 403: Forbidden\nERROR: [youtube] id: Requested format is not available. Use --list-formats";
    const SUBTITLE_429: &str =
        "ERROR: Unable to download video subtitles for 'en': HTTP Error 429: Too Many Requests";
    const PROXY_DOWN: &str = "ERROR: [youtube] id: Unable to download API page: SocksHTTPSConnection(host='www.youtube.com', port=443): Failed to establish a new connection: [Errno 111] Connection refused";

    /// 参数匹配 shell 模式 `works` 时成功，否则输出 `error`。返回结果、每次调用的参数和
    /// 最终固定的路由。
    async fn route_run(
        pinned: DownloadRoute,
        error: &str,
        works: &str,
    ) -> (Result<ProcessOutput>, Vec<String>, DownloadRoute) {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("calls");
        let binary = tmp.path().join("yt-dlp");
        std::fs::write(tmp.path().join("error"), error).unwrap();
        std::fs::write(
            &binary,
            format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\ncase \"$*\" in {works}) echo ok; exit 0;; esac\ncat '{}' >&2\nexit 1\n",
                log.display(),
                tmp.path().join("error").display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        let config = YoutubeConfig {
            yt_dlp: binary.to_string_lossy().into_owned(),
            proxy: Some("socks5h://127.0.0.1:40000".into()),
            ..YoutubeConfig::default()
        };
        let db = Database::open(&tmp.path().join("state.db")).unwrap();
        db.set_download_route(pinned, "initial").unwrap();
        let result = run_ytdlp_with_fallback(&config, &db, Duration::from_secs(60), |cmd| {
            cmd.arg("url");
            Ok(())
        })
        .await;
        let calls = std::fs::read_to_string(log).unwrap();
        let route = db.download_profile().unwrap().effective_route();
        (result, calls.lines().map(str::to_owned).collect(), route)
    }

    #[tokio::test]
    async fn refused_route_is_replaced_within_the_same_request_and_kept() {
        let (result, calls, route) = route_run(DownloadRoute::Default, PLAYER, "*--proxy*").await;
        assert_eq!(result.unwrap().stdout, "ok\n");
        // 当前路由试三次，IPv4、IPv6、代理各一次；播放器拒绝与客户端无关，不试免登录。
        assert_eq!(calls.len(), 6);
        assert!(calls.iter().all(|call| call.contains("web_creator")));
        assert_eq!(route, DownloadRoute::Proxy);

        let (result, _, route) = route_run(DownloadRoute::Proxy, PROXY_DOWN, "*-4*").await;
        assert!(result.is_ok());
        assert_eq!(route, DownloadRoute::Family(4));
    }

    #[tokio::test]
    async fn refused_player_api_switches_client_before_route() {
        let (result, calls, route) =
            route_run(DownloadRoute::Proxy, API_403, "*web_creator*) false;; *").await;
        assert!(result.is_ok(), "{calls:?}");
        assert_eq!(calls.len(), 2);
        assert!(calls[1].contains("--proxy") && !calls[1].contains("web_creator"));
        assert_eq!(route, DownloadRoute::Proxy);
    }

    #[tokio::test]
    async fn rate_limited_endpoint_uses_another_route_without_moving_later_requests() {
        let (result, calls, route) = route_run(DownloadRoute::Proxy, SUBTITLE_429, "*-6*").await;
        assert!(result.is_ok());
        assert_eq!(calls.len(), 5);
        assert_eq!(route, DownloadRoute::Proxy);
    }

    #[tokio::test]
    async fn failures_of_the_video_itself_or_of_every_route_keep_route_and_error() {
        let (result, calls, route) = route_run(
            DownloadRoute::Default,
            "ERROR: [youtube] id: Private video",
            "never",
        )
        .await;
        assert!(!is_youtube_refusal(&result.unwrap_err()));
        assert_eq!((calls.len(), route), (1, DownloadRoute::Default));

        let (result, calls, route) = route_run(DownloadRoute::Proxy, PLAYER, "never").await;
        let error = result.unwrap_err();
        assert!(is_youtube_refusal(&error));
        assert!(error.to_string().contains("This content isn’t available"));
        assert_eq!((calls.len(), route), (5, DownloadRoute::Proxy));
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
