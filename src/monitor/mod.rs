mod data_api;
mod gate;
mod rss;
mod urls;
mod ytdlp;

pub use gate::GateOutcome;
pub(crate) use urls::{canonicalize_youtube_video_url, is_youtube_video_id};
pub(crate) use ytdlp::{
    YoutubeDownloadError, is_permanently_unavailable_source, is_youtube_refusal,
    note_youtube_failure, run_ytdlp_with_fallback,
};
pub use ytdlp::{
    contains_live_markers, exceeds_duration_limit, fallback_routes, is_live_content_pending,
    saved_route,
};

use crate::{
    config::Config,
    db::{Database, NewJob, NewVideoCandidate},
    model::{Job, TransferMode},
    youtube_api::{YoutubeDataApi, bounded_http_client},
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rss::{FallbackLimiter, RssCircuitWindow};
use std::sync::{Mutex, Once, atomic::AtomicBool};
use urls::validate_youtube_video_id;

pub struct Monitor {
    config: Config,
    db: Database,
    client: reqwest::Client,
    /// RSS 故障时的 yt-dlp 回退限流：既限制单频道频率，也限制全局风暴。
    fallback_limiter: Mutex<FallbackLimiter>,
    /// 整个频道集合的 RSS 结果滑动窗口。打开时刻落库，窗口本身只用于判定。
    rss_circuit: Mutex<RssCircuitWindow>,
    data_api: Option<YoutubeDataApi>,
    uploads_refreshed_this_process: AtomicBool,
}

#[derive(Debug, Clone)]
pub struct ResolvedChannel {
    pub channel_id: String,
    pub name: String,
    pub url: String,
    pub feed_url: String,
}

#[derive(Debug, Clone)]
pub struct EnqueueOutcome {
    pub job: Job,
    pub created: bool,
}

/// RSS 拉取专用 UA。
///
/// 2026-09-08 起线上 RSS 大面积 404：同一个 feed 连续请求会随机返回 200/404/500，
/// 而频道页 (`/channel/<id>`) 始终 200，其他频道的 feed 也能拿到 200——说明频道没失效，
/// 是 YouTube 边缘节点在按 UA 对本机限流。实测同一 feed 交替重放 10 次，
/// `y2b-rs/0.1` 成功 4 次，浏览器 UA 成功 8 次。
///
/// Data API 走 googleapis.com，按 key 计费和限流，不受此影响，仍用项目自己的 UA。
const RSS_USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36";
const API_USER_AGENT: &str = "y2b-rs/0.1";

/// 不表示具体语言的 ISO 值：`zxx` = 无语言内容（纯游戏画面／音乐），
/// `und` = 未确定。它们不是「另一种语言」，当成不符会产生大量误报——线上首轮
/// 扫描里 `zxx` 一个值就占了 67 条告警。
const UNKNOWN_LANGUAGE_TAGS: &[&str] = &["zxx", "und"];

fn is_unknown_language(actual: &str) -> bool {
    let primary = actual.split(['-', '_']).next().unwrap_or(actual).trim();
    primary.is_empty()
        || UNKNOWN_LANGUAGE_TAGS
            .iter()
            .any(|tag| primary.eq_ignore_ascii_case(tag))
}

pub(crate) fn source_language_matches(expected: &str, actual: &str) -> bool {
    // 无法判定语言时一律放行，不算不符。
    if is_unknown_language(actual) {
        return true;
    }
    // defaultAudioLanguage 是标准 BCP-47 音频标签，不含 YouTube 字幕翻译轨键。
    crate::config::matches_bcp47_source_lang(expected, actual)
}

impl Monitor {
    pub fn new(config: Config, db: Database) -> Result<Self> {
        let api_key = std::env::var("YOUTUBE_API_KEY")
            .ok()
            .filter(|value| !value.trim().is_empty());
        if api_key.is_none() {
            static WARN_MISSING_KEY: Once = Once::new();
            WARN_MISSING_KEY.call_once(|| {
                tracing::warn!("未设置 YOUTUBE_API_KEY，Data API 已停用，将降级到 RSS 与 yt-dlp");
            });
        }
        Self::build(config, db, api_key, None)
    }

    fn build(
        config: Config,
        db: Database,
        api_key: Option<String>,
        api_base_url: Option<&str>,
    ) -> Result<Self> {
        let client = bounded_http_client(RSS_USER_AGENT)?;
        let api_client = bounded_http_client(API_USER_AGENT)?;
        let data_api = api_key.map(|api_key| match api_base_url {
            Some(base_url) => {
                YoutubeDataApi::with_base_url(api_client, db.clone(), api_key, base_url)
            }
            None => YoutubeDataApi::new(api_client, db.clone(), api_key),
        });
        Ok(Self {
            config,
            db,
            client,
            fallback_limiter: Mutex::new(FallbackLimiter::default()),
            rss_circuit: Mutex::new(RssCircuitWindow::default()),
            data_api,
            uploads_refreshed_this_process: AtomicBool::new(false),
        })
    }

    /// 换用新配置，保留限流、熔断等运行状态。
    pub fn set_config(&mut self, config: Config) {
        self.config = config;
    }

    pub fn has_data_api(&self) -> bool {
        self.data_api.is_some()
    }

    /// 发现源共用的落表入口：已有任务或已记录为超时长的视频不再写候选。
    fn insert_new_candidate(&self, candidate: NewVideoCandidate<'_>) -> Result<bool> {
        if self.db.get_job_by_video_id(candidate.video_id)?.is_some()
            || self.db.is_over_duration_video(
                candidate.video_id,
                self.config.youtube.max_duration_seconds,
            )?
        {
            return Ok(false);
        }
        self.db.insert_video_candidate(candidate)
    }

    pub async fn add_channel(
        &self,
        url: &str,
        transfer_mode: TransferMode,
        source_lang: Option<&str>,
    ) -> Result<i64> {
        let r = self.resolve_channel(url).await?;
        let id = self.db.add_channel_with_language(
            &r.channel_id,
            &r.name,
            &r.url,
            &r.feed_url,
            transfer_mode,
            source_lang,
        )?;
        self.poll_channel(id, false).await?;
        Ok(id)
    }

    pub async fn enqueue_video(
        &self,
        url: &str,
        transfer_mode: TransferMode,
    ) -> Result<EnqueueOutcome> {
        let (meta, _, _) = self.fetch_metadata(url).await?;
        validate_youtube_video_id(&meta.id)?;
        if let Some(job) = self.db.get_job_by_video_id(&meta.id)? {
            return Ok(EnqueueOutcome {
                job,
                created: false,
            });
        }
        let id = self
            .db
            .create_job(NewJob {
                channel_id: None,
                video_id: &meta.id,
                url: &meta.url,
                title: Some(&meta.title),
                published: meta
                    .timestamp
                    .and_then(|t| DateTime::<Utc>::from_timestamp(t, 0)),
                updated: None,
                transfer_mode,
            })?
            .context("视频已在并发请求中入队")?;
        let job = self.db.get_job(&id)?.context("已创建任务但无法重新读取")?;
        Ok(EnqueueOutcome { job, created: true })
    }
}

#[cfg(test)]
mod tests {
    use super::rss::reconcile_after_baseline;
    use super::urls::normalize_channel_url;
    use super::ytdlp::{
        YOUTUBE_EXTRACTOR_ARGS, validate_duration, validate_single_video, ytdlp_command,
        ytdlp_command_routed,
    };
    use super::*;
    use crate::config::YoutubeConfig;
    use crate::db::download_repair::{DownloadProfile, DownloadRoute};
    use crate::model::{CandidateSource, VideoCandidate};

    #[test]
    fn ytdlp_command_uses_web_creator_for_every_youtube_call() {
        let t = tempfile::tempdir().unwrap();
        let db = Database::open(&t.path().join("test.db")).unwrap();
        let cmd = ytdlp_command(&YoutubeConfig::default(), &db).unwrap();
        let args = cmd
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();

        assert!(
            args.windows(2)
                .any(|pair| { pair[0] == "--extractor-args" && pair[1] == YOUTUBE_EXTRACTOR_ARGS })
        );
    }

    #[test]
    fn routed_command_overrides_the_saved_address_family() {
        let profile = DownloadProfile {
            family: Some(6),
            family_until: Some(Utc::now() + chrono::Duration::hours(1)),
            digest: None,
            proxy: false,
        };
        let mut config = YoutubeConfig::default();
        let flags = |config: &YoutubeConfig, route| {
            ytdlp_command_routed(config, &profile, route)
                .unwrap()
                .as_std()
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .filter(|arg| {
                    matches!(arg.as_str(), "-4" | "-6" | "--proxy") || arg.contains("://127")
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(flags(&config, DownloadRoute::Family(4)), ["-4"]);
        assert_eq!(flags(&config, DownloadRoute::Family(6)), ["-6"]);
        assert!(flags(&config, DownloadRoute::Default).is_empty());
        assert!(ytdlp_command_routed(&config, &profile, DownloadRoute::Family(5)).is_err());
        assert!(ytdlp_command_routed(&config, &profile, DownloadRoute::Proxy).is_err());
        config.proxy = Some("socks5h://127.0.0.1:40000".into());
        assert_eq!(
            flags(&config, DownloadRoute::Proxy),
            ["--proxy", "socks5h://127.0.0.1:40000"]
        );
    }

    #[test]
    fn saved_proxy_route_falls_back_to_direct_without_proxy_config() {
        let t = tempfile::tempdir().unwrap();
        let db = Database::open(&t.path().join("test.db")).unwrap();
        db.set_download_route(DownloadRoute::Proxy, "proxy")
            .unwrap();
        let args = |config: &YoutubeConfig| {
            ytdlp_command(config, &db)
                .unwrap()
                .as_std()
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
        };
        assert!(!args(&YoutubeConfig::default()).contains(&"--proxy".to_owned()));
        let config = YoutubeConfig {
            proxy: Some("socks5h://127.0.0.1:40000".into()),
            ..YoutubeConfig::default()
        };
        assert!(args(&config).contains(&"--proxy".to_owned()));
    }

    async fn mock_response(
        status: u16,
        extra_headers: &str,
        body: &str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let headers = extra_headers.to_string();
        let body = body.to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 2048];
            let _ = socket.read(&mut request).await.unwrap();
            let response = format!(
                "HTTP/1.1 {status} Test\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        (format!("http://{address}/feed"), server)
    }

    async fn mock_json_sequence(
        responses: Vec<(u16, &'static str)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for (status, body) in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 16 * 1024];
                let _ = socket.read(&mut request).await.unwrap();
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        (format!("http://{address}/youtube/v3"), server)
    }

    fn gate_ytdlp(dir: &std::path::Path) -> String {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join("gate-yt-dlp");
        std::fs::write(
            &path,
            r#"#!/bin/sh
url=""
for arg in "$@"; do url="$arg"; done
case "$url" in
  *livevideo01*) printf '%s\n' '{"_type":"video","id":"livevideo01","title":"live","duration":10,"timestamp":2000000000,"live_status":"is_live"}' ;;
  *longvideo01*) printf '%s\n' '{"_type":"video","id":"longvideo01","title":"long","duration":8000,"timestamp":2000000000,"live_status":"not_live"}' ;;
  *oldreplay01*) printf '%s\n' '{"_type":"video","id":"oldreplay01","title":"old replay","duration":10,"timestamp":1600000000,"live_status":"was_live"}' ;;
  *baseline001*) printf '%s\n' '{"_type":"video","id":"baseline001","title":"old normal","duration":10,"timestamp":1600000000,"live_status":"not_live"}' ;;
  *deferred001*) printf '%s\n' '{"_type":"video","id":"deferred001","title":"deferred","duration":10,"timestamp":2000000000,"live_status":"not_live"}' ;;
  *) printf '%s\n' '{"_type":"video","id":"normalvid01","title":"normal","duration":10,"timestamp":2000000000,"live_status":"not_live"}' ;;
esac
"#,
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(&path, permissions).unwrap();
        path.to_string_lossy().into_owned()
    }

    fn discovery_only_ytdlp(dir: &std::path::Path) -> String {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join("discovery-yt-dlp");
        std::fs::write(
            &path,
            r#"#!/bin/sh
case " $* " in
  *" --flat-playlist "*) printf '%s\n' '{"entries":[{"id":"normalvid01","title":"normal","url":"https://example.invalid/forged"}]}' ;;
  *) exit 97 ;;
esac
"#,
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(&path, permissions).unwrap();
        path.to_string_lossy().into_owned()
    }

    fn fixed_metadata_ytdlp(dir: &std::path::Path, name: &str, video_id: &str) -> String {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join(name);
        std::fs::write(
            &path,
            format!(
                "#!/bin/sh\nprintf '%s\\n' '{{\"_type\":\"video\",\"id\":\"{video_id}\",\"title\":\"test\",\"duration\":10,\"live_status\":\"not_live\"}}'\n"
            ),
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(&path, permissions).unwrap();
        path.to_string_lossy().into_owned()
    }

    fn add_test_channel(db: &Database, feed_url: &str, suffix: &str) -> i64 {
        db.add_channel(
            &format!("UC-{suffix}"),
            suffix,
            &format!("https://www.youtube.com/@{suffix}"),
            feed_url,
            TransferMode::Direct,
        )
        .unwrap()
    }

    /// 取出唯一一条仍在等待 gate 的候选（pending，或在 `at` 之前到期的 deferred）。
    fn sole_waiting_candidate(db: &Database, at: DateTime<Utc>) -> VideoCandidate {
        let mut waiting = db.due_video_candidates(at, 20).unwrap();
        assert_eq!(waiting.len(), 1, "应恰好有一条待 gate 候选");
        waiting.remove(0)
    }

    #[test]
    fn manual_queue_rejects_playlists_and_live_content() {
        assert!(
            validate_single_video(&serde_json::json!({
                "_type": "playlist",
                "entries": []
            }))
            .unwrap_err()
            .to_string()
            .contains("播放列表")
        );
        // 直播中/预告/回放生成中：暂不搬运，等回放就绪后复查。
        for live in ["is_live", "is_upcoming", "post_live"] {
            assert!(
                validate_single_video(&serde_json::json!({ "live_status": live }))
                    .unwrap_err()
                    .to_string()
                    .contains("直播"),
                "live_status={live} 应被推迟"
            );
        }
        // 直播回放已是完整视频，按普通视频搬运。
        validate_single_video(&serde_json::json!({
            "_type": "video",
            "live_status": "was_live"
        }))
        .unwrap();
        validate_single_video(&serde_json::json!({
            "_type": "video",
            "live_status": "not_live"
        }))
        .unwrap();
    }

    #[test]
    fn live_content_pending_error_is_classified_through_context() {
        let error = validate_single_video(&serde_json::json!({
            "live_status": "is_live"
        }))
        .unwrap_err()
        .context("metadata probe failed");
        assert!(is_live_content_pending(&error));
        assert!(!is_live_content_pending(&anyhow::anyhow!(
            "network timeout"
        )));
        // yt-dlp 对直播可能不输出 JSON（stdout 为空、原因在 stderr）：
        // 合并输出里出现直播特征时应归类为直播内容。
        assert!(contains_live_markers("ERROR: This live event has ended"));
        assert!(!contains_live_markers("ERROR: network timeout"));
    }

    #[test]
    fn ytdlp_live_event_begin_error_is_classified_as_live_content() {
        for message in [
            "ERROR: [youtube] ZIGzQ-zJFWc: This live event will begin in 3 days.",
            "This live stream will begin in 12 days.",
        ] {
            assert!(
                is_live_content_pending(&anyhow::anyhow!(message)),
                "消息应被识别为直播内容: {message}"
            );
        }
        assert!(!is_live_content_pending(&anyhow::anyhow!(
            "ERROR: [youtube] abc: Video unavailable"
        )));
    }

    #[test]
    fn duration_limit_rejects_only_videos_over_the_cap() {
        // 2 小时上限：正好 2 小时放行，超出一秒拒绝。
        validate_duration(Some(7200.0), 7200).unwrap();
        let error = validate_duration(Some(7201.0), 7200).unwrap_err();
        assert!(exceeds_duration_limit(&error), "应被识别为时长超限");
        assert!(!is_live_content_pending(&error), "不应被误判为直播内容");
        // 上下文包装后仍要能识别（流水线拿到的是带 context 的错误）。
        assert!(exceeds_duration_limit(
            &validate_duration(Some(14400.0), 7200)
                .unwrap_err()
                .context("元数据校验失败")
        ));
        // 缺少时长不作为拒绝理由；0 表示不限制。
        validate_duration(None, 7200).unwrap();
        validate_duration(Some(99999.0), 0).unwrap();
    }

    #[test]
    fn youtube_urls_and_video_ids_are_strictly_canonicalized() {
        const VIDEO_ID: &str = "dQw4w9WgXcQ";
        const CANONICAL: &str = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";

        assert!(is_youtube_video_id("P3ncIFdXrO0"));
        assert!(is_youtube_video_id("-lfxKdAm3vA"));
        assert!(!is_youtube_video_id("UCoFbVpsJ-XP8zl77ntGWBqw"));
        assert!(!is_youtube_video_id("playlist"));

        for input in [
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PL123#chapter",
            "http://youtu.be/dQw4w9WgXcQ?t=43",
            "https://m.youtube.com/shorts/dQw4w9WgXcQ?feature=share",
            "https://music.youtube.com/live/dQw4w9WgXcQ",
            "https://youtube.com/embed/dQw4w9WgXcQ",
        ] {
            let (video_id, url) = canonicalize_youtube_video_url(input).unwrap();
            assert_eq!(video_id, VIDEO_ID);
            assert_eq!(url, CANONICAL);
        }

        for input in [
            "dQw4w9WgXcQ",
            "ftp://www.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://example.com/watch?v=dQw4w9WgXcQ",
            "https://youtube.com.evil.example/watch?v=dQw4w9WgXcQ",
            "https://youtu.be.evil.example/dQw4w9WgXcQ",
            "https://www.youtube.com:444/watch?v=dQw4w9WgXcQ",
            "https://www.youtube.com/watch?v=too-short",
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ&v=P3ncIFdXrO0",
            "https://www.youtube.com/playlist?list=PL123",
            "https://youtu.be/dQw4w9WgXcQ/extra",
        ] {
            assert!(
                canonicalize_youtube_video_url(input).is_err(),
                "非法 URL 应被拒绝: {input}"
            );
        }

        assert_eq!(
            normalize_channel_url("http://m.youtube.com/@WiiBrawlStars/?view=0").unwrap(),
            "https://www.youtube.com/@WiiBrawlStars/videos"
        );
        for tab in ["videos", "shorts", "streams"] {
            let url = format!("https://www.youtube.com/@channel/{tab}");
            assert_eq!(normalize_channel_url(&url).unwrap(), url);
        }
        for input in [
            "https://example.com/@channel",
            "https://youtube.com.evil.example/@channel",
            "https://youtu.be/dQw4w9WgXcQ",
        ] {
            assert!(normalize_channel_url(input).is_err());
        }
    }

    #[tokio::test]
    async fn metadata_id_is_revalidated_before_it_can_become_a_directory_component() {
        let dir = tempfile::tempdir().unwrap();
        let download_dir = dir.path().join("downloads");
        for (name, returned_id, expected_error) in [
            ("unsafe-id-yt-dlp", "../escape", "必须是 11 位"),
            ("mismatch-id-yt-dlp", "normalvid01", "不一致"),
        ] {
            let mut config = Config::default();
            config.youtube.yt_dlp = fixed_metadata_ytdlp(dir.path(), name, returned_id);
            config.runtime.download_dir = download_dir.clone();
            let db = Database::open(&dir.path().join(format!("{name}.db"))).unwrap();
            let monitor = Monitor::new(config, db).unwrap();
            let error = monitor
                .fetch_metadata("https://youtu.be/dQw4w9WgXcQ")
                .await
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(expected_error),
                "返回 ID {returned_id:?} 的错误不明确: {error}"
            );
            assert!(!download_dir.exists(), "非法 ID 不得产生下载目录");
        }
    }

    #[test]
    fn reconcile_only_accepts_videos_published_after_channel_baseline() {
        let baseline = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        assert_eq!(
            reconcile_after_baseline(Some(baseline), Some(1_800_000_001)),
            Some(true)
        );
        assert_eq!(
            reconcile_after_baseline(Some(baseline), Some(1_800_000_000)),
            Some(false)
        );
        assert_eq!(reconcile_after_baseline(Some(baseline), None), None);
        assert_eq!(reconcile_after_baseline(None, None), Some(true));
    }

    #[tokio::test]
    async fn discovery_sources_only_persist_candidates() {
        const FEED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:yt="http://www.youtube.com/xml/schemas/2015">
  <id>test</id><title>test</title><updated>2035-01-01T00:00:00Z</updated>
  <entry>
    <id>yt:video:normalvid01</id><yt:videoId>normalvid01</yt:videoId>
    <title>normal</title>
    <link rel="alternate" href="https://example.invalid/forged" />
    <published>2035-01-01T00:00:00Z</published><updated>2035-01-01T00:00:00Z</updated>
  </entry>
</feed>"#;

        let dir = tempfile::tempdir().unwrap();
        let (url, server) =
            mock_response(200, "Content-Type: application/atom+xml\r\n", FEED).await;
        let db = Database::open(&dir.path().join("rss-candidate.db")).unwrap();
        let id = add_test_channel(&db, &url, "rss-candidate");
        let mut config = Config::default();
        config.youtube.yt_dlp = dir
            .path()
            .join("must-not-run")
            .to_string_lossy()
            .into_owned();
        let monitor = Monitor::new(config, db.clone()).unwrap();
        assert_eq!(monitor.poll_channel(id, true).await.unwrap(), 1);
        server.await.unwrap();
        let candidate = sole_waiting_candidate(&db, Utc::now());
        assert_eq!(candidate.video_id, "normalvid01");
        assert_eq!(candidate.source, CandidateSource::Rss);
        assert_eq!(candidate.url, "https://www.youtube.com/watch?v=normalvid01");
        assert_eq!(candidate.gate_state, crate::model::GateState::Pending);
        assert!(db.get_job_by_video_id("normalvid01").unwrap().is_none());

        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("ytdlp-candidate.db")).unwrap();
        let id = add_test_channel(&db, "https://example.invalid/feed", "ytdlp-candidate");
        let mut config = Config::default();
        config.youtube.yt_dlp = discovery_only_ytdlp(dir.path());
        let monitor = Monitor::new(config, db.clone()).unwrap();
        assert_eq!(
            monitor
                .reconcile_channel(id, "https://www.youtube.com/@candidate")
                .await
                .unwrap(),
            1
        );
        let candidate = sole_waiting_candidate(&db, Utc::now());
        assert_eq!(candidate.video_id, "normalvid01");
        assert_eq!(candidate.source, CandidateSource::Ytdlp);
        assert_eq!(candidate.url, "https://www.youtube.com/watch?v=normalvid01");
        assert!(db.get_job_by_video_id("normalvid01").unwrap().is_none());
    }

    #[tokio::test]
    async fn gate_worker_covers_every_state_transition() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("gate.db")).unwrap();
        let channel_id = add_test_channel(&db, "https://example.invalid/feed", "gate");
        for video_id in [
            "livevideo01",
            "longvideo01",
            "oldreplay01",
            "baseline001",
            "normalvid01",
            "deferred001",
        ] {
            db.insert_video_candidate(NewVideoCandidate {
                video_id,
                channel_id: Some(channel_id),
                url: &format!("https://www.youtube.com/watch?v={video_id}"),
                title: None,
                published_at: None,
                source: CandidateSource::Rss,
            })
            .unwrap();
        }
        db.defer_video_candidate(
            "deferred001",
            Utc::now() - chrono::Duration::seconds(1),
            "先前暂缓",
        )
        .unwrap();

        let mut config = Config::default();
        config.youtube.yt_dlp = gate_ytdlp(dir.path());
        let monitor = Monitor::build(config, db.clone(), None, None).unwrap();
        assert_eq!(
            monitor.gate_pending_candidates(20).await.unwrap().promoted,
            2
        );

        // 只有直播仍在等待复查；其余候选要么已被拒绝，要么已入队。
        let live = sole_waiting_candidate(&db, Utc::now() + chrono::Duration::days(365));
        assert_eq!(live.video_id, "livevideo01");
        assert_eq!(live.gate_state, crate::model::GateState::Deferred);
        assert!(live.next_gate_at.is_some());
        assert_eq!(live.gate_attempts, 1);

        for video_id in ["longvideo01", "oldreplay01", "baseline001"] {
            assert!(db.get_job_by_video_id(video_id).unwrap().is_none());
        }
        assert!(db.is_over_duration_video("longvideo01", 7200).unwrap());

        for video_id in ["normalvid01", "deferred001"] {
            assert!(db.get_job_by_video_id(video_id).unwrap().is_some());
        }
        assert!(db.due_video_candidates(Utc::now(), 20).unwrap().is_empty());
    }

    #[tokio::test]
    async fn data_api_discovers_upload_playlist_candidates() {
        let channels = r#"{"items":[{"id":"UC-data-api","contentDetails":{"relatedPlaylists":{"uploads":"UU-data-api"}}}]}"#;
        let playlist = r#"{"items":[{"snippet":{"title":"from api","publishedAt":"2035-01-01T00:00:00Z","resourceId":{"videoId":"normalvid01"}},"contentDetails":{"videoId":"normalvid01"}}]}"#;
        let (base_url, server) = mock_json_sequence(vec![(200, channels), (200, playlist)]).await;
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("data-api.db")).unwrap();
        add_test_channel(&db, "https://example.invalid/feed", "data-api");
        let monitor = Monitor::build(
            Config::default(),
            db.clone(),
            Some("test-key".into()),
            Some(&base_url),
        )
        .unwrap();
        assert_eq!(monitor.poll_data_api().await.unwrap(), 1);
        server.await.unwrap();

        let channel = db.list_channels().unwrap().remove(0);
        assert_eq!(channel.uploads_playlist_id.as_deref(), Some("UU-data-api"));
        let candidate = sole_waiting_candidate(&db, Utc::now());
        assert_eq!(candidate.video_id, "normalvid01");
        assert_eq!(candidate.source, CandidateSource::DataApi);
        assert_eq!(candidate.url, "https://www.youtube.com/watch?v=normalvid01");
        assert_eq!(candidate.title.as_deref(), Some("from api"));
        assert!(db.get_job_by_video_id("normalvid01").unwrap().is_none());
        assert_eq!(
            db.get_discovery_state("quota_used_today")
                .unwrap()
                .as_deref(),
            Some("2")
        );
    }

    #[tokio::test]
    async fn failed_api_deep_scan_falls_back_to_ytdlp_reconcile() {
        let channels = r#"{"items":[{"id":"UC-deep-scan","contentDetails":{"relatedPlaylists":{"uploads":"UU-deep-scan"}}}]}"#;
        let (base_url, server) = mock_json_sequence(vec![
            (200, channels),
            (500, r#"{"error":{"message":"temporary"}}"#),
        ])
        .await;
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("deep-scan.db")).unwrap();
        add_test_channel(&db, "https://example.invalid/feed", "deep-scan");
        let mut config = Config::default();
        config.youtube.yt_dlp = discovery_only_ytdlp(dir.path());
        let monitor =
            Monitor::build(config, db.clone(), Some("test-key".into()), Some(&base_url)).unwrap();

        assert_eq!(monitor.deep_scan_all().await.unwrap(), 1);
        server.await.unwrap();
        let candidate = sole_waiting_candidate(&db, Utc::now());
        assert_eq!(candidate.video_id, "normalvid01");
        assert_eq!(candidate.source, CandidateSource::Ytdlp);
    }

    #[tokio::test]
    async fn first_quota_degradation_stops_daily_deep_scan() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("skip-deep-scan.db")).unwrap();
        add_test_channel(&db, "https://example.invalid/feed", "skip-deep-scan");
        db.set_discovery_state(
            "quota_used_today",
            &crate::youtube_api::QUOTA_SKIP_DEEP_SCAN_AT.to_string(),
        )
        .unwrap();
        db.set_discovery_state(
            "quota_reset_at",
            &(Utc::now() + chrono::Duration::hours(6)).to_rfc3339(),
        )
        .unwrap();
        let mut config = Config::default();
        config.youtube.yt_dlp = dir
            .path()
            .join("must-not-run")
            .to_string_lossy()
            .into_owned();
        let monitor = Monitor::build(
            config,
            db,
            Some("test-key".into()),
            Some("http://127.0.0.1:9/youtube/v3"),
        )
        .unwrap();
        assert_eq!(monitor.deep_scan_all().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn data_api_metadata_drives_gate_without_ytdlp() {
        let videos = r#"{"items":[
          {"id":"normalvid01","snippet":{"title":"normal api","publishedAt":"2035-01-01T00:00:00Z","channelId":"UC-api-gate","liveBroadcastContent":"none"},"contentDetails":{"duration":"PT10S"}},
          {"id":"livevideo01","snippet":{"title":"live api","publishedAt":"2035-01-01T00:00:00Z","channelId":"UC-api-gate","liveBroadcastContent":"live"},"contentDetails":{"duration":"PT10S"},"liveStreamingDetails":{"actualStartTime":"2035-01-01T00:00:00Z"}}
        ]}"#;
        let (base_url, server) = mock_json_sequence(vec![(200, videos)]).await;
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("api-gate.db")).unwrap();
        let channel_id = add_test_channel(&db, "https://example.invalid/feed", "api-gate");
        for video_id in ["normalvid01", "livevideo01"] {
            db.insert_video_candidate(NewVideoCandidate {
                video_id,
                channel_id: Some(channel_id),
                url: &format!("https://www.youtube.com/watch?v={video_id}"),
                title: None,
                published_at: None,
                source: CandidateSource::DataApi,
            })
            .unwrap();
        }
        let mut config = Config::default();
        config.youtube.yt_dlp = dir
            .path()
            .join("must-not-run")
            .to_string_lossy()
            .into_owned();
        let monitor =
            Monitor::build(config, db.clone(), Some("test-key".into()), Some(&base_url)).unwrap();
        assert_eq!(
            monitor.gate_pending_candidates(10).await.unwrap().promoted,
            1
        );
        server.await.unwrap();
        assert!(db.get_job_by_video_id("normalvid01").unwrap().is_some());
        let live = sole_waiting_candidate(&db, Utc::now() + chrono::Duration::days(365));
        assert_eq!(live.video_id, "livevideo01");
        assert_eq!(live.gate_state, crate::model::GateState::Deferred);
    }

    /// `zxx`（无语言内容）和 `und`（未确定）不是「另一种语言」，不能算不符。
    /// 线上首轮扫描里 `zxx` 一个值就刷了 67 条误报告警。
    #[test]
    fn unknown_language_tags_are_not_treated_as_mismatch() {
        for tag in ["zxx", "und", "ZXX", "zxx-ZZ", ""] {
            assert!(
                source_language_matches("en", tag),
                "无法判定语言时应放行: {tag:?}"
            );
            assert!(
                source_language_matches("ja", tag),
                "与期望语言无关，一律放行: {tag:?}"
            );
        }
        // 地区变体仍然算同一种语言。
        for tag in ["en-GB", "en-US", "en-CA", "en_AU"] {
            assert!(source_language_matches("en", tag), "地区变体应匹配: {tag}");
        }
        // 真正的外语仍然要报出来。
        for tag in ["ru", "pt", "de-DE", "ja"] {
            assert!(
                !source_language_matches("en", tag),
                "真实外语不应放行: {tag}"
            );
        }
    }
}
