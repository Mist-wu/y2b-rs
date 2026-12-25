use crate::{
    config::WebSubConfig,
    db::{Database, NewVideoCandidate, WebSubChannel},
    model::CandidateSource,
    monitor::is_youtube_video_id,
    youtube_api::bounded_http_client_with_timeouts,
};
use anyhow::{Context, Result};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, Utc};
use feed_rs::parser;
use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha1::Sha1;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

pub const WEBSUB_LEASE_SECONDS: u64 = 432_000;
pub const WEBSUB_BODY_LIMIT: usize = 128 * 1024;
const WEBSUB_RENEWAL_PERCENT: u64 = 80;
const NEW_CHANNEL_SCAN_INTERVAL: Duration = Duration::from_secs(30);
const WEBSUB_HUB_URL: &str = "https://pubsubhubbub.appspot.com/subscribe";

/// hub 专用超时，比其余 HTTP 调用宽。
///
/// pubsubhubbub 处理一次 subscribe 要 20 秒才给答案（故障时固定 20.2 秒返回
/// 503 "Transient error"）。共用的 15 秒读超时会在 hub 开口之前就把连接掐掉，
/// 于是日志里只剩下 "operation timed out"，看不出到底是网络不通、我们的回调有
/// 问题，还是 hub 自己在报错——2026-09-07 全站租约失效就是这样被误判了三天。
const WEBSUB_HUB_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const WEBSUB_HUB_READ_TIMEOUT: Duration = Duration::from_secs(45);
const WEBSUB_HUB_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// hub 返回体只用来给日志补一句人话，截断即可。
const WEBSUB_HUB_ERROR_BODY_LIMIT: usize = 200;

#[derive(Clone)]
struct WebSubState {
    db: Database,
    data_api_poll_minutes: u64,
}

#[derive(Clone)]
pub struct WebSubService {
    config: WebSubConfig,
    db: Database,
    client: reqwest::Client,
    hub_url: String,
}

impl WebSubService {
    pub fn new(config: WebSubConfig, db: Database) -> Result<Self> {
        config_callback_base(&config)?;
        Ok(Self {
            config,
            db,
            client: bounded_http_client_with_timeouts(
                "y2b-rs/0.1",
                WEBSUB_HUB_CONNECT_TIMEOUT,
                WEBSUB_HUB_REQUEST_TIMEOUT,
                WEBSUB_HUB_READ_TIMEOUT,
            )?,
            hub_url: WEBSUB_HUB_URL.to_string(),
        })
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route(
                "/websub/{callback_path}",
                get(verify_subscription).post(receive_notification),
            )
            .layer(DefaultBodyLimit::max(WEBSUB_BODY_LIMIT))
            .with_state(Arc::new(WebSubState {
                db: self.db.clone(),
                data_api_poll_minutes: self.config.data_api_poll_minutes,
            }))
    }

    pub async fn renew_due_subscriptions(&self) -> Result<usize> {
        let now = Utc::now();
        let renew_before = now + chrono::Duration::seconds(renewal_lead_seconds() as i64);
        let channels = self.db.due_websub_channels(renew_before)?;
        let mut accepted = 0;
        let mut failures: Vec<(i64, String, String)> = Vec::new();
        // 续订失败且租约已经过期（而不是「快到期」）的频道数：这批频道此刻收不到
        // 任何推送，发现只能回落到 Data API 轮询，配额会被烧穿，所以它决定这次扫描的
        // 日志级别。本轮续订成功的频道不算，它们已经重新收到推送了。
        let mut lapsed = 0;
        for channel in channels {
            let channel_id = channel.id;
            let channel_name = channel.name.clone();
            let lease_lapsed = channel
                .lease_expires_at
                .is_none_or(|expires_at| expires_at <= now);
            match self.subscribe_channel(channel).await {
                Ok(()) => accepted += 1,
                Err(error) => {
                    if lease_lapsed {
                        lapsed += 1;
                    }
                    // reqwest 的顶层信息只有 "error sending request"，根因（连接/读超时、
                    // DNS）在 source 链里；hub 返回 5xx 时根因是它自己的回答。
                    let detail = format!("{error:#}");
                    tracing::debug!(
                        channel_id,
                        channel = %channel_name,
                        error = %detail,
                        "WebSub 订阅或续订失败"
                    );
                    failures.push((channel_id, channel_name, detail));
                }
            }
        }
        // hub 挂掉时每个频道都会失败，逐条 WARN 会在日志里刷出几十行一模一样的
        // 内容，反而盖住真问题。整轮汇总一条，附上第一条根因和受影响的频道。
        if let Some((channel_id, channel_name, detail)) = failures.first() {
            let failed = failures.len();
            let channels = failures
                .iter()
                .map(|(id, _, _)| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            if lapsed > 0 {
                tracing::error!(
                    failed,
                    accepted,
                    lapsed,
                    channels = %channels,
                    first_channel_id = channel_id,
                    first_channel = %channel_name,
                    error = %detail,
                    "WebSub 续订失败且已有租约过期，这些频道收不到推送，发现将回落到 Data API 轮询"
                );
            } else {
                tracing::warn!(
                    failed,
                    accepted,
                    channels = %channels,
                    first_channel_id = channel_id,
                    first_channel = %channel_name,
                    error = %detail,
                    "WebSub 续订失败，租约尚未过期"
                );
            }
        }
        Ok(accepted)
    }

    /// 为运行期间新添加的频道提交首次订阅，不必等到下一次每小时扫描。
    async fn subscribe_new_channels(&self) -> Result<()> {
        for channel in self.db.new_websub_channels()? {
            let (channel_id, name) = (channel.id, channel.name.clone());
            if let Err(error) = self.subscribe_channel(channel).await {
                tracing::warn!(
                    channel_id,
                    channel = %name,
                    error = %format!("{error:#}"),
                    "新频道 WebSub 订阅失败，等待每小时续租扫描重试"
                );
            }
        }
        Ok(())
    }

    /// 手动强制向 hub 提交所有启用频道的订阅请求，不受当前租约是否到期影响。
    pub async fn subscribe_all(&self) -> Result<usize> {
        let mut accepted = 0;
        let mut failed = 0;
        for channel in self
            .db
            .list_websub_channels()?
            .into_iter()
            .filter(|channel| channel.enabled)
        {
            let channel_id = channel.id;
            let channel_name = channel.name.clone();
            match self.subscribe_channel(channel).await {
                Ok(()) => accepted += 1,
                Err(error) => {
                    failed += 1;
                    tracing::warn!(
                        channel_id,
                        channel = %channel_name,
                        error = %format!("{error:#}"),
                        "手动 WebSub 订阅失败"
                    );
                }
            }
        }
        anyhow::ensure!(
            failed == 0,
            "WebSub 订阅部分失败: 成功 {accepted}，失败 {failed}"
        );
        Ok(accepted)
    }

    /// `<id>` 同时接受 y2b 内部数字 id 与 YouTube `UC...` channel id。
    pub async fn subscribe_identifier(&self, identifier: &str) -> Result<()> {
        let channel = self
            .db
            .websub_channel(identifier)?
            .with_context(|| format!("频道不存在: {identifier}"))?;
        anyhow::ensure!(channel.enabled, "频道已禁用: {identifier}");
        self.subscribe_channel(channel).await
    }

    async fn subscribe_channel(&self, channel: WebSubChannel) -> Result<()> {
        let callback_path = channel
            .callback_path
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string());
        let secret = channel.secret.unwrap_or_else(random_secret);
        let channel = self
            .db
            .ensure_websub_credentials(channel.id, &callback_path, &secret)?;
        let callback_path = channel
            .callback_path
            .as_deref()
            .context("WebSub callback path 未写入")?;
        let secret = channel.secret.as_deref().context("WebSub secret 未写入")?;
        let callback = format!(
            "{}/websub/{callback_path}",
            self.config.callback_base_url.trim_end_matches('/')
        );
        let topic = channel_topic(&channel.youtube_channel_id);
        let lease_seconds = WEBSUB_LEASE_SECONDS.to_string();
        let mut response = self
            .client
            .post(&self.hub_url)
            .form(&[
                ("hub.mode", "subscribe"),
                ("hub.topic", topic.as_str()),
                ("hub.callback", callback.as_str()),
                ("hub.verify", "async"),
                ("hub.secret", secret),
                ("hub.lease_seconds", lease_seconds.as_str()),
            ])
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            // hub 的 503 正文是 "Transient error; please try again later"，
            // 只有把它带出来才能区分「hub 自己挂了」和「我们的回调有问题」。
            // 流式限长读取前 4 KiB，避免异常响应把正文全部读入内存。
            const MAX_ERROR_READ_BYTES: usize = 4 * 1024;
            let mut raw = Vec::new();
            while let Ok(Some(chunk)) = response.chunk().await {
                let remaining = MAX_ERROR_READ_BYTES.saturating_sub(raw.len());
                raw.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if raw.len() >= MAX_ERROR_READ_BYTES {
                    break;
                }
            }
            let body = String::from_utf8_lossy(&raw);
            let body = body.trim();
            let detail: String = body.chars().take(WEBSUB_HUB_ERROR_BODY_LIMIT).collect();
            anyhow::bail!(
                "WebSub hub 返回 HTTP {status}{}",
                if detail.is_empty() {
                    String::new()
                } else {
                    format!(": {detail}")
                }
            );
        }
        tracing::info!(
            channel_id = channel.id,
            channel = %channel.name,
            "WebSub 订阅请求已接受，等待异步验证"
        );
        Ok(())
    }
}

pub async fn run(config: WebSubConfig, db: Database) -> Result<()> {
    if !config.enabled {
        return Ok(());
    }
    let service = WebSubService::new(config.clone(), db)?;
    let listener = tokio::net::TcpListener::bind(&config.bind_addr)
        .await
        .with_context(|| format!("绑定 WebSub 监听地址失败: {}", config.bind_addr))?;
    tracing::info!(bind_addr = %config.bind_addr, "WebSub 回调服务已启动");
    let renewal_service = service.clone();
    let renewal = async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60 * 60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut new_channels = tokio::time::interval(NEW_CHANNEL_SCAN_INTERVAL);
        new_channels.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = tick.tick() => match renewal_service.renew_due_subscriptions().await {
                    Ok(accepted) if accepted > 0 => {
                        tracing::info!(accepted, "WebSub 订阅续租扫描完成")
                    }
                    Ok(_) => {}
                    Err(error) => tracing::error!(error = %error, "WebSub 订阅续租扫描失败"),
                },
                _ = new_channels.tick() => {
                    if let Err(error) = renewal_service.subscribe_new_channels().await {
                        tracing::error!(error = %error, "新频道 WebSub 订阅扫描失败");
                    }
                }
            }
        }
    };
    tokio::select! {
        result = axum::serve(listener, service.router()) => result.context("WebSub HTTP 服务退出"),
        _ = renewal => unreachable!("WebSub 续租循环不应自行退出"),
    }
}

fn config_callback_base(config: &WebSubConfig) -> Result<()> {
    anyhow::ensure!(
        config.callback_base_url.starts_with("https://"),
        "WebSub callback_base_url 必须是 HTTPS 地址"
    );
    Ok(())
}

fn random_secret() -> String {
    let first = Uuid::new_v4().into_bytes();
    let second = Uuid::new_v4().into_bytes();
    let mut bytes = [0_u8; 32];
    bytes[..16].copy_from_slice(&first);
    bytes[16..].copy_from_slice(&second);
    hex::encode(bytes)
}

fn channel_topic(youtube_channel_id: &str) -> String {
    format!("https://www.youtube.com/xml/feeds/videos.xml?channel_id={youtube_channel_id}")
}

fn topic_matches_channel(topic: &str, youtube_channel_id: &str) -> bool {
    let Ok(topic) = reqwest::Url::parse(topic) else {
        return false;
    };
    // YouTube 的订阅地址和 Atom self 链接使用不同的协议、域名别名和 feed 路径。
    // 仅兼容这些已知写法，频道参数仍必须唯一且精确匹配。
    if !matches!(topic.scheme(), "http" | "https")
        || !matches!(topic.host_str(), Some("www.youtube.com" | "youtube.com"))
        || !topic.username().is_empty()
        || topic.password().is_some()
        || topic.port().is_some()
        || topic.fragment().is_some()
        || !matches!(topic.path(), "/feeds/videos.xml" | "/xml/feeds/videos.xml")
    {
        return false;
    }
    let mut params = topic.query_pairs();
    params.next().is_some_and(|(key, value)| {
        key == "channel_id" && !value.is_empty() && value == youtube_channel_id
    }) && params.next().is_none()
}

fn renewal_lead_seconds() -> u64 {
    WEBSUB_LEASE_SECONDS * (100 - WEBSUB_RENEWAL_PERCENT) / 100
}

#[derive(Deserialize)]
struct VerificationQuery {
    #[serde(rename = "hub.mode")]
    mode: String,
    #[serde(rename = "hub.topic")]
    topic: String,
    #[serde(rename = "hub.challenge")]
    challenge: String,
    #[serde(rename = "hub.lease_seconds")]
    lease_seconds: Option<u64>,
}

async fn verify_subscription(
    State(state): State<Arc<WebSubState>>,
    Path(callback_path): Path<String>,
    Query(query): Query<VerificationQuery>,
) -> Response {
    let channel = match state.db.websub_channel_by_callback(&callback_path) {
        Ok(Some(channel)) => channel,
        Ok(None) => return (StatusCode::NOT_FOUND, "unknown callback").into_response(),
        Err(error) => {
            tracing::error!(error = %error, "读取 WebSub 回调频道失败");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    if query.mode != "subscribe"
        || !topic_matches_channel(&query.topic, &channel.youtube_channel_id)
    {
        return (StatusCode::BAD_REQUEST, "invalid verification topic").into_response();
    }
    let lease_seconds = query
        .lease_seconds
        .unwrap_or(WEBSUB_LEASE_SECONDS)
        .min(WEBSUB_LEASE_SECONDS);
    let expires_at =
        Utc::now() + chrono::Duration::seconds(i64::try_from(lease_seconds).unwrap_or(i64::MAX));
    if let Err(error) = state.db.mark_websub_lease(channel.id, expires_at) {
        tracing::error!(channel_id = channel.id, error = %error, "记录 WebSub 租约失败");
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let next_data_api_poll_at = Utc::now()
        + chrono::Duration::minutes(i64::try_from(state.data_api_poll_minutes).unwrap_or(i64::MAX));
    if let Err(error) = state
        .db
        .schedule_data_api_poll(channel.id, next_data_api_poll_at, None)
    {
        tracing::error!(channel_id = channel.id, error = %error, "WebSub 生效后降低 Data API 频率失败");
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    tracing::info!(
        channel_id = channel.id,
        %expires_at,
        %next_data_api_poll_at,
        fallback_minutes = state.data_api_poll_minutes,
        "WebSub 租约生效，Data API 改为低频纯兜底"
    );
    (StatusCode::OK, query.challenge).into_response()
}

async fn receive_notification(
    State(state): State<Arc<WebSubState>>,
    Path(callback_path): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let channel = match state.db.websub_channel_by_callback(&callback_path) {
        Ok(Some(channel)) => channel,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            tracing::error!(error = %error, "读取 WebSub 回调频道失败");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    let Some(secret) = channel.secret.as_deref() else {
        tracing::warn!(
            channel_id = channel.id,
            "WebSub 回调缺少本地 secret，拒绝通知"
        );
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let signature = headers
        .get("X-Hub-Signature")
        .and_then(|value| value.to_str().ok());
    if !verify_signature(secret.as_bytes(), &body, signature) {
        tracing::warn!(channel_id = channel.id, "WebSub HMAC 验证失败，丢弃通知");
        return StatusCode::UNAUTHORIZED.into_response();
    }

    let videos = match parse_atom_notification(&body, &channel.youtube_channel_id) {
        Ok(videos) => videos,
        Err(error) => {
            tracing::warn!(channel_id = channel.id, error = %error, "WebSub Atom 通知无效");
            return StatusCode::BAD_REQUEST.into_response();
        }
    };
    for video in videos {
        if let Err(error) = state.db.insert_video_candidate(NewVideoCandidate {
            video_id: &video.video_id,
            channel_id: Some(channel.id),
            url: &video.url,
            title: video.title.as_deref(),
            published_at: video.published_at,
            source: CandidateSource::Websub,
        }) {
            tracing::error!(channel_id = channel.id, error = %error, "写入 WebSub 候选失败");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    }
    let received_at = Utc::now();
    let next_data_api_poll_at = received_at
        + chrono::Duration::minutes(i64::try_from(state.data_api_poll_minutes).unwrap_or(i64::MAX));
    if let Err(error) =
        state
            .db
            .mark_websub_received(channel.id, received_at, next_data_api_poll_at)
    {
        tracing::error!(channel_id = channel.id, error = %error, "记录 WebSub 最近推送时间失败");
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    StatusCode::OK.into_response()
}

fn verify_signature(secret: &[u8], body: &[u8], signature: Option<&str>) -> bool {
    let Some((algorithm, encoded)) = signature.and_then(|value| value.split_once('=')) else {
        return false;
    };
    let Ok(expected) = hex::decode(encoded) else {
        return false;
    };
    match algorithm.to_ascii_lowercase().as_str() {
        "sha1" => Hmac::<Sha1>::new_from_slice(secret).is_ok_and(|mut mac| {
            mac.update(body);
            mac.verify_slice(&expected).is_ok()
        }),
        _ => false,
    }
}

struct NotificationVideo {
    video_id: String,
    url: String,
    title: Option<String>,
    published_at: Option<DateTime<Utc>>,
}

fn parse_atom_notification(
    body: &[u8],
    youtube_channel_id: &str,
) -> Result<Vec<NotificationVideo>> {
    let feed = parser::parse(body).context("Atom XML 解析失败")?;
    anyhow::ensure!(
        feed.links.iter().any(|link| {
            link.rel.as_deref() == Some("self")
                && topic_matches_channel(&link.href, youtube_channel_id)
        }),
        "通知 topic 不是已知频道"
    );
    Ok(feed
        .entries
        .into_iter()
        .filter_map(|entry| {
            let video_id = entry
                .id
                .strip_prefix("yt:video:")
                .unwrap_or(&entry.id)
                .to_string();
            if !is_youtube_video_id(&video_id) {
                return None;
            }
            let url = entry
                .links
                .iter()
                .find(|link| link.rel.as_deref() == Some("alternate"))
                .or_else(|| entry.links.first())
                .map(|link| link.href.clone())
                .unwrap_or_else(|| format!("https://www.youtube.com/watch?v={video_id}"));
            Some(NotificationVideo {
                video_id,
                url,
                title: entry.title.map(|title| title.content),
                published_at: entry.published,
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;

    const CALLBACK_PATH: &str = "unguessable-callback";
    const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn config() -> WebSubConfig {
        WebSubConfig {
            enabled: true,
            callback_base_url: "https://push.example.com".into(),
            ..WebSubConfig::default()
        }
    }

    fn setup() -> (tempfile::TempDir, Database, WebSubService, i64) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("websub.db")).unwrap();
        let id = db
            .add_channel(
                "UC-websub",
                "websub",
                "https://www.youtube.com/@websub",
                "https://www.youtube.com/feeds/videos.xml?channel_id=UC-websub",
                crate::model::TransferMode::Direct,
            )
            .unwrap();
        db.ensure_websub_credentials(id, CALLBACK_PATH, SECRET)
            .unwrap();
        let service = WebSubService::new(config(), db.clone()).unwrap();
        (dir, db, service, id)
    }

    fn atom(topic: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:yt="http://www.youtube.com/xml/schemas/2015" xmlns:at="http://purl.org/atompub/tombstones/1.0">
  <id>yt:channel:UC-websub</id><title>websub</title><updated>2035-01-01T00:00:00Z</updated>
  <link rel="self" href="{topic}" />
  <entry><id>yt:video:normalvid01</id><yt:videoId>normalvid01</yt:videoId><title>pushed</title><link rel="alternate" href="https://www.youtube.com/watch?v=normalvid01"/><published>2035-01-01T00:00:00Z</published><updated>2035-01-01T00:00:00Z</updated></entry>
  <at:deleted-entry ref="yt:video:deleted0001" when="2035-01-01T00:00:00Z" />
</feed>"#
        )
    }

    fn signature(body: &[u8]) -> String {
        let mut mac = Hmac::<Sha1>::new_from_slice(SECRET.as_bytes()).unwrap();
        mac.update(body);
        format!("sha1={}", hex::encode(mac.finalize().into_bytes()))
    }

    #[test]
    fn topic_aliases_still_require_the_expected_youtube_channel() {
        for scheme in ["http", "https"] {
            for host in ["youtube.com", "www.youtube.com"] {
                for path in ["/feeds/videos.xml", "/xml/feeds/videos.xml"] {
                    let topic = format!("{scheme}://{host}{path}?channel_id=UC-websub");
                    assert!(topic_matches_channel(&topic, "UC-websub"), "{topic}");
                }
            }
        }
        for topic in [
            "https://www.youtube.com/feeds/videos.xml?channel_id=UC-another",
            "https://www.youtube.com/feeds/videos.xml?channel_id=UC-websub-extra",
            "https://www.youtube.com.evil.example/feeds/videos.xml?channel_id=UC-websub",
            "https://evil.example/feeds/videos.xml?channel_id=UC-websub",
            "https://user@www.youtube.com/feeds/videos.xml?channel_id=UC-websub",
            "https://www.youtube.com:8443/feeds/videos.xml?channel_id=UC-websub",
            "ftp://www.youtube.com/feeds/videos.xml?channel_id=UC-websub",
            "https://www.youtube.com/other?channel_id=UC-websub",
            "https://www.youtube.com/feeds/videos.xml?channel_id=UC-websub&channel_id=UC-another",
            "https://www.youtube.com/feeds/videos.xml?channel_id=UC-websub&extra=1",
            "https://www.youtube.com/feeds/videos.xml?channel_id=UC-websub#fragment",
            "https://www.youtube.com/feeds/videos.xml?channel_id=",
            "https://www.youtube.com/feeds/videos.xml",
            "not a URL",
        ] {
            assert!(!topic_matches_channel(topic, "UC-websub"), "{topic}");
        }
    }

    #[tokio::test]
    async fn hmac_accepts_correct_and_rejects_wrong_or_missing_signature() {
        let (_dir, db, service, _) = setup();
        let body = atom("http://www.youtube.com/feeds/videos.xml?channel_id=UC-websub");
        let request = |signature_header: Option<&str>| {
            let mut builder = Request::builder()
                .method("POST")
                .uri(format!("/websub/{CALLBACK_PATH}"));
            if let Some(value) = signature_header {
                builder = builder.header("X-Hub-Signature", value);
            }
            builder.body(Body::from(body.clone())).unwrap()
        };

        let response = service
            .router()
            .oneshot(request(Some(&signature(body.as_bytes()))))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let candidates = db.due_video_candidates(Utc::now(), 10).unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].video_id, "normalvid01");
        assert_eq!(candidates[0].source, CandidateSource::Websub);
        let status = db.list_websub_channels().unwrap().remove(0);
        assert!(status.last_received_at.is_some());
        assert!(
            db.channel(status.id)
                .unwrap()
                .next_data_api_poll_at
                .is_some()
        );

        let response = service
            .router()
            .oneshot(request(Some("sha1=00")))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let response = service.router().oneshot(request(None)).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let wrong_topic_body = atom(&channel_topic("UC-another"));
        let response = service
            .router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/websub/{CALLBACK_PATH}"))
                    .header("X-Hub-Signature", signature(wrong_topic_body.as_bytes()))
                    .body(Body::from(wrong_topic_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn only_channels_added_while_running_are_subscribed_and_failures_wait_for_renewal() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        // setup() 的频道已有回调路径，相当于服务启动前就存在。
        let (_dir, db, mut service, _) = setup();
        let requests = Arc::new(AtomicUsize::new(0));
        let hub = Router::new().route(
            "/",
            axum::routing::post({
                let requests = requests.clone();
                async move || {
                    requests.fetch_add(1, Ordering::SeqCst);
                    StatusCode::SERVICE_UNAVAILABLE
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        service.hub_url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, hub).await });

        service.subscribe_new_channels().await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        db.add_channel(
            "UC-added",
            "added",
            "https://www.youtube.com/@added",
            "https://www.youtube.com/feeds/videos.xml?channel_id=UC-added",
            crate::model::TransferMode::Direct,
        )
        .unwrap();
        for _ in 0..2 {
            service.subscribe_new_channels().await.unwrap();
        }
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn verification_returns_challenge_and_records_lease() {
        let (_dir, db, service, id) = setup();
        let topic = "http://www.youtube.com/feeds/videos.xml?channel_id=UC-websub";
        let url = reqwest::Url::parse_with_params(
            &format!("http://localhost/websub/{CALLBACK_PATH}"),
            &[
                ("hub.mode", "subscribe"),
                ("hub.topic", topic),
                ("hub.challenge", "challenge-body"),
                ("hub.lease_seconds", "432000"),
            ],
        )
        .unwrap();
        let uri = format!("{}?{}", url.path(), url.query().unwrap());
        let response = service
            .router()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"challenge-body");
        let channel = db
            .websub_channel_by_callback(CALLBACK_PATH)
            .unwrap()
            .unwrap();
        assert_eq!(channel.id, id);
        assert!(channel.lease_expires_at.is_some());
        let next_poll = db
            .channel(id)
            .unwrap()
            .next_data_api_poll_at
            .expect("WebSub 生效后应推迟 Data API 兜底轮询");
        let delay = (next_poll - Utc::now()).num_seconds();
        assert!((29 * 60..=30 * 60).contains(&delay));
    }
}
