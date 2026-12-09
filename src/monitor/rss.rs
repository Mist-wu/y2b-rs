//! RSS 探针（重试、全局熔断）以及 RSS 不可用时的 yt-dlp 频道列表校对。

use super::Monitor;
use super::data_api::{minutes, websub_lease_active};
use super::urls::{canonical_youtube_video_url, is_youtube_video_id, normalize_channel_url};
use super::ytdlp::ytdlp_command;
use crate::{
    config::Config,
    db::NewVideoCandidate,
    model::{CandidateSource, Channel},
    process::run_monitored,
    retry::{jittered_backoff, random_jitter_factor},
    youtube_api::{ResponseBodyError, YoutubeApiError, read_response_body},
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use feed_rs::parser;
use reqwest::{StatusCode, header::RETRY_AFTER};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};
use thiserror::Error;

/// RSS 重试次数。限流是随机的，单次成功率约五到八成，多给一次重试才能把
/// 「整轮轮询全灭」压回「偶尔失败」。
const RSS_MAX_RETRIES: usize = 3;
const RSS_RETRY_BASE: Duration = Duration::from_secs(1);
const RSS_BODY_LIMIT: usize = 1024 * 1024;
const FALLBACK_CHANNEL_COOLDOWN: Duration = Duration::from_secs(10 * 60);
const FALLBACK_GLOBAL_WINDOW: Duration = Duration::from_secs(10 * 60);
const FALLBACK_GLOBAL_LIMIT: usize = 3;
const RSS_CIRCUIT_STATE_KEY: &str = "rss_circuit_open_until";
const RSS_CIRCUIT_WINDOW: Duration = Duration::from_secs(10 * 60);
const RSS_CIRCUIT_DURATION: chrono::Duration = chrono::Duration::minutes(10);
const RSS_CIRCUIT_MIN_SAMPLES: usize = 8;
const RSS_CIRCUIT_FAILURE_PERCENT: usize = 60;
const RSS_CIRCUIT_PROBES: usize = 2;
const CHANNEL_FAILURE_BACKOFF_CAP: Duration = Duration::from_secs(6 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FallbackClaim {
    Allowed,
    ChannelCooldown,
    GlobalCircuitOpen,
}

#[derive(Default)]
pub(super) struct FallbackLimiter {
    per_channel: HashMap<i64, Instant>,
    global_starts: VecDeque<Instant>,
}

#[derive(Default)]
pub(super) struct RssCircuitWindow {
    samples: VecDeque<(Instant, bool)>,
}

impl RssCircuitWindow {
    /// 返回当前窗口是否达到开闸阈值。`failed` 表示这次 RSS 样本失败。
    fn record(&mut self, failed: bool, now: Instant) -> bool {
        while self
            .samples
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= RSS_CIRCUIT_WINDOW)
        {
            self.samples.pop_front();
        }
        self.samples.push_back((now, failed));
        let failures = self.samples.iter().filter(|(_, failed)| *failed).count();
        self.samples.len() >= RSS_CIRCUIT_MIN_SAMPLES
            && failures * 100 > self.samples.len() * RSS_CIRCUIT_FAILURE_PERCENT
    }
}

#[derive(Debug, Error)]
enum FeedFetchError {
    #[error("RSS HTTP {status}")]
    Http {
        status: StatusCode,
        retry_at: Option<DateTime<Utc>>,
    },
    #[error("RSS 请求失败: {source}")]
    Request {
        #[source]
        source: reqwest::Error,
    },
    #[error("RSS 响应体超过上限 {limit} 字节")]
    BodyTooLarge { limit: usize },
}

struct PollExecution {
    result: Result<usize>,
    rss_failed: bool,
    retry_at: Option<DateTime<Utc>>,
}

/// RSS 探针成功后的下一次间隔。WebSub 租约有效时 RSS 与 Data API 一样退到
/// `websub.data_api_poll_minutes` 兜底：优先频道每分钟一次的 RSS 本来只是为了
/// 补 Data API 的发现延迟，推送到位后继续每分钟请求 YouTube 只会增加 429 风险。
fn rss_poll_interval(config: &Config, channel: &Channel, now: DateTime<Utc>) -> Duration {
    if websub_lease_active(config, channel, now) {
        minutes(config.websub.data_api_poll_minutes)
    } else {
        Duration::from_secs(config.monitor.poll_seconds.max(1))
    }
}

impl FeedFetchError {
    fn retryable(&self) -> bool {
        match self {
            Self::Http { .. } => self.upstream_flaky(),
            Self::Request { source } => source.is_timeout() || source.is_connect(),
            Self::BodyTooLarge { .. } => false,
        }
    }

    /// 404 在 feeds 端点上不代表频道不存在：被限流时 YouTube 会对同一个
    /// feed 随机返回 404/500，几秒后重放就能拿到 200。频道真的没了会稳定
    /// 404，重试耗尽后照样上报失败，代价只是每轮多几次请求。
    fn upstream_flaky(&self) -> bool {
        matches!(
            self,
            Self::Http { status, .. }
                if status.is_server_error() || *status == StatusCode::NOT_FOUND
        )
    }

    fn retry_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Http { retry_at, .. } => *retry_at,
            Self::Request { .. } | Self::BodyTooLarge { .. } => None,
        }
    }
}

impl FallbackLimiter {
    fn claim(&mut self, channel_id: i64, now: Instant) -> FallbackClaim {
        if self
            .per_channel
            .get(&channel_id)
            .is_some_and(|last| now.duration_since(*last) < FALLBACK_CHANNEL_COOLDOWN)
        {
            return FallbackClaim::ChannelCooldown;
        }
        while self
            .global_starts
            .front()
            .is_some_and(|started| now.duration_since(*started) >= FALLBACK_GLOBAL_WINDOW)
        {
            self.global_starts.pop_front();
        }
        if self.global_starts.len() >= FALLBACK_GLOBAL_LIMIT {
            return FallbackClaim::GlobalCircuitOpen;
        }
        self.per_channel.insert(channel_id, now);
        self.global_starts.push_back(now);
        FallbackClaim::Allowed
    }
}

fn parse_retry_after(
    value: &reqwest::header::HeaderValue,
    now: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    let raw = value.to_str().ok()?.trim();
    if let Ok(seconds) = raw.parse::<u64>() {
        let seconds = i64::try_from(seconds).ok()?;
        return now.checked_add_signed(chrono::Duration::seconds(seconds));
    }
    DateTime::parse_from_rfc2822(raw)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

pub(super) fn reconcile_after_baseline(
    baseline: Option<DateTime<Utc>>,
    timestamp: Option<i64>,
) -> Option<bool> {
    let Some(baseline) = baseline else {
        return Some(true);
    };
    let published = timestamp.and_then(|value| DateTime::<Utc>::from_timestamp(value, 0))?;
    Some(published > baseline)
}

impl Monitor {
    pub async fn poll_all(&self) -> Result<usize> {
        self.poll_channels_with_fallback(self.db.list_due_channels(Utc::now())?)
            .await
    }

    pub async fn poll_all_normal(&self) -> Result<usize> {
        self.poll_channels_with_fallback(self.db.list_due_normal_channels(Utc::now())?)
            .await
    }

    async fn poll_channels_with_fallback(&self, channels: Vec<Channel>) -> Result<usize> {
        let mut count = 0;
        let mut circuit_probes = 0;
        for c in channels {
            if let Some(open_until) = self.rss_circuit_open_until()? {
                if circuit_probes >= RSS_CIRCUIT_PROBES {
                    self.db.defer_channel_poll_until(c.id, open_until)?;
                    continue;
                }
                circuit_probes += 1;
            }
            match self.poll_channel_with_fallback(c.id, true, true).await {
                Ok(n) => count += n,
                Err(e) => {
                    let detail = format!("{e:#}");
                    tracing::warn!(channel=%c.name,error=%detail,"频道轮询失败");
                }
            }
        }
        Ok(count)
    }

    pub async fn poll_normal_rss_probes(&self, limit: usize) -> Result<usize> {
        self.poll_rss_channels(self.db.list_due_normal_channels(Utc::now())?, Some(limit))
            .await
    }

    pub async fn poll_priority_rss(&self) -> Result<usize> {
        self.poll_rss_channels(self.db.list_due_priority_channels(Utc::now())?, None)
            .await
    }

    async fn poll_rss_channels(
        &self,
        channels: Vec<Channel>,
        limit: Option<usize>,
    ) -> Result<usize> {
        let mut count = 0;
        for channel in channels.into_iter().take(limit.unwrap_or(usize::MAX)) {
            match self
                .poll_channel_with_fallback(channel.id, true, false)
                .await
            {
                Ok(discovered) => count += discovered,
                // YouTube feeds 端点每天 UTC 23:00-07:00 前后会对大多数频道
                // 返回 404/500，WebSub 和 Data API 兜底照常发现视频；逐频道
                // 记 INFO 以免淹没真正的告警，全局熔断仍以 WARN 上报。
                Err(error)
                    if error
                        .downcast_ref::<FeedFetchError>()
                        .is_some_and(FeedFetchError::upstream_flaky) =>
                {
                    tracing::info!(
                        channel = %channel.name,
                        error = %format!("{error:#}"),
                        "RSS 探针被 YouTube 拒绝"
                    )
                }
                Err(error) => tracing::warn!(
                    channel = %channel.name,
                    error = %format!("{error:#}"),
                    "RSS 探针失败"
                ),
            }
        }
        Ok(count)
    }

    pub async fn reconcile_all(&self) -> Result<usize> {
        let mut count = 0;
        for c in self.db.list_channels()?.into_iter().filter(|x| x.enabled) {
            match self.reconcile_and_mark(&c, None).await? {
                Ok(n) => count += n,
                Err(detail) => tracing::warn!(channel=%c.name,error=%detail,"频道校对失败"),
            }
        }
        Ok(count)
    }

    /// yt-dlp 校对单个频道并把结果落库。内层 `Err` 是已写入的失败详情，留给调用方
    /// 按各自的措辞记日志；`api_error` 是触发这次兜底的 Data API 错误，会并入详情。
    pub(super) async fn reconcile_and_mark(
        &self,
        channel: &Channel,
        api_error: Option<&YoutubeApiError>,
    ) -> Result<std::result::Result<usize, String>> {
        match self.reconcile_channel(channel.id, &channel.url).await {
            Ok(count) => {
                self.db.mark_channel_reconciled(channel.id, None)?;
                Ok(Ok(count))
            }
            Err(error) => {
                let detail = match api_error {
                    Some(api_error) => format!("API: {api_error}; yt-dlp: {error:#}"),
                    None => format!("{error:#}"),
                };
                self.db.mark_channel_reconciled(channel.id, Some(&detail))?;
                Ok(Err(detail))
            }
        }
    }

    pub(super) async fn reconcile_channel(&self, id: i64, url: &str) -> Result<usize> {
        let baseline = self.db.channel_baseline(id)?;
        let normalized_url = normalize_channel_url(url)?;
        let mut cmd = ytdlp_command(&self.config.youtube, &self.db)?;
        cmd.args([
            "--flat-playlist",
            "--playlist-end",
            &self.config.monitor.reconcile_limit.to_string(),
            "--dump-single-json",
            "--skip-download",
            &normalized_url,
        ]);
        let out = run_monitored(cmd, Duration::from_secs(180)).await?;
        let v: Value = serde_json::from_str(out.stdout.trim()).context("yt-dlp 校对 JSON 无效")?;
        let mut added = 0;
        for e in v
            .get("entries")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(video_id) = e.get("id").and_then(Value::as_str) else {
                continue;
            };
            if !is_youtube_video_id(video_id) {
                tracing::debug!(video_id, "校对条目不是 YouTube 视频，跳过");
                continue;
            }
            let link = canonical_youtube_video_url(video_id)?;
            let title = e.get("title").and_then(Value::as_str);
            let timestamp = e.get("timestamp").and_then(Value::as_i64);
            if matches!(reconcile_after_baseline(baseline, timestamp), Some(false)) {
                break;
            }
            if self.insert_new_candidate(NewVideoCandidate {
                channel_id: Some(id),
                video_id,
                url: &link,
                title,
                published_at: timestamp.and_then(|value| DateTime::<Utc>::from_timestamp(value, 0)),
                source: CandidateSource::Ytdlp,
            })? {
                added += 1;
            }
        }
        Ok(added)
    }

    async fn fetch_feed_bytes(&self, url: &str) -> std::result::Result<Vec<u8>, FeedFetchError> {
        for retry in 0..=RSS_MAX_RETRIES {
            let result = match self.client.get(url).send().await {
                Ok(response) if response.status().is_success() => {
                    match read_response_body(response, RSS_BODY_LIMIT).await {
                        Ok(bytes) => Ok(bytes),
                        Err(ResponseBodyError::Request(source)) => {
                            Err(FeedFetchError::Request { source })
                        }
                        Err(ResponseBodyError::TooLarge { limit }) => {
                            Err(FeedFetchError::BodyTooLarge { limit })
                        }
                    }
                }
                Ok(response) => {
                    let status = response.status();
                    let retry_at = (status == StatusCode::TOO_MANY_REQUESTS)
                        .then(|| {
                            response
                                .headers()
                                .get(RETRY_AFTER)
                                .and_then(|value| parse_retry_after(value, Utc::now()))
                        })
                        .flatten();
                    Err(FeedFetchError::Http { status, retry_at })
                }
                Err(source) => Err(FeedFetchError::Request { source }),
            };
            match result {
                Ok(bytes) => return Ok(bytes),
                Err(error) if retry < RSS_MAX_RETRIES && error.retryable() => {
                    let delay = jittered_backoff(
                        RSS_RETRY_BASE,
                        u32::try_from(retry).unwrap_or(u32::MAX),
                        random_jitter_factor(),
                        Duration::MAX,
                    );
                    tracing::debug!(attempt = retry + 1, ?delay, url, error = %error, "RSS 暂时失败，退避后重试");
                    tokio::time::sleep(delay).await;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("RSS 重试循环至少执行一次")
    }

    pub async fn poll_channel(&self, id: i64, enqueue: bool) -> Result<usize> {
        self.poll_channel_with_fallback(id, enqueue, true).await
    }

    async fn poll_channel_with_fallback(
        &self,
        id: i64,
        enqueue: bool,
        allow_fallback: bool,
    ) -> Result<usize> {
        let failures = self.db.channel_consecutive_failures(id)?;
        let execution = match self
            .poll_channel_unrecorded(id, enqueue, allow_fallback)
            .await
        {
            Ok(execution) => execution,
            Err(error) => PollExecution {
                result: Err(error),
                rss_failed: false,
                retry_at: None,
            },
        };
        let detail = execution
            .result
            .as_ref()
            .err()
            .map(|error| format!("{error:#}"));
        let failed = execution.rss_failed || execution.result.is_err();
        let now = Utc::now();
        let next_poll_at = if let Some(retry_at) = execution.retry_at {
            retry_at
        } else if failed {
            let base = Duration::from_secs(self.config.monitor.poll_seconds.max(1));
            let delay = jittered_backoff(
                base,
                failures,
                random_jitter_factor(),
                CHANNEL_FAILURE_BACKOFF_CAP,
            );
            now + chrono::Duration::from_std(delay)?
        } else {
            let channel = self.db.channel(id)?;
            now + chrono::Duration::from_std(rss_poll_interval(&self.config, &channel, now))?
        };
        self.db
            .finish_channel_poll(id, detail.as_deref(), failed, next_poll_at)?;
        execution.result
    }

    async fn poll_channel_unrecorded(
        &self,
        id: i64,
        enqueue: bool,
        allow_fallback: bool,
    ) -> Result<PollExecution> {
        let url = self.db.channel_feed(id)?;
        let baseline = self.db.channel_baseline(id)?;
        let bytes = match self.fetch_feed_bytes(&url).await {
            Ok(bytes) => bytes,
            Err(error) => {
                let retry_at = error.retry_at();
                let record_result = self.record_rss_sample(true);
                let result = match record_result {
                    Ok(()) if allow_fallback => self.fallback_poll_channel(id, error.into()).await,
                    Ok(()) => Err(anyhow::Error::new(error).context("RSS 探针不可用")),
                    Err(record_error) => Err(record_error.context("记录 RSS 熔断样本失败")),
                };
                return Ok(PollExecution {
                    result,
                    rss_failed: true,
                    retry_at,
                });
            }
        };
        let feed = match parser::parse(bytes.as_slice()).context("YouTube RSS 格式无效") {
            Ok(feed) => feed,
            Err(error) => {
                let result = match self.record_rss_sample(true) {
                    Ok(()) => Err(error),
                    Err(record_error) => Err(record_error.context(error.to_string())),
                };
                return Ok(PollExecution {
                    result,
                    rss_failed: true,
                    retry_at: None,
                });
            }
        };
        if let Err(error) = self.record_rss_sample(false) {
            return Ok(PollExecution {
                result: Err(error.context("记录 RSS 熔断样本失败")),
                rss_failed: false,
                retry_at: None,
            });
        }
        let mut added = 0;
        for e in feed.entries {
            let published = e.published;
            if enqueue && published.is_some() && baseline.is_some() && published <= baseline {
                continue;
            }
            let video_id = e.id.strip_prefix("yt:video:").unwrap_or(&e.id).to_string();
            if !is_youtube_video_id(&video_id) {
                tracing::warn!(video_id, "RSS 返回非法 video_id，跳过");
                continue;
            }
            let link = canonical_youtube_video_url(&video_id)?;
            let title = e.title.as_ref().map(|x| x.content.as_str());
            if enqueue
                && self.insert_new_candidate(NewVideoCandidate {
                    channel_id: Some(id),
                    video_id: &video_id,
                    url: &link,
                    title,
                    published_at: published,
                    source: CandidateSource::Rss,
                })?
            {
                added += 1;
            }
        }
        Ok(PollExecution {
            result: Ok(added),
            rss_failed: false,
            retry_at: None,
        })
    }

    /// 领取 yt-dlp 回退名额。锁只覆盖纯内存判定，不跨分钟级 await。
    fn claim_fallback_slot(&self, id: i64) -> FallbackClaim {
        self.fallback_limiter
            .lock()
            .unwrap()
            .claim(id, Instant::now())
    }

    fn record_rss_sample(&self, failed: bool) -> Result<()> {
        let should_open = self
            .rss_circuit
            .lock()
            .unwrap()
            .record(failed, Instant::now());
        if should_open && self.rss_circuit_open_until()?.is_none() {
            let open_until = Utc::now() + RSS_CIRCUIT_DURATION;
            self.db
                .set_discovery_state(RSS_CIRCUIT_STATE_KEY, &open_until.to_rfc3339())?;
            tracing::warn!(%open_until, "RSS 全局失败率超过阈值，熔断十分钟");
        }
        Ok(())
    }

    fn rss_circuit_open_until(&self) -> Result<Option<DateTime<Utc>>> {
        let Some(raw) = self.db.get_discovery_state(RSS_CIRCUIT_STATE_KEY)? else {
            return Ok(None);
        };
        let open_until = match DateTime::parse_from_rfc3339(&raw) {
            Ok(value) => value.with_timezone(&Utc),
            Err(error) => {
                tracing::warn!(value = %raw, error = %error, "RSS 熔断时间无效，清除状态");
                self.db.delete_discovery_state(RSS_CIRCUIT_STATE_KEY)?;
                return Ok(None);
            }
        };
        if open_until <= Utc::now() {
            self.db.delete_discovery_state(RSS_CIRCUIT_STATE_KEY)?;
            Ok(None)
        } else {
            Ok(Some(open_until))
        }
    }

    /// RSS 拉取失败时回退到 yt-dlp 频道列表（带每频道冷却，防止高频拉取）。
    async fn fallback_poll_channel(&self, id: i64, error: anyhow::Error) -> Result<usize> {
        match self.claim_fallback_slot(id) {
            FallbackClaim::Allowed => {}
            FallbackClaim::ChannelCooldown => {
                return Err(error).context("RSS 仍不可用，单频道 yt-dlp 回退冷却中");
            }
            FallbackClaim::GlobalCircuitOpen => {
                return Err(error).context("RSS 大面积异常，yt-dlp 全局回退熔断中");
            }
        }
        tracing::warn!(
            channel_id = id,
            error = %error,
            "RSS 重试耗尽，回退 yt-dlp 频道列表"
        );
        self.reconcile_channel(id, &self.db.channel_url(id)?).await
    }
}
