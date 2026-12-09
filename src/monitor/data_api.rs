//! Data API 主发现：按频道的轮询调度、uploads 播放列表同步和每日深扫。

use super::Monitor;
use super::urls::{canonical_youtube_video_url, is_youtube_video_id};
use crate::{
    config::Config,
    db::NewVideoCandidate,
    model::{CandidateSource, Channel, ChannelPriority},
    youtube_api::{PlaylistVideo, QuotaDegradation, QuotaPolicy, YoutubeDataApi},
};
use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, Timelike, Utc};
use chrono_tz::Tz;
use std::sync::atomic::Ordering;
use std::time::Duration;

const API_UPLOADS_REFRESHED_AT_KEY: &str = "uploads_playlist_refreshed_at";
const API_UPLOADS_REFRESH_INTERVAL: chrono::Duration = chrono::Duration::days(1);
const DEGRADED_COLD_INTERVAL_MULTIPLIER: u32 = 2;
const DEGRADED_HOT_WINDOW_DIVISOR: u64 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DataApiPollMode {
    Priority,
    WebSubFallback,
    InsufficientHistory,
    PredictedHot,
    PredictedCold,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DataApiPollDecision {
    interval: Duration,
    mode: DataApiPollMode,
}

pub(super) fn minutes(value: u64) -> Duration {
    Duration::from_secs(value.saturating_mul(60))
}

pub(super) fn websub_lease_active(config: &Config, channel: &Channel, now: DateTime<Utc>) -> bool {
    config.websub.enabled
        && channel
            .websub_lease_expires_at
            .is_some_and(|expires_at| expires_at > now)
}

fn prediction_poll_decision(
    config: &Config,
    history: &[DateTime<Utc>],
    now: DateTime<Utc>,
    timezone: Tz,
    degradation: QuotaDegradation,
    websub_active: bool,
) -> DataApiPollDecision {
    if websub_active {
        return DataApiPollDecision {
            interval: minutes(config.websub.data_api_poll_minutes),
            mode: DataApiPollMode::WebSubFallback,
        };
    }
    if history.len() < config.monitor.prediction_min_samples {
        return DataApiPollDecision {
            interval: minutes(config.monitor.prediction_fallback_poll_minutes),
            mode: DataApiPollMode::InsufficientHistory,
        };
    }

    let mut counts = [[0_u32; 24]; 7];
    for published_at in history {
        let local = published_at.with_timezone(&timezone);
        let weekday = local.weekday().num_days_from_monday() as usize;
        counts[weekday][local.hour() as usize] += 1;
    }
    let mut predicted_hours = [None; 7];
    for (weekday, hours) in counts.iter().enumerate() {
        let mut best_hour = None;
        let mut best_count = 0;
        for (hour, count) in hours.iter().copied().enumerate() {
            if count > best_count {
                best_count = count;
                best_hour = Some(hour as i64);
            }
        }
        predicted_hours[weekday] = best_hour;
    }

    let local_now = now.with_timezone(&timezone);
    let week_seconds = 7_i64 * 24 * 60 * 60;
    let now_seconds = i64::from(local_now.weekday().num_days_from_monday()) * 24 * 60 * 60
        + i64::from(local_now.num_seconds_from_midnight());
    let mut window_minutes = config.monitor.prediction_window_minutes;
    if degradation >= QuotaDegradation::NarrowHot {
        window_minutes = window_minutes
            .saturating_div(DEGRADED_HOT_WINDOW_DIVISOR)
            .max(1);
    }
    let half_window_seconds =
        i64::try_from(window_minutes.saturating_mul(60) / 2).unwrap_or(i64::MAX);
    let predicted_centers = predicted_hours
        .iter()
        .enumerate()
        .filter_map(|(weekday, hour)| hour.map(|hour| (weekday as i64, hour)))
        .map(|(weekday, hour)| {
            // 小时桶以 :30 为中心；默认 2 小时窗覆盖完整预测小时并前后各留 30 分钟。
            weekday * 24 * 60 * 60 + hour * 60 * 60 + 30 * 60
        })
        .collect::<Vec<_>>();
    let hot = predicted_centers.iter().copied().any(|center| {
        let direct = (now_seconds - center).abs();
        direct.min(week_seconds - direct) <= half_window_seconds
    });
    if hot {
        DataApiPollDecision {
            interval: Duration::from_secs(config.monitor.prediction_hot_poll_seconds),
            mode: DataApiPollMode::PredictedHot,
        }
    } else {
        let mut interval = minutes(config.monitor.prediction_cold_poll_minutes);
        if degradation >= QuotaDegradation::ExtendCold {
            interval = interval.saturating_mul(DEGRADED_COLD_INTERVAL_MULTIPLIER);
        }
        // 冷区周期不能跨过下一个热窗起点，否则“热窗 60 秒”可能在刚开始时仍睡
        // 最长 30/60 分钟。必要时提前在边界唤醒，不额外发边界前的 API 请求。
        if let Some(seconds_until_hot) = predicted_centers
            .iter()
            .map(|center| (center - half_window_seconds).rem_euclid(week_seconds))
            .map(|start| (start - now_seconds).rem_euclid(week_seconds))
            .filter(|seconds| *seconds > 0)
            .min()
        {
            interval = interval.min(Duration::from_secs(seconds_until_hot as u64));
        }
        DataApiPollDecision {
            interval,
            mode: DataApiPollMode::PredictedCold,
        }
    }
}

impl Monitor {
    pub fn data_api_primary_enabled(&self) -> Result<bool> {
        let Some(api) = self.data_api.as_ref() else {
            return Ok(false);
        };
        Ok(api.quota_policy()?.degradation != QuotaDegradation::FallbackOnly)
    }

    fn data_api_poll_decision(
        &self,
        channel: &Channel,
        now: DateTime<Utc>,
        degradation: QuotaDegradation,
    ) -> Result<DataApiPollDecision> {
        let websub_active = websub_lease_active(&self.config, channel, now);
        if channel.priority == ChannelPriority::Priority && !websub_active {
            return Ok(DataApiPollDecision {
                interval: Duration::from_secs(self.config.monitor.poll_seconds.max(1)),
                mode: DataApiPollMode::Priority,
            });
        }
        let timezone = self
            .config
            .runtime
            .timezone
            .parse::<Tz>()
            .with_context(|| {
                format!(
                    "runtime.timezone 不是有效 IANA 时区: {}",
                    self.config.runtime.timezone
                )
            })?;
        let history = self.db.channel_publication_history(channel.id)?;
        Ok(prediction_poll_decision(
            &self.config,
            &history,
            now,
            timezone,
            degradation,
            websub_active,
        ))
    }

    fn schedule_data_api_channel(
        &self,
        channel_id: i64,
        now: DateTime<Utc>,
        policy: QuotaPolicy,
        etag: Option<&str>,
    ) -> Result<()> {
        if policy.degradation == QuotaDegradation::FallbackOnly {
            return self
                .db
                .schedule_data_api_poll(channel_id, policy.reset_at, etag);
        }
        let channel = self.db.channel(channel_id)?;
        let decision = self.data_api_poll_decision(&channel, now, policy.degradation)?;
        let next_poll_at = now + chrono::Duration::from_std(decision.interval)?;
        self.db
            .schedule_data_api_poll(channel.id, next_poll_at, etag)?;
        if decision.mode == DataApiPollMode::WebSubFallback {
            tracing::info!(
                channel_id = channel.id,
                channel = %channel.name,
                next_poll_at = %next_poll_at,
                fallback_minutes = self.config.websub.data_api_poll_minutes,
                "WebSub 租约生效，Data API 自动降为纯兜底轮询"
            );
        }
        Ok(())
    }

    /// Data API 主发现：只读取每频道持久化调度中已经到期的频道。
    pub async fn poll_data_api(&self) -> Result<usize> {
        let now = Utc::now();
        let channels = self.db.list_due_data_api_channels(now)?;
        self.poll_data_api_channels(channels, now, false).await
    }

    /// 立即用 Data API 同步单个指定频道，不顺带轮询其他频道。
    ///
    /// 停用频道也在范围内：显式指定和 RSS 的 `poll_channel` 一样，只处理这一条。
    pub async fn poll_data_api_channel(&self, id: i64) -> Result<usize> {
        let now = Utc::now();
        let channel = self.db.channel(id)?;
        self.poll_data_api_channels(vec![channel], now, true).await
    }

    async fn poll_data_api_channels(
        &self,
        channels: Vec<Channel>,
        now: DateTime<Utc>,
        single_channel: bool,
    ) -> Result<usize> {
        let Some(api) = self.data_api.as_ref() else {
            return Ok(0);
        };
        if channels.is_empty() {
            return Ok(0);
        }
        let policy = api.quota_policy()?;
        if policy.degradation == QuotaDegradation::FallbackOnly {
            for channel in channels {
                self.db
                    .schedule_data_api_poll(channel.id, policy.reset_at, None)?;
            }
            return Ok(0);
        }
        let scoped = if single_channel {
            channels.first()
        } else {
            None
        };
        if let Err(error) = self.refresh_upload_playlists(api, scoped).await {
            let current_policy = api.quota_policy()?;
            for channel in channels {
                self.schedule_data_api_channel(channel.id, now, current_policy, None)?;
            }
            return Err(error);
        }

        let channels = channels
            .into_iter()
            .map(|channel| self.db.channel(channel.id))
            .collect::<Result<Vec<_>>>()?;
        let mut discovered = 0;
        let mut first_error = None;
        for channel in channels {
            let before_request = api.quota_policy()?;
            if before_request.degradation == QuotaDegradation::FallbackOnly {
                self.db
                    .schedule_data_api_poll(channel.id, before_request.reset_at, None)?;
                continue;
            }
            let Some(playlist_id) = channel.uploads_playlist_id.as_deref() else {
                tracing::warn!(
                    channel = %channel.name,
                    youtube_channel_id = %channel.youtube_channel_id,
                    "频道缺少 uploads 播放列表，跳过本轮 Data API 发现"
                );
                self.schedule_data_api_channel(channel.id, Utc::now(), before_request, None)?;
                continue;
            };
            let etag = match api
                .playlist_items(
                    playlist_id,
                    self.config.monitor.data_api_max_results,
                    channel.data_api_etag.as_deref(),
                )
                .await
            {
                Ok(page) => {
                    if page.not_modified {
                        tracing::debug!(channel = %channel.name, "playlistItems.list 返回 304，无新内容");
                    } else {
                        discovered += self.persist_playlist_candidates(&channel, page.videos)?;
                    }
                    page.etag
                }
                Err(error) => {
                    first_error.get_or_insert_with(|| anyhow::Error::new(error));
                    None
                }
            };
            self.schedule_data_api_channel(
                channel.id,
                Utc::now(),
                api.quota_policy()?,
                etag.as_deref(),
            )?;
        }
        match first_error {
            Some(error) => Err(error.context("一个或多个频道的 Data API 主发现失败")),
            None => Ok(discovered),
        }
    }

    fn persist_playlist_candidates(
        &self,
        channel: &Channel,
        videos: Vec<PlaylistVideo>,
    ) -> Result<usize> {
        let mut discovered = 0;
        for video in videos {
            if !is_youtube_video_id(&video.video_id) {
                tracing::warn!(video_id = %video.video_id, "Data API 返回非法 video_id，跳过");
                continue;
            }
            let url = canonical_youtube_video_url(&video.video_id)?;
            if self.insert_new_candidate(NewVideoCandidate {
                video_id: &video.video_id,
                channel_id: Some(channel.id),
                url: &url,
                title: video.title.as_deref(),
                published_at: video.published_at,
                source: CandidateSource::DataApi,
            })? {
                discovered += 1;
            }
        }
        Ok(discovered)
    }

    async fn refresh_upload_playlists(
        &self,
        api: &YoutubeDataApi,
        only: Option<&Channel>,
    ) -> Result<()> {
        let now = Utc::now();
        let all_channels;
        let channels = if let Some(channel) = only {
            if channel.uploads_playlist_id.is_some() {
                return Ok(());
            }
            std::slice::from_ref(channel)
        } else {
            let last_refresh = self
                .db
                .get_discovery_state(API_UPLOADS_REFRESHED_AT_KEY)?
                .and_then(|raw| DateTime::parse_from_rfc3339(&raw).ok())
                .map(|value| value.to_utc());
            if self.uploads_refreshed_this_process.load(Ordering::Acquire)
                && let Some(last) = last_refresh
                && now - last < API_UPLOADS_REFRESH_INTERVAL
                && !self.db.has_missing_uploads_playlist_created_after(last)?
            {
                return Ok(());
            }
            all_channels = self.db.list_channels()?;
            &all_channels
        };
        let channel_ids = channels
            .iter()
            .map(|channel| channel.youtube_channel_id.clone())
            .collect::<Vec<_>>();
        let uploads = api.channel_upload_playlists(&channel_ids).await?;
        for channel in channels {
            match uploads.get(&channel.youtube_channel_id) {
                Some(playlist_id) => self
                    .db
                    .set_channel_uploads_playlist(&channel.youtube_channel_id, playlist_id)?,
                None => tracing::warn!(
                    channel = %channel.name,
                    youtube_channel_id = %channel.youtube_channel_id,
                    "channels.list 未返回频道，可能是无效或不可访问频道"
                ),
            }
        }
        if only.is_none() {
            self.db
                .set_discovery_state(API_UPLOADS_REFRESHED_AT_KEY, &now.to_rfc3339())?;
            self.uploads_refreshed_this_process
                .store(true, Ordering::Release);
        }
        Ok(())
    }

    /// 每日深扫优先使用 playlistItems.list(maxResults=50)。配额降级的第一阶段会
    /// 主动停掉这项非关键扫描；无 key、配额完全不可用或 API 请求失败时，才调用
    /// 保留下来的 yt-dlp reconcile 路径。
    pub async fn deep_scan_all(&self) -> Result<usize> {
        let Some(api) = self.data_api.as_ref() else {
            tracing::warn!("Data API 未配置，每日深扫回落到 yt-dlp 校对");
            return self.reconcile_all().await;
        };
        let policy = api.quota_policy()?;
        match policy.degradation {
            QuotaDegradation::SkipDeepScan
            | QuotaDegradation::ExtendCold
            | QuotaDegradation::NarrowHot => {
                tracing::debug!(used = policy.used, "配额降级已停止本日 Data API 深扫");
                return Ok(0);
            }
            QuotaDegradation::FallbackOnly => {
                tracing::warn!(
                    used = policy.used,
                    reset_at = %policy.reset_at,
                    "Data API 配额不可用，每日深扫回落到 yt-dlp 校对"
                );
                return self.reconcile_all().await;
            }
            QuotaDegradation::Normal => {}
        }

        if let Err(error) = self.refresh_upload_playlists(api, None).await {
            tracing::warn!(error = %error, "Data API 深扫初始化失败，回落到 yt-dlp 校对");
            return self.reconcile_all().await;
        }

        let mut added = 0;
        for channel in self
            .db
            .list_channels()?
            .into_iter()
            .filter(|channel| channel.enabled)
        {
            let current_policy = api.quota_policy()?;
            if current_policy.degradation != QuotaDegradation::Normal {
                tracing::debug!(
                    used = current_policy.used,
                    "每日 API 深扫途中达到降级阈值，停止剩余频道"
                );
                break;
            }
            let Some(playlist_id) = channel.uploads_playlist_id.as_deref() else {
                tracing::warn!(
                    channel = %channel.name,
                    "API 深扫缺少 uploads 播放列表，回落到 yt-dlp"
                );
                match self.reconcile_and_mark(&channel, None).await? {
                    Ok(count) => added += count,
                    Err(detail) => {
                        tracing::warn!(channel = %channel.name, error = %detail, "yt-dlp 深扫兜底失败")
                    }
                }
                continue;
            };
            match api
                .playlist_items(playlist_id, self.config.monitor.data_api_max_results, None)
                .await
            {
                Ok(page) => {
                    added += self.persist_playlist_candidates(&channel, page.videos)?;
                    if let Some(etag) = page.etag.as_deref() {
                        self.db.set_channel_data_api_etag(channel.id, etag)?;
                    }
                    self.db.mark_channel_reconciled(channel.id, None)?;
                }
                Err(api_error) => {
                    tracing::warn!(
                        channel = %channel.name,
                        error = %api_error,
                        "Data API 深扫失败，回落到 yt-dlp 校对"
                    );
                    match self.reconcile_and_mark(&channel, Some(&api_error)).await? {
                        Ok(count) => added += count,
                        Err(detail) => {
                            tracing::warn!(channel = %channel.name, error = %detail, "API 与 yt-dlp 深扫均失败")
                        }
                    }
                }
            }
        }
        Ok(added)
    }
}
