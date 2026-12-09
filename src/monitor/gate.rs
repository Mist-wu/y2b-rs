//! 闸门：把到期候选晋级为任务，或延后 / 永久拒绝。

use super::ytdlp::{
    LIVE_CONTENT_PENDING_PREFIX, LIVE_STATUS_NOT_READY, exceeds_duration_limit,
    is_live_content_pending, note_youtube_failure, validate_duration,
};
use super::{Monitor, source_language_matches};
use crate::db::download_repair::DownloadStage;
use crate::model::{VideoCandidate, VideoMetadata};
use anyhow::Result;
use chrono::{DateTime, Utc};
use std::time::Duration;

/// 一批闸门处理的结果。
///
/// 必须把「处理了多少」和「晋级了多少」分开报：整批候选都被拒（早于 baseline、
/// 超时长、历史回放）是常态，此时 `promoted` 为 0 但活是干了的。只看晋级数的
/// 调用方会把这种情况误判成「没活可干」而提前收手，把候选留在表里不动。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GateOutcome {
    /// 本批实际取出并处理的候选数。只有它为 0 才代表没有到期候选。
    pub processed: usize,
    /// 其中晋级为任务的数量。
    pub promoted: usize,
}

/// 跳过某个视频后，多久允许重新拉取一次元数据。
///
/// 直播中/预告的视频最终会变成 `was_live` 回放并可以搬运，所以必须周期性复查；
/// 间隔取 30 分钟，兼顾及时性和 yt-dlp 调用成本。
const RECHECK_INTERVAL: Duration = Duration::from_secs(30 * 60);

/// 候选复查的总期限，超过就永久拒绝。
///
/// 没有上限时，一个永远不会就绪的候选会每 30 分钟复查一次直到天荒地老：线上
/// 攒下 6 条这样的僵尸，最久的已经复查 1239 次（约 26 天），每次都真的打一发
/// videos.list，合计每天白烧约 300 点配额。直播从预告到回放就绪最多几天，
/// 两周足够覆盖所有正常情况。
const GATE_MAX_AGE: chrono::Duration = chrono::Duration::days(14);

/// `videos.list` 查不到的候选的复查期限。
///
/// 视频被删、转私享或触发地区限制时 API 就是不返回它，这类候选不会自己回来，
/// 给一天冷静期（覆盖 API 抖动和配额降级）之后就该放弃，不必等满两周。
const GATE_MISSING_MAX_AGE: chrono::Duration = chrono::Duration::days(1);

const GATE_MISSING_FROM_API: &str = "videos.list 未返回该视频，稍后复查";

/// 自动发现时是否应当跳过这条直播回放。
///
/// 只对 `was_live` 生效：普通视频不受游标限制。拿不到开播时间的回放按积压
/// 处理——宁可漏掉一条，也不要把历史直播灌进队列。
fn is_backlog_replay(meta: &VideoMetadata, cutoff: DateTime<Utc>) -> bool {
    if meta.live_status.as_deref() != Some("was_live") {
        return false;
    }
    let Some(started) = meta
        .timestamp
        .and_then(|value| DateTime::<Utc>::from_timestamp(value, 0))
    else {
        return true;
    };
    started < cutoff
}

/// 候选停止复查的时刻。
///
/// 基准取「发现时间」和「发布时间」里更晚的那个：预约直播的 `published_at` 是排定
/// 的开播时间，可能比发现时间晚很多，从发现时间起算会把一个还没开播的预告提前判死。
/// 反过来补录到的历史视频 `published_at` 在过去，此时按发现时间起算才合理。
fn gate_deadline(candidate: &VideoCandidate, max_age: chrono::Duration) -> DateTime<Utc> {
    let anchor = candidate
        .published_at
        .filter(|published_at| *published_at > candidate.discovered_at)
        .unwrap_or(candidate.discovered_at);
    anchor + max_age
}

impl Monitor {
    /// 处理一批到期候选。发现源只负责写表，所有元数据与策略判断都收敛在这里。
    pub async fn gate_pending_candidates(&self, limit: usize) -> Result<GateOutcome> {
        self.gate_pending_candidates_scoped(None, limit).await
    }

    /// 只处理一个频道的到期候选。筛选发生在排序和 LIMIT 之前，
    /// 避免其他频道的高优先级候选占满批次或被误入队。
    pub async fn gate_pending_candidates_for_channel(
        &self,
        channel_id: i64,
        limit: usize,
    ) -> Result<GateOutcome> {
        self.gate_pending_candidates_scoped(Some(channel_id), limit)
            .await
    }

    async fn gate_pending_candidates_scoped(
        &self,
        channel_id: Option<i64>,
        limit: usize,
    ) -> Result<GateOutcome> {
        let mut candidates = match channel_id {
            Some(channel_id) => {
                self.db
                    .due_video_candidates_for_channel(channel_id, Utc::now(), limit)?
            }
            None => self.db.due_video_candidates(Utc::now(), limit)?,
        };
        let processed = candidates.len();
        let mut promoted = 0;
        let mut pending = Vec::with_capacity(candidates.len());
        for candidate in candidates.drain(..) {
            if self.db.get_job_by_video_id(&candidate.video_id)?.is_some() {
                if self.db.promote_video_candidate(
                    &candidate,
                    candidate.title.as_deref(),
                    candidate.published_at,
                )? {
                    promoted += 1;
                }
            } else {
                pending.push(candidate);
            }
        }
        if pending.is_empty() {
            return Ok(GateOutcome {
                processed,
                promoted,
            });
        }

        if let Some(api) = self.data_api.as_ref() {
            let video_ids = pending
                .iter()
                .map(|candidate| candidate.video_id.clone())
                .collect::<Vec<_>>();
            match api.videos(&video_ids).await {
                Ok(mut metadata_by_id) => {
                    for candidate in pending {
                        if let Some(metadata) = metadata_by_id.remove(&candidate.video_id) {
                            if self.gate_candidate_with_metadata(&candidate, metadata)? {
                                promoted += 1;
                            }
                        } else {
                            self.defer_gate_error(
                                &candidate,
                                GATE_MISSING_FROM_API,
                                GATE_MISSING_MAX_AGE,
                            )?;
                        }
                    }
                    return Ok(GateOutcome {
                        processed,
                        promoted,
                    });
                }
                Err(error) => {
                    if error.is_quota_exceeded() {
                        tracing::warn!(error = %error, "Data API 配额不可用，gate 降级到 yt-dlp");
                    } else {
                        tracing::warn!(error = %error, "Data API 元数据不可用，gate 降级到 yt-dlp");
                    }
                }
            }
        }

        for candidate in pending {
            if self.db.download_paused()? {
                break;
            }
            if self.gate_candidate_with_ytdlp(&candidate).await? {
                promoted += 1;
            }
        }
        Ok(GateOutcome {
            processed,
            promoted,
        })
    }

    async fn gate_candidate_with_ytdlp(&self, candidate: &VideoCandidate) -> Result<bool> {
        let metadata = match self.fetch_metadata(&candidate.url).await {
            Ok((metadata, _, _)) => {
                self.db.reset_download_streak(DownloadStage::Gate)?;
                metadata
            }
            Err(error) if is_live_content_pending(&error) => {
                self.db.reset_download_streak(DownloadStage::Gate)?;
                self.defer_gate_error(candidate, &error.to_string(), GATE_MAX_AGE)?;
                return Ok(false);
            }
            Err(error) if exceeds_duration_limit(&error) => {
                self.db.reset_download_streak(DownloadStage::Gate)?;
                self.reject_over_duration(candidate, &error)?;
                return Ok(false);
            }
            Err(error) => {
                let error = note_youtube_failure(
                    &self.db,
                    DownloadStage::Gate,
                    candidate.channel_id,
                    &candidate.video_id,
                    error,
                )?;
                self.defer_gate_error(
                    candidate,
                    &format!("元数据获取失败: {error:#}"),
                    GATE_MAX_AGE,
                )?;
                tracing::warn!(video_id = %candidate.video_id, error = %error, "候选元数据获取失败，延后重试");
                return Ok(false);
            }
        };
        self.gate_candidate_with_metadata(candidate, metadata)
    }

    fn gate_candidate_with_metadata(
        &self,
        candidate: &VideoCandidate,
        metadata: VideoMetadata,
    ) -> Result<bool> {
        let expected = self
            .db
            .effective_source_lang(candidate.channel_id, &self.config.translation.source_lang)?;
        let source_language_mismatch = metadata
            .default_audio_language
            .as_deref()
            .is_some_and(|actual| !source_language_matches(&expected, actual));
        self.db.mark_video_candidate_source_language(
            &candidate.video_id,
            metadata.default_audio_language.as_deref(),
            source_language_mismatch,
        )?;
        if metadata
            .live_status
            .as_deref()
            .is_some_and(|status| LIVE_STATUS_NOT_READY.contains(&status))
        {
            self.defer_gate_error(candidate, LIVE_CONTENT_PENDING_PREFIX, GATE_MAX_AGE)?;
            return Ok(false);
        }
        if let Err(error) =
            validate_duration(metadata.duration, self.config.youtube.max_duration_seconds)
        {
            self.reject_over_duration(candidate, &error)?;
            return Ok(false);
        }

        if is_backlog_replay(&metadata, self.db.live_replay_cutoff()?) {
            self.db
                .reject_video_candidate(&candidate.video_id, "历史直播回放，不自动入队")?;
            tracing::info!(video_id = %candidate.video_id, "历史直播回放，不自动入队");
            return Ok(false);
        }

        let published_at = metadata
            .youtube_published_at
            .or(candidate.published_at)
            .or_else(|| {
                metadata
                    .timestamp
                    .filter(|_| metadata.live_status.as_deref() != Some("was_live"))
                    .and_then(|t| DateTime::from_timestamp(t, 0))
            });
        if let Some(channel_id) = candidate.channel_id
            && let Some(baseline) = self.db.channel_baseline(channel_id)?
        {
            let rejection = match published_at {
                Some(published_at) if published_at > baseline => None,
                Some(_) => Some("候选发布时间不晚于频道 baseline"),
                None => Some("候选缺少发布时间，拒绝补录历史视频"),
            };
            if let Some(reason) = rejection {
                self.db
                    .reject_video_candidate(&candidate.video_id, reason)?;
                return Ok(false);
            }
        }

        // 语言告警和硬闸门放在最后：对一个马上要因为 baseline／时长／历史回放
        // 被拒的候选报「语言不符」毫无意义，而首轮扫描里这类候选占 99%（线上
        // 1384 条里 1379 条被拒），早报会刷出几百条 WARN 把真问题淹掉。
        // 走到这里说明候选确实要入队了，此时语言不符才值得关注。
        if source_language_mismatch {
            let actual = metadata
                .default_audio_language
                .as_deref()
                .expect("mismatch=true 时必有语言值");
            tracing::warn!(
                video_id = %candidate.video_id,
                expected = %expected,
                actual,
                hard_gate = self.config.translation.enforce_source_lang,
                "即将入队的视频默认音频语言与配置源语言不符"
            );
            if self.config.translation.enforce_source_lang {
                self.db.reject_video_candidate(
                    &candidate.video_id,
                    &format!(
                        "源语言不匹配: defaultAudioLanguage={actual}, expected={}",
                        expected
                    ),
                )?;
                return Ok(false);
            }
        }

        self.db
            .promote_video_candidate(candidate, Some(&metadata.title), published_at)
    }

    fn defer_gate_error(
        &self,
        candidate: &VideoCandidate,
        error: &str,
        max_age: chrono::Duration,
    ) -> Result<()> {
        let now = Utc::now();
        let deadline = gate_deadline(candidate, max_age);
        if now >= deadline {
            let attempts = candidate.gate_attempts + 1;
            let reason = format!("{error}（已复查 {attempts} 次并超过 {deadline} 期限，停止复查）");
            self.db
                .reject_video_candidate(&candidate.video_id, &reason)?;
            tracing::info!(
                video_id = %candidate.video_id,
                attempts,
                %deadline,
                last_error = error,
                "候选超过复查期限，永久拒绝"
            );
            return Ok(());
        }
        let next_gate_at = now + chrono::Duration::from_std(RECHECK_INTERVAL)?;
        self.db
            .defer_video_candidate(&candidate.video_id, next_gate_at, error)?;
        tracing::info!(video_id = %candidate.video_id, %next_gate_at, "候选延后复查");
        Ok(())
    }

    fn reject_over_duration(
        &self,
        candidate: &VideoCandidate,
        error: &anyhow::Error,
    ) -> Result<()> {
        self.db.record_over_duration_video(
            &candidate.video_id,
            candidate.channel_id,
            self.config.youtube.max_duration_seconds,
            &error.to_string(),
        )?;
        self.db
            .reject_video_candidate(&candidate.video_id, &error.to_string())?;
        tracing::info!(video_id = %candidate.video_id, error = %error, "候选超过时长上限，持久化拒绝");
        Ok(())
    }
}
