use chrono::{DateTime, Utc};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Inspecting,
    Processing,
    ReadyToUpload,
    Uploading,
    /// 投稿请求可能已被 Bilibili 接受，但本地未能可靠确认结果；禁止自动重投。
    UploadUncertain,
    UploadRetryWait,
    UploadedOriginalPendingSubtitle,
    Completed,
    RetryWait,
    Paused,
    DeadLetter,
    Failed,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub enum TransferMode {
    Direct,
    #[default]
    Translated,
}

macro_rules! serde_enum_display_fromstr {
    ($ty:ty) => {
        impl Display for $ty {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                write!(
                    f,
                    "{}",
                    serde_json::to_value(self).unwrap().as_str().unwrap()
                )
            }
        }
        impl FromStr for $ty {
            type Err = anyhow::Error;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Ok(serde_json::from_value(serde_json::Value::String(
                    s.to_owned(),
                ))?)
            }
        }
    };
}
serde_enum_display_fromstr!(TransferMode);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub enum ChannelPriority {
    #[default]
    Normal,
    Priority,
}

serde_enum_display_fromstr!(ChannelPriority);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateSource {
    Websub,
    DataApi,
    Rss,
    Ytdlp,
}

serde_enum_display_fromstr!(CandidateSource);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateState {
    Pending,
    Deferred,
    Rejected,
    Promoted,
}

serde_enum_display_fromstr!(GateState);

serde_enum_display_fromstr!(JobStatus);

impl JobStatus {
    /// 不再自动流转的终态。保留给已有外部调用方。
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::DeadLetter | Self::Failed)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Channel {
    pub source_lang: Option<String>,
    pub id: i64,
    pub youtube_channel_id: String,
    pub name: String,
    pub url: String,
    pub enabled: bool,
    pub transfer_mode: TransferMode,
    pub priority: ChannelPriority,
    pub last_checked_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub next_poll_at: Option<DateTime<Utc>>,
    pub consecutive_failures: u32,
    pub uploads_playlist_id: Option<String>,
    pub next_data_api_poll_at: Option<DateTime<Utc>>,
    pub data_api_etag: Option<String>,
    pub websub_lease_expires_at: Option<DateTime<Utc>>,
    pub websub_last_received_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VideoCandidate {
    pub video_id: String,
    pub channel_id: Option<i64>,
    pub url: String,
    pub title: Option<String>,
    pub published_at: Option<DateTime<Utc>>,
    pub source: CandidateSource,
    pub discovered_at: DateTime<Utc>,
    pub gate_state: GateState,
    pub gate_attempts: u32,
    pub next_gate_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub source_language: Option<String>,
    pub source_language_mismatch: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub channel_id: Option<i64>,
    pub video_id: String,
    pub url: String,
    pub title: Option<String>,
    pub status: JobStatus,
    pub transfer_mode: TransferMode,
    pub published_at: Option<DateTime<Utc>>,
    pub youtube_updated_at: Option<DateTime<Utc>>,
    pub discovered_at: DateTime<Utc>,
    pub is_short: bool,
    pub duration_seconds: Option<f64>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub bvid: Option<String>,
    pub provider: Option<String>,
    pub ai_model: Option<String>,
    pub thinking: Option<String>,
    pub attempt: i64,
    pub error: Option<String>,
    /// CC 字幕补交队列已自动尝试的次数（与流水线的 `attempt` 独立计数）。
    pub subtitle_attempt: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageRun {
    pub id: i64,
    pub job_id: String,
    pub stage: String,
    pub status: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub duration_ms: Option<i64>,
    pub peak_rss_kib: Option<i64>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub thinking: Option<String>,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiUsage {
    pub input: i64,
    pub output: i64,
    pub reasoning: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub total: i64,
    pub cost: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PublicationMetadata {
    pub title: String,
    pub dynamic: String,
    pub tags: Vec<String>,
    pub tid: i64,
    pub raw_json: String,
}

/// 持久化到 `jobs.prepared_upload_json` 的上传计划。
///
/// 只有一个变体，但保留 enum 形式：`#[serde(tag = "kind")]` 让已落盘的
/// `{"kind":"submission",...}` 成为带版本标签的线格式，将来新增上传方式时
/// 在飞的任务不会因为反序列化失败而卡住。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PreparedUpload {
    Submission {
        video_path: String,
        cover_path: String,
        mode: TransferMode,
        completion_status: JobStatus,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VideoMetadata {
    pub id: String,
    pub url: String,
    pub title: String,
    pub description: Option<String>,
    pub uploader: Option<String>,
    pub upload_date: Option<String>,
    /// Data API snippet.publishedAt，独立于直播实际开始时间。
    #[serde(default)]
    pub youtube_published_at: Option<DateTime<Utc>>,
    pub channel: Option<String>,
    pub channel_id: Option<String>,
    pub timestamp: Option<i64>,
    pub duration: Option<f64>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub fps: Option<f64>,
    pub thumbnail_url: Option<String>,
    pub webpage_url: Option<String>,
    pub live_status: Option<String>,
    /// YouTube Data API snippet.defaultAudioLanguage；yt-dlp 回退可能拿不到。
    pub default_audio_language: Option<String>,
}

/// 2024-10-30 起 YouTube 将 Shorts 时长上限从 60 秒提升到 180 秒。
/// 发布时间早于该时间戳的视频按旧规则（60 秒）判定，之后按新规则。
const SHORTS_DURATION_60S_CUTOFF: i64 = 1_728_950_400;

impl VideoMetadata {
    pub fn is_short(&self) -> bool {
        let vertical_or_square = matches!((self.width, self.height), (Some(w), Some(h)) if h >= w);
        let shorts_url = self.url.contains("/shorts/")
            || self
                .webpage_url
                .as_deref()
                .is_some_and(|u| u.contains("/shorts/"));
        let max_duration = if self
            .timestamp
            .is_some_and(|ts| ts < SHORTS_DURATION_60S_CUTOFF)
        {
            60.0
        } else {
            180.0
        };
        (vertical_or_square || shorts_url) && self.duration.unwrap_or(f64::MAX) <= max_duration
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn video(ts: i64, duration: f64, w: i64, h: i64) -> VideoMetadata {
        VideoMetadata {
            id: "x".into(),
            url: "https://youtube.com/watch?v=x".into(),
            title: "x".into(),
            description: None,
            uploader: None,
            youtube_published_at: None,
            upload_date: None,
            channel: None,
            channel_id: None,
            timestamp: Some(ts),
            duration: Some(duration),
            width: Some(w),
            height: Some(h),
            fps: None,
            thumbnail_url: None,
            webpage_url: None,
            live_status: None,
            default_audio_language: None,
        }
    }
    #[test]
    fn shorts_rules() {
        assert!(video(1_800_000_000, 180.0, 1080, 1920).is_short());
        assert!(!video(1_700_000_000, 61.0, 1080, 1920).is_short());
        assert!(!video(1_800_000_000, 180.0, 1920, 1080).is_short());
    }
}
