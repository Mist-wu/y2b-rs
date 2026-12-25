//! 流水线编排：任务准备、原片/封面下载和投稿收尾。
//!
//! 具体环节分散在子模块中：`ai` 负责 DeepSeek HTTP 调用与 token 估算，`subtitle_flow`
//! 负责字幕获取/分句/翻译，`publication` 负责投稿元数据，`upload` 负责 biliup
//! 与投稿窗口，`cc` 负责中文 CC 字幕补交，`season` 负责投稿后加入合集。
use crate::config::Config;
use crate::db::download_repair::{DownloadStage, RepairKind};
use crate::db::{Database, PREPARE_CLAIM_KIND};
use crate::model::{Job, JobStatus, PreparedUpload, TransferMode, VideoMetadata};
use crate::monitor::{
    Monitor, YoutubeDownloadError, exceeds_duration_limit, is_live_content_pending,
    is_permanently_unavailable_source, is_youtube_refusal, note_youtube_failure,
    run_ytdlp_with_fallback,
};
use crate::process::run_monitored;
use anyhow::{Context, Result, bail};
use serde_json::Value;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tokio::process::Command;

// 子模块保持私有：拆分是内部结构调整，crate 对外暴露的仍然只有 `Pipeline`
// 和少数几个常量，与拆分前一致。
mod ai;
mod ai_prompt;
mod cc;
mod cover;
mod publication;
mod season;
mod subtitle_flow;
mod upload;

pub(crate) use ai::read_api_key;
pub use cc::{CC_INITIAL_DELAY_SECONDS, CC_MAX_ATTEMPTS};
pub use publication::normalize_title_prefix;
pub use upload::NEXT_BILIBILI_SUBMIT_AT;

/// YouTube 的整数秒元数据与容器时长会有轻微舍入差异；超过这个范围通常意味着
/// HLS 分片被跳过或合并出的文件不完整。
const MAX_VIDEO_DURATION_DRIFT_SECONDS: f64 = 3.0;

#[derive(Clone, Debug, Default)]
pub struct AiCircuitBreaker {
    open: Arc<AtomicBool>,
}

impl AiCircuitBreaker {
    pub fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    fn trip(&self) -> bool {
        !self.open.swap(true, Ordering::AcqRel)
    }
}

#[cfg(test)]
pub(crate) mod testing;

#[derive(Clone)]
pub struct Pipeline {
    pub config: Config,
    pub db: Database,
    ai_circuit_breaker: AiCircuitBreaker,
    /// 复用的有界 HTTP 客户端（目前只用于拉 YouTube 封面）。每次调用新建
    /// `reqwest::Client` 会重建 TLS 配置和连接池，没有必要。
    http: reqwest::Client,
    ai_http: reqwest::Client,
    ai_policy: Arc<tokio::sync::OnceCell<ai_prompt::PromptPolicy>>,
    /// 配置的源语言没有可用字幕轨时，是否改用视频自身的原声字幕语言。只有
    /// `for_job` 在频道未显式设置语言、且该视频尚未识别过时打开。
    detect_source_lang: bool,
}

/// `stage_runs` 行的 RAII 句柄。
///
/// 阶段收尾此前靠手写配对 `start_stage`/`finish_stage`，任何 `?` 或 `bail!`
/// 提前返回都会留下一行永久停在 `running` 的记录，污染 `y2b jobs show` 的审计
/// 输出。这里改为：显式 `finish` 负责成功/自定义状态，未显式收尾时由 `Drop`
/// 兜底写入 `failed`。
struct StageGuard {
    db: Database,
    id: i64,
    started: Instant,
    finished: bool,
}

/// 下载未正常完成（包括并行字幕分支失败导致 future 被取消）时，清掉本次留下的
/// 最终文件和 `.part`/分格式临时文件。否则下次重试只凭最终文件名存在就会把残片
/// 当成完整原片上传。
struct DownloadOutputGuard {
    work: PathBuf,
    video_id: String,
    armed: bool,
}

impl DownloadOutputGuard {
    fn new(work: &Path, video_id: &str) -> Self {
        Self {
            work: work.to_path_buf(),
            video_id: video_id.to_string(),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DownloadOutputGuard {
    fn drop(&mut self) {
        if self.armed
            && let Err(error) = remove_raw_video_outputs(&self.work, &self.video_id)
        {
            tracing::warn!(
                video_id = %self.video_id,
                work = %self.work.display(),
                error = %error,
                "清理未完成的视频下载缓存失败"
            );
        }
    }
}

fn bounded_dimensions(width: u64, height: u64, max_pixels: u64) -> (u64, u64) {
    if width.saturating_mul(height) <= max_pixels {
        return (width, height);
    }
    if max_pixels == 0 {
        return (0, 0);
    }
    let scale = (max_pixels as f64 / width.saturating_mul(height) as f64).sqrt();
    let bounded_width = ((width as f64 * scale).floor() as u64).max(1);
    let bounded_height = ((height as f64 * scale).floor() as u64)
        .min(max_pixels / bounded_width)
        .max(1);
    (bounded_width, bounded_height)
}

fn download_format_selector(meta: &VideoMetadata, max_pixels: u64, max_fps: f64) -> String {
    let vertical = matches!((meta.width, meta.height), (Some(width), Some(height)) if height >= width)
        || meta.url.contains("/shorts/")
        || meta
            .webpage_url
            .as_deref()
            .is_some_and(|url| url.contains("/shorts/"));
    let (primary, secondary) = if vertical {
        ((1080, 1920), (1920, 1080))
    } else {
        ((1920, 1080), (1080, 1920))
    };
    let (primary_width, primary_height) = bounded_dimensions(primary.0, primary.1, max_pixels);
    let (secondary_width, secondary_height) =
        bounded_dimensions(secondary.0, secondary.1, max_pixels);
    let square = (max_pixels as f64).sqrt().floor() as u64;
    format!(
        "bv*[vcodec^=avc1][fps<={max_fps}][width<={primary_width}][height<={primary_height}]+ba[acodec^=mp4a]/bv*[vcodec^=avc1][fps<={max_fps}][width<={secondary_width}][height<={secondary_height}]+ba[acodec^=mp4a]/bv*[vcodec^=avc1][fps<={max_fps}][width<={square}][height<={square}]+ba[acodec^=mp4a]/b[vcodec^=avc1][acodec^=mp4a][fps<={max_fps}][width<={primary_width}][height<={primary_height}]/b[vcodec^=avc1][acodec^=mp4a][fps<={max_fps}][width<={secondary_width}][height<={secondary_height}]/bv*[fps<={max_fps}][width<={primary_width}][height<={primary_height}]+ba/bv*[fps<={max_fps}][width<={secondary_width}][height<={secondary_height}]+ba/b[fps<={max_fps}][width<={primary_width}][height<={primary_height}]/b[fps<={max_fps}][width<={secondary_width}][height<={secondary_height}]"
    )
}

fn find_video(work: &Path, video_id: &str) -> Option<PathBuf> {
    let prefix = format!("{video_id}.raw.");
    let mut candidates = fs::read_dir(work)
        .ok()?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.metadata().is_ok_and(|metadata| metadata.len() > 1024))
        .filter(|path| {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                return false;
            };
            let Some(extension) = name.strip_prefix(&prefix) else {
                return false;
            };
            // yt-dlp 下载/合并过程中会留下 `.raw.f299.mp4.part`、
            // `.raw.f140.m4a` 等中间文件。最终文件只有一个扩展名层级；把分片
            // 当成成片会把错误路径持久化，之后每次上传都稳定失败。
            !extension.contains('.') && matches!(extension, "mp4" | "mkv" | "webm" | "mov")
        })
        .collect::<Vec<_>>();
    candidates.sort();
    // 下载参数要求 merge-output-format=mp4；若目录里还保留其他旧格式，优先
    // 选择确定的最终 mp4，其余格式仅作为兼容兜底。
    candidates
        .iter()
        .find(|path| path.extension().is_some_and(|extension| extension == "mp4"))
        .cloned()
        .or_else(|| candidates.into_iter().next())
}

fn remove_raw_video_outputs(work: &Path, video_id: &str) -> Result<usize> {
    let prefix = format!("{video_id}.raw.");
    let mut removed = 0;
    let entries = match fs::read_dir(work) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let path = entry?.path();
        let matches = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(&prefix));
        if matches && path.is_file() {
            fs::remove_file(&path)
                .with_context(|| format!("删除不完整视频缓存失败: {}", path.display()))?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct MediaProbe {
    duration: f64,
    width: u64,
    height: u64,
}

fn media_from_probe(output: &str) -> Result<MediaProbe> {
    let value: Value = serde_json::from_str(output).context("ffprobe 输出不是 JSON")?;
    let duration = value
        .pointer("/format/duration")
        .and_then(|duration| {
            duration
                .as_f64()
                .or_else(|| duration.as_str()?.parse::<f64>().ok())
        })
        .context("ffprobe 输出缺少 format.duration")?;
    if !duration.is_finite() || duration <= 0.0 {
        bail!("ffprobe 返回无效视频时长: {duration}")
    }

    let streams = value["streams"]
        .as_array()
        .context("ffprobe 输出缺少 streams")?;
    let video_streams = streams
        .iter()
        .filter(|stream| stream["codec_type"].as_str() == Some("video"))
        .collect::<Vec<_>>();
    if video_streams.is_empty() {
        bail!("ffprobe 未发现视频流")
    }
    let dimensions = video_streams.iter().find_map(|stream| {
        let dimension = |key: &str| {
            stream[key]
                .as_u64()
                .or_else(|| stream[key].as_str()?.parse().ok())
        };
        let (width, height) = (dimension("width")?, dimension("height")?);
        (width > 0 && height > 0).then_some((width, height))
    });
    let (width, height) = dimensions.context("ffprobe 视频流缺少有效 width/height")?;
    if !streams
        .iter()
        .any(|stream| stream["codec_type"].as_str() == Some("audio"))
    {
        bail!("ffprobe 未发现音频流")
    }
    Ok(MediaProbe {
        duration,
        width,
        height,
    })
}

fn validate_media(
    probe: MediaProbe,
    expected_duration: Option<f64>,
    max_pixels: u64,
) -> Result<()> {
    validate_video_duration(probe.duration, expected_duration)?;
    let pixels = probe
        .width
        .checked_mul(probe.height)
        .context("视频尺寸乘积溢出")?;
    if max_pixels == 0 || pixels > max_pixels {
        bail!(
            "视频尺寸 {}x{}={} 像素，超过 max_pixels={max_pixels}",
            probe.width,
            probe.height,
            pixels
        )
    }
    Ok(())
}

fn validate_video_duration(actual: f64, expected: Option<f64>) -> Result<()> {
    let Some(expected) = expected.filter(|duration| duration.is_finite() && *duration > 0.0) else {
        return Ok(());
    };
    let drift = (actual - expected).abs();
    if drift > MAX_VIDEO_DURATION_DRIFT_SECONDS {
        bail!(
            "下载视频时长不完整: 成片 {actual:.3}s，源元数据 {expected:.3}s，相差 {drift:.3}s（允许 {:.3}s）",
            MAX_VIDEO_DURATION_DRIFT_SECONDS
        )
    }
    Ok(())
}

/// 首次失败在 10–15 分钟后重试，保留旧的 10 分钟下限。
/// 后续重试的基准时间逐次翻倍，至多 1 小时；到达上限后仍向下抖动。
const RETRY_BASE_SECONDS: i64 = 300;
const RETRY_CAP_SECONDS: i64 = 3600;
/// 已入队的直播/预约每 30 分钟复查一次，直到完整回放可用。
const LIVE_RETRY_SECONDS: i64 = 30 * 60;

/// 403/429 拒绝往往持续数小时。间隔放大后 5 次尝试覆盖约 4–7 小时，而不是 2 小时。
const REFUSED_RETRY_MULTIPLIER: i64 = 3;

fn prepare_retry_delay_seconds(attempt: i64, error: &anyhow::Error) -> i64 {
    let delay = retry_delay_seconds(attempt);
    if is_youtube_refusal(error) {
        delay * REFUSED_RETRY_MULTIPLIER
    } else {
        delay
    }
}

fn retry_delay_seconds(attempt: i64) -> i64 {
    let jitter = crate::retry::random_jitter_factor();
    // 将首次重试的 [0.5, 1.5] 线性映射到 [1.0, 1.5]。
    let jitter = if attempt == 1 {
        0.75 + jitter / 2.0
    } else {
        jitter
    };
    crate::retry::jittered_backoff(
        Duration::from_secs(RETRY_BASE_SECONDS as u64),
        attempt.clamp(0, 16) as u32,
        jitter,
        Duration::from_secs(RETRY_CAP_SECONDS as u64),
    )
    .as_secs()
    .max(600) as i64
}

/// 并行执行原片下载和文案／字幕。
///
/// 下载失败时立即取消另一侧；反过来，文案或字幕失败时让下载继续完成再返回错误。
/// 成片会被下次重试直接复用，而中途取消会丢掉已下载的部分并整片重下。
async fn join_keeping_download<V, T>(
    download: impl Future<Output = Result<V>>,
    text: impl Future<Output = Result<T>>,
) -> Result<(V, T)> {
    tokio::pin!(download, text);
    tokio::select! {
        video = &mut download => Ok((video?, text.await?)),
        text = &mut text => {
            let video = download.await;
            let text = text?;
            Ok((video?, text))
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PrepareFailureClass {
    GlobalAi,
    DeferredLive,
    PermanentSkip,
    Retryable,
}

fn classify_prepare_failure(error: &anyhow::Error) -> PrepareFailureClass {
    if ai::is_ai_global_fault(error) {
        PrepareFailureClass::GlobalAi
    } else if is_live_content_pending(error) {
        PrepareFailureClass::DeferredLive
    } else if exceeds_duration_limit(error) || is_permanently_unavailable_source(error) {
        PrepareFailureClass::PermanentSkip
    } else {
        PrepareFailureClass::Retryable
    }
}

impl StageGuard {
    fn start(
        db: &Database,
        job_id: &str,
        stage: &str,
        provider: Option<&str>,
        model: Option<&str>,
        thinking: Option<&str>,
    ) -> Result<Self> {
        let id = db.start_stage(job_id, stage, provider, model, thinking)?;
        Ok(Self {
            db: db.clone(),
            id,
            started: Instant::now(),
            finished: false,
        })
    }

    fn id(&self) -> i64 {
        self.id
    }

    /// 从阶段开始至今的挂钟耗时，供没有子进程耗时可用的失败路径使用。
    fn elapsed_ms(&self) -> i64 {
        self.started.elapsed().as_millis() as i64
    }

    fn finish(
        &mut self,
        status: &str,
        duration_ms: i64,
        peak_rss_kib: u64,
        detail: Option<&str>,
    ) -> Result<()> {
        self.finished = true;
        self.db
            .finish_stage(self.id, status, duration_ms, peak_rss_kib, detail)
    }

    /// 以失败收尾并原样返回错误，供 `stage.fail(error)?` 这种单行写法使用。
    fn fail(&mut self, error: anyhow::Error, duration_ms: i64, peak_rss_kib: u64) -> anyhow::Error {
        if let Err(nested) = self.finish(
            "failed",
            duration_ms,
            peak_rss_kib,
            Some(&error.to_string()),
        ) {
            tracing::warn!(stage_id = self.id, error = %nested, "写入阶段失败状态出错");
        }
        error
    }

    /// 以阶段挂钟耗时失败收尾，供没有子进程耗时可用的失败路径使用。
    fn fail_now(&mut self, error: anyhow::Error, peak_rss_kib: u64) -> anyhow::Error {
        let elapsed = self.elapsed_ms();
        self.fail(error, elapsed, peak_rss_kib)
    }
}

impl Drop for StageGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let elapsed = self.elapsed_ms();
        if let Err(error) = self.db.finish_stage(
            self.id,
            "failed",
            elapsed,
            0,
            Some("阶段提前返回，未正常收尾"),
        ) {
            tracing::warn!(stage_id = self.id, error = %error, "兜底关闭阶段行失败");
        }
    }
}

impl Pipeline {
    pub fn new(config: Config, db: Database) -> Self {
        Self::with_ai_circuit_breaker(config, db, AiCircuitBreaker::default())
    }

    pub fn with_ai_circuit_breaker(
        config: Config,
        db: Database,
        ai_circuit_breaker: AiCircuitBreaker,
    ) -> Self {
        Self {
            config,
            db,
            ai_circuit_breaker,
            http: crate::youtube_api::bounded_http_client("y2b-rs/0.1")
                .expect("固定封面 HTTP 客户端配置必须有效"),
            ai_http: ai::http_client(),
            ai_policy: Arc::default(),
            detect_source_lang: false,
        }
    }

    /// 一段文本实际会注入 AI 提示词的词条（原文 → 译名），供 `y2b glossary lookup` 使用。
    pub fn matching_glossary(&self, text: &str) -> Result<Value> {
        Ok(ai_prompt::PromptPolicy::load(&self.config.ai.policy)?
            .glossary(text, &self.db.custom_glossary()?))
    }

    async fn run_with_claim_heartbeat<T, F>(
        &self,
        job_id: &str,
        claim_kind: &str,
        future: F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        tokio::pin!(future);
        let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                result = &mut future => return result,
                _ = heartbeat.tick() => {
                    if !self.db.renew_job_claim(job_id, claim_kind)? {
                        bail!("任务 {job_id} 的 {claim_kind} 领取租约已丢失")
                    }
                }
            }
        }
    }

    pub async fn run_job(&self, job: Job) -> Result<()> {
        let job = self
            .db
            .claim_prepare_job(&job.id)?
            .with_context(|| format!("任务 {} 已被其他执行者领取或尚未到期", job.id))?;
        self.prepare_job(job.clone()).await?;
        let Some(prepared) = self.db.get_job(&job.id)? else {
            bail!("准备完成后任务不存在: {}", job.id)
        };
        if prepared.status == JobStatus::ReadyToUpload {
            self.upload_prepared_job(prepared).await?;
        }
        Ok(())
    }

    /// 开启一个记录 AI provider/model/thinking 的阶段行。
    fn ai_stage(&self, job_id: &str, stage: &str, model: &str) -> Result<StageGuard> {
        StageGuard::start(
            &self.db,
            job_id,
            stage,
            Some(&self.config.ai.provider),
            Some(model),
            Some(&self.config.ai.thinking),
        )
    }

    /// 确定这条视频的字幕源语言：频道显式设置优先，其次是此前为该视频识别并记在
    /// 工作目录里的语言，否则用全局配置并允许在找不到字幕轨时自动识别。
    pub(super) fn for_job(&self, job: &Job) -> Result<Self> {
        let explicit = job
            .channel_id
            .map(|id| self.db.channel(id))
            .transpose()?
            .and_then(|channel| channel.source_lang);
        let work = self.config.runtime.download_dir.join(&job.video_id);
        let detected = explicit
            .is_none()
            .then(|| subtitle_flow::read_detected_source_lang(&work))
            .flatten();
        let mut pipeline = self.clone();
        pipeline.detect_source_lang = explicit.is_none() && detected.is_none();
        pipeline.config.translation.source_lang = match explicit.or(detected) {
            Some(lang) => lang,
            None => crate::config::normalize_source_lang(&self.config.translation.source_lang)?,
        };
        Ok(pipeline)
    }

    pub async fn prepare_job(&self, job: Job) -> Result<()> {
        if !self.db.owns_job_claim(&job.id, PREPARE_CLAIM_KIND)? {
            bail!("任务 {} 没有当前进程持有的准备领取权", job.id)
        }
        let result = self
            .run_with_claim_heartbeat(&job.id, PREPARE_CLAIM_KIND, async {
                self.for_job(&job)?.prepare_job_inner(&job).await
            })
            .await;
        if let Err(e) = &result {
            // 租约已经被其他执行者接管时，旧 worker 只能退出，不能覆盖新状态。
            if !self.db.owns_job_claim(&job.id, PREPARE_CLAIM_KIND)? {
                return result;
            }
            let repair_kind = if e.downcast_ref::<cover::CoverError>().is_some() {
                Some(RepairKind::Cover)
            } else if e.downcast_ref::<YoutubeDownloadError>().is_some() {
                Some(RepairKind::Download)
            } else {
                None
            };
            if let Some(kind) = repair_kind
                && self.db.repair_pending(kind)?
            {
                self.db.defer_claimed_job_retry(
                    &job.id,
                    PREPARE_CLAIM_KIND,
                    JobStatus::RetryWait,
                    &format!("{}诊断中，保留剩余重试次数", kind.label()),
                    300,
                )?;
                return result;
            }
            // 直播内容尚未就绪时保留原任务并定时复查：同一个 video_id 已有任务
            // 后，频道轮询不会重复创建，直接终结会让它永远无法在回放就绪后恢复。
            // 时长超限才是永久终结；401/402 则暂停当前任务并打开进程级熔断。
            let failure_class = classify_prepare_failure(e);
            let global_ai_fault = failure_class == PrepareFailureClass::GlobalAi;
            let deferred_live = failure_class == PrepareFailureClass::DeferredLive;
            if global_ai_fault && self.ai_circuit_breaker.trip() {
                tracing::error!(
                    error = %e,
                    "AI 认证/余额全局故障，已打开熔断并暂停领取新的准备任务"
                );
            }
            let permanent_skip = failure_class == PrepareFailureClass::PermanentSkip;
            let attempt = if permanent_skip || deferred_live || global_ai_fault {
                job.attempt
            } else {
                self.db
                    .increment_claimed_attempt(&job.id, PREPARE_CLAIM_KIND)?
            };
            let status = if global_ai_fault {
                JobStatus::Paused
            } else if deferred_live {
                JobStatus::RetryWait
            } else if permanent_skip {
                JobStatus::DeadLetter
            } else if attempt >= self.config.monitor.max_attempts as i64 {
                self.cleanup_large(&job.id).ok();
                JobStatus::DeadLetter
            } else {
                JobStatus::RetryWait
            };
            let detail = format!("{e:#}");
            if status == JobStatus::RetryWait {
                self.db.defer_claimed_job_retry(
                    &job.id,
                    PREPARE_CLAIM_KIND,
                    status,
                    &detail,
                    if deferred_live {
                        LIVE_RETRY_SECONDS
                    } else {
                        prepare_retry_delay_seconds(attempt, e)
                    },
                )?;
            } else {
                self.db.update_claimed_job_status(
                    &job.id,
                    PREPARE_CLAIM_KIND,
                    status,
                    Some(&detail),
                    true,
                )?;
            }
            self.db.event(
                Some(&job.id),
                if permanent_skip || deferred_live {
                    "info"
                } else {
                    "error"
                },
                &detail,
            )?;
        }
        result
    }

    pub async fn upload_prepared_job(&self, job: Job) -> Result<()> {
        let result = self.upload_prepared_job_inner(&job).await;
        if let Err(error) = &result {
            if upload::is_upload_uncertain(error) {
                self.db.event(
                    Some(&job.id),
                    "warn",
                    &format!("投稿结果不确定，已停止自动重试: {error}"),
                )?;
                return result;
            }
            let attempt = self.db.increment_attempt(&job.id)?;
            let rate_limited = error.to_string().contains("code=21566");
            if rate_limited {
                self.defer_bilibili_submissions(self.config.bilibili.rate_limit_cooldown_seconds)?;
            }
            let detail = error.to_string();
            if attempt >= self.config.monitor.max_attempts as i64 {
                self.db
                    .update_job_status(&job.id, JobStatus::Paused, Some(&detail))?;
            } else {
                self.db.defer_job_retry(
                    &job.id,
                    JobStatus::UploadRetryWait,
                    &detail,
                    retry_delay_seconds(attempt),
                )?;
            }
            self.db.event(Some(&job.id), "error", &detail)?;
        }
        result
    }

    async fn prepare_job_inner(&self, job: &Job) -> Result<()> {
        self.ensure_disk()?;
        if let Some(limit) = self.config.ai.daily_token_limit
            && self.db.ai_tokens_today()? >= limit
        {
            bail!("已达到每日 token 上限 {limit}")
        }
        self.db.set_job_model(
            &job.id,
            &self.config.ai.provider,
            &self.config.ai.model,
            &self.config.ai.thinking,
        )?;
        let mut stage = StageGuard::start(&self.db, &job.id, "metadata", None, None, None)?;
        let monitor = Monitor::new(self.config.clone(), self.db.clone())?;
        // 字幕模式顺带取回字幕轨列表，少一次 yt-dlp 提取，也少一次对 YouTube 的请求。
        let tracks_template = (job.transfer_mode == TransferMode::Translated)
            .then_some(subtitle_flow::SUBTITLE_TRACKS_TEMPLATE);
        let (meta, tracks, peak, duration) =
            match monitor.fetch_metadata_with(&job.url, tracks_template).await {
                Ok(result) => result,
                Err(error) => {
                    // 直播/预约内容不是故障，单独标记为 deferred 便于审计区分。
                    let status = if is_live_content_pending(&error) {
                        "deferred"
                    } else {
                        "failed"
                    };
                    let elapsed = stage.elapsed_ms();
                    stage.finish(status, elapsed, 0, Some(&error.to_string()))?;
                    return Err(note_youtube_failure(
                        &self.db,
                        DownloadStage::Prepare,
                        job.channel_id,
                        &job.video_id,
                        error,
                    )?);
                }
            };
        stage.finish("completed", duration, peak, None)?;
        let published = job.published_at.or_else(|| {
            meta.timestamp
                .and_then(|t| chrono::DateTime::from_timestamp(t, 0))
        });
        if let Some(reason) = self.db.publication_block(&job.video_id, published)? {
            self.db.update_claimed_job_status(
                &job.id,
                PREPARE_CLAIM_KIND,
                JobStatus::Paused,
                Some(reason),
                true,
            )?;
            return Ok(());
        }
        self.db.update_job_metadata(
            &job.id,
            &meta.title,
            meta.is_short(),
            meta.duration,
            meta.width,
            meta.height,
        )?;
        self.db.save_source_metadata(&job.id, &meta)?;
        let work = self.config.runtime.download_dir.join(&meta.id);
        tokio::fs::create_dir_all(&work).await?;
        self.db.update_claimed_job_status(
            &job.id,
            PREPARE_CLAIM_KIND,
            JobStatus::Processing,
            None,
            false,
        )?;
        // 各路径都经过 download_video 的缓存和完整性校验，统一保存原片路径和投稿计划。
        let download = async {
            let video = self.download_video(&job.id, &job.url, &meta, &work).await?;
            // 后续文案或字幕失败时，清理流程也需要知道已下载的原片路径。
            self.db
                .set_job_paths(&job.id, Some(&video.to_string_lossy()))?;
            Ok::<_, anyhow::Error>(video)
        };
        let (video, mode, completion_status) = if self.saved_publication(&job.id)?.is_some() {
            let video = download.await?;
            self.db
                .event(Some(&job.id), "info", "复用已校验的投稿文案")?;
            (video, job.transfer_mode, JobStatus::Completed)
        } else if job.transfer_mode == TransferMode::Direct {
            let (video, _) = join_keeping_download(
                download,
                self.publish_metadata(&job.id, TransferMode::Direct, &meta, None),
            )
            .await?;
            (video, TransferMode::Direct, JobStatus::Completed)
        } else {
            self.validate_subtitle_caches(&job.id, &meta.id, &work)?;
            let (video, subtitle) = join_keeping_download(
                download,
                self.prepare_subtitle_with_provenance(job, &meta, &work, tracks),
            )
            .await?;
            let (mode, status) = if subtitle.is_some() {
                (TransferMode::Translated, JobStatus::Completed)
            } else {
                (
                    TransferMode::Direct,
                    JobStatus::UploadedOriginalPendingSubtitle,
                )
            };
            self.publish_metadata(&job.id, mode, &meta, subtitle.as_deref())
                .await?;
            (video, mode, status)
        };
        let cover = self.download_cover(&job.id, &meta, &work).await?;
        self.db.queue_claimed_prepared_upload(
            &job.id,
            &PreparedUpload::Submission {
                video_path: video.to_string_lossy().into_owned(),
                cover_path: cover.to_string_lossy().into_owned(),
                mode,
                completion_status,
            },
        )?;
        Ok(())
    }

    fn ensure_disk(&self) -> Result<()> {
        let bytes = fs2::available_space(&self.config.runtime.data_dir).with_context(|| {
            format!(
                "读取剩余磁盘空间失败: {}",
                self.config.runtime.data_dir.display()
            )
        })?;
        let gib = bytes / (1024 * 1024 * 1024);
        if gib < self.config.storage.stop_free_gib {
            bail!(
                "剩余磁盘 {gib}GiB，低于停止阈值 {}GiB",
                self.config.storage.stop_free_gib
            )
        }
        if gib < self.config.storage.warn_free_gib {
            tracing::warn!(free_gib = gib, "磁盘空间低");
        }
        Ok(())
    }

    async fn download_video(
        &self,
        job_id: &str,
        url: &str,
        meta: &VideoMetadata,
        work: &Path,
    ) -> Result<PathBuf> {
        let video_id = &meta.id;
        if let Some(p) = find_video(work, video_id) {
            match self
                .validate_downloaded_video(job_id, &p, meta.duration, "video_cache_probe")
                .await
            {
                Ok(()) => return Ok(p),
                Err(error) => {
                    self.db.event(
                        Some(job_id),
                        "warn",
                        &format!("丢弃未通过完整性校验的视频缓存: {error:#}"),
                    )?;
                    remove_raw_video_outputs(work, video_id)?;
                }
            }
        }
        let mut stage = StageGuard::start(&self.db, job_id, "video_download", None, None, None)?;
        let mut output_guard = DownloadOutputGuard::new(work, video_id);
        let format = download_format_selector(
            meta,
            self.config.youtube.max_pixels,
            self.config.youtube.max_fps,
        );
        let configure = |cmd: &mut Command| {
            // 没有最终文件时也可能残留 `.part` 或单独音视频流；从干净目录重下，
            // 避免继续使用曾返回短读/403/503 的分片。
            remove_raw_video_outputs(work, video_id)?;
            cmd.args([
                "--no-playlist",
                "--abort-on-unavailable-fragments",
                "--concurrent-fragments",
                "1",
                "--merge-output-format",
                "mp4",
                "-f",
                &format,
            ]);
            cmd.arg("-o")
                .arg(work.join(format!("{video_id}.raw.%(ext)s")));
            cmd.arg(url);
            Ok(())
        };
        let timeout = Duration::from_secs(7200);
        let out = match run_ytdlp_with_fallback(&self.config.youtube, &self.db, timeout, configure)
            .await
        {
            Ok(out) => out,
            Err(error) => {
                let error = stage.fail_now(error, 0);
                let error = if let Some(job) = self.db.get_job(job_id)? {
                    note_youtube_failure(
                        &self.db,
                        DownloadStage::Prepare,
                        job.channel_id,
                        &job.video_id,
                        error,
                    )?
                } else {
                    error
                };
                return Err(error).context("下载 YouTube 原片失败");
            }
        };
        let Some(path) = find_video(work, video_id) else {
            return Err(
                stage.fail_now(anyhow::anyhow!("yt-dlp 完成但未找到视频"), out.peak_rss_kib)
            );
        };
        if let Err(error) = self
            .validate_downloaded_video(job_id, &path, meta.duration, "video_download_probe")
            .await
        {
            return Err(stage.fail_now(error, out.peak_rss_kib));
        }
        self.db.reset_download_streak(DownloadStage::Prepare)?;
        output_guard.disarm();
        stage.finish(
            "completed",
            out.duration_ms,
            out.peak_rss_kib,
            Some(&path.to_string_lossy()),
        )?;
        Ok(path)
    }

    pub(super) async fn validate_downloaded_video(
        &self,
        job_id: &str,
        path: &Path,
        expected_duration: Option<f64>,
        stage_name: &str,
    ) -> Result<()> {
        let mut stage = StageGuard::start(&self.db, job_id, stage_name, None, None, None)?;
        let mut cmd = Command::new(&self.config.render.ffprobe);
        cmd.args([
            "-v",
            "error",
            "-show_entries",
            "stream=codec_type,width,height:format=duration",
            "-of",
            "json",
        ])
        .arg(path);
        let out = match run_monitored(cmd, Duration::from_secs(60)).await {
            Ok(out) => out,
            Err(error) => return Err(stage.fail_now(error, 0)),
        };
        let probe = match media_from_probe(&out.stdout).and_then(|probe| {
            validate_media(probe, expected_duration, self.config.youtube.max_pixels)?;
            Ok(probe)
        }) {
            Ok(probe) => probe,
            Err(error) => return Err(stage.fail(error, out.duration_ms, out.peak_rss_kib)),
        };
        let detail = match expected_duration {
            Some(expected) => format!(
                "{}; duration={:.3}s; expected={expected:.3}s; drift={:.3}s; dimensions={}x{}",
                path.display(),
                probe.duration,
                (probe.duration - expected).abs(),
                probe.width,
                probe.height
            ),
            None => format!(
                "{}; duration={:.3}s; dimensions={}x{}",
                path.display(),
                probe.duration,
                probe.width,
                probe.height
            ),
        };
        stage.finish(
            "completed",
            out.duration_ms,
            out.peak_rss_kib,
            Some(&detail),
        )?;
        Ok(())
    }

    fn after_upload(&self, job_id: &str) -> Result<()> {
        if self.config.storage.delete_large_after_upload {
            self.cleanup_large(job_id)?;
            self.db
                .event(Some(job_id), "info", "上传成功，已清理大型视频文件")?;
        }
        Ok(())
    }

    fn cleanup_large(&self, job_id: &str) -> Result<()> {
        let (raw, _, _) = self.db.job_paths(job_id)?;
        if let Some(raw) = raw {
            let path = PathBuf::from(raw);
            if path.exists() {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::NewJob;

    #[test]
    fn failed_download_guard_removes_only_raw_video_outputs() {
        let temp = tempfile::tempdir().unwrap();
        let video_id = "cancelled-video";
        let final_video = temp.path().join(format!("{video_id}.raw.mp4"));
        let fragment = temp
            .path()
            .join(format!("{video_id}.raw.mp4.part-Frag33.part"));
        let subtitle = temp.path().join(format!("{video_id}.en.vtt"));
        std::fs::write(&final_video, vec![1; 2048]).unwrap();
        std::fs::write(&fragment, vec![1; 2048]).unwrap();
        std::fs::write(&subtitle, "WEBVTT\n").unwrap();

        {
            let _guard = DownloadOutputGuard::new(temp.path(), video_id);
        }
        assert!(!final_video.exists());
        assert!(!fragment.exists());
        assert!(subtitle.exists());

        std::fs::write(&final_video, vec![1; 2048]).unwrap();
        {
            let mut guard = DownloadOutputGuard::new(temp.path(), video_id);
            guard.disarm();
        }
        assert!(final_video.exists());
    }

    #[test]
    fn ai_circuit_breaker_stays_open_after_first_trip() {
        let breaker = AiCircuitBreaker::default();
        let shared = breaker.clone();
        assert!(!breaker.is_open());
        assert!(breaker.trip());
        assert!(shared.is_open());
        assert!(!shared.trip());
    }

    #[test]
    fn global_ai_fault_is_non_retryable_prepare_failure() {
        let error = ai::provider_error(
            402,
            &serde_json::json!({"error":{"message":"Insufficient Balance"}}),
            "fixture-key",
        );
        assert_eq!(
            classify_prepare_failure(&error),
            PrepareFailureClass::GlobalAi
        );
    }

    #[test]
    fn live_content_is_deferred_but_duration_limit_is_permanent() {
        assert_eq!(
            classify_prepare_failure(&anyhow::anyhow!("直播内容尚未就绪，暂不处理: post_live")),
            PrepareFailureClass::DeferredLive
        );
        assert_eq!(
            classify_prepare_failure(&anyhow::anyhow!("视频时长超过上限: 7201s > 7200s")),
            PrepareFailureClass::PermanentSkip
        );
    }

    #[test]
    fn removed_or_members_only_video_is_permanent_but_transient_network_errors_retry() {
        for message in [
            "ERROR: [youtube] abc: Video unavailable. This video has been removed by the uploader",
            "ERROR: [youtube] abc: Join this channel to get access to members-only content like this video, and other exclusive perks.",
            "ERROR: [youtube] abc: This video is available to this channel's members on level: Fan (or any higher level).",
        ] {
            let error = anyhow::anyhow!(message).context("子进程退出码 Some(1)");
            assert!(is_permanently_unavailable_source(&error));
            assert_eq!(
                classify_prepare_failure(&error),
                PrepareFailureClass::PermanentSkip
            );
        }

        let timeout = anyhow::anyhow!("ERROR: [youtube] abc: timed out while downloading");
        assert!(!is_permanently_unavailable_source(&timeout));
        assert_eq!(
            classify_prepare_failure(&timeout),
            PrepareFailureClass::Retryable
        );
    }

    /// 账号客户端下载到一半返回 `$ACCOUNT_ERROR`；免登录客户端按 `anonymous` 执行。
    fn refusing_ytdlp(root: &Path, account_error: &str, anonymous: &str) -> Pipeline {
        use std::os::unix::fs::PermissionsExt;
        let script = |name: &str, body: String| {
            let path = root.join(name);
            fs::write(&path, body).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
            path.to_string_lossy().into_owned()
        };
        let mut config = Config::default();
        config.runtime.download_dir = root.join("downloads");
        config.youtube.cookies = root.join("cookies.txt");
        fs::write(&config.youtube.cookies, "cookies").unwrap();
        config.youtube.yt_dlp = script(
            "yt-dlp",
            format!(
                r#"#!/bin/sh
printf '%s\n' "$*" >> '{log}'
args="$*"
while [ $# -gt 0 ]; do
  case "$1" in -o) out=$(printf %s "$2" | sed 's/%(ext)s/mp4/'); shift ;; esac
  shift
done
case "$args" in
  *web_creator*) echo partial > "$out.part"; echo '{account_error}' >&2; exit 1 ;;
esac
{anonymous}
"#,
                log = root.join("calls").display()
            ),
        );
        config.render.ffprobe = script(
            "ffprobe",
            r#"#!/bin/sh
echo '{"format":{"duration":"120"},"streams":[{"codec_type":"video","width":1920,"height":1080},{"codec_type":"audio"}]}'
"#
            .into(),
        );
        Pipeline::new(config, Database::open(&root.join("state.db")).unwrap())
    }

    async fn download_with(pipeline: &Pipeline) -> Result<PathBuf> {
        let meta = testing::metadata();
        let work = pipeline.config.runtime.download_dir.join(&meta.id);
        fs::create_dir_all(&work).unwrap();
        let id = pipeline
            .db
            .create_job(crate::db::NewJob {
                channel_id: None,
                video_id: &meta.id,
                url: &meta.url,
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })?
            .unwrap();
        pipeline.download_video(&id, &meta.url, &meta, &work).await
    }

    #[tokio::test]
    async fn failed_text_keeps_the_download_but_failed_download_cancels_text() {
        use std::cell::Cell;
        let finished = Cell::new(false);
        let slow = async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            finished.set(true);
            Ok(())
        };
        let error = join_keeping_download(slow, async { Err::<(), _>(anyhow::anyhow!("text")) })
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "text");
        assert!(finished.get());

        let error = join_keeping_download(
            async { Err::<(), _>(anyhow::anyhow!("download")) },
            std::future::pending::<Result<()>>(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "download");
    }

    /// 从领取到 `ready_to_upload` 的完整准备流程：字幕轨列表随元数据一起取回，
    /// 每条视频只运行三次 yt-dlp（元数据、原片、字幕）。
    #[tokio::test]
    async fn translated_job_lists_subtitle_tracks_with_the_metadata() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let script = |name: &str, body: String| {
            let path = root.join(name);
            fs::write(&path, format!("#!/bin/sh\n{body}")).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
            path.to_string_lossy().into_owned()
        };
        let covers = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cover_url = format!("http://{}/cover", covers.local_addr().unwrap());
        let router =
            axum::Router::new().route("/cover", axum::routing::get(|| async { "thumbnail" }));
        tokio::spawn(async move { axum::serve(covers, router).await });

        let mut config = Config::default();
        config.runtime.data_dir = root.into();
        config.runtime.download_dir = root.join("downloads");
        config.storage.stop_free_gib = 0;
        config.youtube.yt_dlp = script(
            "yt-dlp",
            format!(
                r#"echo "$*" >> '{log}'
case "$*" in
  *--print*)
    echo '{{"id":"translate01","title":"Ranked","duration":120,"thumbnail":"{cover_url}","live_status":"not_live"}}'
    echo '{{"subtitles":{{}},"automatic_captions":{{"en":[{{"url":"https://y/api/timedtext?lang=en"}}]}}}}'
    exit 0 ;;
esac
while [ $# -gt 0 ]; do case "$1" in -o) out="$2"; shift ;; esac; shift; done
case "$out" in
  *language*) printf 'WEBVTT\n\n00:00:01.000 --> 00:00:03.000\nHello\n' > "$(printf %s "$out" | sed 's/%(language)s.%(ext)s/en.vtt/')" ;;
  *) head -c 2048 /dev/zero > "$(printf %s "$out" | sed 's/%(ext)s/mp4/')" ;;
esac
"#,
                log = root.join("calls").display()
            ),
        );
        config.render.ffprobe = script(
            "ffprobe",
            r#"echo '{"format":{"duration":"120"},"streams":[{"codec_type":"video","width":1920,"height":1080},{"codec_type":"audio"}]}'"#.into(),
        );
        config.render.ffmpeg = script(
            "ffmpeg",
            "for out do :; done\nprintf '\\377\\330\\377JPEG' > \"$out\"\n".into(),
        );
        testing::mock_ai(&mut config, root, |request| {
            let payload: Value =
                serde_json::from_str(request["messages"][1]["content"].as_str().unwrap()).unwrap();
            let reply = match payload["task"].as_str().unwrap() {
                "segment" => serde_json::json!({"ranges":[{"start":0,"end":0}]}),
                "translate" => serde_json::json!({"translations":[{"i":0,"text":"你好"}]}),
                _ => serde_json::json!({"title":"排位赛","dynamic":"一场精彩的排位对局。"}),
            };
            (axum::http::StatusCode::OK, testing::completion(reply))
        })
        .await;
        let db = Database::open(&root.join("state.db")).unwrap();
        let id = db
            .create_job(NewJob {
                channel_id: None,
                video_id: "translate01",
                url: "https://www.youtube.com/watch?v=translate01",
                title: None,
                published: Some(chrono::Utc::now()),
                updated: None,
                transfer_mode: TransferMode::Translated,
            })
            .unwrap()
            .unwrap();
        let job = db.claim_next_prepare_job().unwrap().unwrap();
        Pipeline::new(config, db.clone())
            .prepare_job(job)
            .await
            .unwrap();
        let job = db.get_job(&id).unwrap().unwrap();
        assert_eq!(job.status, JobStatus::ReadyToUpload);
        assert!(matches!(
            db.prepared_upload(&id).unwrap().unwrap(),
            PreparedUpload::Submission {
                mode: TransferMode::Translated,
                ..
            }
        ));
        let calls = fs::read_to_string(root.join("calls")).unwrap();
        assert_eq!(calls.lines().count(), 3, "{calls}");
    }

    const MEDIA_403: &str = "ERROR: unable to download video data: HTTP Error 403: Forbidden";

    #[tokio::test]
    async fn refused_media_is_downloaded_again_without_cookies_from_a_clean_directory() {
        let root = tempfile::tempdir().unwrap();
        let pipeline = refusing_ytdlp(
            root.path(),
            MEDIA_403,
            r#"[ -e "$out.part" ] && exit 9; head -c 2048 /dev/zero > "$out""#,
        );
        let video = download_with(&pipeline).await.unwrap();
        assert!(video.ends_with("video.raw.mp4"));
        let calls = fs::read_to_string(root.path().join("calls")).unwrap();
        let calls = calls.lines().collect::<Vec<_>>();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].contains("--cookies"));
        assert!(!calls[1].contains("--cookies") && !calls[1].contains("--extractor-args"));
        // 除客户端参数外，两次请求的格式、输出和地址完全一致。
        let tail = |call: &str| call[call.find("--no-playlist").unwrap()..].to_owned();
        assert_eq!(tail(calls[0]), tail(calls[1]));
    }

    #[tokio::test]
    async fn failed_fallback_keeps_the_account_error_and_waits_longer() {
        let root = tempfile::tempdir().unwrap();
        let pipeline = refusing_ytdlp(
            root.path(),
            MEDIA_403,
            "echo 'ERROR: [youtube] video: Private video' >&2; exit 1",
        );
        let error = download_with(&pipeline).await.unwrap_err();
        assert_eq!(
            classify_prepare_failure(&error),
            PrepareFailureClass::Retryable
        );
        assert!(is_youtube_refusal(&error));
        assert!(format!("{error:#}").contains("HTTP Error 403"));
        for attempt in 1..5 {
            assert!(prepare_retry_delay_seconds(attempt, &error) >= 1800);
            assert!(prepare_retry_delay_seconds(attempt, &anyhow::anyhow!("timeout")) <= 3600);
        }
    }

    #[tokio::test]
    async fn other_download_errors_do_not_switch_client() {
        let root = tempfile::tempdir().unwrap();
        let pipeline = refusing_ytdlp(root.path(), "ERROR: [youtube] video: Private video", "");
        let error = download_with(&pipeline).await.unwrap_err();
        assert!(!is_youtube_refusal(&error));
        let calls = fs::read_to_string(root.path().join("calls")).unwrap();
        assert_eq!(calls.lines().count(), 1);
    }

    #[tokio::test]
    async fn failed_cover_conversion_is_not_reused() {
        use std::os::unix::fs::PermissionsExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("fail-once");
        std::fs::write(&marker, "1").unwrap();
        let ffmpeg = directory.path().join("ffmpeg");
        std::fs::write(
            &ffmpeg,
            format!(
                "#!/bin/sh\nout=\"\"\nfor arg in \"$@\"; do out=\"$arg\"; done\ncase \" $* \" in *' -c:v mjpeg '*' -f image2 '*) ;; *) exit 42;; esac\nif [ -f '{}' ]; then\n  rm -f '{}'\n  printf 'BAD' > \"$out\"\n  exit 1\nfi\nprintf '\\377\\330\\377JPEGOK' > \"$out\"\nexit 0\n",
                marker.display(),
                marker.display()
            ),
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&ffmpeg).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&ffmpeg, permissions).unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 2048];
                let _ = socket.read(&mut request).await.unwrap();
                let body = "thumbnail-bytes";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });

        let db = Database::open(&directory.path().join("state.db")).unwrap();
        let job_id = db
            .create_job(NewJob {
                channel_id: None,
                video_id: "covervid001",
                url: "https://youtu.be/covervid001",
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap();
        let mut meta = crate::pipeline::testing::metadata();
        meta.id = "covervid001".into();
        meta.thumbnail_url = Some(format!("http://{address}/thumb.jpg"));
        let mut config = Config::default();
        config.render.ffmpeg = ffmpeg.to_string_lossy().into_owned();
        let pipeline = Pipeline::new(config, db);
        let work = directory.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let error = pipeline
            .download_cover(&job_id, &meta, &work)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("封面"), "{error}");
        let cover = work.join("covervid001.youtube-cover.jpg");
        assert!(!cover.exists());
        assert_eq!(std::fs::read_dir(&work).unwrap().count(), 0);
        assert_eq!(
            std::fs::read(
                pipeline
                    .download_cover(&job_id, &meta, &work)
                    .await
                    .unwrap()
            )
            .unwrap(),
            b"\xff\xd8\xffJPEGOK"
        );
    }

    #[test]
    fn downloaded_video_probe_rejects_incomplete_media() {
        let output = r#"{"streams":[{"codec_type":"video","width":1920,"height":1080},{"codec_type":"audio"}],"format":{"duration":"1493.947000"}}"#;
        let probe = media_from_probe(output).unwrap();
        validate_media(probe, Some(1494.0), 2_073_600).unwrap();

        let error = validate_video_duration(1439.0, Some(1494.0)).unwrap_err();
        assert!(error.to_string().contains("相差 55.000s"));
        assert!(media_from_probe(r#"{"streams":[],"format":{"duration":"1"}}"#).is_err());
        assert!(
            media_from_probe(
                r#"{"streams":[{"codec_type":"video","width":1920,"height":1080}],"format":{"duration":"1"}}"#
            )
            .unwrap_err()
            .to_string()
            .contains("音频流")
        );
        assert!(
            media_from_probe(
                r#"{"streams":[{"codec_type":"video","width":0,"height":1080},{"codec_type":"audio"}],"format":{"duration":"1"}}"#
            )
            .unwrap_err()
            .to_string()
            .contains("width/height")
        );
        assert!(
            media_from_probe(r#"{"streams":[{"codec_type":"audio"}],"format":{"duration":"1"}}"#)
                .is_err()
        );
        assert!(media_from_probe(r#"{"streams":[],"format":{}}"#).is_err());
    }
}
