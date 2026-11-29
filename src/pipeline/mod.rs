//! 流水线编排：任务准备、原片/封面下载和投稿收尾。
//!
//! 具体环节分散在子模块中：`ai` 负责 DeepSeek HTTP 调用与 token 估算，`subtitle_flow`
//! 负责字幕获取/分句/翻译，`publication` 负责投稿元数据，`upload` 负责 biliup
//! 与投稿窗口，`cc` 负责中文 CC 字幕补交。
use crate::config::Config;
use crate::db::download_repair::DownloadStage;
use crate::db::{Database, PREPARE_CLAIM_KIND};
use crate::model::{Job, JobStatus, PreparedUpload, TransferMode, VideoMetadata};
use crate::monitor::{Monitor, exceeds_duration_limit, is_live_content_pending, ytdlp_command};
use crate::monitor::{
    YoutubeDownloadError, is_permanently_unavailable_source, note_youtube_failure,
};
use crate::process::run_monitored;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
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
mod publication;
mod subtitle_flow;
mod upload;

pub(crate) use ai::read_api_key;
pub use cc::{CC_INITIAL_DELAY_SECONDS, CC_MAX_ATTEMPTS};
pub use upload::NEXT_BILIBILI_SUBMIT_AT;

/// YouTube 的整数秒元数据与容器时长会有轻微舍入差异；超过这个范围通常意味着
/// HLS 分片被跳过或合并出的文件不完整。
const MAX_VIDEO_DURATION_DRIFT_SECONDS: f64 = 3.0;
const COVER_RESPONSE_BODY_LIMIT: usize = 8 * 1024 * 1024;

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
        let width = stream["width"]
            .as_u64()
            .or_else(|| stream["width"].as_str()?.parse().ok())?;
        let height = stream["height"]
            .as_u64()
            .or_else(|| stream["height"].as_str()?.parse().ok())?;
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

async fn try_join_branches<A, B, FA, FB>(left: FA, right: FB) -> Result<(A, B)>
where
    FA: Future<Output = Result<A>>,
    FB: Future<Output = Result<B>>,
{
    tokio::try_join!(left, right)
}

fn requires_translated_pipeline(mode: TransferMode) -> bool {
    mode == TransferMode::Translated
}

const TRANSLATION_CACHE_PROVENANCE_SCHEMA: u32 = 1;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct TranslationCacheProvenance {
    schema: u32,
    video_id: String,
    source_lang: String,
    target_lang: String,
    provider: String,
    model: String,
    thinking: String,
    policy_path: String,
    policy_sha256: Option<String>,
}

fn translation_cache_paths(work: &Path, video_id: &str, lang: &str) -> (PathBuf, PathBuf, PathBuf) {
    let segmented = work.join(format!("{video_id}.{lang}.segmented.json"));
    let translated = work.join(format!("{video_id}.{lang}-zh-CN.translated.json"));
    let provenance = work.join(format!(
        "{video_id}.{lang}-zh-CN.translated.provenance.json"
    ));
    (segmented, translated, provenance)
}

fn expected_translation_provenance(config: &Config, video_id: &str) -> TranslationCacheProvenance {
    use sha2::{Digest, Sha256};

    let policy_sha256 = fs::read(&config.ai.policy)
        .ok()
        .map(|content| hex::encode(Sha256::digest(content)));
    TranslationCacheProvenance {
        schema: TRANSLATION_CACHE_PROVENANCE_SCHEMA,
        video_id: video_id.to_string(),
        source_lang: config.translation.source_lang.clone(),
        target_lang: config.translation.target_lang.clone(),
        provider: config.ai.provider.clone(),
        model: config.ai.translation_model.clone(),
        thinking: config.ai.thinking.clone(),
        policy_path: config.ai.policy.to_string_lossy().into_owned(),
        policy_sha256,
    }
}

fn write_translation_provenance(
    path: &Path,
    provenance: &TranslationCacheProvenance,
) -> Result<()> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("translation.provenance.json");
    let temporary = path.with_file_name(format!(".{name}.{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        fs::write(&temporary, serde_json::to_vec_pretty(provenance)?)?;
        fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn validate_translation_cache(config: &Config, video_id: &str, work: &Path) -> Result<()> {
    let (segmented, translated, provenance_path) =
        translation_cache_paths(work, video_id, &config.translation.source_lang);
    let source =
        subtitle_flow::load_segmented_cache(&segmented)?.context("翻译缓存缺少有效分句来源")?;
    let provenance: TranslationCacheProvenance =
        serde_json::from_slice(&fs::read(&provenance_path).with_context(|| {
            format!(
                "读取翻译缓存 provenance 失败: {}",
                provenance_path.display()
            )
        })?)
        .context("翻译缓存 provenance 不是有效 JSON")?;
    let expected = expected_translation_provenance(config, video_id);
    if provenance.source_lang != expected.source_lang
        || provenance.target_lang != expected.target_lang
    {
        bail!(
            "翻译缓存语言对 {}->{} 与当前 {}->{} 不匹配",
            provenance.source_lang,
            provenance.target_lang,
            expected.source_lang,
            expected.target_lang
        )
    }
    if provenance != expected {
        bail!("翻译缓存 provenance 与当前视频、模型或策略不匹配")
    }
    subtitle_flow::load_translation_checkpoint(&translated, &source)?
        .context("翻译缓存文件不存在")?;
    Ok(())
}

fn quarantine_cache(path: &Path) -> Result<Option<PathBuf>> {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("cache");
    let quarantined = path.with_file_name(format!("{name}.corrupt-{}", uuid::Uuid::new_v4()));
    fs::rename(path, &quarantined)
        .with_context(|| format!("隔离损坏缓存失败: {}", path.display()))?;
    Ok(Some(quarantined))
}

fn quarantine_invalid_vtt_caches(work: &Path, video_id: &str, lang: &str) -> Result<Vec<PathBuf>> {
    let mut quarantined = Vec::new();
    while let Some(path) = subtitle_flow::pick_subtitle_file(work, video_id, lang)? {
        if crate::subtitle::parse_vtt(&path).is_ok() {
            break;
        }
        if let Some(path) = quarantine_cache(&path)? {
            quarantined.push(path);
        }
    }
    Ok(quarantined)
}

/// 首次失败在 10–15 分钟后重试，保留旧的 10 分钟下限。
/// 后续重试的基准时间逐次翻倍，至多 1 小时；到达上限后仍向下抖动。
const RETRY_BASE_SECONDS: i64 = 300;
const RETRY_CAP_SECONDS: i64 = 3600;
/// 已入队的直播/预约每 30 分钟复查一次，直到完整回放可用。
const LIVE_RETRY_SECONDS: i64 = 30 * 60;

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
        }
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

    fn for_channel(&self, channel: Option<i64>) -> Result<Self> {
        let mut pipeline = self.clone();
        pipeline.config.translation.source_lang = self
            .db
            .effective_source_lang(channel, &self.config.translation.source_lang)?;
        Ok(pipeline)
    }

    pub async fn prepare_job(&self, job: Job) -> Result<()> {
        if !self.db.owns_job_claim(&job.id, PREPARE_CLAIM_KIND)? {
            bail!("任务 {} 没有当前进程持有的准备领取权", job.id)
        }
        let result = self
            .run_with_claim_heartbeat(&job.id, PREPARE_CLAIM_KIND, async {
                self.for_channel(job.channel_id)?
                    .prepare_job_inner(&job)
                    .await
            })
            .await;
        if let Err(e) = &result {
            // 租约已经被其他执行者接管时，旧 worker 只能退出，不能覆盖新状态。
            if !self.db.owns_job_claim(&job.id, PREPARE_CLAIM_KIND)? {
                return result;
            }
            if e.downcast_ref::<YoutubeDownloadError>().is_some()
                && self.db.download_repair_pending()?
            {
                self.db.defer_claimed_job_retry(
                    &job.id,
                    PREPARE_CLAIM_KIND,
                    JobStatus::RetryWait,
                    "下载诊断中，保留剩余重试次数",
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
                        retry_delay_seconds(attempt)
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
            let rate_limited = error.to_string().contains("21566");
            if rate_limited {
                self.defer_bilibili_submissions(self.config.bilibili.rate_limit_cooldown_seconds)?;
            }
            let status = if attempt >= self.config.monitor.max_attempts as i64 {
                JobStatus::Paused
            } else {
                JobStatus::UploadRetryWait
            };
            if status == JobStatus::UploadRetryWait {
                self.db.defer_job_retry(
                    &job.id,
                    status,
                    &error.to_string(),
                    retry_delay_seconds(attempt),
                )?;
            } else {
                self.db
                    .update_job_status(&job.id, status, Some(&error.to_string()))?;
            }
            self.db.event(Some(&job.id), "error", &error.to_string())?;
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
        let (meta, peak, duration) = match monitor.fetch_metadata(&job.url).await {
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
        if !requires_translated_pipeline(job.transfer_mode) {
            return self.run_direct(job, &meta, &work).await;
        }

        // 投稿失败重试（如 21566 冷却）：发布元数据已存在且能通过同一套校验时，
        // 复用完整原片和翻译缓存，跳过重复翻译。无法修复的旧文案不走这条捷径。
        // 仍须经过 download_video 的时长校验；此前只检查文件名存在，会把
        // yt-dlp 跳过 HLS 分片后生成的残片直接上传。
        let reusable_metadata = self
            .db
            .publication_metadata(&job.id)?
            .as_ref()
            .map(publication::accept_saved_publication)
            .transpose()?
            .flatten();
        if let Some(metadata) = reusable_metadata {
            let video = self.download_video(&job.id, &job.url, &meta, &work).await?;
            if metadata
                != self
                    .db
                    .publication_metadata(&job.id)?
                    .context("复用投稿文案时记录消失")?
            {
                self.db.save_publication_metadata(&job.id, &metadata)?;
            }
            self.db.event(
                Some(&job.id),
                "info",
                "检测到已下载原片，跳过字幕翻译并重试投稿",
            )?;
            self.db
                .set_job_paths(&job.id, Some(&video.to_string_lossy()))?;
            let cover = self.download_cover(&job.id, &meta, &work).await?;
            self.db.queue_claimed_prepared_upload(
                &job.id,
                &PreparedUpload::Submission {
                    video_path: video.to_string_lossy().into_owned(),
                    cover_path: cover.to_string_lossy().into_owned(),
                    mode: TransferMode::Translated,
                    completion_status: JobStatus::Completed,
                },
            )?;
            return Ok(());
        }

        self.validate_subtitle_caches(&job.id, &meta.id, &work)?;
        let video_fut = self.download_video(&job.id, &job.url, &meta, &work);
        let subtitle_fut = async {
            let result = self
                .prepare_translated_subtitle(job, &meta, &work, true)
                .await;
            let (_, translated, provenance_path) =
                translation_cache_paths(&work, &meta.id, &self.config.translation.source_lang);
            if translated.exists() {
                let provenance = expected_translation_provenance(&self.config, &meta.id);
                if let Err(error) = write_translation_provenance(&provenance_path, &provenance) {
                    if result.is_ok() {
                        return Err(error).context("写入翻译缓存 provenance 失败");
                    }
                    tracing::warn!(error = %error, "写入失败任务的翻译缓存 provenance 失败");
                }
            }
            result
        };
        let (video, subtitle) = try_join_branches(video_fut, subtitle_fut).await?;
        self.db
            .set_job_paths(&job.id, Some(&video.to_string_lossy()))?;
        let Some(subtitle) = subtitle else {
            // 无字幕时直传原片：之后用 `y2b subtitle` 命令补 CC 字幕。
            self.publish_metadata(&job.id, TransferMode::Direct, &meta, None)
                .await?;
            return self
                .prepare_direct_upload(
                    job,
                    &meta,
                    &video,
                    JobStatus::UploadedOriginalPendingSubtitle,
                )
                .await;
        };
        self.publish_metadata(&job.id, TransferMode::Translated, &meta, Some(&subtitle))
            .await?;
        let prepared = {
            let cover = self.download_cover(&job.id, &meta, &work).await?;
            PreparedUpload::Submission {
                video_path: video.to_string_lossy().into_owned(),
                cover_path: cover.to_string_lossy().into_owned(),
                mode: TransferMode::Translated,
                completion_status: JobStatus::Completed,
            }
        };
        self.db.queue_claimed_prepared_upload(&job.id, &prepared)?;
        Ok(())
    }

    async fn run_direct(&self, job: &Job, meta: &VideoMetadata, work: &Path) -> Result<()> {
        let video_fut = self.download_video(&job.id, &job.url, meta, work);
        let metadata_fut = self.publish_metadata(&job.id, TransferMode::Direct, meta, None);
        let (video, _) = try_join_branches(video_fut, metadata_fut).await?;
        self.db
            .set_job_paths(&job.id, Some(&video.to_string_lossy()))?;
        self.prepare_direct_upload(job, meta, &video, JobStatus::Completed)
            .await
    }

    async fn prepare_direct_upload(
        &self,
        job: &Job,
        meta: &VideoMetadata,
        video: &Path,
        completion_status: JobStatus,
    ) -> Result<()> {
        let work = video.parent().context("视频文件没有工作目录")?;
        let cover = self.download_cover(&job.id, meta, work).await?;
        self.db.queue_claimed_prepared_upload(
            &job.id,
            &PreparedUpload::Submission {
                video_path: video.to_string_lossy().into_owned(),
                cover_path: cover.to_string_lossy().into_owned(),
                mode: TransferMode::Direct,
                completion_status,
            },
        )?;
        Ok(())
    }

    async fn download_cover(
        &self,
        job_id: &str,
        meta: &VideoMetadata,
        work: &Path,
    ) -> Result<PathBuf> {
        let cover = work.join(format!("{}.youtube-cover.jpg", meta.id));
        if cover.is_file() && cover.metadata().is_ok_and(|metadata| metadata.len() > 0) {
            return Ok(cover);
        }
        let thumbnail_url = meta
            .thumbnail_url
            .as_deref()
            .context("YouTube 元数据缺少封面 URL")?;
        let mut stage = StageGuard::start(&self.db, job_id, "cover_download", None, None, None)?;
        let source = work.join(format!("{}.youtube-cover.source", meta.id));
        let partial = work.join(format!("{}.youtube-cover.jpg.partial", meta.id));
        let result = async {
            let response = self
                .http
                .get(thumbnail_url)
                .send()
                .await?
                .error_for_status()?;
            let bytes = crate::youtube_api::read_response_body(response, COVER_RESPONSE_BODY_LIMIT)
                .await
                .context("读取 YouTube 封面失败")?;
            if bytes.is_empty() {
                bail!("YouTube 封面为空")
            }
            tokio::fs::write(&source, bytes).await?;
            let _ = tokio::fs::remove_file(&partial).await;
            let mut cmd = Command::new(&self.config.render.ffmpeg);
            cmd.arg("-y")
                .arg("-i")
                .arg(&source)
                .args(["-frames:v", "1", "-q:v", "2", "-update", "1"])
                .arg(&partial);
            let output = run_monitored(cmd, Duration::from_secs(120)).await?;
            if !partial.is_file() || !partial.metadata().is_ok_and(|metadata| metadata.len() > 0) {
                bail!("FFmpeg 未生成 YouTube 封面")
            }
            tokio::fs::rename(&partial, &cover)
                .await
                .context("替换 YouTube 封面失败")?;
            Ok::<u64, anyhow::Error>(output.peak_rss_kib)
        }
        .await;
        if let Err(error) = tokio::fs::remove_file(&source).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "清理临时封面失败");
        }
        if result.is_err()
            && let Err(error) = tokio::fs::remove_file(&partial).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "清理失败的封面残片失败");
        }
        let duration_ms = stage.elapsed_ms();
        match result {
            Ok(peak_rss_kib) => {
                stage.finish("completed", duration_ms, peak_rss_kib, Some(thumbnail_url))?;
                Ok(cover)
            }
            Err(error) => Err(stage.fail(error, duration_ms, 0)).context("下载 YouTube 封面失败"),
        }
    }

    fn validate_subtitle_caches(&self, job_id: &str, video_id: &str, work: &Path) -> Result<()> {
        for quarantined in
            quarantine_invalid_vtt_caches(work, video_id, &self.config.translation.source_lang)?
        {
            self.db.event(
                Some(job_id),
                "warn",
                &format!("原始 VTT 缓存损坏，已隔离: {}", quarantined.display()),
            )?;
        }

        let (segmented, translated, provenance) =
            translation_cache_paths(work, video_id, &self.config.translation.source_lang);
        if segmented.exists()
            && let Err(error) = subtitle_flow::load_segmented_cache(&segmented)
        {
            quarantine_cache(&segmented)?;
            quarantine_cache(&translated)?;
            quarantine_cache(&provenance)?;
            self.db.event(
                Some(job_id),
                "warn",
                &format!("分句缓存损坏，已连同翻译缓存隔离: {error:#}"),
            )?;
            return Ok(());
        }
        if translated.exists()
            && let Err(error) = validate_translation_cache(&self.config, video_id, work)
        {
            quarantine_cache(&translated)?;
            quarantine_cache(&provenance)?;
            self.db.event(
                Some(job_id),
                "warn",
                &format!("翻译缓存不完整或 provenance 失配，已隔离: {error:#}"),
            )?;
        } else if !translated.exists() && provenance.exists() {
            quarantine_cache(&provenance)?;
        }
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
        // 没有最终文件时也可能残留 `.part` 或单独音视频流；从干净目录重下，
        // 避免继续使用曾返回短读/503 的分片。
        remove_raw_video_outputs(work, video_id)?;
        let mut stage = StageGuard::start(&self.db, job_id, "video_download", None, None, None)?;
        let mut output_guard = DownloadOutputGuard::new(work, video_id);
        let mut cmd = ytdlp_command(&self.config.youtube, &self.db)?;
        let format = download_format_selector(
            meta,
            self.config.youtube.max_pixels,
            self.config.youtube.max_fps,
        );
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
        let out = match run_monitored(cmd, Duration::from_secs(7200)).await {
            Ok(out) => out,
            Err(error) => {
                let elapsed = stage.elapsed_ms();
                let error = stage.fail(error, elapsed, 0);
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
            let elapsed = stage.elapsed_ms();
            return Err(stage.fail(
                anyhow::anyhow!("yt-dlp 完成但未找到视频"),
                elapsed,
                out.peak_rss_kib,
            ));
        };
        if let Err(error) = self
            .validate_downloaded_video(job_id, &path, meta.duration, "video_download_probe")
            .await
        {
            let elapsed = stage.elapsed_ms();
            return Err(stage.fail(error, elapsed, out.peak_rss_kib));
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
            Err(error) => {
                let elapsed = stage.elapsed_ms();
                return Err(stage.fail(error, elapsed, 0));
            }
        };
        let probe = match media_from_probe(&out.stdout).and_then(|probe| {
            validate_media(probe, expected_duration, self.config.youtube.max_pixels)?;
            Ok(probe)
        }) {
            Ok(probe) => probe,
            Err(error) => {
                return Err(stage.fail(error, out.duration_ms, out.peak_rss_kib));
            }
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

    fn after_upload(&self, job_id: &str, raw: Option<&Path>) -> Result<()> {
        if self.config.storage.delete_large_after_upload {
            if let Some(path) = raw.filter(|p| p.exists()) {
                fs::remove_file(path)?;
            }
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
    use crate::pipeline::testing::{cue, metadata};
    use std::sync::Arc;
    use tokio::sync::Barrier;

    #[test]
    fn download_selector_prioritizes_the_video_orientation() {
        let landscape = metadata();
        let landscape_selector = download_format_selector(&landscape, 2_073_600, 60.0);
        assert!(
            landscape_selector
                .split('/')
                .next()
                .unwrap()
                .contains("[width<=1920][height<=1080]")
        );

        let mut vertical = metadata();
        vertical.url = "https://www.youtube.com/shorts/video".into();
        vertical.width = Some(1080);
        vertical.height = Some(1920);
        let vertical_selector = download_format_selector(&vertical, 2_073_600, 60.0);
        assert!(
            vertical_selector
                .split('/')
                .next()
                .unwrap()
                .contains("[width<=1080][height<=1920]")
        );
    }

    #[test]
    fn find_video_ignores_ytdlp_parts_and_format_fragments() {
        let temp = tempfile::tempdir().unwrap();
        let video_id = "partial-video";
        std::fs::write(
            temp.path().join(format!("{video_id}.raw.f299.mp4.part")),
            vec![1; 2048],
        )
        .unwrap();
        std::fs::write(
            temp.path().join(format!("{video_id}.raw.f140.m4a")),
            vec![1; 2048],
        )
        .unwrap();
        assert_eq!(find_video(temp.path(), video_id), None);

        let webm = temp.path().join(format!("{video_id}.raw.webm"));
        std::fs::write(&webm, vec![1; 2048]).unwrap();
        assert_eq!(find_video(temp.path(), video_id), Some(webm));

        let mp4 = temp.path().join(format!("{video_id}.raw.mp4"));
        std::fs::write(&mp4, vec![1; 2048]).unwrap();
        assert_eq!(find_video(temp.path(), video_id), Some(mp4));
    }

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

    #[test]
    fn max_pixels_limits_every_selector_and_probed_dimensions() {
        let selector = download_format_selector(&metadata(), 921_600, 60.0);
        let dimensions = regex::Regex::new(r"\[width<=(\d+)\]\[height<=(\d+)\]").unwrap();
        let pairs = dimensions
            .captures_iter(&selector)
            .map(|capture| {
                (
                    capture[1].parse::<u64>().unwrap(),
                    capture[2].parse::<u64>().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        assert!(!pairs.is_empty());
        assert!(
            pairs
                .iter()
                .all(|(width, height)| width * height <= 921_600)
        );

        let oversized = MediaProbe {
            duration: 60.0,
            width: 1920,
            height: 1080,
        };
        let error = validate_media(oversized, None, 921_600).unwrap_err();
        assert!(error.to_string().contains("max_pixels=921600"));
    }

    #[test]
    fn corrupt_raw_vtt_cache_is_quarantined_before_reuse() {
        let temp = tempfile::tempdir().unwrap();
        let corrupt = temp.path().join("vid.en.vtt");
        std::fs::write(&corrupt, "WEBVTT\n\nnot a cue\n").unwrap();

        let quarantined = quarantine_invalid_vtt_caches(temp.path(), "vid", "en").unwrap();
        assert_eq!(quarantined.len(), 1);
        assert!(!corrupt.exists());
        assert!(quarantined[0].exists());
        assert_eq!(
            subtitle_flow::pick_subtitle_file(temp.path(), "vid", "en").unwrap(),
            None,
            "隔离后必须走 yt-dlp 重新下载"
        );
    }

    #[test]
    fn translation_cache_requires_current_language_and_provenance() {
        let temp = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.ai.policy = temp.path().join("policy.json");
        std::fs::write(&config.ai.policy, "{}\n").unwrap();
        let (segmented, translated, provenance_path) =
            translation_cache_paths(temp.path(), "vid", "en");
        let source = vec![cue(0, "hello")];
        crate::subtitle::save_json(&source, &segmented).unwrap();
        let mut completed = source;
        completed[0].translation = Some("你好".into());
        crate::subtitle::save_json(&completed, &translated).unwrap();
        let provenance = expected_translation_provenance(&config, "vid");
        write_translation_provenance(&provenance_path, &provenance).unwrap();
        validate_translation_cache(&config, "vid", temp.path()).unwrap();

        config.translation.target_lang = "zh-TW".into();
        let error = validate_translation_cache(&config, "vid", temp.path()).unwrap_err();
        assert!(error.to_string().contains("语言对"));
        config.translation.target_lang = "zh-CN".into();
        completed[0].source = "different source".into();
        crate::subtitle::save_json(&completed, &translated).unwrap();
        assert!(
            validate_translation_cache(&config, "vid", temp.path())
                .unwrap_err()
                .to_string()
                .contains("不匹配")
        );
        std::fs::remove_file(&provenance_path).unwrap();
        assert!(validate_translation_cache(&config, "vid", temp.path()).is_err());
    }

    #[tokio::test]
    async fn missing_channel_records_prepare_retry() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(&temp.path().join("state.db")).unwrap();
        let id = db
            .create_job(NewJob {
                channel_id: None,
                video_id: "stage-guard",
                url: "https://youtu.be/stage-guard",
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap();

        let mut job = db.claim_prepare_job(&id).unwrap().unwrap();
        job.channel_id = Some(i64::MAX);
        let pipeline = Pipeline::new(Config::default(), db.clone());
        assert!(pipeline.prepare_job(job).await.is_err());
        let stored = db.get_job(&id).unwrap().unwrap();
        assert_eq!(stored.status, JobStatus::RetryWait);
        assert_eq!(stored.attempt, 1);
    }

    #[test]
    fn stage_guard_closes_the_row_on_early_return() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(&temp.path().join("state.db")).unwrap();
        let id = db
            .create_job(NewJob {
                channel_id: None,
                video_id: "stage-guard",
                url: "https://youtu.be/stage-guard",
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap();

        // 提前返回（`?`/`bail!`）不再留下永久 running 的阶段行。
        (|| -> Result<()> {
            let _stage = StageGuard::start(&db, &id, "segmentation", None, None, None)?;
            bail!("安全 token 阈值过小")
        })()
        .unwrap_err();
        let stages = db.list_stages(&id).unwrap();
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].status, "failed");
        assert_eq!(
            stages[0].detail.as_deref(),
            Some("阶段提前返回，未正常收尾")
        );

        // 显式收尾后 Drop 不再覆写状态。
        {
            let mut stage = StageGuard::start(&db, &id, "translation", None, None, None).unwrap();
            stage.finish("completed", 12, 34, Some("ok")).unwrap();
        }
        let stages = db.list_stages(&id).unwrap();
        assert_eq!(stages[1].status, "completed");
        assert_eq!(stages[1].duration_ms, Some(12));
        assert_eq!(stages[1].peak_rss_kib, Some(34));

        // fail() 把真实错误写进 detail 并原样返回错误。
        {
            let mut stage = StageGuard::start(&db, &id, "upload", None, None, None).unwrap();
            let returned = stage.fail(anyhow::anyhow!("biliup 未返回 BV 号"), 7, 8);
            assert_eq!(returned.to_string(), "biliup 未返回 BV 号");
        }
        let stages = db.list_stages(&id).unwrap();
        assert_eq!(stages[2].status, "failed");
        assert_eq!(stages[2].detail.as_deref(), Some("biliup 未返回 BV 号"));
        assert_eq!(stages[2].duration_ms, Some(7));
    }

    #[test]
    fn retry_backoff_respects_ten_minute_floor_and_jitters_at_cap() {
        // 首次至少等待 10 分钟，达到上限后仍可向下抖动。
        assert!((600..=900).contains(&retry_delay_seconds(1)));
        assert!((600..=1800).contains(&retry_delay_seconds(2)));
        assert!((1200..=3600).contains(&retry_delay_seconds(3)));
        assert!((1800..=3600).contains(&retry_delay_seconds(4)));
        assert!((1800..=3600).contains(&retry_delay_seconds(64)));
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
    fn uploader_removed_video_is_permanent_but_transient_network_errors_retry() {
        let removed = anyhow::anyhow!(
            "ERROR: [youtube] abc: Video unavailable. This video has been removed by the uploader"
        )
        .context("子进程退出码 Some(1)");
        assert!(is_permanently_unavailable_source(&removed));
        assert_eq!(
            classify_prepare_failure(&removed),
            PrepareFailureClass::PermanentSkip
        );

        let timeout = anyhow::anyhow!("ERROR: [youtube] abc: timed out while downloading");
        assert!(!is_permanently_unavailable_source(&timeout));
        assert_eq!(
            classify_prepare_failure(&timeout),
            PrepareFailureClass::Retryable
        );
    }

    #[test]
    fn transfer_mode_routes_only_requested_jobs_through_subtitles() {
        assert!(!requires_translated_pipeline(TransferMode::Direct));
        assert!(requires_translated_pipeline(TransferMode::Translated));
    }

    #[tokio::test]
    async fn media_branches_start_concurrently() {
        let barrier = Arc::new(Barrier::new(2));
        let left_barrier = barrier.clone();
        let right_barrier = barrier.clone();
        let joined = tokio::time::timeout(
            Duration::from_secs(1),
            try_join_branches(
                async move {
                    left_barrier.wait().await;
                    Ok::<_, anyhow::Error>("video")
                },
                async move {
                    right_barrier.wait().await;
                    Ok::<_, anyhow::Error>("subtitle")
                },
            ),
        )
        .await
        .expect("branches did not run concurrently")
        .unwrap();
        assert_eq!(joined, ("video", "subtitle"));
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
                "#!/bin/sh\nout=\"\"\nfor arg in \"$@\"; do out=\"$arg\"; done\nif [ -f '{}' ]; then\n  rm -f '{}'\n  printf 'BAD' > \"$out\"\n  exit 1\nfi\nprintf 'JPEGOK' > \"$out\"\nexit 0\n",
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
        let partial = work.join("covervid001.youtube-cover.jpg.partial");
        assert!(!cover.exists());
        assert!(!partial.exists());
        assert_eq!(
            std::fs::read(
                pipeline
                    .download_cover(&job_id, &meta, &work)
                    .await
                    .unwrap()
            )
            .unwrap(),
            b"JPEGOK"
        );
    }
}
