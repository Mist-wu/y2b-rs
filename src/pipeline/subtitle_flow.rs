//! 字幕流程：下载源语言字幕、DeepSeek 分句、DeepSeek 翻译，以及各级缓存/检查点。
use super::ai::{
    AI_MAX_PAYLOAD_BYTES, AI_PROMPT_OVERHEAD_TOKENS, batch_mode_name,
    estimate_segment_argument_bytes, estimate_segment_tokens, estimate_translation_tokens,
    is_ai_global_fault, parse_ranges, parse_translations, segment_cue_argument_bytes,
    segment_cue_tokens, translation_cue_tokens,
};
use super::{Pipeline, StageGuard};
use crate::config::{BatchMode, Config, matches_source_lang};
use crate::model::Job;
use crate::model::VideoMetadata;
use crate::monitor::ytdlp_command;
use crate::process::run_monitored;
use crate::subtitle::{self, Cue};
use anyhow::{Context, Result, bail};
use futures::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::sleep;

/// DeepSeek 负责选择语义边界，但这些可读性限制必须由程序兜底，不能只依赖提示词。
pub(super) const SEGMENT_REQUIRED_GAP_SECONDS: f64 = 0.8;
pub(super) const SEGMENT_MAX_DURATION_SECONDS: f64 = 8.0;
pub(super) const SEGMENT_MAX_SOURCE_CHARS: usize = 72;
pub(super) const SEGMENT_MAX_SOURCE_WORDS: usize = 16;
pub(super) const SEGMENT_ORPHAN_MAX_DURATION_SECONDS: f64 = 1.0;

pub(super) fn max_segment_window_end(
    cues: &[Cue],
    start: usize,
    token_budget: usize,
    byte_budget: usize,
) -> Result<usize> {
    if start >= cues.len() {
        bail!("分句窗口起点越界: {start}/{}", cues.len())
    }
    let mut total = AI_PROMPT_OVERHEAD_TOKENS;
    let mut bytes = 512usize;
    let mut end = None;
    for (index, cue) in cues.iter().enumerate().skip(start) {
        let item = segment_cue_tokens(cue);
        let item_bytes = segment_cue_argument_bytes(index - start, cue);
        if total.saturating_add(item) > token_budget
            || bytes.saturating_add(item_bytes) > byte_budget
        {
            break;
        }
        total += item;
        bytes += item_bytes;
        end = Some(index);
    }
    end.with_context(|| {
        format!(
            "单条字幕已超过安全输入阈值: cue={start}, estimated_tokens={}/{token_budget}, bytes={}/{byte_budget}",
            AI_PROMPT_OVERHEAD_TOKENS + segment_cue_tokens(&cues[start]),
            512 + segment_cue_argument_bytes(0, &cues[start])
        )
    })
}

pub(super) fn translation_batches(
    cues: &[Cue],
    budget: usize,
    max_cues: usize,
) -> Result<Vec<(usize, usize)>> {
    if cues.is_empty() {
        return Ok(Vec::new());
    }
    if max_cues == 0 {
        bail!("translation_batch_cues 必须大于 0")
    }
    let mut batches = Vec::new();
    let mut start = 0;
    let mut total = AI_PROMPT_OVERHEAD_TOKENS;
    for (index, cue) in cues.iter().enumerate() {
        let item = translation_cue_tokens(cue);
        if AI_PROMPT_OVERHEAD_TOKENS.saturating_add(item) > budget {
            bail!(
                "单句翻译已超过安全 token 阈值 {budget}: cue={index}, estimated={}",
                AI_PROMPT_OVERHEAD_TOKENS + item
            )
        }
        if index > start && (index - start >= max_cues || total.saturating_add(item) > budget) {
            batches.push((start, index));
            start = index;
            total = AI_PROMPT_OVERHEAD_TOKENS;
        }
        total += item;
    }
    batches.push((start, cues.len()));
    Ok(batches)
}

pub(super) fn validate_ranges_cover(len: usize, ranges: &[(usize, usize)]) -> Result<()> {
    let mut expected = 0;
    for &(start, end) in ranges {
        if start != expected || end < start || end >= len {
            bail!("DeepSeek 分句范围不连续或越界: {start}..{end}, expected={expected}, len={len}")
        }
        expected = end + 1;
    }
    if expected != len {
        bail!("DeepSeek 分句没有覆盖完整窗口: {expected}/{len}")
    }
    Ok(())
}

fn source_range_metrics(cues: &[Cue], start: usize, end: usize) -> (f64, usize, usize) {
    let duration = cues[end].end - cues[start].start;
    let chars = cues[start..=end]
        .iter()
        .map(|cue| cue.source.chars().count())
        .sum::<usize>()
        + end.saturating_sub(start);
    let words = cues[start..=end]
        .iter()
        .map(|cue| cue.source.split_whitespace().count())
        .sum();
    (duration, chars, words)
}

fn source_range_within_limits(cues: &[Cue], start: usize, end: usize) -> bool {
    let (duration, chars, words) = source_range_metrics(cues, start, end);
    duration <= SEGMENT_MAX_DURATION_SECONDS
        && chars <= SEGMENT_MAX_SOURCE_CHARS
        && words <= SEGMENT_MAX_SOURCE_WORDS
}

/// 在 DeepSeek 返回的语义范围内做确定性细分：遇到静音间隔或加入下一条后超过任一
/// 硬限制，就在原始 cue 边界处断开。单个原始 cue 本身无法再精确拆时按提示词
/// 约定保留，不能伪造词级时间戳。
pub(super) fn enforce_segment_limits(
    cues: &[Cue],
    model_ranges: &[(usize, usize)],
) -> Result<Vec<(usize, usize)>> {
    validate_ranges_cover(cues.len(), model_ranges)?;
    let mut repaired = Vec::new();
    for &(model_start, model_end) in model_ranges {
        let mut start = model_start;
        for current in (model_start + 1)..=model_end {
            let gap = cues[current].start - cues[current - 1].end;
            if gap >= SEGMENT_REQUIRED_GAP_SECONDS
                || !source_range_within_limits(cues, start, current)
            {
                repaired.push((start, current - 1));
                start = current;
            }
        }
        repaired.push((start, model_end));
    }
    validate_ranges_cover(cues.len(), &repaired)?;
    Ok(repaired)
}

fn source_ends_sentence(source: &str) -> bool {
    source
        .trim_end_matches(|character: char| {
            character.is_whitespace() || matches!(character, '"' | '\'' | '”' | '’' | ')' | ']')
        })
        .ends_with(['.', '!', '?'])
}

/// 模型偶发把句末单词切成极短的孤儿 cue（如 `... feel` / `pressure.`）。若右侧
/// 不超过 1 秒且没有换说话人或静音，优先直接接回上一句；合并会超限时，把
/// 前一范围末尾的原子 cue 移到右侧，避免在满足硬上限的代价下留下半句话。
pub(super) fn merge_orphaned_short_ranges(
    cues: &[Cue],
    ranges: &[(usize, usize)],
) -> Result<Vec<(usize, usize)>> {
    validate_ranges_cover(cues.len(), ranges)?;
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
    for &(range_start, end) in ranges {
        let mut start = range_start;
        let Some(previous) = merged.last_mut() else {
            merged.push((start, end));
            continue;
        };
        let right_duration = cues[end].end - cues[start].start;
        let gap = cues[start].start - cues[previous.1].end;
        let starts_speaker = cues[start].source.trim_start().starts_with(">>");
        let orphaned = right_duration <= SEGMENT_ORPHAN_MAX_DURATION_SECONDS
            && gap < SEGMENT_REQUIRED_GAP_SECONDS
            && !starts_speaker
            && !source_ends_sentence(&cues[previous.1].source);
        if orphaned && source_range_within_limits(cues, previous.0, end) {
            previous.1 = end;
            continue;
        }
        if orphaned {
            while previous.0 < previous.1 {
                let shifted = previous.1;
                if !source_range_within_limits(cues, previous.0, shifted - 1)
                    || !source_range_within_limits(cues, shifted, end)
                {
                    break;
                }
                previous.1 = shifted - 1;
                start = shifted;
                if cues[end].end - cues[start].start > SEGMENT_ORPHAN_MAX_DURATION_SECONDS {
                    break;
                }
            }
        }
        merged.push((start, end));
    }
    validate_ranges_cover(cues.len(), &merged)?;
    Ok(merged)
}

/// 翻译输出只做结构校验：数量齐、索引有序。内容质量（词库译名、说话人/
/// 音乐标记、行宽）交给提示词注入的词库和 `cc_cues_from` 的确定性清洗兜底。
/// 线上数据（2026-08-22~09-01）显示内容校验 943 次重试里 82% 是词库误杀
/// （`pro tip`、`max out`、`brawler` 等普通用法被强制要求专名），既烧掉约
/// 1/4 的翻译 token，又逼模型输出更差的中文，还让单个"毒批次"拖垮整条任务。
pub(super) fn validate_translation_indexes(
    len: usize,
    translations: &[(usize, String)],
) -> Result<()> {
    if translations.len() != len {
        bail!("DeepSeek 翻译数量不匹配: {}/{}", translations.len(), len)
    }
    for (expected, (index, _)) in translations.iter().enumerate() {
        if *index != expected {
            bail!("DeepSeek 翻译索引无序或缺失: index={index}, expected={expected}")
        }
    }
    Ok(())
}

pub(super) fn load_segmented_cache(path: &Path) -> Result<Option<Vec<Cue>>> {
    let Some(mut cues) = load_validated_translation_checkpoint(path)? else {
        return Ok(None);
    };
    for cue in &mut cues {
        cue.translation = None;
    }
    Ok(Some(cues))
}

fn load_validated_translation_checkpoint(path: &Path) -> Result<Option<Vec<Cue>>> {
    if !path.exists() {
        return Ok(None);
    }
    let cues = subtitle::load_json(path).with_context(|| format!("读取 {}", path.display()))?;
    validate_cached_cues(&cues)?;
    Ok(Some(cues))
}

pub(super) fn load_translation_checkpoint(path: &Path, source: &[Cue]) -> Result<Option<Vec<Cue>>> {
    let Some(cues) = load_validated_translation_checkpoint(path)? else {
        return Ok(None);
    };
    if cues.len() != source.len() {
        bail!("翻译缓存数量不匹配: {}/{}", cues.len(), source.len())
    }
    for (index, (cached, original)) in cues.iter().zip(source).enumerate() {
        if cached.source != original.source
            || (cached.start - original.start).abs() > 0.001
            || (cached.end - original.end).abs() > 0.001
        {
            bail!("翻译缓存第 {index} 条与分句缓存不匹配")
        }
    }
    Ok(Some(cues))
}

pub(super) fn translation_checkpoint_complete(cues: &[Cue]) -> bool {
    cues.iter().all(|cue| cue.translation.is_some())
}

pub(super) fn translation_batch_checkpointed(cues: &[Cue], start: usize, end: usize) -> bool {
    cues[start..end].iter().all(|cue| cue.translation.is_some())
}

pub(super) fn validate_cached_cues(cues: &[Cue]) -> Result<()> {
    if cues.is_empty() {
        bail!("字幕缓存为空")
    }
    for (index, cue) in cues.iter().enumerate() {
        if !cue.start.is_finite() || !cue.end.is_finite() || cue.start < 0.0 || cue.end <= cue.start
        {
            bail!("字幕缓存第 {index} 条时间无效")
        }
        if cue.source.trim().is_empty() {
            bail!("字幕缓存第 {index} 条原文为空")
        }
        if index > 0 && cue.start + 0.001 < cues[index - 1].start {
            bail!("字幕缓存第 {index} 条开始时间早于前一条")
        }
    }
    Ok(())
}

pub(super) fn choose_adaptive_boundary(
    local: &[(usize, usize)],
    window_start: usize,
    cursor: usize,
    preferred_end: usize,
    window_end: usize,
) -> Result<usize> {
    local
        .iter()
        .map(|(_, end)| window_start + end)
        .filter(|&end| end >= cursor && end <= window_end)
        .min_by_key(|&end| {
            (
                end.abs_diff(preferred_end),
                usize::from(end > preferred_end),
            )
        })
        .context("DeepSeek 分句窗口中没有可用边界")
}

pub(super) fn append_core_ranges(
    output: &mut Vec<(usize, usize)>,
    local: &[(usize, usize)],
    window_start: usize,
    core_start: usize,
    core_end: usize,
) -> Result<()> {
    let mut expected = core_start;
    for &(start, end) in local {
        let global_start = window_start + start;
        let global_end = window_start + end;
        if global_end < core_start {
            continue;
        }
        if global_start > core_end {
            break;
        }
        let clipped_start = global_start.max(core_start);
        let clipped_end = global_end.min(core_end);
        if clipped_start != expected || clipped_end < clipped_start {
            bail!("重叠分句合并失败: {clipped_start}..{clipped_end}, expected={expected}")
        }
        output.push((clipped_start, clipped_end));
        expected = clipped_end + 1;
    }
    if expected != core_end + 1 {
        bail!("重叠分句未覆盖核心窗口: {expected}/{}", core_end + 1)
    }
    Ok(())
}

/// AI 批次第 `attempt` 次失败后的指数退避：1s, 2s, 4s…，上限 30s。
async fn ai_retry_backoff(attempt: usize) {
    sleep(crate::retry::jittered_backoff(
        Duration::from_secs(1),
        (attempt - 1) as u32,
        crate::retry::random_jitter_factor(),
        Duration::from_secs(30),
    ))
    .await;
}

const SUBTITLE_TRACKS_TEMPLATE: &str = "%(.{subtitles,automatic_captions})j";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SubtitleTrackKind {
    Manual,
    Automatic,
}

impl SubtitleTrackKind {
    fn label(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Automatic => "automatic",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SubtitleTrack {
    language: String,
    kind: SubtitleTrackKind,
}

/// 选出与配置源语言匹配的字幕文件。
///
/// yt-dlp 可能把模板中的语言和自身追加的语言各写一次，生成
/// `<id>.en.en.vtt`。旧版 `en.*` 还会留下 `<id>.en.en-ar.vtt` 等英文源机器
/// 翻译轨道；这些不能被误当成英语缓存。以英语为例，优先级为精确 `en` >
/// `en-orig` > 英语地区变体，保证重跑结果可复现。
pub(super) fn pick_subtitle_file(
    work: &Path,
    video_id: &str,
    source: &str,
) -> Result<Option<PathBuf>> {
    Ok(non_empty_vtt_files(work)?
        .filter_map(|path| {
            let language = subtitle_language_tag(&path, video_id);
            matches_source_lang(source, &language)
                .then(|| (subtitle_language_rank(&language, source), language, path))
        })
        .min()
        .map(|(_, _, path)| path))
}

fn pick_subtitle_file_for_language(
    work: &Path,
    video_id: &str,
    language: &str,
) -> Result<Option<PathBuf>> {
    Ok(non_empty_vtt_files(work)?
        .filter(|path| subtitle_language_tag(path, video_id) == language)
        .min())
}

fn non_empty_vtt_files(work: &Path) -> Result<impl Iterator<Item = PathBuf>> {
    Ok(fs::read_dir(work)?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "vtt")
                && path.metadata().is_ok_and(|metadata| metadata.len() > 0)
        }))
}

/// 优先精确标签，其次为原始自动字幕，最后选择同语言变体。
fn subtitle_language_rank(language: &str, source: &str) -> u8 {
    if language.eq_ignore_ascii_case(source) {
        0
    } else if language.ends_with("-orig") {
        1
    } else {
        2
    }
}
/// 从 `<video_id>.<language>.vtt` 取出语言标签；yt-dlp 重复追加语言时取最后一段。
pub(super) fn subtitle_language_tag(path: &Path, video_id: &str) -> String {
    path.file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(video_id))
        .and_then(|rest| rest.strip_suffix(".vtt"))
        .unwrap_or_default()
        .trim_matches('.')
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_string()
}

fn is_translated_caption_url(url: &str) -> bool {
    let Some((_, query)) = url.split_once('?') else {
        return false;
    };
    let query = query.split('#').next().unwrap_or(query);
    query.split('&').any(|pair| {
        pair.split_once('=')
            .is_some_and(|(key, value)| key == "tlang" && !value.is_empty())
    })
}

/// 根据 yt-dlp 返回的轨道 URL 判断是否为自动翻译轨道：
/// - `Some(true)`：至少一个格式 URL 含 `tlang=`，确认是自动翻译轨；
/// - `Some(false)`：存在格式 URL 且均不含 `tlang=`，确认是原语轨；
/// - `None`：元数据未提供 URL，交由标签启发式规则判断。
fn track_translation_signal(formats: &[TrackFormat]) -> Option<bool> {
    let mut saw_url = false;
    for format in formats {
        let Some(TrackUrl(url)) = &format.url else {
            continue;
        };
        saw_url = true;
        if is_translated_caption_url(url) {
            return Some(true);
        }
    }
    saw_url.then_some(false)
}

/// 一条视频的自动字幕有上百个语言、每个语言若干格式，每个格式带一条数百字节的
/// URL，整份 JSON 可达数 MiB。URL 只用来判断是否含 `tlang=`，所以直接借用 yt-dlp
/// 的输出而不逐条复制：解析成通用 JSON 树会产生上万个小分配，释放后留下的堆碎片
/// 曾让守护进程常驻内存每处理一条视频上涨数 MiB。
#[derive(Debug, Default, Deserialize)]
struct TrackFormat<'a> {
    #[serde(borrow, default)]
    url: Option<TrackUrl<'a>>,
}

/// serde 只对直接标注的 `Cow` 字段借用输入，套在 `Option` 里会退回逐条复制。
#[derive(Debug, Deserialize)]
struct TrackUrl<'a>(#[serde(borrow)] std::borrow::Cow<'a, str>);

type TrackMap<'a> = std::collections::BTreeMap<String, Option<Vec<TrackFormat<'a>>>>;

#[derive(Debug, Default, Deserialize)]
struct SubtitleTracks<'a> {
    #[serde(borrow, default)]
    subtitles: Option<TrackMap<'a>>,
    #[serde(borrow, default)]
    automatic_captions: Option<TrackMap<'a>>,
}

fn best_track(
    source: &str,
    tracks: Option<&TrackMap>,
    kind: SubtitleTrackKind,
) -> Option<SubtitleTrack> {
    let mut languages = tracks?
        .iter()
        .filter(|(language, formats)| {
            let Some(formats) = formats else {
                return false;
            };
            if formats.is_empty() {
                return false;
            }
            match track_translation_signal(formats) {
                Some(true) => false,
                Some(false) => crate::config::matches_bcp47_source_lang(source, language),
                None => matches_source_lang(source, language),
            }
        })
        .map(|(language, _)| language.clone())
        .collect::<Vec<_>>();
    languages.sort_by(|left, right| {
        subtitle_language_rank(left, source)
            .cmp(&subtitle_language_rank(right, source))
            .then_with(|| left.cmp(right))
    });
    languages
        .into_iter()
        .next()
        .map(|language| SubtitleTrack { language, kind })
}

fn select_subtitle_track(metadata: &SubtitleTracks, source: &str) -> Option<SubtitleTrack> {
    best_track(
        source,
        metadata.subtitles.as_ref(),
        SubtitleTrackKind::Manual,
    )
    .or_else(|| {
        best_track(
            source,
            metadata.automatic_captions.as_ref(),
            SubtitleTrackKind::Automatic,
        )
    })
}

/// 列出有内容的字幕轨（语言键和格式列表）。
fn available_tracks<'t, 'a>(
    tracks: &'t Option<TrackMap<'a>>,
) -> Vec<(&'t str, &'t [TrackFormat<'a>])> {
    tracks
        .iter()
        .flatten()
        .filter_map(|(language, formats)| {
            let formats = formats.as_deref().filter(|formats| !formats.is_empty())?;
            Some((language.as_str(), formats))
        })
        .collect()
}

/// 配置的源语言没有字幕轨时，找出视频自身的原声字幕。YouTube 标注的音频语言
/// 并不可靠（线上有标成德语、实际原声是葡萄牙语的视频），所以只认字幕轨本身：
/// URL 不含 `tlang=` 的自动字幕就是语音识别的原语轨。同语言有人工字幕时优先用
/// 人工字幕。没有自动原语轨时，只有恰好一种人工字幕才采用——多种人工字幕无法
/// 判断哪种是原语。目标语言的视频无需翻译，返回 `None`。
fn detect_original_track(
    metadata: &SubtitleTracks,
    target: &str,
) -> Option<(SubtitleTrack, String)> {
    let manual = available_tracks(&metadata.subtitles);
    let original = available_tracks(&metadata.automatic_captions)
        .into_iter()
        .filter(|(_, formats)| track_translation_signal(formats) == Some(false))
        .map(|(language, _)| language)
        .min_by_key(|language| (!language.ends_with("-orig"), *language));
    let (track, key) = match original {
        Some(key) => {
            let base = key.strip_suffix("-orig").unwrap_or(key);
            let manual_match = manual
                .iter()
                .map(|(language, _)| *language)
                .filter(|language| crate::config::matches_bcp47_source_lang(base, language))
                .min_by_key(|language| (subtitle_language_rank(language, base), *language));
            match manual_match {
                Some(language) => (SubtitleTrackKind::Manual, language),
                None => (SubtitleTrackKind::Automatic, key),
            }
        }
        None => match manual.as_slice() {
            [(language, _)] => (SubtitleTrackKind::Manual, *language),
            _ => return None,
        },
    };
    let language =
        crate::config::normalize_source_lang(key.strip_suffix("-orig").unwrap_or(key)).ok()?;
    let primary = |tag: &str| tag.split('-').next().unwrap_or(tag).to_ascii_lowercase();
    (primary(&language) != primary(target)).then(|| {
        (
            SubtitleTrack {
                language: key.to_string(),
                kind: track,
            },
            language,
        )
    })
}

/// 识别出的视频语言记在工作目录，后续重试、投稿后补交 CC 字幕都沿用同一语言。
const DETECTED_SOURCE_LANG_FILE: &str = "source-lang";

pub(super) fn read_detected_source_lang(work: &Path) -> Option<String> {
    let raw = fs::read_to_string(work.join(DETECTED_SOURCE_LANG_FILE)).ok()?;
    crate::config::normalize_source_lang(raw.trim()).ok()
}

/// 字幕已按识别出的语言下载；调用方需要换用该语言重新走一遍字幕流程。
#[derive(Debug, thiserror::Error)]
#[error("视频字幕语言为 {0}，与配置的源语言不同")]
struct SourceLanguageDetected(String);

fn parse_subtitle_tracks(stdout: &str) -> Result<SubtitleTracks<'_>> {
    let json = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .context("yt-dlp 未返回字幕轨道信息")?;
    serde_json::from_str(json).context("yt-dlp 字幕轨道 JSON 无效")
}

fn subtitle_download_args(track: &SubtitleTrack) -> Vec<String> {
    vec![
        "--skip-download".into(),
        match track.kind {
            SubtitleTrackKind::Manual => "--write-subs".into(),
            SubtitleTrackKind::Automatic => "--write-auto-subs".into(),
        },
        "--sub-langs".into(),
        track.language.clone(),
        "--sub-format".into(),
        "vtt".into(),
        "--no-playlist".into(),
        "--no-overwrites".into(),
    ]
}

const TRANSLATION_CACHE_PROVENANCE_SCHEMA: u32 = 1;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TranslationCacheProvenance {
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

pub(super) fn translation_cache_paths(
    work: &Path,
    video_id: &str,
    lang: &str,
) -> (PathBuf, PathBuf, PathBuf) {
    let segmented = work.join(format!("{video_id}.{lang}.segmented.json"));
    let translated = work.join(format!("{video_id}.{lang}-zh-CN.translated.json"));
    let provenance = work.join(format!(
        "{video_id}.{lang}-zh-CN.translated.provenance.json"
    ));
    (segmented, translated, provenance)
}

pub(super) fn expected_translation_provenance(
    config: &Config,
    video_id: &str,
) -> TranslationCacheProvenance {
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

pub(super) fn write_translation_provenance(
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
    let source = load_segmented_cache(&segmented)?.context("翻译缓存缺少有效分句来源")?;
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
    load_translation_checkpoint(&translated, &source)?.context("翻译缓存文件不存在")?;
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
    while let Some(path) = pick_subtitle_file(work, video_id, lang)? {
        if subtitle::parse_vtt(&path).is_ok() {
            break;
        }
        if let Some(path) = quarantine_cache(&path)? {
            quarantined.push(path);
        }
    }
    Ok(quarantined)
}

impl Pipeline {
    pub(super) fn validate_subtitle_caches(
        &self,
        job_id: &str,
        video_id: &str,
        work: &Path,
    ) -> Result<()> {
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
            && let Err(error) = load_segmented_cache(&segmented)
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

    /// 完整缓存可直接复用；只有允许补齐时才下载字幕或续传缺失的翻译批次。
    /// 配置的源语言没有字幕轨、而视频有其他语言的原声字幕时，改用该语言重走一遍。
    pub(super) async fn prepare_translated_subtitle(
        &self,
        job: &Job,
        meta: &VideoMetadata,
        work: &Path,
        redownload_if_missing: bool,
    ) -> Result<Option<Vec<Cue>>> {
        let error = match self
            .prepare_subtitle_in_source_lang(job, meta, work, redownload_if_missing)
            .await
        {
            Err(error) => error,
            done => return done,
        };
        let SourceLanguageDetected(language) = error.downcast()?;
        self.db.event(
            Some(&job.id),
            "info",
            &format!("字幕源语言识别为 {language}，按该语言翻译"),
        )?;
        let mut detected = self.clone();
        detected.config.translation.source_lang = language;
        detected.detect_source_lang = false;
        detected
            .prepare_subtitle_in_source_lang(job, meta, work, redownload_if_missing)
            .await
    }

    async fn prepare_subtitle_in_source_lang(
        &self,
        job: &Job,
        meta: &VideoMetadata,
        work: &Path,
        redownload_if_missing: bool,
    ) -> Result<Option<Vec<Cue>>> {
        let (segmented, translated, _) =
            translation_cache_paths(work, &meta.id, &self.config.translation.source_lang);

        let cached = match load_segmented_cache(&segmented) {
            Ok(Some(cues)) => {
                self.db.event(
                    Some(&job.id),
                    "info",
                    &format!("复用分句缓存: {} cues", cues.len()),
                )?;
                Some(cues)
            }
            Ok(None) => None,
            Err(error) => {
                self.db
                    .event(Some(&job.id), "warn", &format!("忽略无效分句缓存: {error}"))?;
                None
            }
        };
        let checkpoint = match cached.as_deref() {
            Some(source) => load_translation_checkpoint(&translated, source),
            // 早期已投稿任务可能只剩翻译文件；其中的原文和时间线仍须通过校验。
            None => load_validated_translation_checkpoint(&translated),
        };
        let cues = match checkpoint {
            Ok(Some(cached)) if translation_checkpoint_complete(&cached) => {
                self.db.event(
                    Some(&job.id),
                    "info",
                    &format!("复用翻译缓存: {} cues", cached.len()),
                )?;
                return Ok(Some(cached));
            }
            Ok(Some(partial)) => {
                if !redownload_if_missing {
                    return Ok(None);
                }
                let completed = partial
                    .iter()
                    .filter(|cue| cue.translation.is_some())
                    .count();
                self.db.event(
                    Some(&job.id),
                    "info",
                    &format!("续传翻译检查点: {completed}/{} cues", partial.len()),
                )?;
                Some(partial)
            }
            Ok(None) => cached,
            Err(error) => {
                self.db
                    .event(Some(&job.id), "warn", &format!("忽略无效翻译缓存: {error}"))?;
                cached
            }
        };
        if !redownload_if_missing {
            return Ok(None);
        }
        let mut cues = match cues {
            Some(cues) => cues,
            None => {
                tokio::fs::create_dir_all(work).await?;
                let Some(fresh) = self.segment_uncached(job, meta, work, &segmented).await? else {
                    return Ok(None);
                };
                fresh
            }
        };
        self.translate_and_save(&job.id, &mut cues, &translated)
            .await?;
        Ok(Some(cues))
    }

    /// 无缓存时完整跑一遍：下载字幕 → 解析 VTT → 分句 → 落盘。
    pub(super) async fn segment_uncached(
        &self,
        job: &Job,
        meta: &VideoMetadata,
        work: &Path,
        segmented: &Path,
    ) -> Result<Option<Vec<Cue>>> {
        let Some(raw_sub) = self
            .download_subtitle(&job.id, &job.url, &meta.id, work)
            .await?
        else {
            return Ok(None);
        };
        let source = subtitle::parse_vtt(&raw_sub)?;
        let cues = self.segment(&job.id, &source).await?;
        subtitle::save_json(&cues, segmented)?;
        Ok(Some(cues))
    }

    /// 翻译并原子写检查点，供翻译缓存缺省/续传后复用。
    pub(super) async fn translate_and_save(
        &self,
        job_id: &str,
        cues: &mut [Cue],
        checkpoint: &Path,
    ) -> Result<()> {
        self.translate(job_id, cues, checkpoint).await?;
        subtitle::save_json(cues, checkpoint)?;
        Ok(())
    }

    pub(super) async fn download_subtitle(
        &self,
        job_id: &str,
        url: &str,
        video_id: &str,
        work: &Path,
    ) -> Result<Option<PathBuf>> {
        let mut stage = StageGuard::start(&self.db, job_id, "subtitle_download", None, None, None)?;
        if let Some(cached) = {
            let work = work.to_owned();
            let id = video_id.to_owned();
            let source = self.config.translation.source_lang.clone();
            tokio::task::spawn_blocking(move || pick_subtitle_file(&work, &id, &source)).await??
        } {
            let detail = format!("cache:{}", cached.to_string_lossy());
            stage.finish("completed", 0, 0, Some(&detail))?;
            return Ok(Some(cached));
        }

        // 先做一次有界的元数据查询，再只下载选中的单条轨道。不能直接使用
        // `en.*`：它会匹配所有“英文源翻译成其他语言”的自动字幕。
        let mut probe = ytdlp_command(&self.config.youtube, &self.db)?;
        probe.args([
            "--print",
            SUBTITLE_TRACKS_TEMPLATE,
            "--skip-download",
            "--no-playlist",
        ]);
        probe.arg(url);
        let probed = match run_monitored(probe, Duration::from_secs(120)).await {
            Ok(output) => output,
            Err(error) => return Err(stage.fail_now(error, 0)).context("字幕轨道查询失败"),
        };
        let metadata = match parse_subtitle_tracks(&probed.stdout) {
            Ok(metadata) => metadata,
            Err(error) => {
                return Err(stage.fail(error, probed.duration_ms, probed.peak_rss_kib))
                    .context("字幕轨道查询失败");
            }
        };
        let configured = select_subtitle_track(&metadata, &self.config.translation.source_lang);
        let detected = (configured.is_none() && self.detect_source_lang)
            .then(|| detect_original_track(&metadata, &self.config.translation.target_lang))
            .flatten();
        let detected_language = detected.as_ref().map(|(_, language)| language.clone());
        let Some(track) = configured.or(detected.map(|(track, _)| track)) else {
            stage.finish(
                "missing",
                probed.duration_ms,
                probed.peak_rss_kib,
                Some("no matching source subtitle track"),
            )?;
            return Ok(None);
        };

        let mut download = ytdlp_command(&self.config.youtube, &self.db)?;
        download.args(subtitle_download_args(&track));
        download
            .arg("-o")
            .arg(work.join(format!("{video_id}.%(language)s.%(ext)s")));
        download.arg(url);
        let result = run_monitored(download, Duration::from_secs(180)).await;
        match result {
            Ok(out) => {
                let found = {
                    let work = work.to_owned();
                    let id = video_id.to_owned();
                    let lang = track.language.clone();
                    tokio::task::spawn_blocking(move || {
                        pick_subtitle_file_for_language(&work, &id, &lang)
                    })
                    .await??
                };
                let status = if found.is_some() {
                    "completed"
                } else {
                    "missing"
                };
                let detail = found
                    .as_ref()
                    .map(|path| {
                        format!(
                            "{}:{}:{}",
                            track.kind.label(),
                            track.language,
                            path.to_string_lossy()
                        )
                    })
                    .unwrap_or_else(|| format!("{}:{}", track.kind.label(), track.language));
                stage.finish(
                    status,
                    probed.duration_ms + out.duration_ms,
                    probed.peak_rss_kib.max(out.peak_rss_kib),
                    Some(&detail),
                )?;
                if let (Some(language), Some(_)) = (detected_language, &found) {
                    fs::write(work.join(DETECTED_SOURCE_LANG_FILE), &language)
                        .context("记录识别出的字幕源语言失败")?;
                    return Err(SourceLanguageDetected(language).into());
                }
                Ok(found)
            }
            Err(error) => Err(stage.fail_now(error, probed.peak_rss_kib)).context("字幕下载失败"),
        }
    }

    pub(super) async fn segment(&self, job_id: &str, cues: &[Cue]) -> Result<Vec<Cue>> {
        let mut stage = self.ai_stage(job_id, "segmentation", &self.config.ai.model)?;
        let budget = self.ai_token_budget()?;
        let estimated = estimate_segment_tokens(cues);
        let estimated_bytes = estimate_segment_argument_bytes(cues);
        let mut ranges = Vec::new();
        let mut duration = 0;
        let mut peak = 0;
        let mut calls = 0;
        let fits_tokens = estimated <= budget && estimated_bytes <= AI_MAX_PAYLOAD_BYTES;
        let fits_window = fits_tokens && cues.len() <= self.config.ai.segment_max_cues;
        if self.config.ai.batch_mode == BatchMode::WholeVideo || fits_window {
            if !fits_tokens {
                bail!(
                    "whole_video 分句超过安全输入阈值: estimated_tokens={estimated}/{budget}, bytes={estimated_bytes}/{AI_MAX_PAYLOAD_BYTES}；请改用 adaptive"
                )
            }
            let batch = self
                .segment_batch(job_id, stage.id(), cues, 0, cues.len().saturating_sub(1))
                .await;
            let (local, elapsed, rss) = match batch {
                Ok(result) => result,
                Err(error) => return Err(stage.fail_now(error, 0)),
            };
            ranges = local;
            duration += elapsed;
            peak = peak.max(rss);
            calls = 1;
        } else {
            let overlap = self.config.ai.segment_overlap_cues;
            let mut cursor = 0;
            while cursor < cues.len() {
                let window_start = cursor.saturating_sub(overlap);
                let budget_end =
                    max_segment_window_end(cues, window_start, budget, AI_MAX_PAYLOAD_BYTES)?;
                let window_end = budget_end.min(window_start + self.config.ai.segment_max_cues - 1);
                if window_end < cursor {
                    bail!("安全 token 阈值过小，无法容纳分句核心字幕")
                }
                let has_more = window_end + 1 < cues.len();
                let preferred_end = if has_more {
                    window_end.saturating_sub(overlap).max(cursor)
                } else {
                    cues.len() - 1
                };
                let batch = self
                    .segment_batch(
                        job_id,
                        stage.id(),
                        &cues[window_start..=window_end],
                        cursor - window_start,
                        preferred_end - window_start,
                    )
                    .await;
                let (local, elapsed, rss) = match batch {
                    Ok(result) => result,
                    Err(error) => return Err(stage.fail_now(error, peak)),
                };
                let chosen_end = if has_more {
                    choose_adaptive_boundary(
                        &local,
                        window_start,
                        cursor,
                        preferred_end,
                        window_end,
                    )?
                } else {
                    cues.len() - 1
                };
                append_core_ranges(&mut ranges, &local, window_start, cursor, chosen_end)?;
                cursor = chosen_end + 1;
                duration += elapsed;
                peak = peak.max(rss);
                calls += 1;
            }
        }
        let model_range_count = ranges.len();
        ranges = enforce_segment_limits(cues, &ranges)?;
        let hard_splits = ranges.len().saturating_sub(model_range_count);
        let before_orphan_merge = ranges.len();
        ranges = merge_orphaned_short_ranges(cues, &ranges)?;
        let orphan_merges = before_orphan_merge.saturating_sub(ranges.len());
        let result = subtitle::apply_ranges(cues, &ranges)?;
        stage.finish(
            "completed",
            duration,
            peak,
            Some(&format!(
                "{} -> {} cues; mode={}; estimated_tokens={estimated}; estimated_bytes={estimated_bytes}; calls={calls}; hard_splits={hard_splits}; orphan_merges={orphan_merges}",
                cues.len(),
                result.len(),
                batch_mode_name(self.config.ai.batch_mode)
            )),
        )?;
        Ok(result)
    }

    pub(super) async fn segment_batch(
        &self,
        job_id: &str,
        stage: i64,
        cues: &[Cue],
        core_start: usize,
        preferred_end: usize,
    ) -> Result<(Vec<(usize, usize)>, i64, u64)> {
        let payload = json!({
            "task":"segment",
            "source_lang":self.config.translation.source_lang,
            "core_start":core_start,
            "preferred_end":preferred_end,
            "tokens":cues.iter().enumerate().map(|(i,c)|json!({
                "i":i,
                "start":c.start,
                "end":c.end,
                "text":c.source
            })).collect::<Vec<_>>()
        });
        // 分句输出偶发 JSON 截断（deepseek 输出限制），失败时复用翻译的重试次数退避重试。
        let attempts = self.config.ai.translation_batch_retries.saturating_add(1);
        let mut last_error = None;
        let mut result = None;
        for attempt in 1..=attempts {
            let r = self.call_ai(job_id, stage, payload.clone()).await;
            match r {
                Ok(r) => match parse_ranges(&r.value).and_then(|local| {
                    validate_ranges_cover(cues.len(), &local)?;
                    Ok(local)
                }) {
                    Ok(local) => {
                        result = Some((r, local));
                        break;
                    }
                    Err(error) => last_error = Some(error),
                },
                Err(error) if is_ai_global_fault(&error) => return Err(error),
                Err(error) => last_error = Some(error),
            }
            if attempt < attempts {
                self.db.event(
                    Some(job_id),
                    "warn",
                    &format!(
                        "分句窗口 {}..{} 第 {attempt}/{attempts} 次失败: {}",
                        core_start,
                        preferred_end,
                        last_error.as_ref().expect("分句重试前必有错误")
                    ),
                )?;
                ai_retry_backoff(attempt).await;
            }
        }
        let (r, local) = result.ok_or_else(|| {
            last_error
                .unwrap_or_else(|| anyhow::anyhow!("分句窗口 {core_start}..{preferred_end} 失败"))
        })?;
        Ok((local, r.output.duration_ms, r.output.peak_rss_kib))
    }

    pub(super) async fn translate(
        &self,
        job_id: &str,
        cues: &mut [Cue],
        checkpoint: &Path,
    ) -> Result<()> {
        let mut stage = self.ai_stage(job_id, "translation", &self.config.ai.translation_model)?;
        let budget = self.ai_token_budget()?;
        let estimated = estimate_translation_tokens(cues);
        let batches = if self.config.ai.batch_mode == BatchMode::WholeVideo {
            if estimated > budget {
                bail!(
                    "whole_video 翻译预计需要 {estimated} tokens，超过安全阈值 {budget}；请改用 adaptive"
                )
            }
            vec![(0, cues.len())]
        } else {
            translation_batches(cues, budget, self.config.ai.translation_batch_cues)?
        };
        if self.config.ai.translation_concurrency == 0 {
            bail!("translation_concurrency 必须大于 0")
        }
        let batch_inputs = batches
            .iter()
            .filter(|(start, end)| !translation_batch_checkpointed(cues, *start, *end))
            .map(|(start, end)| (*start, cues[*start..*end].to_vec()))
            .collect::<Vec<_>>();
        let reused_batches = batches.len() - batch_inputs.len();
        let concurrency = self
            .config
            .ai
            .translation_concurrency
            .min(batch_inputs.len().max(1));
        let stage_id = stage.id();
        let mut results = stream::iter(batch_inputs)
            .map(|(start, chunk)| async move {
                self.translate_batch_with_retry(job_id, stage_id, start, &chunk)
                    .await
            })
            .buffer_unordered(concurrency);
        let mut aggregate_call_ms = 0;
        let mut peak = 0;
        let mut checkpointed_batches = reused_batches;
        let mut failure = None;
        while let Some(result) = results.next().await {
            let (start, local, duration_ms, peak_rss_kib) = match result {
                Ok(result) => result,
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            };
            let global = local
                .into_iter()
                .map(|(index, translation)| (index + start, translation))
                .collect::<Vec<_>>();
            subtitle::apply_translations(cues, &global)?;
            subtitle::save_json(cues, checkpoint)?;
            checkpointed_batches += 1;
            aggregate_call_ms += duration_ms;
            peak = peak.max(peak_rss_kib);
        }
        // 先释放流，取消仍在飞的 DeepSeek 调用，再收尾阶段行。
        drop(results);
        let wall_duration_ms = stage.elapsed_ms();
        if let Some(error) = failure {
            let detail = format!("checkpointed={checkpointed_batches}/{}", batches.len());
            let error = error.context(detail);
            return Err(stage.fail(error, wall_duration_ms, peak));
        }
        stage.finish(
            "completed",
            wall_duration_ms,
            peak,
            Some(&format!(
                "{} cues; mode={}; estimated_tokens={estimated}; calls={}; reused_batches={reused_batches}; concurrency={concurrency}; aggregate_call_ms={aggregate_call_ms}",
                cues.len(),
                batch_mode_name(self.config.ai.batch_mode),
                batches.len() - reused_batches
            )),
        )?;
        Ok(())
    }

    pub(super) async fn translate_batch_with_retry(
        &self,
        job_id: &str,
        stage: i64,
        start: usize,
        chunk: &[Cue],
    ) -> Result<(usize, Vec<(usize, String)>, i64, u64)> {
        let items = chunk
            .iter()
            .enumerate()
            .map(|(i, cue)| json!({"i":i,"text":cue.source}))
            .collect::<Vec<_>>();
        let payload = json!({
            "task":"translate",
            "source_lang":self.config.translation.source_lang,
            "target_lang":self.config.translation.target_lang,
            "items":items
        });
        // 每次尝试都会带上不同的 feedback；call_ai 在调用边界统一登记审计行。
        let attempts = self.config.ai.translation_batch_retries.saturating_add(1);
        let mut aggregate_duration_ms = 0;
        let mut peak_rss_kib = 0;
        let mut last_error = None;
        let mut feedback: Option<String> = None;
        let range = format!("{}..{}", start, start + chunk.len());

        for attempt in 1..=attempts {
            let mut call_payload = payload.clone();
            if let Some(message) = &feedback {
                call_payload["feedback"] = json!(message);
            }
            match self.call_ai(job_id, stage, call_payload).await {
                Ok(result) => {
                    aggregate_duration_ms += result.output.duration_ms;
                    peak_rss_kib = peak_rss_kib.max(result.output.peak_rss_kib);
                    match parse_translations(&result.value).and_then(|translations| {
                        validate_translation_indexes(chunk.len(), &translations)?;
                        Ok(translations)
                    }) {
                        Ok(translations) => {
                            return Ok((start, translations, aggregate_duration_ms, peak_rss_kib));
                        }
                        Err(error) => {
                            let error_message = error.to_string();
                            last_error = Some(error);
                            // 输出结构无效时原样重试大概率再次失败：先带反馈让 AI 修正格式；
                            // 反馈仍无效则减半拆分重试，定位问题批次，避免整批 token 白烧。
                            if attempt < attempts {
                                feedback = Some(format!(
                                    "上一轮输出未通过解析：{error_message}。请只输出符合要求的 JSON：translations 数组必须按输入顺序包含每个 i 恰好一次，不要输出解释、Markdown 或额外字段。"
                                ));
                                self.db.event(
                                    Some(job_id),
                                    "warn",
                                    &format!(
                                        "翻译批次 {range} 输出无效，带反馈重试: {error_message}"
                                    ),
                                )?;
                                continue;
                            }
                            if chunk.len() > 1 {
                                return self
                                    .split_translation_batch(
                                        job_id,
                                        stage,
                                        start,
                                        chunk,
                                        aggregate_duration_ms,
                                        peak_rss_kib,
                                    )
                                    .await;
                            }
                        }
                    }
                }
                Err(error) if is_ai_global_fault(&error) => return Err(error),
                Err(error) => last_error = Some(error),
            }

            let error = last_error
                .as_ref()
                .expect("translation retry must retain the preceding error");
            self.db.event(
                Some(job_id),
                if attempt < attempts { "warn" } else { "error" },
                &format!("翻译批次 {range} 第 {attempt}/{attempts} 次失败: {error}"),
            )?;
            if attempt < attempts {
                // 指数退避对偶发故障收敛，同时限制上游 API 压力。
                ai_retry_backoff(attempt).await;
            }
        }

        // 重试耗尽仍失败：对可拆批次降半重试（缩小请求面定位问题），
        // 而不是让整个批次（可能 50-100 条）白烧后直接失败。
        if chunk.len() > 1 {
            self.db.event(
                Some(job_id),
                "warn",
                &format!("翻译批次 {range} 重试耗尽，自动降半重试"),
            )?;
            return self
                .split_translation_batch(
                    job_id,
                    stage,
                    start,
                    chunk,
                    aggregate_duration_ms,
                    peak_rss_kib,
                )
                .await;
        }

        Err(last_error
            .expect("translation retry loop must run at least once")
            .context(format!("翻译批次 {range} 在 {attempts} 次尝试后失败")))
    }

    /// 把翻译批次拆成左右两半分别重试，合并结果；用于结构无效或持续失败定位问题。
    pub(super) async fn split_translation_batch(
        &self,
        job_id: &str,
        stage: i64,
        start: usize,
        chunk: &[Cue],
        aggregate_duration_ms: i64,
        peak_rss_kib: u64,
    ) -> Result<(usize, Vec<(usize, String)>, i64, u64)> {
        let mid = chunk.len() / 2;
        let (left, right) = chunk.split_at(mid);
        let (_, left_result, left_ms, left_peak) =
            Box::pin(self.translate_batch_with_retry(job_id, stage, start, left)).await?;
        let (_, right_result, right_ms, right_peak) =
            Box::pin(self.translate_batch_with_retry(job_id, stage, start + mid, right)).await?;
        let merged = left_result
            .into_iter()
            .chain(
                right_result
                    .into_iter()
                    .map(|(index, text)| (index + mid, text)),
            )
            .collect::<Vec<_>>();
        Ok((
            start,
            merged,
            aggregate_duration_ms + left_ms + right_ms,
            peak_rss_kib.max(left_peak).max(right_peak),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::testing::cue;

    #[test]
    fn hard_segment_limits_split_model_ranges_deterministically() {
        let mut cues = vec![
            cue(0, "one two three four five six seven eight"),
            cue(
                1,
                "nine ten eleven twelve thirteen fourteen fifteen sixteen",
            ),
            cue(2, "short sentence"),
            cue(3, "another short sentence"),
        ];
        // 2..3 单独都很短，但 2 与 3 之间的静音间隔达到 0.8 秒，必须断开。
        cues[3].start = cues[2].end + SEGMENT_REQUIRED_GAP_SECONDS;
        cues[3].end = cues[3].start + 1.0;

        let repaired = enforce_segment_limits(&cues, &[(0, 3)]).unwrap();
        assert_eq!(repaired, vec![(0, 0), (1, 2), (3, 3)]);
    }

    #[test]
    fn translation_batch_requires_every_index_in_order() {
        let valid = vec![(0, "甲".into()), (1, "乙".into())];
        validate_translation_indexes(2, &valid).unwrap();
        let duplicate = vec![(0, "甲".into()), (0, "乙".into())];
        assert!(validate_translation_indexes(2, &duplicate).is_err());
    }

    #[test]
    fn cached_cues_require_valid_timeline_and_source() {
        let valid = vec![cue(0, "hello"), cue(1, "world")];
        validate_cached_cues(&valid).unwrap();

        let mut invalid_time = valid.clone();
        invalid_time[1].start = f64::NAN;
        assert!(validate_cached_cues(&invalid_time).is_err());

        let mut invalid_source = valid;
        invalid_source[0].source.clear();
        assert!(validate_cached_cues(&invalid_source).is_err());
    }

    #[test]
    fn subtitle_track_selection_falls_back_to_original_automatic_english() {
        let metadata = parse_subtitle_tracks(
            "warning on stdout\n{\"subtitles\":{},\"automatic_captions\":{\"en-ar\":[{}],\"en-zh-Hans\":[{}],\"en-orig\":[{}]}}\n",
        )
        .unwrap();
        let track = select_subtitle_track(&metadata, "en").unwrap();
        assert_eq!(
            track,
            SubtitleTrack {
                language: "en-orig".into(),
                kind: SubtitleTrackKind::Automatic,
            }
        );
        let args = subtitle_download_args(&track);
        assert!(args.contains(&"--write-auto-subs".to_string()));
        assert!(!args.contains(&"--write-subs".to_string()));

        let translated_only = parse_subtitle_tracks(
            r#"{"subtitles":null,"automatic_captions":{"en-ar":[{}],"en-zh-Hans":[{}]}}"#,
        )
        .unwrap();
        assert_eq!(select_subtitle_track(&translated_only, "en"), None);

        // 带 URL 时以 `tlang=` 为准：标签看似原语轨的翻译轨被排除，URL 直接借用输入。
        let with_urls = parse_subtitle_tracks(
            r#"{"automatic_captions":{"en":[{"ext":"vtt","url":"https://www.youtube.com/api/timedtext?v=x&lang=en"}],"en-orig":[{"url":"https://www.youtube.com/api/timedtext?v=x&lang=fr&tlang=en","name":"n"}],"fr":null}}"#,
        )
        .unwrap();
        assert_eq!(
            select_subtitle_track(&with_urls, "en").unwrap().language,
            "en"
        );
        let formats = with_urls.automatic_captions.as_ref().unwrap()["en"]
            .as_ref()
            .unwrap();
        assert!(matches!(
            formats[0].url,
            Some(TrackUrl(std::borrow::Cow::Borrowed(_)))
        ));
    }
    #[test]
    fn original_track_detection_trusts_caption_urls_only() {
        let detect = |json: &str| {
            detect_original_track(&parse_subtitle_tracks(json).unwrap(), "zh-CN")
                .map(|(track, language)| (track.language, track.kind, language))
        };
        let asr = |lang: &str| format!(r#"[{{"url":"https://y/api/timedtext?lang={lang}"}}]"#);
        let translated = r#"[{"url":"https://y/api/timedtext?lang=pt&tlang=en"}]"#;
        // 原声轨以 URL 不含 tlang 为准，翻译轨再多也不会被选中。
        assert_eq!(
            detect(&format!(
                r#"{{"automatic_captions":{{"en":{translated},"de":{translated},"pt":{0},"pt-orig":{0}}}}}"#,
                asr("pt")
            )),
            Some(("pt-orig".into(), SubtitleTrackKind::Automatic, "pt".into()))
        );
        // 同语言的人工字幕优先于语音识别。
        assert_eq!(
            detect(&format!(
                r#"{{"subtitles":{{"en":[{{}}],"ko":[{{}}]}},"automatic_captions":{{"ko":{}}}}}"#,
                asr("ko")
            )),
            Some(("ko".into(), SubtitleTrackKind::Manual, "ko".into()))
        );
        // 没有原声轨时只接受唯一的人工字幕；多种人工字幕无法判断原语。
        assert_eq!(
            detect(r#"{"subtitles":{"ja":[{}]}}"#),
            Some(("ja".into(), SubtitleTrackKind::Manual, "ja".into()))
        );
        assert_eq!(detect(r#"{"subtitles":{"ja":[{}],"fr":[{}]}}"#), None);
        // 没有 URL 佐证的自动字幕、以及本来就是目标语言的视频都不处理。
        assert_eq!(detect(r#"{"automatic_captions":{"de":[{}]}}"#), None);
        assert_eq!(
            detect(&format!(
                r#"{{"automatic_captions":{{"zh-Hans":{}}}}}"#,
                asr("zh-Hans")
            )),
            None
        );
    }

    #[tokio::test]
    async fn video_in_another_language_is_translated_from_its_own_caption_track() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let meta = crate::pipeline::testing::metadata();
        let db = crate::db::Database::open(&root.join("state.db")).unwrap();
        let id = db
            .create_job(crate::db::NewJob {
                channel_id: None,
                video_id: &meta.id,
                url: &meta.url,
                title: None,
                published: None,
                updated: None,
                transfer_mode: crate::model::TransferMode::Translated,
            })
            .unwrap()
            .unwrap();
        let job = db.get_job(&id).unwrap().unwrap();
        let mut config = Config::default();
        config.runtime.download_dir = root.join("downloads");
        let ytdlp = root.join("yt-dlp");
        fs::write(
            &ytdlp,
            format!(
                r#"#!/bin/sh
echo "$*" >> '{log}'
lang=; out=; print=
while [ $# -gt 0 ]; do
  case "$1" in
    --print) print=1; shift ;;
    --sub-langs) lang="$2"; shift ;;
    -o) out="$2"; shift ;;
  esac
  shift
done
if [ -n "$print" ]; then
  printf '%s\n' '{{"subtitles":{{}},"automatic_captions":{{"en":[{{"url":"https://y/api/timedtext?lang=de&tlang=en"}}],"de":[{{"url":"https://y/api/timedtext?lang=de"}}]}}}}'
  exit 0
fi
file=$(printf '%s' "$out" | sed "s/%(language)s.%(ext)s/$lang.vtt/")
printf 'WEBVTT\n\n00:00:01.000 --> 00:00:03.000\nHallo Welt\n' > "$file"
"#,
                log = root.join("ytdlp.log").display()
            ),
        )
        .unwrap();
        fs::set_permissions(&ytdlp, fs::Permissions::from_mode(0o755)).unwrap();
        config.youtube.yt_dlp = ytdlp.to_string_lossy().into_owned();
        let calls = root.join("ai-languages");
        let recorded = calls.clone();
        crate::pipeline::testing::mock_ai(&mut config, root, move |request| {
            use std::io::Write;
            let payload: serde_json::Value =
                serde_json::from_str(request["messages"][1]["content"].as_str().unwrap()).unwrap();
            let mut file = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&recorded)
                .unwrap();
            writeln!(file, "{}:{}", payload["task"], payload["source_lang"]).unwrap();
            let reply = if payload["task"] == "segment" {
                let last = payload["tokens"].as_array().unwrap().len() - 1;
                json!({"ranges":[{"start":0,"end":last}]})
            } else {
                json!({"translations":[{"i":0,"text":"你好世界"}]})
            };
            (
                axum::http::StatusCode::OK,
                crate::pipeline::testing::completion(reply),
            )
        })
        .await;
        let pipeline = Pipeline::new(config, db);
        let work = pipeline.config.runtime.download_dir.join(&meta.id);

        let first = pipeline.for_job(&job).unwrap();
        assert_eq!(first.config.translation.source_lang, "en");
        let cues = first
            .prepare_translated_subtitle(&job, &meta, &work, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cues[0].source, "Hallo Welt");
        assert_eq!(cues[0].translation.as_deref(), Some("你好世界"));
        assert_eq!(
            fs::read_to_string(&calls).unwrap(),
            "\"segment\":\"de\"\n\"translate\":\"de\"\n"
        );
        assert!(work.join("video.de-zh-CN.translated.json").exists());

        // 后续重试和 CC 补交直接沿用识别结果，不再查询字幕轨，也不再调用 AI。
        let again = pipeline.for_job(&job).unwrap();
        assert_eq!(again.config.translation.source_lang, "de");
        again
            .prepare_translated_subtitle(&job, &meta, &work, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fs::read_to_string(root.join("ytdlp.log"))
                .unwrap()
                .lines()
                .count(),
            2
        );
        assert_eq!(fs::read_to_string(&calls).unwrap().lines().count(), 2);
    }
}
