//! 投稿元数据：DeepSeek 生成中文标题/动态/标签，以及确定性的简介与 biliup 参数。
use super::Pipeline;
use super::ai::{
    AI_MAX_PAYLOAD_BYTES, AI_METADATA_OUTPUT_RESERVE_TOKENS, AI_PROMPT_OVERHEAD_TOKENS,
    estimate_text_tokens,
};
use crate::model::{PublicationMetadata, TransferMode, VideoMetadata};
use crate::subtitle::Cue;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

const BILIBILI_TID: i64 = 172;

const CORE_TAG: &str = "荒野乱斗";

const MAX_TITLE_WIDTH: usize = 70;

const MAX_DYNAMIC_WIDTH: usize = 120;

/// 频道标题前缀的宽度上限，保证留给 AI 标题的空间不少于 25 个汉字。
const MAX_TITLE_PREFIX_WIDTH: usize = 20;

/// 投稿元数据校验失败（如标题宽度超限）时，把原因作为反馈让 AI 重写的最大次数。
const PUBLICATION_FEEDBACK_RETRIES: usize = 2;

fn build_publication_payload(
    mode: TransferMode,
    meta: &VideoMetadata,
    cues: Option<&[Cue]>,
    budget: usize,
    title_max_width: usize,
) -> Result<Value> {
    if mode == TransferMode::Translated && cues.is_none_or(<[Cue]>::is_empty) {
        bail!("翻译字幕模式缺少双语字幕，不能生成投稿元数据")
    }
    let all_cues = cues.unwrap_or_default();
    let full_indices = (0..all_cues.len()).collect::<Vec<_>>();
    let full =
        publication_payload_value(mode, meta, all_cues, &full_indices, false, title_max_width);
    let (estimated, bytes) = publication_size(&full);
    if estimated <= budget && bytes <= AI_MAX_PAYLOAD_BYTES {
        return Ok(full);
    }
    if mode == TransferMode::Direct {
        bail!("YouTube 元数据超过 DeepSeek 输入限制: estimated_tokens={estimated}, bytes={bytes}")
    }

    let mut count = all_cues.len().saturating_sub(1).max(2);
    loop {
        let indices = uniform_sample_indices(all_cues.len(), count);
        let sampled =
            publication_payload_value(mode, meta, all_cues, &indices, true, title_max_width);
        let (estimated, bytes) = publication_size(&sampled);
        if estimated <= budget && bytes <= AI_MAX_PAYLOAD_BYTES {
            return Ok(sampled);
        }
        if count == 2 {
            bail!(
                "保留首尾字幕后投稿元数据仍超过 DeepSeek 输入限制: estimated_tokens={estimated}, bytes={bytes}"
            )
        }
        let token_count = count
            .saturating_mul(budget)
            .checked_div(estimated)
            .unwrap_or(0);
        let byte_count = count
            .saturating_mul(AI_MAX_PAYLOAD_BYTES)
            .checked_div(bytes)
            .unwrap_or(0);
        let shrunk = token_count.min(byte_count);
        count = shrunk.clamp(2, count - 1);
    }
}

fn publication_payload_value(
    mode: TransferMode,
    meta: &VideoMetadata,
    cues: &[Cue],
    indices: &[usize],
    sampled: bool,
    title_max_width: usize,
) -> Value {
    let source_url = meta.webpage_url.as_deref().unwrap_or(&meta.url);
    json!({
        "task": "publish_metadata",
        "transfer_mode": mode.to_string(),
        "title_max_width": title_max_width,
        "youtube": {
            "title": meta.title,
            "description": meta.description.as_deref().unwrap_or(""),
            "url": source_url,
            "uploader": meta.uploader.as_deref().or(meta.channel.as_deref()).unwrap_or(""),
            "published_date": publication_date(meta),
        },
        "subtitle_sampling": {
            "sampled": sampled,
            "total": cues.len(),
            "included": indices.len(),
        },
        "subtitles": indices.iter().map(|&i| {
            let cue = &cues[i];
            json!({
                "i": i,
                "start": cue.start,
                "end": cue.end,
                "source": cue.source,
                "translation": cue.translation.as_deref().unwrap_or(""),
            })
        }).collect::<Vec<_>>(),
    })
}

fn publication_size(payload: &Value) -> (usize, usize) {
    let text = payload.to_string();
    let tokens = AI_PROMPT_OVERHEAD_TOKENS
        .saturating_add(AI_METADATA_OUTPUT_RESERVE_TOKENS)
        .saturating_add(estimate_text_tokens(&text));
    (tokens, text.len())
}

fn uniform_sample_indices(len: usize, count: usize) -> Vec<usize> {
    if count >= len {
        return (0..len).collect();
    }
    if len == 0 || count == 0 {
        return Vec::new();
    }
    if count == 1 {
        return vec![0];
    }
    (0..count)
        .map(|slot| slot * (len - 1) / (count - 1))
        .collect()
}

fn parse_publication_metadata(value: &Value) -> Result<PublicationMetadata> {
    let text = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_str)
            .map(sanitize_publication_text)
            .with_context(|| format!("DeepSeek 投稿元数据缺少字符串 {key}"))
    };
    let (title, dynamic) = (text("title")?, text("dynamic")?);
    // 标签固定为“荒野乱斗”，AI 即使输出 tags 也忽略。
    // 注意：这里只负责解析，不做内容校验——校验统一由调用方（publish_metadata
    // 重试循环）执行，否则校验错误会走“解析失败”分支而跳过反馈重试。
    Ok(PublicationMetadata {
        title,
        dynamic,
        tags: fixed_tags(),
        tid: BILIBILI_TID,
        raw_json: value.to_string(),
    })
}

/// 只替换反馈字段，避免每次试探可用长度都复制整份字幕。
fn set_feedback(payload: &mut Value, feedback: &str, budget: usize) {
    let fits = |payload: &Value| {
        let (tokens, bytes) = publication_size(payload);
        tokens <= budget && bytes <= AI_MAX_PAYLOAD_BYTES
    };
    payload["feedback"] = json!(feedback);
    if fits(payload) {
        return;
    }
    let mut low = 0;
    let mut high = feedback.chars().count();
    while low < high {
        let mid = (low + high).div_ceil(2);
        payload["feedback"] = Value::String(feedback.chars().take(mid).collect());
        if fits(payload) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    if low == 0 {
        if let Some(object) = payload.as_object_mut() {
            object.remove("feedback");
        }
    } else {
        payload["feedback"] = Value::String(feedback.chars().take(low).collect());
    }
}

/// 校验频道标题前缀（如 `[SANS]`）。前缀会原样进入投稿标题，所以遵守同样的内容规则。
pub fn normalize_title_prefix(prefix: &str) -> Result<String> {
    let prefix = prefix.trim();
    validate_text_field("标题前缀", prefix, MAX_TITLE_PREFIX_WIDTH)?;
    if has_link_or_hashtag(prefix) || prefix.chars().any(is_emoji) {
        bail!("标题前缀含链接、话题或 emoji")
    }
    Ok(prefix.to_string())
}

/// 去掉标题里与频道前缀重复的【荒野乱斗】【频道名】标记；只剩标记时保留原标题。
fn strip_redundant_tags(title: &str, prefix: &str, channel_name: &str) -> String {
    let redundant = [
        CORE_TAG,
        channel_name.trim(),
        prefix.trim_matches(['[', ']']),
    ];
    let mut kept = String::new();
    let mut rest = title;
    while let Some((before, after)) = rest.split_once('【') {
        let Some((tag, tail)) = after.split_once('】') else {
            break;
        };
        kept.push_str(before);
        if !redundant
            .iter()
            .any(|name| tag.trim().eq_ignore_ascii_case(name))
        {
            kept.push_str(&format!("【{tag}】"));
        }
        rest = tail;
    }
    kept.push_str(rest);
    let kept = kept.trim();
    if kept.is_empty() { title } else { kept }.to_string()
}

fn repair_publication_metadata(
    metadata: &PublicationMetadata,
    title_max_width: usize,
) -> PublicationMetadata {
    PublicationMetadata {
        title: shorten_to_chinese_width(
            &sanitize_publication_text(&metadata.title),
            title_max_width,
        ),
        dynamic: shorten_to_chinese_width(
            &sanitize_publication_text(&metadata.dynamic),
            MAX_DYNAMIC_WIDTH,
        ),
        tags: fixed_tags(),
        tid: BILIBILI_TID,
        raw_json: metadata.raw_json.clone(),
    }
}

/// AI 已经收到宽度反馈却仍可能连续输出超限文本。最后一次反馈失败后使用确定性
/// 裁剪兜底，避免同一条任务在外层重试中反复调用 AI，最终仅因文案过长进入死信。
///
/// 中文/全角字符按 2 宽度、ASCII 按 1 宽度；发生裁剪时预留一个全角省略号，
/// 因而返回值始终不会超过 `max_width`。
fn shorten_to_chinese_width(text: &str, max_width: usize) -> String {
    let text = text.trim();
    if chinese_width(text) <= max_width {
        return text.to_string();
    }
    if max_width == 0 {
        return String::new();
    }

    const ELLIPSIS: char = '…';
    let ellipsis_width = 2;
    let content_limit = max_width.saturating_sub(ellipsis_width);
    let mut shortened = String::new();
    let mut width = 0;
    for ch in text.chars() {
        if width + char_width(ch) > content_limit {
            break;
        }
        shortened.push(ch);
        width += char_width(ch);
    }
    let shortened = shortened.trim_end();
    if shortened.is_empty() {
        return text
            .chars()
            .next()
            .filter(|ch| char_width(*ch) <= max_width)
            .map(String::from)
            .unwrap_or_default();
    }
    format!("{shortened}{ELLIPSIS}")
}

fn validate_publication_metadata(
    metadata: &PublicationMetadata,
    title_max_width: usize,
) -> Result<()> {
    validate_text_field("标题", &metadata.title, title_max_width)?;
    validate_text_field("动态", &metadata.dynamic, MAX_DYNAMIC_WIDTH)?;
    if has_link_or_hashtag(&metadata.title) {
        bail!("标题含链接或话题")
    }
    if metadata.tid != BILIBILI_TID {
        bail!("投稿分区必须为 {BILIBILI_TID}，实际为 {}", metadata.tid)
    }
    if metadata.tags != fixed_tags() {
        bail!("投稿标签只能是“{CORE_TAG}”")
    }
    if has_link_or_hashtag(&metadata.dynamic)
        || ["关注我", "点赞", "投币", "三连", "订阅频道", "转发"]
            .iter()
            .any(|needle| metadata.dynamic.contains(needle))
    {
        bail!("动态含链接、话题或引导互动内容")
    }
    // 新解析的元数据已经被 sanitize_publication_text 剥过 emoji，但这里仍要查：
    // publish_metadata 对数据库里已保存的旧元数据也会跑一遍校验。
    if metadata.title.chars().any(is_emoji) || metadata.dynamic.chars().any(is_emoji) {
        bail!("标题或动态含 emoji")
    }
    let sentence_ends = metadata
        .dynamic
        .chars()
        .filter(|ch| matches!(ch, '。' | '！' | '？' | '!' | '?'))
        .count();
    if sentence_ends > 2 {
        bail!("动态超过 2 句")
    }
    Ok(())
}

fn has_link_or_hashtag(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    text.contains(['#', '＃']) || LINK_NEEDLES.iter().any(|needle| lower.contains(needle))
}

fn validate_text_field(label: &str, text: &str, max_width: usize) -> Result<()> {
    if text.trim().is_empty() || text.chars().any(char::is_control) {
        bail!("{label}为空或含控制字符")
    }
    let width = chinese_width(text);
    if width > max_width {
        bail!("{label}宽度 {width} 超过上限 {max_width}")
    }
    Ok(())
}

/// 中文/全角字符按 2 宽度、ASCII 按 1 宽度。
fn char_width(ch: char) -> usize {
    if ch.is_ascii() { 1 } else { 2 }
}

fn chinese_width(text: &str) -> usize {
    text.chars().map(char_width).sum()
}

fn is_emoji(ch: char) -> bool {
    matches!(ch as u32,
        0x1F000..=0x1FAFF | 0x2600..=0x26FF | 0x2700..=0x27BF | 0xFE00..=0xFE0F)
}

fn sanitize_publication_text(text: &str) -> String {
    let cleaned = text
        .chars()
        .filter(|ch| !is_emoji(*ch) && !matches!(*ch, '\u{200D}' | '\u{20E3}'))
        .collect::<String>();
    let stripped = join_tokens(&cleaned, strip_link_and_hashtag);
    if !stripped.is_empty() {
        return stripped;
    }
    // 整段都是话题或链接（真实案例：原视频标题就叫 `#sync`，且没有简介）。
    // 此时保词去标记，好过清洗出空标题——空标题一样过不了校验，任务照样进死信。
    join_tokens(&cleaned, drop_link_keep_words)
}

fn join_tokens(text: &str, keep: fn(&str) -> Option<String>) -> String {
    text.split_whitespace()
        .filter_map(keep)
        .collect::<Vec<_>>()
        .join(" ")
}

const LINK_NEEDLES: [&str; 3] = ["http://", "https://", "www."];

/// 砍掉 token 中从链接或话题标记开始的部分，整段变空时丢弃这个 token。
///
/// YouTube 原标题常带 `#bs #brawlstars` 这类尾巴，AI 忠实翻译时会照抄；校验拒绝
/// 后即使带反馈重试也未必纠正得掉，最终把任务推进死信。这里在解析阶段确定性地
/// 剥掉，校验只作为兜底。
fn strip_link_and_hashtag(token: &str) -> Option<String> {
    let lower = token.to_ascii_lowercase();
    let cut = token
        .char_indices()
        .find(|(_, ch)| matches!(ch, '#' | '＃'))
        .map(|(index, _)| index)
        .into_iter()
        .chain(LINK_NEEDLES.iter().filter_map(|needle| lower.find(needle)))
        .min()
        .unwrap_or(token.len());
    let kept = token[..cut].trim();
    (!kept.is_empty()).then(|| kept.to_string())
}

/// 退让版清洗：只删话题标记本身、整词丢掉链接，词还留着。
fn drop_link_keep_words(token: &str) -> Option<String> {
    let lower = token.to_ascii_lowercase();
    if LINK_NEEDLES.iter().any(|needle| lower.contains(needle)) {
        return None;
    }
    let kept = token
        .chars()
        .filter(|ch| !matches!(ch, '#' | '＃'))
        .collect::<String>();
    let kept = kept.trim();
    (!kept.is_empty()).then(|| kept.to_string())
}

/// 所有投稿只打“荒野乱斗”一个标签。
fn fixed_tags() -> Vec<String> {
    vec![CORE_TAG.to_string()]
}

fn publication_date(meta: &VideoMetadata) -> String {
    if let Some(date) = meta.upload_date.as_deref()
        && date.len() == 8
        && date.chars().all(|ch| ch.is_ascii_digit())
    {
        return format!("{}-{}-{}", &date[..4], &date[4..6], &date[6..]);
    }
    meta.timestamp
        .and_then(|timestamp| DateTime::<Utc>::from_timestamp(timestamp, 0))
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "未知".to_string())
}

fn build_description(meta: &VideoMetadata) -> String {
    let source_url = meta.webpage_url.as_deref().unwrap_or(&meta.url);
    let uploader = meta
        .uploader
        .as_deref()
        .or(meta.channel.as_deref())
        .unwrap_or("未知");
    let mut lines = Vec::with_capacity(5);
    if let Some(title) = original_title_without_hashtags(&meta.title) {
        lines.push(format!("原标题：{title}"));
    }
    lines.extend([
        format!("来源：{source_url}"),
        format!("原作者：{uploader}"),
        format!("原视频发布时间：{}", publication_date(meta)),
        "处理工具：https://github.com/Mist-wu/y2b-rs".to_string(),
    ]);
    lines.join("\n")
}

fn original_title_without_hashtags(title: &str) -> Option<String> {
    let clean = title
        .split_whitespace()
        .filter(|part| !part.starts_with('#') && !part.starts_with('＃'))
        .collect::<Vec<_>>()
        .join(" ");
    (!clean.is_empty()).then_some(clean)
}

pub(super) fn build_upload_args(
    metadata: &PublicationMetadata,
    meta: &VideoMetadata,
) -> Vec<String> {
    vec![
        "--submit".into(),
        "web".into(),
        // Bind free-form values to their flags so leading hyphens stay literal.
        format!("--title={}", metadata.title),
        format!("--desc={}", build_description(meta)),
        format!("--tag={}", metadata.tags.join(",")),
        "--tid".into(),
        BILIBILI_TID.to_string(),
        format!("--dynamic={}", metadata.dynamic),
        "--copyright".into(),
        "1".into(),
        "--no-reprint".into(),
        "0".into(),
        "--limit".into(),
        "1".into(),
    ]
}

impl Pipeline {
    // 准备、重试和上传边界共用同一套旧文案校验和修复规则。
    pub(super) fn saved_publication(&self, job_id: &str) -> Result<Option<PublicationMetadata>> {
        let Some(saved) = self.db.publication_metadata(job_id)? else {
            return Ok(None);
        };
        if validate_publication_metadata(&saved, MAX_TITLE_WIDTH).is_ok() {
            return Ok(Some(saved));
        }
        let repaired = repair_publication_metadata(&saved, MAX_TITLE_WIDTH);
        if validate_publication_metadata(&repaired, MAX_TITLE_WIDTH).is_err() {
            tracing::warn!(job_id, "已保存的投稿元数据无法清洗通过校验，需要重新准备");
            return Ok(None);
        }
        self.db.save_publication_metadata(job_id, &repaired)?;
        Ok(Some(repaired))
    }

    pub(super) async fn publish_metadata(
        &self,
        job_id: &str,
        mode: TransferMode,
        meta: &VideoMetadata,
        cues: Option<&[Cue]>,
    ) -> Result<()> {
        let budget = self.ai_token_budget()?;
        let mut stage = self.ai_stage(job_id, "publish_metadata", &self.config.ai.model)?;
        // 前缀由程序拼接，不交给 AI；AI 标题只能用扣除前缀后的宽度，落库的是最终标题。
        let channel = self
            .db
            .channel_title_prefix(job_id, meta.channel_id.as_deref())?;
        let prefix = channel.as_ref().map_or("", |(prefix, _)| prefix.as_str());
        let title_max_width = MAX_TITLE_WIDTH.saturating_sub(chinese_width(prefix));
        let mut payload = build_publication_payload(mode, meta, cues, budget, title_max_width)?;
        for attempt in 0..=PUBLICATION_FEEDBACK_RETRIES {
            let r = match self.call_ai(job_id, stage.id(), &payload).await {
                Ok(result) => result,
                Err(error) => return Err(stage.fail_now(error, 0)),
            };
            let duration_ms = r.duration_ms;
            let mut metadata = match parse_publication_metadata(&r.value) {
                Ok(metadata) => metadata,
                Err(error) => return Err(stage.fail(error, duration_ms, 0)),
            };
            if let Some((prefix, name)) = &channel {
                metadata.title = strip_redundant_tags(&metadata.title, prefix, name);
            }
            let (mut metadata, detail) = if let Err(error) =
                validate_publication_metadata(&metadata, title_max_width)
            {
                if attempt < PUBLICATION_FEEDBACK_RETRIES {
                    let feedback = format!(
                        "上一轮输出被拒绝：{error}。请按原因修正（通常需要缩短标题/动态）后重新输出完整 JSON。"
                    );
                    set_feedback(&mut payload, &feedback, budget);
                    continue;
                }
                // 模型已经用尽反馈重写机会。对可确定修复的清洗/宽度问题做一次
                // 本地兜底，避免外层把整条视频重新跑 5 次、重复消耗 AI 调用。
                let repaired = repair_publication_metadata(&metadata, title_max_width);
                if let Err(repair_error) = validate_publication_metadata(&repaired, title_max_width)
                {
                    return Err(stage.fail(
                        repair_error.context(format!("AI 最终输出校验失败: {error}")),
                        duration_ms,
                        0,
                    ));
                }
                let detail = format!("{} 次 AI 尝试后由确定性清洗通过校验", attempt + 1);
                (repaired, detail)
            } else {
                let detail = format!("{} 次尝试后通过校验", attempt + 1);
                (metadata, detail)
            };
            metadata.title.insert_str(0, prefix);
            if let Err(error) = self.db.save_publication_metadata(job_id, &metadata) {
                return Err(stage.fail(error, duration_ms, 0));
            }
            stage.finish("completed", duration_ms, 0, Some(&detail))?;
            return Ok(());
        }
        unreachable!("publish_metadata 重试循环必须收敛")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::testing::metadata;

    #[test]
    fn feedback_only_uses_remaining_budget_and_replaces_previous_message() {
        let mut payload = json!({"subtitles":["甲","乙"]});
        let base = payload.clone();
        set_feedback(&mut payload, "先前消息", usize::MAX);
        let budget = publication_size(&payload).0;
        set_feedback(&mut payload, "新的反馈需要截断", budget);
        assert_eq!(payload["feedback"], "新的反馈");
        set_feedback(&mut payload, "无空间", publication_size(&base).0);
        assert_eq!(payload, base);
    }

    #[test]
    fn publication_metadata_repairs_overwide_ai_text_without_exceeding_limits() {
        let metadata = PublicationMetadata {
            title: "世界第一冲分实录".repeat(8),
            dynamic: "本期展示职业段位冲分全过程，包括阵容选择、关键团战和最后一局极限翻盘。"
                .repeat(5),
            tags: vec!["荒野乱斗".into()],
            tid: BILIBILI_TID,
            raw_json: "{}".into(),
        };

        let repaired = repair_publication_metadata(&metadata, MAX_TITLE_WIDTH);
        assert!(chinese_width(&repaired.title) <= MAX_TITLE_WIDTH);
        assert!(chinese_width(&repaired.dynamic) <= MAX_DYNAMIC_WIDTH);
        assert!(repaired.title.ends_with('…'));
        assert!(repaired.dynamic.ends_with('…'));
        validate_publication_metadata(&repaired, MAX_TITLE_WIDTH).unwrap();
    }

    fn parse_upload_args(args: Vec<String>) -> clap::ArgMatches {
        clap::Command::new("upload")
            .args(
                [
                    "submit",
                    "title",
                    "desc",
                    "tag",
                    "tid",
                    "dynamic",
                    "copyright",
                    "no-reprint",
                    "limit",
                ]
                .into_iter()
                .map(|name| clap::Arg::new(name).long(name).num_args(1).required(true)),
            )
            .try_get_matches_from(std::iter::once("upload".to_owned()).chain(args))
            .expect("upload metadata must parse as literal option values")
    }

    #[test]
    fn upload_args_preserve_hyphen_prefixed_metadata_as_literal_values() {
        for title in ["-14…", "--help", "--copyright=2", "- 标题 = \"原文\""] {
            let publication = PublicationMetadata {
                title: title.into(),
                dynamic: "--help\n- 动态 = \"原文\"".into(),
                tags: vec!["-自定义标签".into()],
                tid: BILIBILI_TID,
                raw_json: String::new(),
            };
            let parsed = parse_upload_args(build_upload_args(&publication, &metadata()));
            assert_eq!(parsed.get_one::<String>("title").unwrap(), title);
            assert_eq!(
                parsed.get_one::<String>("dynamic").unwrap(),
                &publication.dynamic
            );
            assert_eq!(parsed.get_one::<String>("tag").unwrap(), "-自定义标签");
            assert_eq!(parsed.get_one::<String>("copyright").unwrap(), "1");
        }
    }

    #[test]
    fn upload_args_are_fixed_original_metadata_and_detailed_description() {
        let publication = parse_publication_metadata(&json!({
            "title": "2026年最佳排位赛",
            "dynamic": "最后一局上演极限翻盘。",
            "tags": ["荒野乱斗", "排位赛"]
        }))
        .unwrap();
        let args = build_upload_args(&publication, &metadata());
        assert!(!args.iter().any(|value| value == "--source"));
        let parsed = parse_upload_args(args);
        let value = |name: &str| parsed.get_one::<String>(name).unwrap().as_str();
        assert_eq!(value("tid"), "172");
        assert_eq!(value("submit"), "web");
        assert_eq!(value("copyright"), "1");
        assert_eq!(value("no-reprint"), "0");
        assert_eq!(value("title"), "2026年最佳排位赛");
        assert_eq!(value("tag"), "荒野乱斗");
        assert_eq!(value("dynamic"), "最后一局上演极限翻盘。");
        let description = value("desc");
        assert!(description.contains("原标题：Best Ranked Match 2026"));
        assert!(description.contains("来源：https://www.youtube.com/watch?v=video"));
        assert!(description.contains("原作者：Player One"));
        assert!(description.contains("原视频发布时间："));
        assert!(!description.contains("原发布日期："));
        assert!(description.contains("处理工具：https://github.com/Mist-wu/y2b-rs"));
        assert!(!description.contains("处理方式"));
    }

    #[test]
    fn tags_are_always_only_the_core_tag() {
        let parsed = parse_publication_metadata(&json!({
            "title": "标题",
            "dynamic": "动态。",
        }))
        .unwrap();
        assert_eq!(parsed.tags, vec![CORE_TAG.to_string()]);

        let saved = PublicationMetadata {
            tags: vec![CORE_TAG.into(), "排位赛".into()],
            ..parsed
        };
        assert!(validate_publication_metadata(&saved, MAX_TITLE_WIDTH).is_err());
        let accepted = repair_publication_metadata(&saved, MAX_TITLE_WIDTH);
        validate_publication_metadata(&accepted, MAX_TITLE_WIDTH).unwrap();
        assert_eq!(accepted.tags, vec![CORE_TAG.to_string()]);
    }

    #[test]
    fn redundant_channel_tags_are_removed_only_when_text_remains() {
        let strip = |title| strip_redundant_tags(title, "[Sitetampo]", "してたんぽ");
        assert_eq!(
            strip("【荒野乱斗】后手选人最强！【してたんぽ】"),
            "后手选人最强！"
        );
        assert_eq!(strip("【荒野乱斗】太强了【sitetampo】"), "太强了");
        assert_eq!(strip("冲击职业段位【直播】"), "冲击职业段位【直播】");
        assert_eq!(strip("【荒野乱斗】"), "【荒野乱斗】");
        assert_eq!(strip("未闭合【荒野乱斗"), "未闭合【荒野乱斗");
    }

    #[test]
    fn title_prefix_rejects_unusable_values() {
        assert_eq!(
            normalize_title_prefix(" [BSC Highlights] ").unwrap(),
            "[BSC Highlights]"
        );
        for bad in ["", " ", "[a\nb]", "[#bs]", "[❄️]", "[aaaaaaaaaaaaaaaaaaaa]"] {
            assert!(normalize_title_prefix(bad).is_err(), "{bad:?}");
        }
    }

    #[tokio::test]
    async fn channel_prefix_is_added_once_and_only_the_ai_title_is_shortened() {
        let directory = tempfile::tempdir().unwrap();
        let db = crate::Database::open(&directory.path().join("state.db")).unwrap();
        let channel = db
            .add_channel("UC-test", "sans", "url", "feed", TransferMode::Direct)
            .unwrap();
        let job = |video_id, channel_id| {
            db.create_job(crate::NewJob {
                channel_id,
                video_id,
                url: "https://youtu.be/video",
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap()
        };
        let mut config = crate::Config::default();
        crate::pipeline::testing::mock_ai(&mut config, directory.path(), |request| {
            // 频道有前缀时 AI 总是超宽，走到最后的确定性裁剪。
            let long = request.to_string().contains("title_max_width\\\":64");
            let title = if long {
                "世界第一冲分实录".repeat(8)
            } else {
                "全球第一冲分".to_string()
            };
            (
                axum::http::StatusCode::OK,
                crate::pipeline::testing::completion(json!({"title": title, "dynamic": "动态。"})),
            )
        })
        .await;
        let pipeline = Pipeline::new(config, db.clone());
        let publish = async |id: &str, meta: &VideoMetadata| {
            pipeline
                .publish_metadata(id, TransferMode::Direct, meta, None)
                .await
                .unwrap();
            pipeline.saved_publication(id).unwrap().unwrap().title
        };

        let plain = job("plainVID000", Some(channel));
        assert_eq!(publish(&plain, &metadata()).await, "全球第一冲分");

        db.set_channel_title_prefix(channel, Some("[SANS]"))
            .unwrap();
        // 手动任务没有 channel_id，靠视频元数据里的 YouTube 频道 ID 认出频道。
        for id in [job("trackedVID0", Some(channel)), job("manualVID00", None)] {
            let title = publish(&id, &metadata()).await;
            assert!(title.starts_with("[SANS]世界第一"), "{title}");
            assert!(title.ends_with('…'), "{title}");
            assert!(chinese_width(&title) <= MAX_TITLE_WIDTH);
            assert_eq!(title.matches("[SANS]").count(), 1);
        }
        let mut other = metadata();
        other.channel_id = Some("UC-other".into());
        assert_eq!(
            publish(&job("otherVID000", None), &other).await,
            "全球第一冲分"
        );
    }
}
