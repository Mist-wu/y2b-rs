//! 从外部文件加载提示词、策略和词库；每个 Pipeline 只加载一次。
use crate::db::glossary::normalize_term as normalize;
use anyhow::{Context, Result};
use regex::{Regex, RegexBuilder};
use serde_json::Value;
use std::{collections::BTreeMap, fs, path::Path};

struct Term {
    source: String,
    normalized: String,
    translation: String,
}

struct Pattern {
    regex: Regex,
    right_boundary: bool,
    translation: String,
}

pub(super) struct PromptPolicy {
    system_prompt: String,
    policy: Value,
    terms: Vec<Term>,
    curated: Vec<Term>,
    patterns: Vec<Pattern>,
}

fn boundary_matches(text: &str, start: usize, end: usize, left: bool, right: bool) -> bool {
    (!left || start == 0 || !text.as_bytes()[start - 1].is_ascii_alphanumeric())
        && (!right || end == text.len() || !text.as_bytes()[end].is_ascii_alphanumeric())
}

impl Term {
    fn matches(&self, text: &str) -> bool {
        let left = self.normalized.as_bytes()[0].is_ascii_alphanumeric();
        let right = self.normalized.as_bytes()[self.normalized.len() - 1].is_ascii_alphanumeric();
        text.match_indices(&self.normalized)
            .any(|(start, term)| boundary_matches(text, start, start + term.len(), left, right))
    }
}

fn terms(layer: &Value) -> Vec<Term> {
    layer
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(source, entry)| {
            let translation = entry.as_str().or_else(|| entry["translation"].as_str())?;
            let normalized = normalize(source);
            (!normalized.is_empty()).then(|| Term {
                source: source.clone(),
                normalized,
                translation: translation.to_owned(),
            })
        })
        .collect()
}

fn custom_terms(custom: &BTreeMap<String, String>) -> Vec<Term> {
    custom
        .iter()
        .map(|(source, translation)| Term {
            source: source.clone(),
            normalized: normalize(source),
            translation: translation.clone(),
        })
        .filter(|term| !term.normalized.is_empty())
        .collect()
}

fn select_terms(selected: &mut BTreeMap<String, (String, String)>, terms: &[Term], text: &str) {
    for term in terms.iter().filter(|term| term.matches(text)) {
        selected.insert(
            term.normalized.clone(),
            (term.source.clone(), term.translation.clone()),
        );
    }
}

impl PromptPolicy {
    pub(super) fn load(path: &Path) -> Result<Self> {
        let prompt_path = path.with_file_name("system-prompt.txt");
        let system_prompt = fs::read_to_string(&prompt_path)
            .with_context(|| format!("读取 AI 提示词 {}", prompt_path.display()))?;
        anyhow::ensure!(!system_prompt.trim().is_empty(), "AI 提示词不能为空");
        let policy: Value = serde_json::from_slice(&fs::read(path).context("读取 AI policy")?)
            .context("AI policy JSON 无效")?;
        anyhow::ensure!(policy.is_object(), "AI policy 必须是 JSON 对象");
        let mut merged = BTreeMap::new();
        let mut patterns = Vec::new();
        let glossary_path = path.with_file_name("brawl-stars-glossary.json");
        if path
            .file_name()
            .is_none_or(|name| name != "audit-policy.json")
            && glossary_path.exists()
        {
            let doc: Value =
                serde_json::from_slice(&fs::read(&glossary_path)?).context("官方词库 JSON 无效")?;
            let layers = if doc["version"] == 1 {
                vec![&doc["glossary"]]
            } else {
                vec![&doc["legacy"], &doc["active"]]
            };
            for layer in layers {
                for term in terms(layer) {
                    merged.insert(term.normalized.clone(), term);
                }
            }
            for rule in doc["patterns"].as_array().into_iter().flatten() {
                let (Some(pattern), Some(translation)) =
                    (rule["pattern"].as_str(), rule["translation"].as_str())
                else {
                    continue;
                };
                // 左边界必须参与搜索，避免先匹配后过滤时跳过逗号后的合法数值。
                // 捕获组 1 保留原始词条，排除为模拟 lookbehind 消耗的前导字符。
                let left_boundary = pattern.starts_with("(?<![A-Za-z0-9])");
                let right_boundary = pattern.ends_with("(?![A-Za-z0-9])");
                let core = pattern
                    .trim_start_matches("(?<![A-Za-z0-9])")
                    .trim_end_matches("(?![A-Za-z0-9])");
                let core = if left_boundary {
                    format!("(?:^|[^A-Za-z0-9])({core})")
                } else {
                    format!("({core})")
                };
                let flags = rule["flags"].as_str().unwrap_or("i");
                patterns.push(Pattern {
                    regex: RegexBuilder::new(&core)
                        .case_insensitive(flags.contains('i'))
                        .multi_line(flags.contains('m'))
                        .dot_matches_new_line(flags.contains('s'))
                        .build()
                        .context("官方词库 pattern 无效")?,
                    right_boundary,
                    translation: translation.into(),
                });
            }
        }
        let curated = terms(&policy["glossary"]);
        Ok(Self {
            system_prompt,
            policy,
            terms: merged.into_values().collect(),
            curated,
            patterns,
        })
    }

    /// 输入中出现的全部词条。`custom` 是数据库里的自定义词条，优先于随 release 发布的各层。
    pub(super) fn glossary(&self, input: &str, custom: &BTreeMap<String, String>) -> Value {
        let normalized = normalize(input);
        let mut selected = BTreeMap::new();
        select_terms(&mut selected, &self.terms, &normalized);
        for pattern in &self.patterns {
            for captures in pattern.regex.captures_iter(input) {
                let matched = captures.get(1).expect("regex term capture");
                if !boundary_matches(
                    input,
                    matched.start(),
                    matched.end(),
                    false,
                    pattern.right_boundary,
                ) {
                    continue;
                }
                let mut translation = pattern.translation.clone();
                for index in 2..captures.len() {
                    translation = translation.replace(
                        &format!("{{{}}}", index - 1),
                        captures.get(index).map_or("", |m| m.as_str()),
                    );
                }
                selected.insert(
                    normalize(matched.as_str()),
                    (matched.as_str().to_owned(), translation),
                );
            }
        }
        select_terms(&mut selected, &self.curated, &normalized);
        select_terms(&mut selected, &custom_terms(custom), &normalized);
        Value::Object(
            selected
                .into_values()
                .map(|(s, t)| (s, Value::String(t)))
                .collect(),
        )
    }

    pub(super) fn system_prompt(&self, input: &str, custom: &BTreeMap<String, String>) -> String {
        let mut policy = self.policy.clone();
        policy["glossary"] = self.glossary(input, custom);
        format!(
            "{}{}",
            self.system_prompt,
            serde_json::to_string_pretty(&policy).expect("JSON value serializes")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_terms_override_every_released_layer_and_only_apply_when_present() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("pi/policy.json");
        let policy = PromptPolicy::load(&path).unwrap();
        let none = BTreeMap::new();
        let text = "Mortis meets NEW  brawler tonight";
        assert_eq!(policy.glossary(text, &none)["Mortis"], "莫提斯");
        let custom = [
            ("mortis", "测试甲"),
            ("New Brawler", "测试乙"),
            ("absent", "测试丙"),
        ]
        .map(|(source, translation)| (source.to_owned(), translation.to_owned()))
        .into();
        let glossary = policy.glossary(text, &custom);
        assert_eq!(glossary["mortis"], "测试甲");
        assert!(glossary.get("Mortis").is_none());
        assert_eq!(glossary["New Brawler"], "测试乙");
        assert!(glossary.get("absent").is_none());
        assert!(policy.system_prompt(text, &custom).contains("测试乙"));
    }
}
