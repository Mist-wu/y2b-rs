//! 自定义词条：不随 release 发布，改动后下一次 AI 请求即生效。
use super::{rows::*, *};
use std::collections::BTreeMap;

const CUSTOM_GLOSSARY: &str = "glossary.custom";
const MAX_TERM_CHARS: usize = 100;

/// 词条按空白折叠、忽略大小写匹配；同一写法只能有一个译名。
pub(crate) fn normalize_term(term: &str) -> String {
    term.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn clean_term(text: &str, label: &str) -> Result<String> {
    let clean = text.split_whitespace().collect::<Vec<_>>().join(" ");
    anyhow::ensure!(
        !clean.is_empty()
            && clean.chars().count() <= MAX_TERM_CHARS
            && !clean.chars().any(char::is_control),
        "{label}必须是 1–{MAX_TERM_CHARS} 个字符，且不含控制字符"
    );
    Ok(clean)
}

fn parse(value: Option<String>) -> Result<BTreeMap<String, String>> {
    value
        .map(|value| serde_json::from_str(&value).context("自定义词库 JSON 无效"))
        .transpose()
        .map(Option::unwrap_or_default)
}

impl Database {
    /// 全部自定义词条（原文 → 译名）。
    pub fn custom_glossary(&self) -> Result<BTreeMap<String, String>> {
        parse(self.get_setting(CUSTOM_GLOSSARY)?)
    }

    /// 新增或改写词条，返回被替换的旧译名。
    pub fn set_glossary_term(&self, source: &str, translation: &str) -> Result<Option<String>> {
        let source = clean_term(source, "原文")?;
        let translation = clean_term(translation, "译名")?;
        self.edit_glossary(|terms| {
            let previous = remove_term(terms, &source);
            terms.insert(source, translation);
            previous
        })
    }

    /// 删除词条，返回其译名；不存在时返回 `None`。
    pub fn remove_glossary_term(&self, source: &str) -> Result<Option<String>> {
        self.edit_glossary(|terms| remove_term(terms, source))
    }

    /// 在写事务内读改写，避免并发命令互相覆盖。
    fn edit_glossary<T>(&self, edit: impl FnOnce(&mut BTreeMap<String, String>) -> T) -> Result<T> {
        let mut connection = self.conn();
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut terms = parse(setting_value(&tx, CUSTOM_GLOSSARY)?)?;
        let result = edit(&mut terms);
        upsert_setting(
            &tx,
            CUSTOM_GLOSSARY,
            &serde_json::to_string(&terms)?,
            &format_timestamp(Utc::now()),
        )?;
        tx.commit()?;
        Ok(result)
    }
}

fn remove_term(terms: &mut BTreeMap<String, String>, source: &str) -> Option<String> {
    let wanted = normalize_term(source);
    let key = terms
        .keys()
        .find(|key| normalize_term(key) == wanted)
        .cloned()?;
    terms.remove(&key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terms_are_shared_between_connections_and_unique_ignoring_case() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let cli = Database::open(&path).unwrap();
        let daemon = Database::open(&path).unwrap();
        assert!(daemon.custom_glossary().unwrap().is_empty());
        assert_eq!(
            cli.set_glossary_term(" Star  Nova ", "丝塔诺娃").unwrap(),
            None
        );
        assert_eq!(
            cli.set_glossary_term("star nova", "新译名")
                .unwrap()
                .as_deref(),
            Some("丝塔诺娃")
        );
        let terms = daemon.custom_glossary().unwrap();
        assert_eq!(
            terms.into_iter().collect::<Vec<_>>(),
            [("star nova".to_owned(), "新译名".to_owned())]
        );
        assert!(cli.set_glossary_term("  ", "x").is_err());
        assert!(cli.set_glossary_term("x", "a\u{7}b").is_err());
        assert_eq!(
            cli.remove_glossary_term("STAR NOVA").unwrap().as_deref(),
            Some("新译名")
        );
        assert_eq!(cli.remove_glossary_term("star nova").unwrap(), None);
        assert!(daemon.custom_glossary().unwrap().is_empty());
    }
}
