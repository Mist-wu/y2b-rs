//! B站创作中心客户端：给已投稿视频查询/提交软字幕，以及加入合集。
//!
//! 实测接口（2026-08，api.bilibili.com）：
//! - GET  `/x/web-interface/view?bvid=`          稿件信息（aid/cid）
//! - GET  `/x/v2/dm/subtitle/lan/search/cid`     查询视频已有字幕语言
//! - POST `/x/v2/dm/subtitle/draft/save`         提交字幕（type=1, oid=cid, aid, lan, data, submit, csrf）
//! - POST `/x/v2/dm/subtitle/del`                删除字幕（oid, subtitle_id, csrf）
//!
//! 提交的 `data` 是 JSON 字符串：{"body":[{"from":秒,"to":秒,"content":"文本","location":1|2}]}
//! location: 1=底部, 2=顶部。语言用短码（zh/en/ja…）。
//!
//! 合集接口（实测 2026-12，member.bilibili.com/x2/creative/web）：
//! - GET  `/season?id=`                          合集信息，含小节 ID
//! - GET  `/season/section?id=`                  小节内的全部视频
//! - POST `/season/section/episodes/add`         把视频加到小节末尾（JSON，csrf 同时放查询参数和正文）
use crate::youtube_api::{bounded_http_client, read_response_body};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::json;
use std::path::Path;

const VIEW_API: &str = "https://api.bilibili.com/x/web-interface/view";
const LAN_API: &str = "https://api.bilibili.com/x/v2/dm/subtitle/lan/search/cid";
const SUBMIT_API: &str = "https://api.bilibili.com/x/v2/dm/subtitle/draft/save";
const SEASON_API: &str = "https://member.bilibili.com/x2/creative/web/season";
const BILIBILI_API_BODY_LIMIT: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct VideoView {
    pub aid: i64,
    pub cid: i64,
    pub title: String,
    /// 视频时长（秒），用于把字幕时间裁剪到视频长度内。
    pub duration: f64,
}

/// 一条可提交的 CC 字幕 cue（转成 {"body":[...]} 后提交）。
#[derive(Debug, Clone)]
pub struct CcCue {
    pub from: f64,
    pub to: f64,
    pub content: String,
}

pub struct BilibiliClient {
    http: reqwest::Client,
    cookie_header: String,
    csrf: String,
}

#[derive(Deserialize)]
struct BiliupCookies {
    cookie_info: CookieInfo,
}
#[derive(Deserialize)]
struct CookieInfo {
    cookies: Vec<Cookie>,
}
#[derive(Deserialize)]
struct Cookie {
    name: String,
    value: String,
}

/// 风控页面和网关错误返回的是整页 HTML，直接塞进错误链会淹没日志，也看不出
/// 是哪一类失败。只保留压缩空白后的开头，足够区分「风控 412」和「真的返回了
/// 坏 JSON」。
fn body_snippet(body: &[u8]) -> String {
    const SNIPPET_LIMIT: usize = 120;
    let text = String::from_utf8_lossy(body);
    let compact = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.is_empty() {
        return "空响应体".to_string();
    }
    if compact.chars().count() > SNIPPET_LIMIT {
        return compact.chars().take(SNIPPET_LIMIT).collect::<String>() + "…";
    }
    compact
}

async fn response_json(response: reqwest::Response) -> Result<serde_json::Value> {
    let status = response.status();
    let body = read_response_body(response, BILIBILI_API_BODY_LIMIT)
        .await
        .context("读取 Bilibili API 响应失败")?;
    if !status.is_success() {
        bail!("Bilibili API 返回 HTTP {status}: {}", body_snippet(&body))
    }
    serde_json::from_slice(&body)
        .with_context(|| format!("解析 Bilibili API 响应失败: {}", body_snippet(&body)))
}

fn ensure_code_ok(value: &serde_json::Value, action: &str) -> Result<()> {
    if value["code"].as_i64() != Some(0) {
        bail!(
            "{action}失败: code={} {}",
            value["code"],
            value["message"].as_str().unwrap_or("")
        )
    }
    Ok(())
}

fn language_matches(actual: &str, requested: &str) -> bool {
    // B站的 lan 不是可以按语言族折叠的普通 BCP 47 标签：`zh` 表示投稿者
    // 提交的中文 CC，`zh-CN` 表示平台自动翻译。若用前缀匹配，自动翻译会被
    // 误判成我们已经提交了 CC，字幕队列因而提前结束。
    actual.eq_ignore_ascii_case(requested)
}

fn first_section_id(season: &serde_json::Value) -> Option<u64> {
    season
        .pointer("/data/sections/sections/0/id")
        .and_then(serde_json::Value::as_u64)
}

/// 空小节的 `episodes` 是 `null`；字段整个缺失说明接口变了，不能当成“不在合集里”。
fn section_contains(section: &serde_json::Value, aid: i64) -> Result<bool> {
    match section.pointer("/data/episodes") {
        Some(serde_json::Value::Null) => Ok(false),
        Some(serde_json::Value::Array(episodes)) => Ok(episodes
            .iter()
            .any(|item| item["aid"].as_i64() == Some(aid))),
        _ => bail!("合集小节响应缺少 episodes"),
    }
}

impl BilibiliClient {
    /// 从 biliup 格式的 cookies JSON 文件读取登录态（SESSDATA/bili_jct 等）。
    pub fn from_cookies_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("读取 Bilibili cookies 失败: {}", path.display()))?;
        let parsed: BiliupCookies = serde_json::from_str(&raw)
            .with_context(|| format!("解析 Bilibili cookies 失败: {}", path.display()))?;
        let mut parts = Vec::new();
        let mut csrf = String::new();
        for cookie in parsed.cookie_info.cookies {
            if cookie.name == "bili_jct" {
                csrf = cookie.value.clone();
            }
            parts.push(format!("{}={}", cookie.name, cookie.value));
        }
        if csrf.is_empty() {
            bail!("cookies 缺少 bili_jct，请重新登录 Bilibili")
        }
        Ok(Self {
            http: bounded_http_client(
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            )?,
            cookie_header: parts.join("; "),
            csrf,
        })
    }

    /// 查询稿件 aid/cid。
    ///
    /// 必须带登录 Cookie：匿名请求这个接口会被风控拦成 HTTP 412 + HTML 页面，
    /// 于是整条 CC 字幕队列都卡在「解析 Bilibili API 响应失败」上。同一份
    /// cookies 带上后立即恢复 200/JSON。
    pub async fn view(&self, bvid: &str) -> Result<VideoView> {
        let resp = self
            .http
            .get(VIEW_API)
            .query(&[("bvid", bvid)])
            .header("Referer", "https://www.bilibili.com/")
            .header("Cookie", &self.cookie_header)
            .send()
            .await?;
        let value = response_json(resp).await?;
        ensure_code_ok(&value, &format!("查询稿件 {bvid} "))?;
        Ok(VideoView {
            aid: value["data"]["aid"].as_i64().context("响应缺少 aid")?,
            cid: value["data"]["cid"].as_i64().context("响应缺少 cid")?,
            title: value["data"]["title"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            duration: value["data"]["duration"]
                .as_f64()
                .context("响应缺少 duration")?,
        })
    }

    /// 查询视频是否已有指定语言（短码，如 zh）的字幕。
    pub async fn has_subtitle_lan(&self, cid: i64, lan: &str) -> Result<bool> {
        let resp = self
            .http
            .get(LAN_API)
            .query(&[("type", "1"), ("oid", &cid.to_string())])
            .header("Referer", "https://member.bilibili.com/")
            .header("Cookie", &self.cookie_header)
            .send()
            .await?;
        let value = response_json(resp).await?;
        ensure_code_ok(&value, "查询字幕语言")?;
        Ok(value["data"]["lans"]
            .as_array()
            .map(|lans| {
                lans.iter().any(|item| {
                    item["lan"]
                        .as_str()
                        .is_some_and(|actual| language_matches(actual, lan))
                })
            })
            .unwrap_or(false))
    }

    /// 把稿件加到合集第一个小节的末尾；已经在里面时返回 `false`，不重复提交。
    ///
    /// 每次都先查成员：上一次提交可能已经生效，只是响应丢失。
    pub async fn join_season(&self, view: &VideoView, season_id: u64) -> Result<bool> {
        let season = self.season_get(SEASON_API, season_id, "查询合集").await?;
        let section_id =
            first_section_id(&season).with_context(|| format!("合集 {season_id} 没有小节信息"))?;
        let section = self
            .season_get(&format!("{SEASON_API}/section"), section_id, "查询合集小节")
            .await?;
        if section_contains(&section, view.aid)? {
            return Ok(false);
        }
        let response = self
            .http
            .post(format!("{SEASON_API}/section/episodes/add"))
            .query(&[("csrf", &self.csrf)])
            .header("Referer", "https://member.bilibili.com/")
            .header("Cookie", &self.cookie_header)
            .json(&json!({
                "sectionId": section_id,
                "episodes": [{
                    "title": view.title,
                    "aid": view.aid,
                    "cid": view.cid,
                    "charging_pay": 0,
                }],
                "csrf": self.csrf,
            }))
            .send()
            .await
            // URL 带 csrf，不能进日志。
            .map_err(reqwest::Error::without_url)?;
        ensure_code_ok(&response_json(response).await?, "加入合集")?;
        Ok(true)
    }

    async fn season_get(&self, url: &str, id: u64, action: &str) -> Result<serde_json::Value> {
        let response = self
            .http
            .get(url)
            .query(&[("id", id)])
            .header("Referer", "https://member.bilibili.com/")
            .header("Cookie", &self.cookie_header)
            .send()
            .await?;
        let value = response_json(response).await?;
        ensure_code_ok(&value, &format!("{action} {id} "))?;
        Ok(value)
    }

    /// 提交字幕（submit=1 直接发布，走 B站审核）。
    pub async fn submit(&self, view: &VideoView, lan: &str, cues: &[CcCue]) -> Result<()> {
        let body: Vec<serde_json::Value> = cues
            .iter()
            .map(|c| {
                json!({
                    "from": c.from,
                    "to": c.to,
                    "content": c.content,
                    "location": 1,
                })
            })
            .collect();
        let data = serde_json::to_string(&json!({ "body": body }))?;
        let resp = self
            .http
            .post(SUBMIT_API)
            .header("Referer", "https://member.bilibili.com/")
            .header("Cookie", &self.cookie_header)
            .form(&[
                ("type", "1"),
                ("oid", &view.cid.to_string()),
                ("aid", &view.aid.to_string()),
                ("lan", lan),
                ("data", &data),
                ("submit", "1"),
                ("csrf", &self.csrf),
            ])
            .send()
            .await?;
        let value = response_json(resp).await?;
        match value["code"].as_i64() {
            Some(0) => Ok(()),
            Some(code) => {
                let detail = value["data"]
                    .as_array()
                    .map(|rows| {
                        rows.iter()
                            .filter_map(|r| {
                                r["error_msg"]
                                    .as_str()
                                    .map(|m| format!("line {}: {m}", r["line"]))
                            })
                            .collect::<Vec<_>>()
                            .join("; ")
                    })
                    .unwrap_or_default();
                let base = value["message"].as_str().unwrap_or("");
                if detail.is_empty() {
                    bail!("提交字幕失败: code={code} {base}")
                }
                bail!("提交字幕失败: code={code} {base}（{detail}）")
            }
            None => bail!("提交字幕失败: 响应缺少 code"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn season_membership_is_read_from_the_section_response() {
        let season = json!({"data": {"sections": {"sections": [{"id": 9881386}, {"id": 2}]}}});
        assert_eq!(first_section_id(&season), Some(9881386));
        assert_eq!(first_section_id(&json!({"data": null})), None);

        let section = json!({"data": {"episodes": [{"id": 5, "aid": 117039570097819_i64}]}});
        assert!(section_contains(&section, 117039570097819).unwrap());
        assert!(!section_contains(&section, 5).unwrap());
        assert!(!section_contains(&json!({"data": {"episodes": null}}), 5).unwrap());
        assert!(section_contains(&json!({"data": {}}), 5).is_err());
    }
}
