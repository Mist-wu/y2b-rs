//! YouTube 视频 / 频道 URL 与 video ID 的校验和规范化。

use anyhow::{Context, Result, bail};

pub(crate) fn is_youtube_video_id(value: &str) -> bool {
    value.len() == 11
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

pub(super) fn validate_youtube_video_id(value: &str) -> Result<()> {
    anyhow::ensure!(
        is_youtube_video_id(value),
        "YouTube video ID 必须是 11 位 ASCII 字母、数字、连字符或下划线: {value:?}"
    );
    Ok(())
}

pub(super) fn canonical_youtube_video_url(video_id: &str) -> Result<String> {
    validate_youtube_video_id(video_id)?;
    Ok(format!("https://www.youtube.com/watch?v={video_id}"))
}

fn parse_operator_url(value: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(value.trim()).context("请输入完整的 YouTube URL")?;
    anyhow::ensure!(
        matches!(url.scheme(), "http" | "https"),
        "YouTube URL 只允许 http 或 https"
    );
    anyhow::ensure!(
        url.username().is_empty() && url.password().is_none(),
        "YouTube URL 不允许包含用户信息"
    );
    anyhow::ensure!(url.port().is_none(), "YouTube URL 不允许自定义端口");
    Ok(url)
}

fn is_youtube_host(host: &str) -> bool {
    matches!(
        host,
        "youtube.com" | "www.youtube.com" | "m.youtube.com" | "music.youtube.com"
    )
}

pub(crate) fn canonicalize_youtube_video_url(value: &str) -> Result<(String, String)> {
    let url = parse_operator_url(value)?;
    let host = url.host_str().context("YouTube URL 缺少域名")?;
    let segments = url
        .path_segments()
        .context("YouTube URL 路径无效")?
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    let video_id = if host == "youtu.be" {
        anyhow::ensure!(segments.len() == 1, "youtu.be URL 必须只包含 video ID");
        segments[0].to_string()
    } else {
        anyhow::ensure!(
            is_youtube_host(host),
            "视频 URL 只允许 youtube.com 或 youtu.be 域名"
        );
        match segments.as_slice() {
            ["watch"] => {
                let mut values = url
                    .query_pairs()
                    .filter(|(key, _)| key == "v")
                    .map(|(_, value)| value.into_owned());
                let video_id = values.next().context("YouTube watch URL 缺少 video ID")?;
                anyhow::ensure!(
                    values.next().is_none(),
                    "YouTube watch URL 包含多个 video ID"
                );
                video_id
            }
            [route, video_id] if matches!(*route, "shorts" | "live" | "embed") => {
                (*video_id).to_string()
            }
            _ => bail!("请输入单个 YouTube 视频 URL"),
        }
    };
    validate_youtube_video_id(&video_id)?;
    let canonical_url = canonical_youtube_video_url(&video_id)?;
    Ok((video_id, canonical_url))
}

/// yt-dlp 对裸频道 URL 返回的首层 entries 是 videos/shorts/streams 标签页，不是
/// 视频。新频道入库和旧频道校对都在运行时规范化；用户明确给出的标签页则保留。
pub(super) fn normalize_channel_url(value: &str) -> Result<String> {
    let url = parse_operator_url(value)?;
    let host = url.host_str().context("YouTube 频道 URL 缺少域名")?;
    anyhow::ensure!(is_youtube_host(host), "频道 URL 只允许 youtube.com 域名");
    let path = url.path().trim_end_matches('/');
    anyhow::ensure!(!path.is_empty(), "YouTube 频道 URL 缺少频道路径");
    let path = if ["/videos", "/shorts", "/streams"]
        .iter()
        .any(|suffix| path.ends_with(suffix))
    {
        path.to_string()
    } else {
        format!("{path}/videos")
    };
    Ok(format!("https://www.youtube.com{path}"))
}
