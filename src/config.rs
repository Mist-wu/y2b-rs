use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

pub const AI_PROVIDER: &str = "deepseek";
pub const AI_MODEL: &str = "deepseek-flash";
/// 翻译与其他 AI 阶段保持相同模型。
pub const AI_TRANSLATION_MODEL: &str = AI_MODEL;
pub const AI_THINKING: &str = "off";
const MAX_TRANSLATION_BATCH_RETRIES: usize = 10;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub runtime: RuntimeConfig,
    pub monitor: MonitorConfig,
    pub youtube: YoutubeConfig,
    pub bilibili: BilibiliConfig,
    pub ai: AiConfig,
    pub render: RenderConfig,
    pub storage: StorageConfig,
    pub translation: TranslationConfig,
    pub websub: WebSubConfig,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConfig {
    pub data_dir: PathBuf,
    pub database: PathBuf,
    pub download_dir: PathBuf,
    pub backup_dir: PathBuf,
    pub timezone: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MonitorConfig {
    pub poll_seconds: u64,
    /// playlistItems.list 单次读取条数。该接口按调用计费，1 与 50 同为 1 单位。
    pub data_api_max_results: usize,
    /// 历史发布时间预测热窗的总宽度。
    pub prediction_window_minutes: u64,
    /// 预测热窗内的 Data API 轮询间隔。
    pub prediction_hot_poll_seconds: u64,
    /// 预测热窗外的 Data API 轮询间隔。
    pub prediction_cold_poll_minutes: u64,
    /// 历史样本不足时使用的固定 Data API 轮询间隔。
    pub prediction_fallback_poll_minutes: u64,
    /// 启用发布时间预测所需的最少 jobs.published_at 样本数。
    pub prediction_min_samples: usize,
    /// API 深扫周期；API 不可用时，同一周期才会触发 yt-dlp 校对兜底。
    pub reconcile_hours: u64,
    pub reconcile_limit: usize,
    pub max_attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct YoutubeConfig {
    pub yt_dlp: String,
    pub cookies: PathBuf,
    /// 主对照视频：封面诊断和认证探测都以它为准。
    pub probe_url: String,
    /// 备用对照视频。YouTube 会对机房 IP 单独拒绝部分视频（包括主对照），
    /// 任一对照通过即视为对照正常，避免单个视频被挡就让下载恢复永久卡住。
    pub probe_fallback_urls: Vec<String>,
    /// 备用出口，例如本机 WARP 的 `socks5h://127.0.0.1:40000`。平时直连；
    /// 直连各地址族都被 YouTube 拒绝、而代理通过样本验证时才临时改走代理。
    pub proxy: Option<String>,
    pub max_pixels: u64,
    pub max_fps: f64,
    /// 超过该时长的视频直接跳过，不入队。
    ///
    /// 主要针对直播回放（常见 1–4 小时）：下载会撞上 `video_download` 的 7200s
    /// 超时，`translated` 模式下的分句/翻译 token 成本也比普通视频高一个数量级。
    /// 设为 0 表示不限制。
    pub max_duration_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BilibiliConfig {
    pub biliup: String,
    pub cookies: PathBuf,
    pub submit_interval_seconds: u64,
    pub rate_limit_cooldown_seconds: u64,
    /// `seasons` 没有列出的频道投稿后加入的合集；不设则这些频道不加入合集。
    pub default_season: Option<u64>,
    /// 投稿后自动加入的 B 站合集：YouTube 频道 ID（`UC…`）→ 合集 ID。
    ///
    /// 按 YouTube 频道 ID 而不是本地频道 id 映射：手动任务可能来自没有监控的频道。
    pub seasons: BTreeMap<String, u64>,
}

impl BilibiliConfig {
    pub fn season_for(&self, youtube_channel_id: Option<&str>) -> Option<u64> {
        youtube_channel_id
            .and_then(|id| self.seasons.get(id).copied())
            .or(self.default_season)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AiConfig {
    /// 兼容旧配置；HTTP 调用不再使用这两个字段。
    #[serde(skip_serializing)]
    pub pi: String,
    #[serde(skip_serializing)]
    pub extension: PathBuf,
    pub base_url: String,
    pub auth_file: PathBuf,
    pub max_output_tokens: usize,
    pub policy: PathBuf,
    pub provider: String,
    pub model: String,
    /// 独立字段保留与现有任务审计和配置兼容。
    pub translation_model: String,
    /// 所有 AI 阶段共用同一个思考级别，避免任务间配置漂移。
    pub thinking: String,
    pub timeout_seconds: u64,
    pub batch_mode: BatchMode,
    pub context_window_tokens: usize,
    pub safe_context_tokens: usize,
    pub segment_overlap_cues: usize,
    /// 单次分句调用的最大 cue 数，防止超大调用超时/失败重来代价大。
    pub segment_max_cues: usize,
    #[serde(alias = "batch_size")]
    pub translation_batch_cues: usize,
    pub translation_concurrency: usize,
    pub translation_batch_retries: usize,
    pub daily_token_limit: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BatchMode {
    WholeVideo,
    #[default]
    Adaptive,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RenderConfig {
    pub ffmpeg: String,
    pub ffprobe: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    pub warn_free_gib: u64,
    pub stop_free_gib: u64,
    pub delete_large_after_upload: bool,
    /// 是否由 watch 的维护循环自动创建数据库备份；不影响手动备份。
    pub auto_backup: bool,
    pub daily_backups: usize,
    pub weekly_backups: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TranslationConfig {
    pub source_lang: String,
    pub target_lang: String,
    /// 已知的 defaultAudioLanguage 不匹配时是否硬拦截；缺失值始终放行。
    pub enforce_source_lang: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebSubConfig {
    /// 默认关闭；关闭时不会绑定任何端口或发起订阅。
    pub enabled: bool,
    /// 本地 HTTP 监听地址，通常由公网 HTTPS 反向代理转发到这里。
    pub bind_addr: String,
    /// 公网 HTTPS 根地址，例如 https://push.example.com。
    pub callback_base_url: String,
    /// WebSub 启用后 Data API 的兜底轮询周期。
    pub data_api_poll_minutes: u64,
}

fn base_dir() -> PathBuf {
    std::env::var_os("Y2B_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/lib/y2b"))
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        let base = base_dir();
        Self {
            database: base.join("state.db"),
            download_dir: base.join("downloads"),
            backup_dir: base.join("backups"),
            data_dir: base,
            timezone: "Asia/Shanghai".into(),
        }
    }
}
impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            poll_seconds: 60,
            data_api_max_results: 50,
            prediction_window_minutes: 120,
            prediction_hot_poll_seconds: 60,
            prediction_cold_poll_minutes: 30,
            prediction_fallback_poll_minutes: 5,
            prediction_min_samples: 5,
            reconcile_hours: 6,
            reconcile_limit: 30,
            max_attempts: 5,
        }
    }
}
impl YoutubeConfig {
    /// 主对照在前、备用对照在后，去掉重复项。
    pub fn control_urls(&self) -> Vec<&str> {
        let mut urls: Vec<&str> = Vec::with_capacity(1 + self.probe_fallback_urls.len());
        for url in std::iter::once(&self.probe_url).chain(&self.probe_fallback_urls) {
            if !urls.contains(&url.as_str()) {
                urls.push(url);
            }
        }
        urls
    }
}

impl Default for YoutubeConfig {
    fn default() -> Self {
        let b = base_dir();
        Self {
            yt_dlp: "/usr/local/bin/yt-dlp".into(),
            cookies: b.join("youtube_cookies.txt"),
            probe_url: "https://www.youtube.com/watch?v=jNQXAC9IVRw".into(),
            probe_fallback_urls: vec![
                "https://www.youtube.com/watch?v=dQw4w9WgXcQ".into(),
                "https://www.youtube.com/watch?v=9bZkp7q19f0".into(),
            ],
            proxy: None,
            max_pixels: 2_073_600,
            max_fps: 60.0,
            max_duration_seconds: 7200,
        }
    }
}
impl Default for BilibiliConfig {
    fn default() -> Self {
        let b = base_dir();
        Self {
            biliup: "/usr/local/bin/biliup".into(),
            cookies: b.join("bilibili_cookies.json"),
            submit_interval_seconds: 1800,
            rate_limit_cooldown_seconds: 21600,
            default_season: None,
            seasons: BTreeMap::new(),
        }
    }
}
impl Default for AiConfig {
    fn default() -> Self {
        Self {
            base_url: "https://api.deepseek.com".into(),
            auth_file: base_dir().join("pi-agent/auth.json"),
            max_output_tokens: 16_384,
            pi: "/usr/local/bin/pi".into(),
            extension: "/opt/y2b/pi/y2b-extension.ts".into(),
            policy: "/opt/y2b/pi/policy.json".into(),
            provider: AI_PROVIDER.into(),
            model: AI_MODEL.into(),
            translation_model: AI_TRANSLATION_MODEL.into(),
            thinking: AI_THINKING.into(),
            timeout_seconds: 900,
            batch_mode: BatchMode::Adaptive,
            context_window_tokens: 256_000,
            safe_context_tokens: 200_000,
            segment_overlap_cues: 12,
            segment_max_cues: 400,
            translation_batch_cues: 40,
            translation_concurrency: 4,
            translation_batch_retries: 2,
            daily_token_limit: None,
        }
    }
}
impl Default for RenderConfig {
    fn default() -> Self {
        Self {
            ffmpeg: "/usr/local/bin/ffmpeg".into(),
            ffprobe: "/usr/local/bin/ffprobe".into(),
        }
    }
}
impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            warn_free_gib: 10,
            stop_free_gib: 5,
            delete_large_after_upload: true,
            auto_backup: true,
            daily_backups: 7,
            weekly_backups: 4,
        }
    }
}
impl Default for TranslationConfig {
    fn default() -> Self {
        Self {
            source_lang: "en".into(),
            target_lang: "zh-CN".into(),
            enforce_source_lang: false,
        }
    }
}
impl Default for WebSubConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_addr: "127.0.0.1:8787".into(),
            callback_base_url: String::new(),
            data_api_poll_minutes: 30,
        }
    }
}
pub fn normalize_source_lang(lang: &str) -> Result<String> {
    use language_tags::LanguageTag;
    let tag = LanguageTag::parse(lang).with_context(|| format!("source_lang 无效: {lang}"))?;
    tag.validate()
        .with_context(|| format!("source_lang 无效: {lang}"))?;
    anyhow::ensure!(
        tag.primary_language().len() >= 2,
        "source_lang 无效: {lang}"
    );
    Ok(tag.to_string())
}

fn positive<T: Default + PartialOrd>(value: T, key: &str) -> Result<()> {
    anyhow::ensure!(value > T::default(), "{key} 必须大于 0");
    Ok(())
}

pub(crate) fn matches_bcp47_source_lang(source: &str, language: &str) -> bool {
    let language = language
        .strip_suffix("-orig")
        .unwrap_or(language)
        .replace('_', "-");
    let (Ok(actual), Ok(expected)) = (
        normalize_source_lang(&language),
        normalize_source_lang(source),
    ) else {
        return false;
    };
    actual == expected
        || actual
            .strip_prefix(&expected)
            .is_some_and(|rest| rest.starts_with('-'))
        || expected
            .strip_prefix(&actual)
            .is_some_and(|rest| rest.starts_with('-'))
}

fn regional_track_locales() -> &'static HashSet<String> {
    static LOCALES: OnceLock<HashSet<String>> = OnceLock::new();
    LOCALES.get_or_init(|| {
        include_str!("track_locales.txt")
            .lines()
            .map(str::to_ascii_lowercase)
            .collect()
    })
}

pub(crate) fn matches_source_lang(source: &str, language: &str) -> bool {
    let language = language
        .strip_suffix("-orig")
        .unwrap_or(language)
        .replace('_', "-");
    // YouTube also uses source-target keys (e.g. `en-de`, `en-ar`, `ja-en`).
    // When track URL metadata is unavailable, reject ambiguous lowercase
    // two-letter suffixes unless the pair is a curated regional official locale.
    if let Some((_, suffix)) = language.split_once('-')
        && suffix.len() == 2
        && suffix.bytes().all(|byte| byte.is_ascii_lowercase())
        && normalize_source_lang(suffix).is_ok()
        && !regional_track_locales().contains(&language.to_ascii_lowercase())
    {
        return false;
    }
    matches_bcp47_source_lang(source, &language)
}
impl Config {
    /// 严格读取配置，文件不存在也返回错误。
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_inner(path, false)
    }

    /// 读取配置；仅当文件不存在时使用默认值，其他读取错误仍返回错误。
    pub fn load_or_default(path: &Path) -> Result<Self> {
        Self::load_inner(path, true)
    }

    fn load_inner(path: &Path, allow_missing: bool) -> Result<Self> {
        let mut config = match fs::read_to_string(path) {
            Ok(raw) => toml::from_str(&raw)
                .map_err(|error| anyhow::anyhow!("配置格式无效: {}: {error}", path.display()))?,
            Err(error) if allow_missing && error.kind() == std::io::ErrorKind::NotFound => {
                Self::default()
            }
            Err(error) => {
                return Err(error).with_context(|| format!("读取配置失败: {}", path.display()));
            }
        };
        config.translation.source_lang = normalize_source_lang(&config.translation.source_lang)?;
        config.validate()?;
        Ok(config)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        self.validate()?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, toml::to_string_pretty(self)?)?;
        Ok(())
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        for p in [
            &self.runtime.data_dir,
            &self.runtime.download_dir,
            &self.runtime.backup_dir,
        ] {
            fs::create_dir_all(p)?;
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_ai_profile()?;
        let api_url = reqwest::Url::parse(&self.ai.base_url).context("ai.base_url 无效")?;
        anyhow::ensure!(
            api_url.scheme() == "https"
                || (api_url.scheme() == "http"
                    && matches!(
                        api_url.host_str(),
                        Some("127.0.0.1" | "[::1]" | "localhost")
                    )),
            "ai.base_url 必须使用 HTTPS（本机测试可用 HTTP）"
        );
        anyhow::ensure!(
            api_url.host_str().is_some()
                && api_url.username().is_empty()
                && api_url.password().is_none()
                && api_url.query().is_none()
                && api_url.fragment().is_none(),
            "ai.base_url 不能包含凭据、查询参数或片段"
        );
        anyhow::ensure!(
            (1..=32_768).contains(&self.ai.max_output_tokens),
            "ai.max_output_tokens 必须在 1..=32768 之间"
        );

        self.validate_discovery()?;
        self.validate_websub()?;
        positive(self.ai.segment_max_cues, "ai.segment_max_cues")?;
        anyhow::ensure!(
            self.ai.segment_overlap_cues < self.ai.segment_max_cues,
            "ai.segment_overlap_cues 必须小于 ai.segment_max_cues"
        );
        positive(self.ai.context_window_tokens, "ai.context_window_tokens")?;
        positive(self.ai.safe_context_tokens, "ai.safe_context_tokens")?;
        anyhow::ensure!(
            self.ai.safe_context_tokens <= self.ai.context_window_tokens,
            "ai.safe_context_tokens 必须小于等于 ai.context_window_tokens"
        );
        if let Some(limit) = self.ai.daily_token_limit {
            positive(limit, "ai.daily_token_limit")?;
        }
        positive(self.ai.translation_batch_cues, "ai.translation_batch_cues")?;
        positive(
            self.ai.translation_concurrency,
            "ai.translation_concurrency",
        )?;
        positive(self.ai.timeout_seconds, "ai.timeout_seconds")?;
        anyhow::ensure!(
            self.ai.translation_batch_retries <= MAX_TRANSLATION_BATCH_RETRIES,
            "ai.translation_batch_retries 不能大于 {MAX_TRANSLATION_BATCH_RETRIES}"
        );
        positive(self.monitor.max_attempts, "monitor.max_attempts")?;
        anyhow::ensure!(
            self.storage.warn_free_gib >= self.storage.stop_free_gib,
            "storage.warn_free_gib 必须大于等于 storage.stop_free_gib"
        );
        anyhow::ensure!(
            self.youtube.max_fps.is_finite() && self.youtube.max_fps > 0.0,
            "youtube.max_fps 必须是有限且大于 0 的数"
        );
        positive(self.youtube.max_pixels, "youtube.max_pixels")?;
        if let Some(proxy) = &self.youtube.proxy {
            let url = reqwest::Url::parse(proxy).context("youtube.proxy 无效")?;
            anyhow::ensure!(
                matches!(url.scheme(), "socks5" | "socks5h" | "http" | "https")
                    && url.host_str().is_some(),
                "youtube.proxy 必须是 socks5/socks5h/http/https 地址"
            );
        }
        if let Some(season) = self.bilibili.default_season {
            positive(season, "bilibili.default_season")?;
        }
        for (channel, season) in &self.bilibili.seasons {
            anyhow::ensure!(
                channel.starts_with("UC") && channel.len() == 24,
                "bilibili.seasons 的键必须是 YouTube 频道 ID（UC 开头共 24 位）: {channel}"
            );
            positive(*season, "bilibili.seasons")?;
        }
        for url in self.youtube.control_urls() {
            anyhow::ensure!(
                !url.contains(','),
                "youtube 对照视频地址不能包含逗号: {url}"
            );
            crate::monitor::canonicalize_youtube_video_url(url)
                .with_context(|| format!("youtube 对照视频地址无效: {url}"))?;
        }
        positive(
            self.bilibili.submit_interval_seconds,
            "bilibili.submit_interval_seconds",
        )?;
        anyhow::ensure!(
            !self.translation.target_lang.trim().is_empty(),
            "translation.target_lang 不能为空"
        );
        anyhow::ensure!(
            self.translation.target_lang == "zh-CN",
            "目标语言必须为 target_lang=zh-CN；当前为 source_lang={}, target_lang={}",
            self.translation.source_lang,
            self.translation.target_lang
        );
        Ok(())
    }

    pub fn validate_ai_profile(&self) -> Result<()> {
        anyhow::ensure!(
            self.ai.provider == AI_PROVIDER
                && self.ai.model == AI_MODEL
                && self.ai.translation_model == AI_TRANSLATION_MODEL
                && self.ai.thinking == AI_THINKING,
            "AI 配置必须固定为 provider={AI_PROVIDER}, model={AI_MODEL}, translation_model={AI_TRANSLATION_MODEL}, thinking={AI_THINKING}；当前为 provider={}, model={}, translation_model={}, thinking={}",
            self.ai.provider,
            self.ai.model,
            self.ai.translation_model,
            self.ai.thinking
        );
        Ok(())
    }

    pub fn validate_websub(&self) -> Result<()> {
        self.websub
            .bind_addr
            .parse::<SocketAddr>()
            .with_context(|| format!("websub.bind_addr 无法解析: {}", self.websub.bind_addr))?;
        if self.websub.enabled {
            anyhow::ensure!(
                self.websub.callback_base_url.starts_with("https://"),
                "WebSub 启用时 callback_base_url 必须是公网 HTTPS 地址"
            );
            anyhow::ensure!(
                self.websub.data_api_poll_minutes > 0,
                "WebSub 启用时 data_api_poll_minutes 必须大于 0"
            );
        }
        Ok(())
    }

    pub fn validate_discovery(&self) -> Result<()> {
        self.runtime
            .timezone
            .parse::<chrono_tz::Tz>()
            .with_context(|| {
                format!(
                    "runtime.timezone 不是有效 IANA 时区: {}",
                    self.runtime.timezone
                )
            })?;
        anyhow::ensure!(
            (1..=50).contains(&self.monitor.data_api_max_results),
            "monitor.data_api_max_results 必须在 1..=50"
        );
        anyhow::ensure!(
            (1..=24 * 60).contains(&self.monitor.prediction_window_minutes),
            "monitor.prediction_window_minutes 必须在 1..=1440"
        );
        positive(
            self.monitor.prediction_hot_poll_seconds,
            "monitor.prediction_hot_poll_seconds",
        )?;
        positive(
            self.monitor.prediction_cold_poll_minutes,
            "monitor.prediction_cold_poll_minutes",
        )?;
        positive(
            self.monitor.prediction_fallback_poll_minutes,
            "monitor.prediction_fallback_poll_minutes",
        )?;
        positive(
            self.monitor.prediction_min_samples,
            "monitor.prediction_min_samples",
        )?;
        positive(self.monitor.reconcile_hours, "monitor.reconcile_hours")?;
        positive(self.monitor.reconcile_limit, "monitor.reconcile_limit")?;
        normalize_source_lang(&self.translation.source_lang)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_invalid(config: &Config, field: &str) {
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains(field), "错误未指出字段 {field}: {error}");
    }

    #[test]
    fn control_urls_put_primary_first_and_reject_invalid_fallbacks() {
        let mut config = Config::default();
        config
            .youtube
            .probe_fallback_urls
            .insert(0, config.youtube.probe_url.clone());
        let urls = config.youtube.control_urls();
        assert_eq!(urls[0], config.youtube.probe_url);
        assert_eq!(urls.len(), 3, "重复的主对照应去重");
        config.youtube.probe_fallback_urls = vec!["https://example.com/x".into()];
        assert_invalid(&config, "对照视频");
        config.youtube.probe_fallback_urls =
            vec!["https://www.youtube.com/watch?v=dQw4w9WgXcQ&a=1,2".into()];
        assert_invalid(&config, "逗号");
    }

    #[test]
    fn youtube_proxy_must_be_a_supported_proxy_url() {
        let mut config = Config::default();
        config.youtube.proxy = Some("socks5h://127.0.0.1:40000".into());
        config.validate().unwrap();
        config.youtube.proxy = Some("ftp://127.0.0.1:40000".into());
        assert_invalid(&config, "youtube.proxy");
        config.youtube.proxy = Some("not a url".into());
        assert_invalid(&config, "youtube.proxy");
    }

    #[test]
    fn seasons_fall_back_to_the_default_and_survive_a_round_trip() {
        const RO: &str = "UCfjQOWJqoQ69BUaUZtFtGZg";
        let mut config: Config = toml::from_str(&format!(
            "[bilibili]\ndefault_season = 9\n[bilibili.seasons]\n{RO} = 7\n"
        ))
        .unwrap();
        config.validate().unwrap();
        config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(config.bilibili.season_for(Some(RO)), Some(7));
        assert_eq!(config.bilibili.season_for(Some("UCother")), Some(9));
        assert_eq!(config.bilibili.season_for(None), Some(9));
        assert_eq!(Config::default().bilibili.season_for(Some(RO)), None);

        config.bilibili.seasons.insert("@RO".into(), 7);
        assert_invalid(&config, "bilibili.seasons");
        config.bilibili.seasons = BTreeMap::from([(RO.into(), 0)]);
        assert_invalid(&config, "bilibili.seasons");
    }

    #[test]
    fn rejects_invalid_config_boundaries() {
        let mut config = Config::default();
        config.ai.segment_max_cues = 0;
        assert_invalid(&config, "segment_max_cues");

        let mut config = Config::default();
        config.ai.segment_overlap_cues = config.ai.segment_max_cues;
        assert_invalid(&config, "segment_overlap_cues");

        let mut config = Config::default();
        config.ai.translation_batch_cues = 0;
        assert_invalid(&config, "translation_batch_cues");

        let mut config = Config::default();
        config.ai.translation_concurrency = 0;
        assert_invalid(&config, "translation_concurrency");

        let mut config = Config::default();
        config.ai.timeout_seconds = 0;
        assert_invalid(&config, "timeout_seconds");

        let mut config = Config::default();
        config.ai.translation_batch_retries = MAX_TRANSLATION_BATCH_RETRIES + 1;
        assert_invalid(&config, "translation_batch_retries");

        let mut config = Config::default();
        config.monitor.max_attempts = 0;
        assert_invalid(&config, "max_attempts");

        let mut config = Config::default();
        config.storage.warn_free_gib = config.storage.stop_free_gib - 1;
        assert_invalid(&config, "warn_free_gib");

        for max_fps in [0.0, f64::INFINITY, f64::NAN] {
            let mut config = Config::default();
            config.youtube.max_fps = max_fps;
            assert_invalid(&config, "max_fps");
        }

        let mut config = Config::default();
        config.youtube.max_pixels = 0;
        assert_invalid(&config, "max_pixels");

        let mut config = Config::default();
        config.bilibili.submit_interval_seconds = 0;
        assert_invalid(&config, "submit_interval_seconds");

        let mut config = Config::default();
        config.translation.target_lang.clear();
        assert_invalid(&config, "target_lang");

        let mut config = Config::default();
        config.translation.target_lang = "ja".into();
        assert_invalid(&config, "target_lang");

        let mut config = Config::default();
        config.translation.source_lang = "../ja".into();
        assert_invalid(&config, "source_lang");

        let mut config = Config::default();
        config.websub.bind_addr = "not an address".into();
        assert_invalid(&config, "bind_addr");
    }

    #[test]
    fn example_matches_rust_defaults() {
        let config: Config = toml::from_str(include_str!("../config.example.toml")).unwrap();
        config.validate().unwrap();
        assert_eq!(config, Config::default());
    }

    #[test]
    fn rejects_ai_profile_drift() {
        // 含已下线的 deepseek-v4-flash / deepseek-v4-pro：别名仍能路由到 V4.1 Flash，
        // 但配置里不接受，避免生产和审计脚本各写一个名字。
        for (provider, model, translation_model, thinking) in [
            ("openai-codex", AI_MODEL, AI_TRANSLATION_MODEL, AI_THINKING),
            (
                AI_PROVIDER,
                "deepseek-v4-pro",
                AI_TRANSLATION_MODEL,
                AI_THINKING,
            ),
            (AI_PROVIDER, AI_MODEL, "deepseek-v4-flash", AI_THINKING),
            (AI_PROVIDER, AI_MODEL, AI_TRANSLATION_MODEL, "high"),
        ] {
            let mut config = Config::default();
            config.ai.provider = provider.into();
            config.ai.model = model.into();
            config.ai.translation_model = translation_model.into();
            config.ai.thinking = thinking.into();
            assert!(config.validate_ai_profile().is_err());
        }
    }
}
