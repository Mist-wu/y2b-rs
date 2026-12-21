use super::{rows::*, *};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairKind {
    Download,
    Cover,
}

impl RepairKind {
    fn work_key(self) -> &'static str {
        match self {
            Self::Download => "download.repair",
            Self::Cover => "cover.repair",
        }
    }
    fn source(self) -> &'static str {
        match self {
            Self::Download => "download",
            Self::Cover => "cover",
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::Download => "下载",
            Self::Cover => "封面",
        }
    }
}

#[derive(Clone, Copy)]
pub enum DownloadStage {
    Gate,
    Prepare,
    Cover,
}

impl DownloadStage {
    fn streak_key(self) -> &'static str {
        match self {
            Self::Gate => "download.gate_streak",
            Self::Prepare => "download.streak",
            Self::Cover => "cover.streak",
        }
    }
}
pub const PROFILE: &str = "download.profile";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FailureSample {
    pub channel: i64,
    pub video: String,
    pub parser: bool,
    pub at: DateTime<Utc>,
}

#[derive(Default, Debug, Serialize, Deserialize)]
pub struct DownloadProfile {
    pub family: Option<u8>,
    pub digest: Option<String>,
    pub family_until: Option<DateTime<Utc>>,
    /// 经 `youtube.proxy` 出网；与 `family` 互斥，共用 `family_until` 期限。
    /// 为 false 时不写入，旧版本读取时会忽略该字段，保证成对回滚安全。
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub proxy: bool,
}

/// yt-dlp 的出网路由。代理是直连各地址族都被 YouTube 拒绝时的备用出口。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DownloadRoute {
    Default,
    Family(u8),
    Proxy,
}

impl DownloadRoute {
    pub fn label(self) -> String {
        match self {
            Self::Default => "系统默认路由".into(),
            Self::Family(family) => format!("IPv{family}"),
            Self::Proxy => "备用代理".into(),
        }
    }

    pub fn validate(self) -> Result<()> {
        anyhow::ensure!(
            matches!(self, Self::Default | Self::Proxy | Self::Family(4 | 6)),
            "无效的下载地址族"
        );
        Ok(())
    }
}

/// 诊断未恢复时的重试间隔：故障越久探测越稀，减少对已限流 IP 的请求，
/// 封顶 30 分钟以免解封后迟迟不恢复。
pub fn repair_retry_delay(first: DateTime<Utc>, now: DateTime<Utc>) -> chrono::Duration {
    let elapsed = (now - first).num_minutes().max(0);
    chrono::Duration::minutes((elapsed / 6).clamp(5, 30))
}

/// 验证通过的地址族固定多久；到期前由维护循环复查后续期或撤销。
pub const ROUTE_TTL_HOURS: i64 = 6;
const ROUTE_RENEW_MARGIN_MINUTES: i64 = 30;

impl DownloadProfile {
    pub fn effective_family(&self) -> Option<u8> {
        match self.effective_route() {
            DownloadRoute::Family(family) => Some(family),
            _ => None,
        }
    }

    /// 未到期的固定路由；到期后回落到系统默认路由。
    pub fn effective_route(&self) -> DownloadRoute {
        if self.family_until.is_some_and(|end| end > Utc::now()) {
            self.pinned_route().unwrap_or(DownloadRoute::Default)
        } else {
            DownloadRoute::Default
        }
    }

    /// 已保存的固定路由，不论是否到期。
    pub fn pinned_route(&self) -> Option<DownloadRoute> {
        if self.proxy {
            Some(DownloadRoute::Proxy)
        } else {
            self.family.map(DownloadRoute::Family)
        }
    }

    pub fn set_route(&mut self, route: DownloadRoute, now: DateTime<Utc>) {
        self.family = match route {
            DownloadRoute::Family(family) => Some(family),
            _ => None,
        };
        self.proxy = route == DownloadRoute::Proxy;
        self.family_until = (route != DownloadRoute::Default)
            .then(|| now + chrono::Duration::hours(ROUTE_TTL_HOURS));
    }

    /// 固定的路由即将到期或已经到期，需要在回落到系统默认路由前复查。
    pub fn route_due(&self, now: DateTime<Utc>) -> bool {
        self.pinned_route().is_some()
            && self.family_until.is_none_or(|end| {
                end - now <= chrono::Duration::minutes(ROUTE_RENEW_MARGIN_MINUTES)
            })
    }

    pub fn executable(&self, base: &str) -> Result<std::path::PathBuf> {
        anyhow::ensure!(
            matches!(self.family, None | Some(4 | 6)),
            "无效的下载地址族"
        );
        let Some(hash) = &self.digest else {
            return Ok(base.into());
        };
        anyhow::ensure!(
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "无效的下载器摘要"
        );
        Ok(Path::new(base)
            .parent()
            .context("yt-dlp 缺少父目录")?
            .join(".y2b-yt-dlp")
            .join(hash)
            .join("yt-dlp"))
    }
}

#[derive(Serialize, Deserialize)]
pub struct RepairRequest {
    pub first: DateTime<Utc>,
    pub sample: FailureSample,
    #[serde(default)]
    pub other_video: Option<String>,
}

pub struct RepairLease {
    pub kind: RepairKind,
    pub request: RepairRequest,
    pub confirmed: bool,
    deadline: String,
}

fn incident_open(connection: &Connection, source: &str) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM upload_incidents WHERE source=? AND end_ms IS NULL)",
        [source],
        |r| r.get(0),
    )
}

impl Database {
    pub fn download_profile(&self) -> Result<DownloadProfile> {
        Ok(self
            .get_setting(PROFILE)?
            .map(|v| serde_json::from_str(&v))
            .transpose()?
            .unwrap_or_default())
    }

    /// 只改写路由及其期限并记录事件；同一事务内读改写，保留下载诊断写入的摘要。
    pub fn set_download_route(&self, route: DownloadRoute, message: &str) -> Result<()> {
        route.validate()?;
        let mut c = self.conn();
        let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = Utc::now();
        let mut profile: DownloadProfile = setting_value(&tx, PROFILE)?
            .map(|v| serde_json::from_str(&v))
            .transpose()?
            .unwrap_or_default();
        profile.set_route(route, now);
        let now = format_timestamp(now);
        upsert_setting(&tx, PROFILE, &serde_json::to_string(&profile)?, &now)?;
        insert_event(&tx, "warn", message, &now)?;
        tx.commit()?;
        Ok(())
    }

    pub fn repair_pending(&self, kind: RepairKind) -> Result<bool> {
        Ok(self.get_setting(kind.work_key())?.is_some())
    }

    pub fn download_paused(&self) -> Result<bool> {
        Ok(incident_open(&self.conn(), RepairKind::Download.source())?)
    }

    pub fn reset_download_streak(&self, stage: DownloadStage) -> Result<()> {
        self.conn()
            .execute("DELETE FROM settings WHERE key=?", [stage.streak_key()])?;
        Ok(())
    }

    pub fn note_download_failure(&self, stage: DownloadStage, sample: FailureSample) -> Result<()> {
        let mut c = self.conn();
        let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let kind = match stage {
            DownloadStage::Cover => RepairKind::Cover,
            _ => RepairKind::Download,
        };
        let previous = setting_value(&tx, stage.streak_key())?
            .map(|s| serde_json::from_str::<FailureSample>(&s))
            .transpose()?
            .filter(|p| p.at <= sample.at && sample.at - p.at <= chrono::Duration::minutes(15));
        let now = format_timestamp(sample.at);
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM settings WHERE key=?)",
            [kind.work_key()],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        if let Some(first) = previous
            && first.channel != sample.channel
        {
            let request = RepairRequest {
                first: first.at,
                other_video: matches!(stage, DownloadStage::Cover).then(|| first.video.clone()),
                sample: if first.parser && !sample.parser {
                    first
                } else {
                    sample
                },
            };
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO settings(key,value,updated_at) VALUES(?,?,?)",
                params![kind.work_key(), serde_json::to_string(&request)?, now],
            )?;
            if inserted == 1 {
                let message = format!("跨频道{}连续失败，已安排样本探测", kind.label());
                insert_event(&tx, "warn", &message, &now)?;
                tracing::warn!("{message}");
            }
            match kind {
                RepairKind::Cover => {
                    tx.execute("DELETE FROM settings WHERE key=?", [stage.streak_key()])?
                }
                RepairKind::Download => tx.execute(
                    "DELETE FROM settings WHERE key IN (?,?)",
                    [
                        DownloadStage::Gate.streak_key(),
                        DownloadStage::Prepare.streak_key(),
                    ],
                )?,
            };
        } else {
            upsert_setting(
                &tx,
                stage.streak_key(),
                &serde_json::to_string(&sample)?,
                &now,
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn claim_download_repair(&self, now: DateTime<Utc>) -> Result<Option<RepairLease>> {
        let now_text = format_timestamp(now);
        let mut connection = self.conn();
        let next = connection.query_row(
            "SELECT key FROM settings WHERE key IN ('cover.repair','download.repair') AND updated_at<=? ORDER BY updated_at,key LIMIT 1",
            [&now_text], |r|r.get::<_,String>(0)).optional()?;
        let Some(key) = next else {
            return Ok(None);
        };
        let kind = if key == RepairKind::Cover.work_key() {
            RepairKind::Cover
        } else {
            RepairKind::Download
        };
        let deadline = format_timestamp(now + chrono::Duration::minutes(20));
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let value: Option<String> = tx.query_row(
            "UPDATE settings SET updated_at=?1 WHERE key=?2 AND updated_at<=?3
             AND NOT EXISTS(SELECT 1 FROM maintenance_hold WHERE expires_at>?3)
             AND NOT EXISTS(SELECT 1 FROM settings WHERE key='download.probe_lease' AND value>?3) RETURNING value",
            params![deadline,key,now_text], |r|r.get(0)).optional()?;
        let Some(value) = value else {
            return Ok(None);
        };
        let request = serde_json::from_str(&value)?;
        let confirmed = incident_open(&tx, kind.source())?;
        tx.execute("INSERT OR REPLACE INTO settings(key,value,updated_at) VALUES('download.probe_lease',?1,?1)", [&deadline])?;
        tx.commit()?;
        Ok(Some(RepairLease {
            kind,
            request,
            confirmed,
            deadline,
        }))
    }

    pub fn confirm_download_repair(&self, lease: &RepairLease) -> Result<()> {
        let mut connection = self.conn();
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let n = tx.execute("INSERT INTO upload_incidents(source,start_ms) SELECT ?,? FROM settings WHERE key=? AND updated_at=?",params![lease.kind.source(),lease.request.first.timestamp_millis(),lease.kind.work_key(),lease.deadline])?;
        anyhow::ensure!(n == 1, "下载诊断租约已变化");
        let message = format!(
            "{}探测确认故障，暂停领取依赖该环节的任务",
            lease.kind.label()
        );
        insert_event(&tx, "error", &message, &format_timestamp(Utc::now()))?;
        tx.commit()?;
        tracing::error!("{message}");
        Ok(())
    }

    /// 在同一事务中切换后续下载所用的配置、关窗并重新开放队列。
    pub fn finish_download_repair(
        &self,
        lease: &RepairLease,
        profile: Option<&DownloadProfile>,
        message: &str,
        success: bool,
    ) -> Result<()> {
        let mut c = self.conn();
        let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = Utc::now();
        let n = if success {
            tx.execute(
                "DELETE FROM settings WHERE key=? AND updated_at=?",
                params![lease.kind.work_key(), lease.deadline],
            )?
        } else {
            tx.execute(
                "UPDATE settings SET updated_at=? WHERE key=? AND updated_at=?",
                params![
                    format_timestamp(now + repair_retry_delay(lease.request.first, now)),
                    lease.kind.work_key(),
                    lease.deadline
                ],
            )?
        };
        anyhow::ensure!(n == 1, "下载诊断租约已变化");
        tx.execute(
            "DELETE FROM settings WHERE key='download.probe_lease' AND value=?",
            [&lease.deadline],
        )?;
        if success {
            if let Some(p) = profile {
                upsert_setting(
                    &tx,
                    PROFILE,
                    &serde_json::to_string(p)?,
                    &format_timestamp(now),
                )?;
            }
            tx.execute(
                "UPDATE upload_incidents SET end_ms=? WHERE source=? AND end_ms IS NULL",
                params![now.timestamp_millis(), lease.kind.source()],
            )?;
        }
        let level = if success { "info" } else { "warn" };
        insert_event(&tx, level, message, &format_timestamp(now))?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repair_retry_backs_off_with_incident_age() {
        let first = Utc::now();
        let delay = |minutes| repair_retry_delay(first, first + chrono::Duration::minutes(minutes));
        assert_eq!(delay(0).num_minutes(), 5);
        assert_eq!(delay(60).num_minutes(), 10);
        assert_eq!(delay(120).num_minutes(), 20);
        assert_eq!(delay(24 * 60).num_minutes(), 30);
        assert_eq!(
            repair_retry_delay(first, first - chrono::Duration::hours(1)).num_minutes(),
            5
        );
    }
}
