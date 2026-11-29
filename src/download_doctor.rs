use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde::Deserialize;
use std::time::Duration;
use tokio::process::Command;
use y2b_rs::{
    Config, Database,
    db::download_repair::{DownloadProfile, RepairLease},
    process::run_monitored,
};

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Outcome {
    Healthy,
    Confirmed,
    Route { family: u8 },
    Upgrade { digest: String },
    Wait,
}

async fn probe(
    config: &Config,
    lease: &RepairLease,
    profile: &DownloadProfile,
    mode: &str,
) -> Result<Outcome> {
    let exe = std::env::current_exe()?;
    let script = exe
        .parent()
        .context("找不到 release 目录")?
        .join("deploy/download-doctor.py");
    #[cfg(debug_assertions)]
    let script = if script.is_file() {
        script
    } else {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("deploy/download-doctor.py")
    };
    let active = profile.executable(&config.youtube.yt_dlp)?;
    let mut cmd = Command::new("python3");
    cmd.arg("-I")
        .arg(script)
        .arg(mode)
        .arg(&config.youtube.yt_dlp)
        .arg(active)
        .arg(profile.effective_family().unwrap_or(0).to_string())
        .arg(&config.youtube.cookies)
        .arg(&config.youtube.probe_url)
        .arg(&lease.request.sample.video)
        .arg(if lease.request.sample.parser {
            "parser"
        } else {
            "network"
        });
    let timeout = if mode == "confirm" { 300 } else { 720 };
    let out = run_monitored(cmd, Duration::from_secs(timeout)).await?;
    Ok(serde_json::from_str(out.stdout.trim())?)
}

async fn handle(config: &Config, db: &Database, lease: &RepairLease) -> Result<()> {
    let mut profile = db.download_profile()?;
    if !lease.confirmed {
        match probe(config, lease, &profile, "confirm").await? {
            Outcome::Healthy => {
                return db.finish_download_repair(lease, None, "下载探测正常，恢复调度", true);
            }
            Outcome::Confirmed => db.confirm_download_repair(lease)?,
            _ => anyhow::bail!("下载探测结果无效"),
        }
    }
    let message = match probe(config, lease, &profile, "repair").await? {
        Outcome::Healthy => "下载样本已恢复，重新开放调度".to_owned(),
        Outcome::Route { family } => {
            ensure!(matches!(family, 4 | 6), "地址族无效");
            profile.family = Some(family);
            profile.family_until = Some(Utc::now() + chrono::Duration::hours(6));
            format!("验证媒体样本成功，未来 6 小时 yt-dlp 使用 IPv{family}")
        }
        Outcome::Upgrade { digest } => {
            profile.digest = Some(digest);
            let path = profile.executable(&config.youtube.yt_dlp)?;
            format!("原片和英文字幕验证成功，启用下载器 {}", path.display())
        }
        Outcome::Wait => anyhow::bail!("尚无通过样本验证的恢复方案"),
        Outcome::Confirmed => anyhow::bail!("下载修复结果无效"),
    };
    db.finish_download_repair(lease, Some(&profile), &message, true)?;
    tracing::info!(target:"y2b_rs::download_doctor","{message}");
    Ok(())
}

pub async fn run(config: Config, db: Database) -> Result<()> {
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        if let Err(error) = tick_once(&config, &db).await {
            tracing::error!(target:"y2b_rs::download_doctor", %error, "下载诊断状态读写失败，下次检查重试");
        }
    }
}

async fn tick_once(config: &Config, db: &Database) -> Result<()> {
    if let Some(lease) = db.claim_download_repair(Utc::now())?
        && let Err(error) = handle(config, db, &lease).await
    {
        let detail = format!("下载自动诊断暂未恢复，5 分钟后再试：{error:#}");
        tracing::warn!(target:"y2b_rs::download_doctor","{detail}");
        db.finish_download_repair(&lease, None, &detail, false)?;
    }
    Ok(())
}
