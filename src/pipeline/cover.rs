use super::{Pipeline, StageGuard};
use crate::{
    db::download_repair::{DownloadStage, FailureSample},
    model::VideoMetadata,
    monitor::{canonicalize_youtube_video_url, is_youtube_video_id},
    process::run_monitored,
};
use anyhow::{Context, Result, ensure};
use reqwest::StatusCode;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command};

#[derive(Debug, thiserror::Error)]
#[error("下载或转换 YouTube 封面失败")]
pub(super) struct CoverError;

impl Pipeline {
    pub(super) async fn download_cover(
        &self,
        job_id: &str,
        meta: &VideoMetadata,
        work: &Path,
    ) -> Result<PathBuf> {
        let cover = work.join(format!("{}.youtube-cover.jpg", meta.id));
        if cover.is_file() && cover.metadata().is_ok_and(|m| m.len() > 0) {
            return Ok(cover);
        }
        let mut stage = StageGuard::start(&self.db, job_id, "cover_download", None, None, None)?;
        let result = self
            .convert_cover(&meta.id, meta.thumbnail_url.as_deref(), work, &cover)
            .await;
        let elapsed = stage.elapsed_ms();
        match result {
            Ok(peak) => {
                stage.finish("completed", elapsed, peak, None)?;
                self.db.reset_download_streak(DownloadStage::Cover)?;
                Ok(cover)
            }
            Err(error) => {
                let error = stage.fail(error, elapsed, 0);
                if let Some(channel) = self.db.get_job(job_id)?.and_then(|job| job.channel_id) {
                    self.db.note_download_failure(
                        DownloadStage::Cover,
                        FailureSample {
                            channel,
                            video: meta.id.clone(),
                            parser: false,
                            at: chrono::Utc::now(),
                        },
                    )?;
                }
                Err(error.context(CoverError))
            }
        }
    }

    /// 使用独立的临时工作目录，经过与真实任务相同的 HTTP、FFmpeg 和 JPEG 检查。
    pub async fn probe_cover(&self, video_id: &str) -> Result<()> {
        ensure!(is_youtube_video_id(video_id), "无效的封面探测视频 ID");
        let metadata = if let Some(job) = self.db.get_job_by_video_id(video_id)? {
            self.db.source_metadata(&job.id)?
        } else {
            None
        };
        let tmp = tempfile::tempdir_in(&self.config.runtime.download_dir)?;
        let cover = tmp.path().join("probe.jpg");
        self.convert_cover(
            video_id,
            metadata.as_ref().and_then(|m| m.thumbnail_url.as_deref()),
            tmp.path(),
            &cover,
        )
        .await?;
        Ok(())
    }

    pub fn cover_control_id(&self) -> Result<String> {
        Ok(canonicalize_youtube_video_url(&self.config.youtube.probe_url)?.0)
    }

    async fn convert_cover(
        &self,
        video: &str,
        thumbnail: Option<&str>,
        work: &Path,
        cover: &Path,
    ) -> Result<u64> {
        let standard = format!("https://i.ytimg.com/vi/{video}/hqdefault.jpg");
        let url = thumbnail.unwrap_or(&standard);
        let mut response = self.http.get(url).send().await?;
        if matches!(response.status(), StatusCode::NOT_FOUND | StatusCode::GONE) && url != standard
        {
            response = self.http.get(&standard).send().await?;
        }
        let bytes =
            crate::youtube_api::read_response_body(response.error_for_status()?, 8 * 1024 * 1024)
                .await
                .context("读取 YouTube 封面失败")?;
        ensure!(!bytes.is_empty(), "YouTube 封面为空");
        // 在同一文件系统内原子发布；取消、超时和失败时由 TempDir 清理残片。
        let tmp = tempfile::tempdir_in(work)?;
        let source = tmp.path().join("source");
        let partial = tmp.path().join("cover.partial.jpg");
        tokio::fs::write(&source, bytes).await?;
        let mut cmd = Command::new(&self.config.render.ffmpeg);
        cmd.args(["-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-i"])
            .arg(&source)
            .args([
                "-frames:v",
                "1",
                "-c:v",
                "mjpeg",
                "-q:v",
                "2",
                "-f",
                "image2",
                "-update",
                "1",
            ])
            .arg(&partial);
        let out = run_monitored(cmd, Duration::from_secs(120)).await?;
        let mut file = tokio::fs::File::open(&partial)
            .await
            .context("FFmpeg 未生成封面")?;
        let mut magic = [0; 3];
        file.read_exact(&mut magic).await?;
        ensure!(magic == [0xff, 0xd8, 0xff], "FFmpeg 封面输出不是 JPEG");
        tokio::fs::rename(&partial, cover)
            .await
            .context("替换 YouTube 封面失败")?;
        Ok(out.peak_rss_kib)
    }
}
