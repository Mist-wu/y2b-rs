//! 投稿成功后把稿件加入对应频道的 B 站合集。
use super::Pipeline;
use super::cc::{cc_retry_delay_seconds, is_bilibili_video_not_ready};
use crate::bilibili_api::BilibiliClient;
use crate::db::PendingSeason;
use anyhow::Result;

/// 退避与 CC 字幕相同，稿件长时间审核时约覆盖 10 小时。
const SEASON_MAX_ATTEMPTS: i64 = 16;

impl Pipeline {
    /// 处理一条待加入合集的稿件。失败只影响合集归属：安排退避重试，耗尽后记录告警，
    /// 不改变任务状态，也不会触发重新投稿。
    pub async fn join_pending_season(&self, pending: PendingSeason) -> Result<()> {
        let PendingSeason { job_id, bvid, .. } = &pending;
        let Some(season_id) = self
            .config
            .bilibili
            .season_for(pending.youtube_channel_id.as_deref())
        else {
            return self.db.finish_season(job_id);
        };
        match self.join_season(bvid, season_id).await {
            Ok(added) => {
                self.db.finish_season(job_id)?;
                let message = if added {
                    format!("已把 {bvid} 加入合集 {season_id}")
                } else {
                    format!("{bvid} 已在合集 {season_id} 中")
                };
                tracing::info!(job_id, "{message}");
                self.db.event(Some(job_id), "info", &message)
            }
            Err(error) => self.retry_season(&pending, season_id, &error),
        }
    }

    async fn join_season(&self, bvid: &str, season_id: u64) -> Result<bool> {
        let client = BilibiliClient::from_cookies_file(&self.config.bilibili.cookies)?;
        let view = client.view(bvid).await?;
        client.join_season(&view, season_id).await
    }

    fn retry_season(
        &self,
        pending: &PendingSeason,
        season_id: u64,
        error: &anyhow::Error,
    ) -> Result<()> {
        let PendingSeason { job_id, bvid, .. } = pending;
        let attempt = pending.attempt + 1;
        if attempt >= SEASON_MAX_ATTEMPTS {
            self.db.finish_season(job_id)?;
            let message = format!(
                "{bvid} 加入合集 {season_id} 失败 {attempt} 次，不再重试，请在创作中心手动加入: {error:#}"
            );
            tracing::warn!(job_id, "{message}");
            return self.db.event(Some(job_id), "warn", &message);
        }
        let delay = cc_retry_delay_seconds(attempt, is_bilibili_video_not_ready(error));
        self.db.defer_season(job_id, attempt, delay)?;
        tracing::warn!(
            job_id,
            attempt,
            delay,
            error = %format!("{error:#}"),
            "{bvid} 加入合集 {season_id} 未完成，稍后重试"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::db::{Database, NewJob, UploadCompletionTiming};
    use crate::model::{JobStatus, PreparedUpload, TransferMode, VideoMetadata};

    const CHANNEL: &str = "UCfjQOWJqoQ69BUaUZtFtGZg";

    /// 走真实投稿完成事务，得到一条已到期的合集任务。
    fn uploaded_job(db: &Database) -> String {
        let id = db
            .create_job(NewJob {
                channel_id: None,
                video_id: "seasonvid01",
                url: "https://www.youtube.com/watch?v=seasonvid01",
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap();
        db.save_source_metadata(
            &id,
            &VideoMetadata {
                channel_id: Some(CHANNEL.into()),
                ..VideoMetadata::default()
            },
        )
        .unwrap();
        db.claim_prepare_job(&id).unwrap().unwrap();
        db.queue_claimed_prepared_upload(
            &id,
            &PreparedUpload::Submission {
                video_path: "/tmp/a.mp4".into(),
                cover_path: "/tmp/a.jpg".into(),
                mode: TransferMode::Direct,
                completion_status: JobStatus::Completed,
            },
        )
        .unwrap();
        assert!(
            db.next_pending_season().unwrap().is_none(),
            "投稿前不应排队"
        );
        let attempt = db.begin_prepared_upload(&id).unwrap().unwrap();
        db.finish_upload_attempt(
            &id,
            &attempt,
            "BV17x411w7KC",
            JobStatus::Completed,
            TransferMode::Direct,
            UploadCompletionTiming {
                followup_delay_seconds: 0,
                next_submit_at: None,
            },
        )
        .unwrap();
        id
    }

    #[tokio::test]
    async fn uploaded_videos_queue_for_their_channel_season_and_failures_back_off() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(&temp.path().join("state.db")).unwrap();
        let id = uploaded_job(&db);
        let pending = db.next_pending_season().unwrap().unwrap();
        assert_eq!(pending.job_id, id);
        assert_eq!(pending.bvid, "BV17x411w7KC");
        assert_eq!(pending.youtube_channel_id.as_deref(), Some(CHANNEL));

        assert!(db.acquire_maintenance_hold("deploy", "测试", 60).unwrap());
        assert!(db.next_pending_season().unwrap().is_none());
        assert!(db.release_maintenance_hold("deploy").unwrap());

        // cookies 不存在，加入必然失败，但不会发出网络请求。
        let mut config = Config::default();
        config.bilibili.cookies = temp.path().join("missing.json");
        config.bilibili.seasons.insert(CHANNEL.into(), 7);
        let pipeline = Pipeline::new(config, db.clone());
        pipeline.join_pending_season(pending.clone()).await.unwrap();
        assert!(
            db.next_pending_season().unwrap().is_none(),
            "失败后应等待退避"
        );
        db.defer_season(&id, 1, 0).unwrap();
        assert_eq!(db.next_pending_season().unwrap().unwrap().attempt, 1);

        let last = PendingSeason {
            attempt: SEASON_MAX_ATTEMPTS - 1,
            ..pending
        };
        pipeline.join_pending_season(last).await.unwrap();
        assert!(
            db.next_pending_season().unwrap().is_none(),
            "耗尽后应移出队列"
        );
        assert_eq!(
            db.get_job(&id).unwrap().unwrap().status,
            JobStatus::Completed
        );
    }

    #[tokio::test]
    async fn channels_without_a_season_leave_the_queue() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(&temp.path().join("state.db")).unwrap();
        uploaded_job(&db);
        let pending = db.next_pending_season().unwrap().unwrap();
        Pipeline::new(Config::default(), db.clone())
            .join_pending_season(pending)
            .await
            .unwrap();
        assert!(db.next_pending_season().unwrap().is_none());
    }
}
