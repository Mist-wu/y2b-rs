use super::{rows::format_timestamp, *};

/// 加入合集的持久化队列。
///
/// 只有 watch 的单个 worker 消费，且每次提交前都会先查平台成员，重复执行没有副作用，
/// 所以不需要领取租约；进程在途中退出时，任务仍留在队列里。
impl Database {
    pub fn next_pending_season(&self) -> Result<Option<PendingSeason>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT jobs.id,jobs.bvid,jobs.season_attempt,\
                   COALESCE(json_extract(jobs.source_metadata_json,'$.channel_id'),channels.youtube_channel_id) \
                 FROM jobs LEFT JOIN channels ON channels.id=jobs.channel_id \
                 WHERE jobs.season_retry_at<=?1 AND jobs.bvid IS NOT NULL \
                   AND NOT EXISTS(SELECT 1 FROM maintenance_hold WHERE singleton=1 AND expires_at>?1) \
                 ORDER BY jobs.season_retry_at LIMIT 1",
                [format_timestamp(Utc::now())],
                |row| {
                    Ok(PendingSeason {
                        job_id: row.get(0)?,
                        bvid: row.get(1)?,
                        attempt: row.get(2)?,
                        youtube_channel_id: row.get(3)?,
                    })
                },
            )
            .optional()?)
    }

    /// 移出队列：已经加入、没有配置合集，或重试次数耗尽。
    pub fn finish_season(&self, job_id: &str) -> Result<()> {
        self.conn()
            .execute("UPDATE jobs SET season_retry_at=NULL WHERE id=?", [job_id])?;
        Ok(())
    }

    pub fn defer_season(&self, job_id: &str, attempt: i64, delay_seconds: i64) -> Result<()> {
        self.conn().execute(
            "UPDATE jobs SET season_attempt=?,season_retry_at=? WHERE id=?",
            params![
                attempt,
                format_timestamp(Utc::now() + chrono::Duration::seconds(delay_seconds)),
                job_id
            ],
        )?;
        Ok(())
    }
}
