use super::{rows::*, *};

pub(super) fn video_blocked(conn: &Connection, video_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM blocked_videos WHERE video_id=?)",
        [video_id],
        |r| r.get(0),
    )
}

/// 返回需要拦截的原因。有历史窗口时，发布时间缺失的任务也必须等待核对。
pub(super) fn publication_block(
    conn: &Connection,
    video_id: &str,
    published: Option<DateTime<Utc>>,
) -> Result<Option<&'static str>> {
    if video_blocked(conn, video_id)? {
        return Ok(Some("该视频已永久禁止投稿"));
    }
    let matched: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM upload_incidents i
         WHERE (?1 IS NULL OR (start_ms<=?1 AND ((end_ms IS NULL AND ?1<=?3) OR ?1<end_ms)))
         AND NOT EXISTS(SELECT 1 FROM json_each(i.keep_videos) WHERE value=?2))",
        params![
            published.map(|t| t.timestamp_millis()),
            video_id,
            Utc::now().timestamp_millis()
        ],
        |r| r.get(0),
    )?;
    Ok(matched.then_some(if published.is_some() {
        "YouTube 发布时间在故障窗口内，跳过投稿"
    } else {
        "缺少 YouTube 发布时间，暂缓投稿"
    }))
}

impl Database {
    pub(crate) fn ensure_video_allowed(&self, video_id: &str) -> Result<()> {
        anyhow::ensure!(
            !video_blocked(&self.conn(), video_id)?,
            "该视频已永久禁止投稿: {video_id}"
        );
        Ok(())
    }

    pub fn record_incident(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        keep: &[String],
    ) -> Result<()> {
        anyhow::ensure!(
            start.timestamp_millis() < end.timestamp_millis() && end <= Utc::now(),
            "需要已结束的有效故障区间"
        );
        anyhow::ensure!(
            keep.iter()
                .all(|id| crate::monitor::is_youtube_video_id(id)),
            "无效的视频 ID"
        );
        self.conn().execute("INSERT INTO upload_incidents(source,start_ms,end_ms,keep_videos) VALUES('manual',?,?,?) ON CONFLICT(source,start_ms) DO UPDATE SET end_ms=excluded.end_ms,keep_videos=excluded.keep_videos",
            params![start.timestamp_millis(),end.timestamp_millis(),serde_json::to_string(keep)?])?;
        Ok(())
    }

    pub fn observe_probe(&self, source: &str, healthy: bool, at: DateTime<Utc>) -> Result<()> {
        let c = self.conn();
        if healthy {
            c.execute("UPDATE upload_incidents SET end_ms=?1 WHERE source=?2 AND end_ms IS NULL AND start_ms<=?1", params![at.timestamp_millis(),source])?;
        } else {
            c.execute(
                "INSERT OR IGNORE INTO upload_incidents(source,start_ms) VALUES(?,?)",
                params![source, at.timestamp_millis()],
            )?;
        }
        Ok(())
    }

    pub fn auth_incident_open(&self) -> Result<bool> {
        Ok(self.conn().query_row("SELECT EXISTS(SELECT 1 FROM upload_incidents WHERE source IN ('youtube','bilibili') AND end_ms IS NULL)",[],|r|r.get(0))?)
    }

    /// 用正常退出标记区分迅速完成的计划重启和进程崩溃。
    pub fn watch_started(&self, at: DateTime<Utc>) -> Result<()> {
        self.record_watch_sample(at, true, "running")
    }

    pub fn watch_heartbeat(&self, at: DateTime<Utc>) -> Result<()> {
        self.record_watch_sample(at, false, "running")
    }

    pub fn watch_stopped(&self, at: DateTime<Utc>) -> Result<()> {
        self.record_watch_sample(at, false, "stopped")
    }

    fn record_watch_sample(&self, at: DateTime<Utc>, starting: bool, state: &str) -> Result<()> {
        let mut c = self.conn();
        let tx = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let previous: Option<(String, String)> = tx
            .query_row(
                "SELECT value,updated_at FROM settings WHERE key='watch.liveness'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((previous_state, last)) = previous {
            let last = last.parse::<DateTime<Utc>>()?;
            if last < at
                && (at - last > chrono::Duration::seconds(90)
                    || (starting && previous_state == "running"))
            {
                tx.execute(
                    "INSERT OR IGNORE INTO upload_incidents(source,start_ms,end_ms) VALUES('watch',?,?)",
                    params![last.timestamp_millis(), at.timestamp_millis()]
                )?;
            }
        }
        upsert_setting(&tx, "watch.liveness", state, &format_timestamp(at))?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn publication_block(
        &self,
        video_id: &str,
        published: Option<DateTime<Utc>>,
    ) -> Result<Option<&'static str>> {
        publication_block(&self.conn(), video_id, published)
    }
}
