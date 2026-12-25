use super::{rows::*, *};

impl Database {
    pub fn add_channel(
        &self,
        channel_id: &str,
        name: &str,
        url: &str,
        feed_url: &str,
        transfer_mode: TransferMode,
    ) -> Result<i64> {
        self.add_channel_with_language(channel_id, name, url, feed_url, transfer_mode, None)
    }
    pub fn add_channel_with_language(
        &self,
        channel_id: &str,
        name: &str,
        url: &str,
        feed_url: &str,
        transfer_mode: TransferMode,
        source_lang: Option<&str>,
    ) -> Result<i64> {
        let source_lang = source_lang
            .map(crate::config::normalize_source_lang)
            .transpose()?;
        let now = format_timestamp(Utc::now());
        let c = self.conn();
        c.execute("INSERT INTO channels(youtube_channel_id,name,url,feed_url,transfer_mode,baseline_at,created_at,source_lang) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(youtube_channel_id) DO UPDATE SET name=excluded.name,url=excluded.url,feed_url=excluded.feed_url,transfer_mode=excluded.transfer_mode,source_lang=COALESCE(excluded.source_lang,channels.source_lang)", params![channel_id,name,url,feed_url,transfer_mode.to_string(),now,now,source_lang])?;
        Ok(c.query_row(
            "SELECT id FROM channels WHERE youtube_channel_id=?",
            [channel_id],
            |r| r.get(0),
        )?)
    }

    pub fn effective_source_lang(&self, channel_id: Option<i64>, fallback: &str) -> Result<String> {
        channel_id
            .map(|id| self.channel(id))
            .transpose()?
            .and_then(|channel| channel.source_lang)
            .map_or_else(|| crate::config::normalize_source_lang(fallback), Ok)
    }
    pub fn set_channel_language(&self, id: i64, lang: Option<&str>) -> Result<()> {
        let lang = lang.map(crate::config::normalize_source_lang).transpose()?;
        anyhow::ensure!(
            self.conn().execute(
                "UPDATE channels SET source_lang=? WHERE id=?",
                params![lang, id]
            )? == 1,
            "频道 {id} 不存在"
        );
        Ok(())
    }
    pub fn set_channel_title_prefix(&self, id: i64, prefix: Option<&str>) -> Result<()> {
        let prefix = prefix
            .map(crate::pipeline::normalize_title_prefix)
            .transpose()?;
        anyhow::ensure!(
            self.conn().execute(
                "UPDATE channels SET title_prefix=? WHERE id=?",
                params![prefix, id]
            )? == 1,
            "频道 {id} 不存在"
        );
        Ok(())
    }
    /// 任务所属频道的标题前缀和频道名。手动添加的任务没有 channel_id，
    /// 改用视频元数据里的 YouTube 频道 ID 匹配。
    pub fn channel_title_prefix(
        &self,
        job_id: &str,
        youtube_channel_id: Option<&str>,
    ) -> Result<Option<(String, String)>> {
        Ok(self
            .conn()
            .query_row(
                "SELECT c.title_prefix,c.name FROM jobs j JOIN channels c \
                 ON c.id=j.channel_id OR (j.channel_id IS NULL AND c.youtube_channel_id=?) \
                 WHERE j.id=? AND c.title_prefix IS NOT NULL",
                params![youtube_channel_id, job_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }
    pub fn list_channels(&self) -> Result<Vec<Channel>> {
        let sql = format!("SELECT {CHANNEL_COLUMNS} FROM channels ORDER BY id");
        query_rows(&self.conn(), &sql, [], channel_from_row)
    }

    pub fn channel(&self, id: i64) -> Result<Channel> {
        self.conn()
            .query_row(
                &format!("SELECT {CHANNEL_COLUMNS} FROM channels WHERE id=?"),
                [id],
                channel_from_row,
            )
            .optional()?
            .with_context(|| format!("频道 {id} 不存在"))
    }

    /// 只返回已经到期的启用频道。时间统一存成 UTC RFC3339，使用固定毫秒精度，
    /// 因而 SQL 的字典序与时间顺序一致。
    pub fn list_due_channels(&self, now: DateTime<Utc>) -> Result<Vec<Channel>> {
        self.list_due_channels_by_column("next_poll_at", now)
    }

    pub fn list_due_data_api_channels(&self, now: DateTime<Utc>) -> Result<Vec<Channel>> {
        self.list_due_channels_by_column("next_data_api_poll_at", now)
    }

    fn list_due_channels_by_column(
        &self,
        column: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<Channel>> {
        let sql = format!(
            "SELECT {CHANNEL_COLUMNS} FROM channels WHERE enabled=1 AND ({column} IS NULL OR {column}<=?) ORDER BY CASE priority WHEN 'priority' THEN 0 ELSE 1 END,COALESCE({column},''),id"
        );
        query_rows(
            &self.conn(),
            &sql,
            [format_timestamp(now)],
            channel_from_row,
        )
    }

    pub fn list_due_priority_channels(&self, now: DateTime<Utc>) -> Result<Vec<Channel>> {
        self.list_due_channels_by_priority(now, ChannelPriority::Priority)
    }

    pub fn list_due_normal_channels(&self, now: DateTime<Utc>) -> Result<Vec<Channel>> {
        self.list_due_channels_by_priority(now, ChannelPriority::Normal)
    }

    fn list_due_channels_by_priority(
        &self,
        now: DateTime<Utc>,
        priority: ChannelPriority,
    ) -> Result<Vec<Channel>> {
        let sql = format!(
            "SELECT {CHANNEL_COLUMNS} FROM channels WHERE enabled=1 AND priority=? AND (next_poll_at IS NULL OR next_poll_at<=?) ORDER BY COALESCE(next_poll_at,''),id"
        );
        query_rows(
            &self.conn(),
            &sql,
            params![priority.to_string(), format_timestamp(now)],
            channel_from_row,
        )
    }

    pub fn schedule_data_api_poll(
        &self,
        id: i64,
        next_poll_at: DateTime<Utc>,
        etag: Option<&str>,
    ) -> Result<()> {
        match etag {
            Some(etag) => self.update_channel(
                id,
                "UPDATE channels SET next_data_api_poll_at=?,data_api_etag=? WHERE id=?",
                params![format_timestamp(next_poll_at), etag, id],
            ),
            None => self.update_channel(
                id,
                "UPDATE channels SET next_data_api_poll_at=? WHERE id=?",
                params![format_timestamp(next_poll_at), id],
            ),
        }
    }

    /// 按主键更新频道；没有命中任何行说明频道不存在。
    fn update_channel(&self, id: i64, sql: &str, params: impl rusqlite::Params) -> Result<()> {
        let changed = self.conn().execute(sql, params)?;
        anyhow::ensure!(changed != 0, "频道不存在: {id}");
        Ok(())
    }

    fn update_candidate(
        &self,
        video_id: &str,
        sql: &str,
        params: impl rusqlite::Params,
    ) -> Result<()> {
        let changed = self.conn().execute(sql, params)?;
        anyhow::ensure!(changed != 0, "候选视频不存在: {video_id}");
        Ok(())
    }

    pub fn set_channel_data_api_etag(&self, id: i64, etag: &str) -> Result<()> {
        self.update_channel(
            id,
            "UPDATE channels SET data_api_etag=? WHERE id=?",
            params![etag, id],
        )
    }

    pub fn channel_publication_history(&self, id: i64) -> Result<Vec<DateTime<Utc>>> {
        query_rows(
            &self.conn(),
            "SELECT published_at FROM jobs WHERE channel_id=? AND published_at IS NOT NULL ORDER BY published_at",
            [id],
            |row| parse(row.get(0)?),
        )
    }

    pub fn channel_feed(&self, id: i64) -> Result<String> {
        self.channel_column("feed_url", id)
    }
    pub fn channel_url(&self, id: i64) -> Result<String> {
        self.channel_column("url", id)
    }
    pub fn channel_baseline(&self, id: i64) -> Result<Option<DateTime<Utc>>> {
        Ok(parse_opt(self.channel_column("baseline_at", id)?)?)
    }
    pub fn channel_consecutive_failures(&self, id: i64) -> Result<u32> {
        self.channel_column("consecutive_failures", id)
    }
    fn channel_column<T: rusqlite::types::FromSql>(&self, column: &str, id: i64) -> Result<T> {
        let sql = format!("SELECT {column} FROM channels WHERE id=?");
        Ok(self.conn().query_row(&sql, [id], |r| r.get(0))?)
    }
    pub fn set_channel_uploads_playlist(
        &self,
        youtube_channel_id: &str,
        uploads_playlist_id: &str,
    ) -> Result<()> {
        let changed = self.conn().execute(
            "UPDATE channels SET uploads_playlist_id=? WHERE youtube_channel_id=?",
            params![uploads_playlist_id, youtube_channel_id],
        )?;
        anyhow::ensure!(changed != 0, "YouTube 频道不存在: {youtube_channel_id}");
        Ok(())
    }

    /// 最近一次全量刷新后新增的频道不能等到次日才获得 uploads 播放列表。
    ///
    /// 手工 CLI 可能没有 Data API Key，只能先用 yt-dlp 建立频道记录；常驻服务
    /// 随后看到这类新记录时，应立即触发一次补刷新。用 `created_at` 与全局刷新
    /// 时间比较，可保证无效频道不会每轮都重复消耗 channels.list 配额。
    pub fn has_missing_uploads_playlist_created_after(
        &self,
        refreshed_at: DateTime<Utc>,
    ) -> Result<bool> {
        Ok(self.conn().query_row(
            "SELECT EXISTS(
               SELECT 1 FROM channels
               WHERE uploads_playlist_id IS NULL
                 AND julianday(created_at) > julianday(?)
             )",
            [format_timestamp(refreshed_at)],
            |row| row.get::<_, i64>(0),
        )? != 0)
    }

    pub fn due_websub_channels(&self, renew_before: DateTime<Utc>) -> Result<Vec<WebSubChannel>> {
        let sql = format!(
            "SELECT {WEBSUB_CHANNEL_COLUMNS} FROM channels WHERE enabled=1 AND (websub_lease_expires_at IS NULL OR websub_lease_expires_at<=?) ORDER BY id"
        );
        let renew_before = format_timestamp(renew_before);
        query_rows(&self.conn(), &sql, [renew_before], websub_channel_from_row)
    }

    /// 从未提交过订阅的启用频道，即刚添加的频道。提交前会先写入回调路径，
    /// 因此失败后不再出现在这里，由每小时的续租扫描重试。
    pub fn new_websub_channels(&self) -> Result<Vec<WebSubChannel>> {
        let sql = format!(
            "SELECT {WEBSUB_CHANNEL_COLUMNS} FROM channels WHERE enabled=1 AND websub_callback_path IS NULL ORDER BY id"
        );
        query_rows(&self.conn(), &sql, [], websub_channel_from_row)
    }

    pub fn list_websub_channels(&self) -> Result<Vec<WebSubChannel>> {
        let sql = format!("SELECT {WEBSUB_CHANNEL_COLUMNS} FROM channels ORDER BY id");
        query_rows(&self.conn(), &sql, [], websub_channel_from_row)
    }

    pub fn websub_channel(&self, identifier: &str) -> Result<Option<WebSubChannel>> {
        match identifier.parse::<i64>() {
            Ok(id) => self.websub_channel_where("id=?", [id]),
            Err(_) => self.websub_channel_where("youtube_channel_id=?", [identifier]),
        }
    }

    fn websub_channel_where(
        &self,
        filter: &str,
        params: impl rusqlite::Params,
    ) -> Result<Option<WebSubChannel>> {
        let sql = format!("SELECT {WEBSUB_CHANNEL_COLUMNS} FROM channels WHERE {filter}");
        Ok(self
            .conn()
            .query_row(&sql, params, websub_channel_from_row)
            .optional()?)
    }

    pub fn ensure_websub_credentials(
        &self,
        id: i64,
        callback_path: &str,
        secret: &str,
    ) -> Result<WebSubChannel> {
        let c = self.conn();
        let changed = c.execute(
            "UPDATE channels SET websub_callback_path=COALESCE(websub_callback_path,?),websub_secret=COALESCE(websub_secret,?) WHERE id=?",
            params![callback_path, secret, id],
        )?;
        anyhow::ensure!(changed != 0, "频道不存在: {id}");
        Ok(c.query_row(
            &format!("SELECT {WEBSUB_CHANNEL_COLUMNS} FROM channels WHERE id=?"),
            [id],
            websub_channel_from_row,
        )?)
    }

    pub fn websub_channel_by_callback(&self, callback_path: &str) -> Result<Option<WebSubChannel>> {
        self.websub_channel_where("enabled=1 AND websub_callback_path=?", [callback_path])
    }

    pub fn mark_websub_lease(&self, id: i64, lease_expires_at: DateTime<Utc>) -> Result<()> {
        self.update_channel(
            id,
            "UPDATE channels SET websub_lease_expires_at=? WHERE id=?",
            params![format_timestamp(lease_expires_at), id],
        )
    }

    pub fn mark_websub_received(
        &self,
        id: i64,
        received_at: DateTime<Utc>,
        next_data_api_poll_at: DateTime<Utc>,
    ) -> Result<()> {
        self.update_channel(
            id,
            "UPDATE channels SET websub_last_received_at=?,next_data_api_poll_at=? WHERE id=?",
            params![
                format_timestamp(received_at),
                format_timestamp(next_data_api_poll_at),
                id
            ],
        )
    }
    /// 停用→启用时把 baseline 挪到现在：停用期间频道发的视频早已过时，
    /// 不能在恢复后被首轮轮询当成新视频一次性补搬。已启用的频道再次 enable
    /// 不动 baseline，免得漏掉旧 baseline 之后的视频。
    pub fn set_channel_enabled(&self, id: i64, enabled: bool) -> Result<()> {
        self.update_channel(
            id,
            "UPDATE channels SET baseline_at=CASE WHEN ?1=1 AND enabled=0 THEN ?2 ELSE baseline_at END,enabled=?1 WHERE id=?3",
            params![enabled as i64, format_timestamp(Utc::now()), id],
        )
    }
    pub fn set_channel_transfer_mode(&self, id: i64, transfer_mode: TransferMode) -> Result<()> {
        self.update_channel(
            id,
            "UPDATE channels SET transfer_mode=? WHERE id=?",
            params![transfer_mode.to_string(), id],
        )
    }

    pub fn set_channel_priority(&self, id: i64, priority: ChannelPriority) -> Result<()> {
        let now = format_timestamp(Utc::now());
        self.update_channel(
            id,
            "UPDATE channels SET priority=?,next_poll_at=?,next_data_api_poll_at=? WHERE id=?",
            params![priority.to_string(), now, now, id],
        )
    }

    /// 一次频道轮询唯一的状态提交点。
    ///
    /// `rss_failed` 与最终 `error` 分开：RSS 失败后 yt-dlp 回退成功时应清掉旧错误，
    /// 但仍需累计 RSS 连续失败并按其退避调度。
    pub fn finish_channel_poll(
        &self,
        id: i64,
        error: Option<&str>,
        rss_failed: bool,
        next_poll_at: DateTime<Utc>,
    ) -> Result<()> {
        let changed = self.conn().execute(
            "UPDATE channels SET last_checked_at=?,last_error=?,next_poll_at=?,consecutive_failures=CASE WHEN ?=1 THEN consecutive_failures+1 ELSE 0 END WHERE id=?",
            params![
                format_timestamp(Utc::now()),
                error,
                format_timestamp(next_poll_at),
                rss_failed as i64,
                id
            ],
        )?;
        anyhow::ensure!(changed != 0, "频道不存在: {id}");
        Ok(())
    }

    /// 熔断时把未获探针名额的频道推迟到熔断结束，不把它记成一次失败。
    pub fn defer_channel_poll_until(&self, id: i64, next_poll_at: DateTime<Utc>) -> Result<()> {
        self.update_channel(
            id,
            "UPDATE channels SET next_poll_at=? WHERE id=?",
            params![format_timestamp(next_poll_at), id],
        )
    }

    pub fn get_discovery_state(&self, key: &str) -> Result<Option<String>> {
        Ok(discovery_state_value(&self.conn(), key)?)
    }

    pub fn set_discovery_state(&self, key: &str, value: &str) -> Result<()> {
        upsert_discovery_state(&self.conn(), key, value)?;
        Ok(())
    }

    pub fn delete_discovery_state(&self, key: &str) -> Result<()> {
        self.conn()
            .execute("DELETE FROM discovery_state WHERE key=?", [key])?;
        Ok(())
    }

    /// 以数据库互斥锁和事务串行预留 Data API 配额，供发现与 gate 两个任务共享。
    pub fn consume_discovery_quota(
        &self,
        units: u32,
        budget: u32,
        now: DateTime<Utc>,
        next_reset_at: DateTime<Utc>,
    ) -> Result<DiscoveryQuota> {
        self.update_discovery_quota(units, budget, now, next_reset_at, false)
    }

    fn update_discovery_quota(
        &self,
        units: u32,
        budget: u32,
        now: DateTime<Utc>,
        next_reset_at: DateTime<Utc>,
        force_exhausted: bool,
    ) -> Result<DiscoveryQuota> {
        let mut c = self.conn();
        let tx = c.transaction()?;
        // 损坏的状态不能当作新窗口，否则会重复发放配额。
        let stored_reset = discovery_state_value(&tx, "quota_reset_at")?
            .map(|raw| {
                DateTime::parse_from_rfc3339(&raw)
                    .map(|t| t.to_utc())
                    .with_context(|| format!("发现配额状态 quota_reset_at 无效: {raw}"))
            })
            .transpose()?;
        let stored_used = discovery_state_value(&tx, "quota_used_today")?
            .map(|raw| {
                raw.parse::<u32>()
                    .with_context(|| format!("发现配额状态 quota_used_today 无效: {raw}"))
            })
            .transpose()?;
        let (mut used, reset_at) = match stored_reset {
            Some(reset_at) if reset_at > now => (stored_used.unwrap_or_default(), reset_at),
            _ => (0, next_reset_at),
        };
        let allowed = used.saturating_add(units) <= budget;
        if force_exhausted {
            used = budget;
        } else if allowed {
            used = used.saturating_add(units);
        }
        if stored_used != Some(used) {
            upsert_discovery_state(&tx, "quota_used_today", &used.to_string())?;
        }
        if stored_reset != Some(reset_at) {
            upsert_discovery_state(&tx, "quota_reset_at", &format_timestamp(reset_at))?;
        }
        tx.commit()?;
        Ok(DiscoveryQuota {
            used,
            reset_at,
            allowed,
        })
    }

    pub fn exhaust_discovery_quota(
        &self,
        budget: u32,
        now: DateTime<Utc>,
        next_reset_at: DateTime<Utc>,
    ) -> Result<DiscoveryQuota> {
        self.update_discovery_quota(0, budget, now, next_reset_at, true)
    }

    pub fn insert_video_candidate(&self, candidate: NewVideoCandidate<'_>) -> Result<bool> {
        let changed = self.conn().execute(
            "INSERT OR IGNORE INTO video_candidates(video_id,channel_id,url,title,published_at,source,discovered_at,gate_state) VALUES(?,?,?,?,?,?,?,'pending')",
            params![
                candidate.video_id,
                candidate.channel_id,
                candidate.url,
                candidate.title,
                candidate.published_at.map(format_timestamp),
                candidate.source.to_string(),
                format_timestamp(Utc::now()),
            ],
        )?;
        Ok(changed == 1)
    }

    pub fn due_video_candidates(
        &self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<VideoCandidate>> {
        self.due_video_candidates_filtered(None, now, limit)
    }

    pub fn due_video_candidates_for_channel(
        &self,
        channel_id: i64,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<VideoCandidate>> {
        self.due_video_candidates_filtered(Some(channel_id), now, limit)
    }

    fn due_video_candidates_filtered(
        &self,
        channel_id: Option<i64>,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<VideoCandidate>> {
        let sql = format!(
            "SELECT {CANDIDATE_COLUMNS} FROM video_candidates
             LEFT JOIN channels ON channels.id=video_candidates.channel_id
             WHERE (gate_state='pending' OR (gate_state='deferred' AND next_gate_at<=?1))
               AND (?2 IS NULL OR video_candidates.channel_id=?2)
             ORDER BY CASE channels.priority WHEN 'priority' THEN 1 ELSE 0 END DESC,discovered_at LIMIT ?3"
        );
        query_rows(
            &self.conn(),
            &sql,
            params![format_timestamp(now), channel_id, limit as i64],
            candidate_from_row,
        )
    }

    pub fn mark_video_candidate_source_language(
        &self,
        video_id: &str,
        source_language: Option<&str>,
        mismatch: bool,
    ) -> Result<()> {
        self.update_candidate(
            video_id,
            "UPDATE video_candidates SET source_language=?,source_language_mismatch=? WHERE video_id=?",
            params![source_language, mismatch as i64, video_id],
        )
    }

    pub fn defer_video_candidate(
        &self,
        video_id: &str,
        next_gate_at: DateTime<Utc>,
        error: &str,
    ) -> Result<()> {
        self.update_candidate(
            video_id,
            "UPDATE video_candidates SET gate_state='deferred',gate_attempts=gate_attempts+1,next_gate_at=?,last_error=? WHERE video_id=?",
            params![format_timestamp(next_gate_at), error, video_id],
        )
    }

    pub fn reject_video_candidate(&self, video_id: &str, error: &str) -> Result<()> {
        self.update_candidate(
            video_id,
            "UPDATE video_candidates SET gate_state='rejected',gate_attempts=gate_attempts+1,next_gate_at=NULL,last_error=? WHERE video_id=?",
            params![error, video_id],
        )
    }

    /// 创建任务与候选晋级在同一事务里完成。任务已存在时仍把候选标成 promoted，
    /// 但返回 false，避免重复计数。
    pub fn promote_video_candidate(
        &self,
        candidate: &VideoCandidate,
        title: Option<&str>,
        published_at: Option<DateTime<Utc>>,
    ) -> Result<bool> {
        let mut c = self.conn();
        let tx = c.transaction()?;
        let published = published_at.or(candidate.published_at);
        if let Some(reason) =
            super::incidents::publication_block(&tx, &candidate.video_id, published)?
        {
            let retry = published
                .is_none()
                .then(|| format_timestamp(Utc::now() + chrono::Duration::minutes(30)));
            tx.execute("UPDATE video_candidates SET gate_state=?,last_error=?,next_gate_at=?,gate_attempts=gate_attempts+1 WHERE video_id=?",
                params![if retry.is_some() {"deferred"}else{"rejected"},reason,retry,candidate.video_id])?;
            tx.commit()?;
            return Ok(false);
        }
        let transfer_mode = match candidate.channel_id {
            Some(channel_id) => tx.query_row(
                "SELECT transfer_mode FROM channels WHERE id=?",
                [channel_id],
                |row| row.get::<_, String>(0),
            )?,
            None => TransferMode::default().to_string(),
        };
        let job_id = Uuid::new_v4().to_string();
        let now = format_timestamp(Utc::now());
        let created = tx.execute(
            "INSERT OR IGNORE INTO jobs(id,channel_id,video_id,url,title,status,transfer_mode,published_at,discovered_at,created_at,updated_at) VALUES(?,?,?,?,?,'queued',?,?,?, ?,?)",
            params![
                job_id,
                candidate.channel_id,
                candidate.video_id,
                candidate.url,
                title.or(candidate.title.as_deref()),
                transfer_mode,
                published_at.or(candidate.published_at).map(format_timestamp),
                now,
                now,
                now,
            ],
        )? == 1;
        let changed = tx.execute(
            "UPDATE video_candidates SET title=COALESCE(?,title),published_at=COALESCE(?,published_at),gate_state='promoted',gate_attempts=gate_attempts+1,next_gate_at=NULL,last_error=NULL WHERE video_id=?",
            params![
                title,
                published_at.map(format_timestamp),
                candidate.video_id
            ],
        )?;
        anyhow::ensure!(changed != 0, "候选视频不存在: {}", candidate.video_id);
        tx.commit()?;
        Ok(created)
    }
    pub fn mark_channel_reconciled(&self, id: i64, error: Option<&str>) -> Result<()> {
        self.conn().execute(
            "UPDATE channels SET last_reconcile_at=?,last_error=? WHERE id=?",
            params![format_timestamp(Utc::now()), error, id],
        )?;
        Ok(())
    }

    /// 当前时长上限不高于此前拒绝时的上限时，无需再次请求 YouTube 元数据。
    /// 上限为 0（关闭限制）或配置已放宽时返回 false，让调用方重新确认一次。
    pub fn is_over_duration_video(&self, video_id: &str, limit_seconds: u64) -> Result<bool> {
        if limit_seconds == 0 {
            return Ok(false);
        }
        let rejected_limit = self
            .conn()
            .query_row(
                "SELECT limit_seconds FROM over_duration_videos WHERE video_id=?",
                [video_id],
                |row| row.get::<_, u64>(0),
            )
            .optional()?;
        Ok(rejected_limit.is_some_and(|stored| limit_seconds <= stored))
    }

    pub fn record_over_duration_video(
        &self,
        video_id: &str,
        channel_id: Option<i64>,
        limit_seconds: u64,
        detail: &str,
    ) -> Result<()> {
        let now = format_timestamp(Utc::now());
        self.conn().execute(
            "INSERT INTO over_duration_videos(video_id,channel_id,limit_seconds,detail,created_at,updated_at) VALUES(?,?,?,?,?,?) ON CONFLICT(video_id) DO UPDATE SET channel_id=excluded.channel_id,limit_seconds=excluded.limit_seconds,detail=excluded.detail,updated_at=excluded.updated_at",
            params![video_id, channel_id, limit_seconds, detail, now, now],
        )?;
        Ok(())
    }
}

fn discovery_state_value(connection: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    connection
        .query_row(
            "SELECT value FROM discovery_state WHERE key=?",
            [key],
            |row| row.get(0),
        )
        .optional()
}

fn upsert_discovery_state(
    connection: &Connection,
    key: &str,
    value: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "INSERT INTO discovery_state(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, value],
    )
}
