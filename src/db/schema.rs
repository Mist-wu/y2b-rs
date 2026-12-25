use super::{rows::*, *};

impl Database {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let db = Self::connect(path)?;
        db.conn().pragma_update(None, "journal_mode", "WAL")?;
        db.migrate()?;
        Ok(db)
    }

    /// 打开已经迁移完成的数据库，但不执行任何迁移写入。
    ///
    /// 维护命令会与线上服务并行查询或只更新维护锁，不能顺带重跑整套迁移。
    pub fn open_existing(path: &Path) -> Result<Self> {
        anyhow::ensure!(path.is_file(), "数据库不存在: {}", path.display());
        let db = Self::connect(path)?;
        let version = db.schema_version()?;
        anyhow::ensure!(
            version == CURRENT_SCHEMA_VERSION,
            "数据库 schema 版本不兼容：当前 v{version}，需要 v{CURRENT_SCHEMA_VERSION}"
        );
        Ok(db)
    }

    fn connect(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)
            .with_context(|| format!("打开数据库失败: {}", path.display()))?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        Ok(Self {
            connection: Arc::new(Mutex::new(conn)),
            claim_owner: Arc::from(Uuid::new_v4().to_string()),
        })
    }

    fn migrate(&self) -> Result<()> {
        let mut connection = self.conn();
        // v1–19 先补齐旧库缺的列，再创建依赖它们的索引。整批成功后才记录版本。
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch("
            CREATE TABLE IF NOT EXISTS schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS channels(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              youtube_channel_id TEXT NOT NULL UNIQUE,
              name TEXT NOT NULL, url TEXT NOT NULL, feed_url TEXT NOT NULL,
              enabled INTEGER NOT NULL DEFAULT 1,
              transfer_mode TEXT NOT NULL DEFAULT 'translated', baseline_at TEXT,
              priority TEXT NOT NULL DEFAULT 'normal',
              last_checked_at TEXT, last_reconcile_at TEXT, last_error TEXT,
              created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS jobs(
              id TEXT PRIMARY KEY, channel_id INTEGER REFERENCES channels(id),
              video_id TEXT NOT NULL UNIQUE, url TEXT NOT NULL, title TEXT,
              status TEXT NOT NULL, transfer_mode TEXT NOT NULL DEFAULT 'translated',
              published_at TEXT, youtube_updated_at TEXT,
              discovered_at TEXT NOT NULL, is_short INTEGER NOT NULL DEFAULT 0,
              duration_seconds REAL, width INTEGER, height INTEGER, fps REAL,
              bvid TEXT, append_to_bvid TEXT, provider TEXT, ai_model TEXT, thinking TEXT,
              attempt INTEGER NOT NULL DEFAULT 0, error TEXT,
              raw_video_path TEXT, rendered_path TEXT, subtitle_path TEXT,
              created_at TEXT NOT NULL, updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS stage_runs(
              id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs(id),
              stage TEXT NOT NULL, status TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 1,
              started_at TEXT NOT NULL, finished_at TEXT, duration_ms INTEGER,
              peak_rss_kib INTEGER, provider TEXT, model TEXT, thinking TEXT, detail TEXT
            );
            CREATE TABLE IF NOT EXISTS ai_calls(
              id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs(id),
              stage_run_id INTEGER REFERENCES stage_runs(id), task TEXT NOT NULL,
              provider TEXT NOT NULL, model TEXT NOT NULL, thinking TEXT NOT NULL,
              status TEXT NOT NULL DEFAULT 'success', error TEXT,
              input_tokens INTEGER DEFAULT 0, output_tokens INTEGER DEFAULT 0,
              reasoning_tokens INTEGER DEFAULT 0, cache_read_tokens INTEGER DEFAULT 0,
              cache_write_tokens INTEGER DEFAULT 0, total_tokens INTEGER DEFAULT 0,
              cost REAL, duration_ms INTEGER, input_json TEXT, output_json TEXT,
              created_at TEXT NOT NULL, finished_at TEXT
            );
            CREATE TABLE IF NOT EXISTS events(
              id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT, level TEXT NOT NULL,
              message TEXT NOT NULL, created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS commands(
              id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, payload TEXT NOT NULL,
              status TEXT NOT NULL DEFAULT 'queued', created_at TEXT NOT NULL, processed_at TEXT, error TEXT
            );
            CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS publication_metadata(
              job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
              title TEXT NOT NULL, dynamic TEXT NOT NULL, tags_json TEXT NOT NULL,
              tid INTEGER NOT NULL, raw_json TEXT NOT NULL, created_at TEXT NOT NULL,
              updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS ai_usage_rollups(
              job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
              input_tokens INTEGER NOT NULL DEFAULT 0,
              output_tokens INTEGER NOT NULL DEFAULT 0,
              reasoning_tokens INTEGER NOT NULL DEFAULT 0,
              cache_read_tokens INTEGER NOT NULL DEFAULT 0,
              cache_write_tokens INTEGER NOT NULL DEFAULT 0,
              total_tokens INTEGER NOT NULL DEFAULT 0,
              cost REAL,
              updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS over_duration_videos(
              video_id TEXT PRIMARY KEY,
              channel_id INTEGER REFERENCES channels(id) ON DELETE SET NULL,
              limit_seconds INTEGER NOT NULL,
              detail TEXT,
              created_at TEXT NOT NULL,
              updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS discovery_state(
              key TEXT PRIMARY KEY,
              value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS video_candidates(
              video_id TEXT PRIMARY KEY,
              channel_id INTEGER REFERENCES channels(id),
              url TEXT NOT NULL,
              title TEXT,
              published_at TEXT,
              source TEXT NOT NULL,
              discovered_at TEXT NOT NULL,
              gate_state TEXT NOT NULL,
              gate_attempts INTEGER NOT NULL DEFAULT 0,
              next_gate_at TEXT,
              last_error TEXT
            );
            CREATE TABLE IF NOT EXISTS upload_attempts(
              id TEXT PRIMARY KEY,
              job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
              status TEXT NOT NULL,
              bvid TEXT,
              detail TEXT,
              started_at TEXT NOT NULL,
              finished_at TEXT
            );")?;
        add_columns(
            &tx,
            "jobs",
            &[
                ("append_to_bvid", "TEXT"),
                ("transfer_mode", "TEXT NOT NULL DEFAULT 'translated'"),
                ("source_metadata_json", "TEXT"),
                ("prepared_upload_json", "TEXT"),
                ("subtitle_attempt", "INTEGER NOT NULL DEFAULT 0"),
                ("subtitle_retry_at", "TEXT"),
                ("retry_at", "TEXT"),
                ("claim_kind", "TEXT"),
                ("claim_owner", "TEXT"),
                ("claim_expires_at", "TEXT"),
            ],
        )?;
        add_columns(
            &tx,
            "channels",
            &[
                ("transfer_mode", "TEXT NOT NULL DEFAULT 'translated'"),
                ("next_poll_at", "TEXT"),
                ("consecutive_failures", "INTEGER NOT NULL DEFAULT 0"),
                ("uploads_playlist_id", "TEXT"),
                ("websub_lease_expires_at", "TEXT"),
                ("websub_secret", "TEXT"),
                ("websub_callback_path", "TEXT"),
                ("next_data_api_poll_at", "TEXT"),
                ("data_api_etag", "TEXT"),
                ("websub_last_received_at", "TEXT"),
                ("priority", "TEXT NOT NULL DEFAULT 'normal'"),
            ],
        )?;
        add_columns(
            &tx,
            "video_candidates",
            &[
                ("source_language", "TEXT"),
                ("source_language_mismatch", "INTEGER NOT NULL DEFAULT 0"),
            ],
        )?;
        add_columns(
            &tx,
            "ai_calls",
            &[
                ("input_json", "TEXT"),
                ("output_json", "TEXT"),
                ("status", "TEXT NOT NULL DEFAULT 'success'"),
                ("error", "TEXT"),
                ("finished_at", "TEXT"),
            ],
        )?;
        tx.execute_batch("
            UPDATE ai_calls SET finished_at=created_at WHERE finished_at IS NULL AND status='success';
            CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status, discovered_at);
            CREATE INDEX IF NOT EXISTS idx_stage_job ON stage_runs(job_id, id);
            CREATE INDEX IF NOT EXISTS idx_over_duration_channel
              ON over_duration_videos(channel_id);
            CREATE INDEX IF NOT EXISTS idx_channels_next_poll
              ON channels(enabled, next_poll_at);
            CREATE INDEX IF NOT EXISTS idx_video_candidates_gate
              ON video_candidates(gate_state, next_gate_at, discovered_at);
            CREATE UNIQUE INDEX IF NOT EXISTS idx_channels_websub_callback
              ON channels(websub_callback_path)
              WHERE websub_callback_path IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_channels_next_data_api_poll
              ON channels(enabled, next_data_api_poll_at);
            CREATE INDEX IF NOT EXISTS idx_channels_priority_next_poll
              ON channels(enabled, priority, next_poll_at);
            CREATE INDEX IF NOT EXISTS idx_channels_priority_next_data_api_poll
              ON channels(enabled, priority, next_data_api_poll_at);
            CREATE INDEX IF NOT EXISTS idx_jobs_claim
              ON jobs(status, claim_kind, claim_expires_at, discovered_at);
            CREATE INDEX IF NOT EXISTS idx_upload_attempts_job
              ON upload_attempts(job_id, started_at DESC);")?;
        for version in 1..=19 {
            tx.execute("INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(?,CURRENT_TIMESTAMP)", [version])?;
        }
        tx.commit()?;
        // v20: 一个 BVID 只能归属一个任务。NULL 表示尚未投稿，不参与唯一性约束。
        // 先单独检查历史重复值，避免把 SQLite 的索引错误直接暴露给运维人员。
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let duplicate: Option<(String, i64)> = tx
            .query_row(
                "SELECT bvid,COUNT(*) FROM jobs WHERE bvid IS NOT NULL \
                 GROUP BY bvid HAVING COUNT(*)>1 ORDER BY bvid LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((bvid, count)) = duplicate {
            anyhow::bail!(
                "迁移 v20 失败：jobs.bvid={bvid:?} 已被 {count} 个任务重复占用，请先人工修复重复 BVID"
            )
        }
        tx.execute_batch(
            r#"
            CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_bvid_unique
              ON jobs(bvid) WHERE bvid IS NOT NULL;
            "#,
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(20,CURRENT_TIMESTAMP)",
            [],
        )?;
        tx.commit()?;
        // v21: CC 字幕提交也使用持久化 attempt。started/uncertain/confirmed/reconciled
        // 都禁止创建下一次提交；只有平台明确 rejected 后才允许新 attempt。
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS subtitle_attempts(
              id TEXT PRIMARY KEY,
              job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
              bvid TEXT NOT NULL,
              status TEXT NOT NULL CHECK(status IN(
                'started','rejected','uncertain','confirmed','reconciled'
              )),
              detail TEXT,
              started_at TEXT NOT NULL,
              finished_at TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_subtitle_attempts_job
              ON subtitle_attempts(job_id, started_at DESC);
            CREATE UNIQUE INDEX IF NOT EXISTS idx_subtitle_attempts_blocking
              ON subtitle_attempts(job_id)
              WHERE status IN('started','uncertain','confirmed','reconciled');
            "#,
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(21,CURRENT_TIMESTAMP)",
            [],
        )?;
        tx.commit()?;
        // v22: 部署和一次性旁路共用带租约的全局维护锁。锁的单例行保留最近一次
        // 到期持有者，后续接管时可以完整记录谁接管了谁，避免崩溃后永久阻塞。
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS maintenance_hold(
              singleton INTEGER PRIMARY KEY CHECK(singleton=1),
              owner TEXT NOT NULL CHECK(owner<>''),
              reason TEXT NOT NULL,
              acquired_at TEXT NOT NULL,
              heartbeat_at TEXT NOT NULL,
              expires_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS maintenance_hold_events(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              action TEXT NOT NULL CHECK(action IN('acquired','taken_over','renewed','released')),
              owner TEXT NOT NULL,
              previous_owner TEXT,
              reason TEXT NOT NULL,
              previous_reason TEXT,
              occurred_at TEXT NOT NULL,
              expires_at TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_maintenance_hold_events_time
              ON maintenance_hold_events(occurred_at DESC,id DESC);
            "#,
        )?;
        // v21 live_once 可能遗留 2099 年的永久投稿窗口。迁移时恢复它之前保存的
        // 冷却时间，并把持有者转换成五分钟租约；即使旧进程已经崩溃也会自然失效。
        if let Some(legacy_owner) = setting_value(&tx, LEGACY_BILIBILI_UPLOAD_HOLD_OWNER)? {
            let previous_json = setting_value(&tx, LEGACY_BILIBILI_UPLOAD_HOLD_PREVIOUS)?;
            let previous_deadline = previous_json
                .as_deref()
                .map(serde_json::from_str::<Option<String>>)
                .transpose()
                .context("迁移 v22 失败：旧 live_once 投稿窗口的 previous 值无效")?
                .flatten();
            let current_deadline = setting_value(&tx, NEXT_BILIBILI_SUBMIT_AT)?;
            if current_deadline.as_deref() == Some(LEGACY_BILIBILI_UPLOAD_HOLD_UNTIL) {
                if let Some(previous_deadline) = previous_deadline {
                    tx.execute(
                        "UPDATE settings SET value=?,updated_at=? WHERE key=?",
                        params![
                            previous_deadline,
                            format_timestamp(Utc::now()),
                            NEXT_BILIBILI_SUBMIT_AT
                        ],
                    )?;
                } else {
                    tx.execute(
                        "DELETE FROM settings WHERE key=?",
                        [NEXT_BILIBILI_SUBMIT_AT],
                    )?;
                }
            }
            tx.execute(
                "DELETE FROM settings WHERE key IN (?,?)",
                params![
                    LEGACY_BILIBILI_UPLOAD_HOLD_OWNER,
                    LEGACY_BILIBILI_UPLOAD_HOLD_PREVIOUS
                ],
            )?;
            let now = Utc::now();
            let now_text = format_timestamp(now);
            let expires_at = format_timestamp(now + chrono::Duration::minutes(5));
            let reason = "从 v21 live_once 永久投稿 hold 迁移";
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO maintenance_hold(\
                   singleton,owner,reason,acquired_at,heartbeat_at,expires_at\
                 ) VALUES(1,?,?,?,?,?)",
                params![&legacy_owner, reason, &now_text, &now_text, &expires_at],
            )?;
            if inserted == 1 {
                tx.execute(
                    "INSERT INTO maintenance_hold_events(\
                       action,owner,reason,occurred_at,expires_at\
                     ) VALUES('acquired',?,?,?,?)",
                    params![&legacy_owner, reason, &now_text, &expires_at],
                )?;
            }
        }
        // 补齐曾经直接记录最新版本的数据库，使迁移历史连续。
        tx.execute("INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(22,CURRENT_TIMESTAMP)", [])?;
        add_columns(&tx, "channels", &[("source_lang", "TEXT")])?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(23,CURRENT_TIMESTAMP)",
            [],
        )?;
        tx.commit()?;
        // v24 单独成事务：旧时间文本规范化失败时回滚，已提交的 v23 结构保持不变。
        normalize_sql_timestamps(&mut connection)?;
        let tx = connection.transaction()?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS upload_incidents(
            source TEXT NOT NULL, start_ms INTEGER NOT NULL, end_ms INTEGER,
            keep_videos TEXT NOT NULL DEFAULT '[]', PRIMARY KEY(source,start_ms),
            CHECK(end_ms IS NULL OR end_ms>=start_ms));
            CREATE UNIQUE INDEX IF NOT EXISTS idx_open_upload_incident ON upload_incidents(source) WHERE end_ms IS NULL;
            INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(25,CURRENT_TIMESTAMP);")?;
        tx.commit()?;

        // v27 移除 v26 的独立禁投机制。旧备份恢复时也只保留原有去重和故障窗口。
        let tx = connection.transaction()?;
        tx.execute_batch(
            "DROP TRIGGER IF EXISTS skip_blocked_candidate;
             DROP TRIGGER IF EXISTS reject_blocked_job;
             DROP TRIGGER IF EXISTS reject_blocked_upload;
             DROP TABLE IF EXISTS blocked_videos;
             INSERT OR IGNORE INTO schema_migrations(version,applied_at)
                 VALUES(26,CURRENT_TIMESTAMP),(27,CURRENT_TIMESTAMP);",
        )?;
        tx.commit()?;

        // v28: 每个频道可配置投稿标题前缀，NULL 表示不加。
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        add_columns(&tx, "channels", &[("title_prefix", "TEXT")])?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations(version,applied_at) VALUES(28,CURRENT_TIMESTAMP)",
            [],
        )?;
        tx.commit()?;

        // v29: 投稿后自动加入合集的队列。season_retry_at 非 NULL 表示还没加入，
        // 升级前的稿件保持 NULL，不会被补加。
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        add_columns(
            &tx,
            "jobs",
            &[
                ("season_attempt", "INTEGER NOT NULL DEFAULT 0"),
                ("season_retry_at", "TEXT"),
            ],
        )?;
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_jobs_season ON jobs(season_retry_at)
               WHERE season_retry_at IS NOT NULL;
             INSERT OR IGNORE INTO schema_migrations(version,applied_at)
               VALUES(29,CURRENT_TIMESTAMP);",
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn conn(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.connection.lock().expect("database mutex poisoned")
    }

    pub fn integrity_check(&self) -> Result<String> {
        Ok(self
            .conn()
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))?)
    }
    pub fn schema_version(&self) -> Result<i64> {
        Ok(self.conn().query_row(
            "SELECT COALESCE(MAX(version),0) FROM schema_migrations",
            [],
            |r| r.get(0),
        )?)
    }
}

// 表名和列定义只来自上面的静态迁移清单。
fn add_columns(conn: &Connection, table: &str, columns: &[(&str, &str)]) -> Result<()> {
    let existing = conn
        .prepare("SELECT name FROM pragma_table_info(?)")?
        .query_map([table], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for &(name, definition) in columns {
        if !existing.iter().any(|column| column == name) {
            conn.execute(
                &format!("ALTER TABLE {table} ADD COLUMN {name} {definition}"),
                [],
            )?;
        }
    }
    Ok(())
}

fn normalize_sql_timestamps(connection: &mut Connection) -> Result<()> {
    let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let version: i64 = tx.query_row(
        "SELECT COALESCE(MAX(version),0) FROM schema_migrations",
        [],
        |row| row.get(0),
    )?;
    if version >= 24 {
        return Ok(());
    }
    // 表、主键、时间列、是否为须向上取整的截止时间。
    for (table, id, column, deadline) in [
        ("jobs", "id", "claim_expires_at", true),
        ("jobs", "id", "retry_at", true),
        ("jobs", "id", "subtitle_retry_at", true),
        ("jobs", "id", "updated_at", false),
        ("jobs", "id", "discovered_at", false),
        ("maintenance_hold", "singleton", "expires_at", true),
        ("channels", "id", "next_poll_at", true),
        ("channels", "id", "next_data_api_poll_at", true),
        ("channels", "id", "websub_lease_expires_at", true),
        ("video_candidates", "video_id", "next_gate_at", true),
        ("video_candidates", "video_id", "discovered_at", false),
        ("stage_runs", "id", "started_at", false),
        ("upload_attempts", "id", "started_at", false),
        ("subtitle_attempts", "id", "started_at", false),
    ] {
        let mut query = tx.prepare(&format!(
            "SELECT CAST({id} AS TEXT), {column} FROM {table} WHERE {column} IS NOT NULL"
        ))?;
        let rows = query
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(query);
        let mut update = tx.prepare(&format!("UPDATE {table} SET {column}=? WHERE {id}=?"))?;
        for (row_id, raw) in rows {
            let canonical = canonical_sql_timestamp(&raw, deadline).with_context(|| {
                format!(
                    "迁移 v24 失败：表 {table} 列 {column} 行 {row_id} 的时间戳无法规范化: {raw:?}"
                )
            })?;
            if canonical != raw {
                anyhow::ensure!(
                    update.execute(params![canonical, row_id])? == 1,
                    "迁移 v24 失败：表 {table} 列 {column} 行 {row_id} 未能写回规范化时间"
                );
            }
        }
    }
    tx.execute(
        "INSERT INTO schema_migrations(version,applied_at) VALUES(24,CURRENT_TIMESTAMP)",
        [],
    )?;
    tx.commit()?;
    Ok(())
}
