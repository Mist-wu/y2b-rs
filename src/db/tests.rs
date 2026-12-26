use super::rows::*;
use super::*;

fn maintenance_test_job(db: &Database, video_id: &str) -> String {
    db.create_job(NewJob {
        channel_id: None,
        video_id,
        url: &format!("https://youtu.be/{video_id}"),
        title: None,
        published: None,
        updated: None,
        transfer_mode: TransferMode::Direct,
    })
    .unwrap()
    .unwrap()
}

/// 直接落库一份待投稿计划，等价于准备阶段完成后的状态。
fn stage_prepared_upload(db: &Database, id: &str, upload: &PreparedUpload) {
    let changed = db
        .conn()
        .execute(
            "UPDATE jobs SET prepared_upload_json=?,status='ready_to_upload' WHERE id=?",
            params![serde_json::to_string(upload).unwrap(), id],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

/// 直接落库一条已有 BVID、立即到期的待补字幕任务。
fn stage_pending_subtitle(db: &Database, id: &str, bvid: &str) {
    let changed = db
        .conn()
        .execute(
            "UPDATE jobs SET bvid=?,status='uploaded_original_pending_subtitle',\
                 subtitle_attempt=0,subtitle_retry_at=? WHERE id=?",
            params![
                bvid,
                format_timestamp(Utc::now() - chrono::Duration::seconds(1)),
                id
            ],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

fn assert_maintenance_blocker(status: &MaintenanceStatus, kind: &str, detail: &str) {
    assert!(!status.idle);
    let blocker = status
        .blockers
        .iter()
        .find(|blocker| blocker.kind == kind)
        .unwrap_or_else(|| panic!("缺少 {kind} 阻塞项: {:?}", status.blockers));
    assert_eq!(blocker.count, blocker.details.len());
    assert!(
        blocker.details.iter().any(|value| value.contains(detail)),
        "{kind} 未指出 {detail}: {:?}",
        blocker.details
    );
}

#[test]
fn maintenance_hold_acquisition_is_atomic_between_processes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("maintenance-race.db");
    let first = Database::open(&path).unwrap();
    let second = Database::open(&path).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let first_barrier = barrier.clone();
    let second_barrier = barrier.clone();
    let first_thread = std::thread::spawn(move || {
        first_barrier.wait();
        first
            .acquire_maintenance_hold("deploy:first", "并发部署一", 300)
            .unwrap()
    });
    let second_thread = std::thread::spawn(move || {
        second_barrier.wait();
        second
            .acquire_maintenance_hold("deploy:second", "并发部署二", 300)
            .unwrap()
    });
    barrier.wait();
    let acquired = [first_thread.join().unwrap(), second_thread.join().unwrap()];
    assert_eq!(acquired.into_iter().filter(|value| *value).count(), 1);

    let reopened = Database::open_existing(&path).unwrap();
    assert!(matches!(
        reopened.maintenance_hold().unwrap().unwrap().owner.as_str(),
        "deploy:first" | "deploy:second"
    ));
    assert_eq!(reopened.maintenance_hold_events(10).unwrap().len(), 1);
}

#[test]
fn expired_maintenance_hold_can_be_taken_over_with_audit() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("maintenance-takeover.db")).unwrap();
    assert!(
        db.acquire_maintenance_hold("deploy:old", "旧版本部署", 300)
            .unwrap()
    );
    db.conn()
        .execute(
            "UPDATE maintenance_hold SET expires_at=? WHERE singleton=1",
            [format_timestamp(Utc::now() - chrono::Duration::seconds(1))],
        )
        .unwrap();
    assert!(db.maintenance_hold().unwrap().is_none());

    assert!(
        db.acquire_maintenance_hold("deploy:new", "接管过期部署", 300)
            .unwrap()
    );
    let hold = db.maintenance_hold().unwrap().unwrap();
    assert_eq!(hold.owner, "deploy:new");
    let event = &db.maintenance_hold_events(1).unwrap()[0];
    assert_eq!(event.action, "taken_over");
    assert_eq!(event.owner, "deploy:new");
    assert_eq!(event.previous_owner.as_deref(), Some("deploy:old"));
    assert_eq!(event.previous_reason.as_deref(), Some("旧版本部署"));
    assert_eq!(event.reason, "接管过期部署");
}

#[test]
fn maintenance_hold_can_be_renewed_but_not_released_by_another_owner() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("maintenance-owner.db")).unwrap();
    assert!(
        db.acquire_maintenance_hold("deploy:owner", "发布维护", 1)
            .unwrap()
    );
    let original_expiry = db.maintenance_hold().unwrap().unwrap().expires_at;
    assert!(db.renew_maintenance_hold("deploy:owner", 300).unwrap());
    assert!(
        db.maintenance_hold().unwrap().unwrap().expires_at > original_expiry,
        "续租没有延长到期时间"
    );
    assert!(!db.release_maintenance_hold("deploy:other").unwrap());
    assert_eq!(
        db.maintenance_hold().unwrap().unwrap().owner,
        "deploy:owner"
    );
    assert!(db.release_maintenance_hold("deploy:owner").unwrap());
    assert!(db.maintenance_hold().unwrap().is_none());
}

#[test]
fn idle_status_reports_uncertain_upload_attempt() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("idle-upload-uncertain.db")).unwrap();
    let id = maintenance_test_job(&db, "idle-upload-uncertain");
    db.conn()
        .execute(
            "INSERT INTO upload_attempts(id,job_id,status,started_at) \
                 VALUES('upload-uncertain',?,'uncertain',?)",
            params![&id, format_timestamp(Utc::now())],
        )
        .unwrap();
    let status = db.maintenance_status(None).unwrap();
    assert_maintenance_blocker(&status, "upload_attempts", "upload-uncertain");
}

#[test]
fn migrates_v19_without_losing_jobs_or_bvids() {
    let t = tempfile::tempdir().unwrap();
    let path = t.path().join("v19.db");
    let old = Database::open(&path).unwrap();
    let id = old
        .create_job(NewJob {
            channel_id: None,
            video_id: "v19-video",
            url: "https://youtu.be/v19-video",
            title: Some("v19 保留稿件"),
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();
    old.conn()
        .execute("UPDATE jobs SET bvid='BV1uxE16ZE7e' WHERE id=?", [&id])
        .unwrap();
    old.conn()
        .execute_batch(
            "DROP TABLE subtitle_attempts; \
                 DROP INDEX idx_jobs_bvid_unique; \
                 DELETE FROM schema_migrations WHERE version>=20;",
        )
        .unwrap();
    drop(old);

    let migrated = Database::open(&path).unwrap();
    assert_eq!(migrated.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
    let job = migrated.get_job(&id).unwrap().unwrap();
    assert_eq!(job.title.as_deref(), Some("v19 保留稿件"));
    assert_eq!(job.bvid.as_deref(), Some("BV1uxE16ZE7e"));
    let index_exists: bool = migrated
        .conn()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                 WHERE type='index' AND name='idx_jobs_bvid_unique')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(index_exists);
    let subtitle_attempts_exists: bool = migrated
        .conn()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                 WHERE type='table' AND name='subtitle_attempts')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(subtitle_attempts_exists);
}

#[test]
fn v20_migration_reports_duplicate_bvid_before_creating_index() {
    let t = tempfile::tempdir().unwrap();
    let path = t.path().join("v19-duplicate-bvid.db");
    let old = Database::open(&path).unwrap();
    let mut ids = Vec::new();
    for video_id in ["duplicate-one", "duplicate-two"] {
        ids.push(
            old.create_job(NewJob {
                channel_id: None,
                video_id,
                url: &format!("https://youtu.be/{video_id}"),
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap(),
        );
    }
    old.conn()
        .execute_batch(
            "DROP TABLE subtitle_attempts; \
                 DROP INDEX idx_jobs_bvid_unique; \
                 DELETE FROM schema_migrations WHERE version>=20;",
        )
        .unwrap();
    old.conn()
        .execute(
            "UPDATE jobs SET bvid='BV1uxE16ZE7e' WHERE id IN (?,?)",
            params![&ids[0], &ids[1]],
        )
        .unwrap();
    drop(old);

    let error = match Database::open(&path) {
        Ok(_) => panic!("重复 BVID 不应迁移成功"),
        Err(error) => error,
    };
    let detail = error.to_string();
    assert!(detail.contains("迁移 v20 失败"), "{detail}");
    assert!(detail.contains("BV1uxE16ZE7e"), "{detail}");
    assert!(detail.contains("2 个任务重复占用"), "{detail}");
}

#[test]
fn jobs_bvid_is_unique_but_allows_multiple_nulls() {
    let t = tempfile::tempdir().unwrap();
    let db = Database::open(&t.path().join("unique-bvid.db")).unwrap();
    let mut ids = Vec::new();
    for video_id in ["null-bvid-one", "null-bvid-two"] {
        ids.push(
            db.create_job(NewJob {
                channel_id: None,
                video_id,
                url: &format!("https://youtu.be/{video_id}"),
                title: None,
                published: None,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap(),
        );
    }
    assert!(
        ids.iter()
            .all(|id| db.get_job(id).unwrap().unwrap().bvid.is_none())
    );

    let set_bvid = |id: &str| {
        db.conn()
            .execute("UPDATE jobs SET bvid='BV1uxE16ZE7e' WHERE id=?", [id])
    };
    set_bvid(&ids[0]).unwrap();
    let error = set_bvid(&ids[1]).unwrap_err();
    assert!(error.to_string().contains("UNIQUE constraint failed"));
    assert!(db.get_job(&ids[1]).unwrap().unwrap().bvid.is_none());
}

#[test]
fn corrupted_job_and_channel_fields_return_errors() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("state.db")).unwrap();
    let channel_id = db
        .add_channel(
            "UC-corrupted",
            "corrupted",
            "https://youtube.com/@corrupted",
            "https://youtube.com/feeds/videos.xml?channel_id=UC-corrupted",
            TransferMode::Direct,
        )
        .unwrap();
    let job_id = db
        .create_job(NewJob {
            channel_id: Some(channel_id),
            video_id: "corrupted-job",
            url: "https://youtu.be/corrupted-job",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();

    db.conn()
        .execute(
            "UPDATE channels SET transfer_mode='unknown-mode' WHERE id=?",
            [channel_id],
        )
        .unwrap();
    assert!(db.channel(channel_id).is_err());
    db.conn()
        .execute(
            "UPDATE channels SET transfer_mode='direct',priority='urgent' WHERE id=?",
            [channel_id],
        )
        .unwrap();
    assert!(db.channel(channel_id).is_err());
    db.conn()
        .execute(
            "UPDATE channels SET priority='normal' WHERE id=?",
            [channel_id],
        )
        .unwrap();

    db.conn()
        .execute("UPDATE jobs SET status='mystery' WHERE id=?", [&job_id])
        .unwrap();
    assert!(db.get_job(&job_id).is_err());
    db.conn()
        .execute(
            "UPDATE jobs SET status='queued',transfer_mode='unknown-mode' WHERE id=?",
            [&job_id],
        )
        .unwrap();
    assert!(db.get_job(&job_id).is_err());
    db.conn()
        .execute(
            "UPDATE jobs SET transfer_mode='direct',discovered_at='not-a-timestamp' WHERE id=?",
            [&job_id],
        )
        .unwrap();
    assert!(db.get_job(&job_id).is_err());
}

#[test]
fn prepare_claim_is_atomic_leased_and_rejects_stale_owner_writes() {
    let t = tempfile::tempdir().unwrap();
    let path = t.path().join("claims.db");
    let first = Database::open(&path).unwrap();
    let id = first
        .create_job(NewJob {
            channel_id: None,
            video_id: "claimed-prepare",
            url: "https://youtu.be/claimed-prepare",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();
    let second = Database::open(&path).unwrap();

    let claimed = first.claim_next_prepare_job().unwrap().unwrap();
    assert_eq!(claimed.id, id);
    assert_eq!(claimed.status, JobStatus::Inspecting);
    assert!(second.claim_next_prepare_job().unwrap().is_none());
    // 启动第二个进程不能把仍有有效租约的工作误判成重启残留。
    assert_eq!(second.recover_incomplete_jobs().unwrap(), 0);

    first
        .conn()
        .execute(
            "UPDATE jobs SET claim_expires_at=? WHERE id=?",
            params![(Utc::now() - chrono::Duration::seconds(1)).to_rfc3339(), id],
        )
        .unwrap();
    assert_eq!(second.recover_incomplete_jobs().unwrap(), 1);
    assert_eq!(second.claim_next_prepare_job().unwrap().unwrap().id, id);
    assert!(
        first
            .update_claimed_job_status(&id, PREPARE_CLAIM_KIND, JobStatus::Processing, None, false,)
            .is_err()
    );
}

#[test]
fn maintenance_hold_refuses_prepare_upload_and_subtitle_claims_until_expiry() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("maintenance-claims.db")).unwrap();
    let prepare_id = maintenance_test_job(&db, "hold-prepare");
    let upload_id = maintenance_test_job(&db, "hold-upload");
    stage_prepared_upload(
        &db,
        &upload_id,
        &PreparedUpload::Submission {
            video_path: "/tmp/hold-upload.mp4".into(),
            cover_path: "/tmp/hold-upload.jpg".into(),
            mode: TransferMode::Direct,
            completion_status: JobStatus::Completed,
        },
    );
    let subtitle_id = maintenance_test_job(&db, "hold-subtitle");
    stage_pending_subtitle(&db, &subtitle_id, "BV1holdtest1");

    assert!(
        db.acquire_maintenance_hold("deploy:claims", "验证队列暂停", 300)
            .unwrap()
    );
    assert!(db.claim_next_prepare_job().unwrap().is_none());
    assert!(db.claim_prepare_job(&prepare_id).unwrap().is_none());
    assert!(db.next_ready_to_upload_job().unwrap().is_none());
    assert!(!db.bilibili_submission_due(Utc::now()).unwrap());
    assert!(db.begin_prepared_upload(&upload_id).unwrap().is_none());
    assert!(db.claim_next_pending_subtitle_job(16).unwrap().is_none());
    assert!(db.claim_subtitle_job_now(&subtitle_id).unwrap().is_none());

    db.conn()
        .execute(
            "UPDATE maintenance_hold SET expires_at=? WHERE singleton=1",
            [format_timestamp(Utc::now() - chrono::Duration::seconds(1))],
        )
        .unwrap();
    assert_eq!(db.claim_next_prepare_job().unwrap().unwrap().id, prepare_id);
    assert!(db.begin_prepared_upload(&upload_id).unwrap().is_some());
    assert_eq!(
        db.claim_next_pending_subtitle_job(16).unwrap().unwrap().id,
        subtitle_id
    );
}

#[test]
fn maintenance_hold_does_not_interrupt_already_claimed_work() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("maintenance-inflight.db")).unwrap();
    let prepare_id = maintenance_test_job(&db, "inflight-prepare");
    db.claim_prepare_job(&prepare_id).unwrap().unwrap();

    let upload_id = maintenance_test_job(&db, "inflight-upload");
    stage_prepared_upload(
        &db,
        &upload_id,
        &PreparedUpload::Submission {
            video_path: "/tmp/inflight-upload.mp4".into(),
            cover_path: "/tmp/inflight-upload.jpg".into(),
            mode: TransferMode::Direct,
            completion_status: JobStatus::Completed,
        },
    );
    let upload_attempt = db.begin_prepared_upload(&upload_id).unwrap().unwrap();

    let subtitle_id = maintenance_test_job(&db, "inflight-subtitle");
    stage_pending_subtitle(&db, &subtitle_id, "BV1holdtest2");
    db.claim_next_pending_subtitle_job(16).unwrap().unwrap();

    assert!(
        db.acquire_maintenance_hold("deploy:inflight", "等待存量任务", 300)
            .unwrap()
    );
    assert!(db.renew_job_claim(&prepare_id, PREPARE_CLAIM_KIND).unwrap());
    assert!(db.renew_job_claim(&upload_id, UPLOAD_CLAIM_KIND).unwrap());
    assert!(
        db.renew_job_claim(&subtitle_id, SUBTITLE_CLAIM_KIND)
            .unwrap()
    );
    db.update_claimed_job_status(
        &prepare_id,
        PREPARE_CLAIM_KIND,
        JobStatus::Processing,
        None,
        false,
    )
    .unwrap();
    assert!(
        !db.finish_upload_attempt(
            &upload_id,
            &upload_attempt,
            "BV1holdtest3",
            JobStatus::Completed,
            TransferMode::Direct,
            UploadCompletionTiming {
                followup_delay_seconds: 90,
                next_submit_at: None,
            },
        )
        .unwrap()
    );
    db.defer_claimed_pending_subtitle(&subtitle_id, "存量任务正常收尾", 60)
        .unwrap();

    assert_eq!(
        db.get_job(&prepare_id).unwrap().unwrap().status,
        JobStatus::Processing
    );
    assert_eq!(
        db.get_job(&upload_id).unwrap().unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(
        db.get_job(&subtitle_id).unwrap().unwrap().status,
        JobStatus::UploadedOriginalPendingSubtitle
    );
    assert!(db.claim_next_pending_subtitle_job(16).unwrap().is_none());
}

fn claimed_subtitle_job(db: &Database, video_id: &str, bvid: &str) -> (String, Job) {
    let id = db
        .create_job(NewJob {
            channel_id: None,
            video_id,
            url: &format!("https://youtu.be/{video_id}"),
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Translated,
        })
        .unwrap()
        .unwrap();
    stage_pending_subtitle(db, &id, bvid);
    let job = db.claim_next_pending_subtitle_job(16).unwrap().unwrap();
    (id, job)
}

#[test]
fn subtitle_claim_blocks_automatic_and_manual_duplicate_submission() {
    let t = tempfile::tempdir().unwrap();
    let path = t.path().join("subtitle-claims.db");
    let first = Database::open(&path).unwrap();
    let id = first
        .create_job(NewJob {
            channel_id: None,
            video_id: "claimed-subtitle",
            url: "https://youtu.be/claimed-subtitle",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Translated,
        })
        .unwrap()
        .unwrap();
    stage_pending_subtitle(&first, &id, "BV1claimed");
    let second = Database::open(&path).unwrap();

    assert_eq!(
        first
            .claim_next_pending_subtitle_job(16)
            .unwrap()
            .unwrap()
            .id,
        id
    );
    assert!(
        second
            .claim_next_pending_subtitle_job(16)
            .unwrap()
            .is_none()
    );
    assert!(second.claim_subtitle_job_now(&id).unwrap().is_none());
    assert!(second.jobs_awaiting_subtitle().unwrap().is_empty());

    first
        .defer_claimed_pending_subtitle(&id, "temporary", -1)
        .unwrap();
    assert_eq!(
        second
            .claim_next_pending_subtitle_job(16)
            .unwrap()
            .unwrap()
            .id,
        id
    );
    assert!(
        first
            .defer_claimed_pending_subtitle(&id, "stale", 60)
            .is_err()
    );
}

#[test]
fn uncertain_subtitle_attempt_allows_only_query_and_reconciliation() {
    let t = tempfile::tempdir().unwrap();
    let db = Database::open(&t.path().join("subtitle-uncertain.db")).unwrap();
    let (id, _) = claimed_subtitle_job(&db, "subtitle-response-lost", "BV1subtitle1");
    let attempt_id = match db.begin_subtitle_attempt(&id, "BV1subtitle1").unwrap() {
        SubtitleAttemptDecision::Submit(attempt_id) => attempt_id,
        decision => panic!("首次字幕提交未创建 attempt: {decision:?}"),
    };
    // 故障注入：平台已经接受，但客户端响应丢失。
    db.mark_subtitle_attempt_uncertain(&id, &attempt_id, "平台响应丢失")
        .unwrap();
    db.defer_claimed_pending_subtitle(&id, "仅查询平台", -1)
        .unwrap();
    db.claim_next_pending_subtitle_job(16).unwrap().unwrap();

    let blocking = db.begin_subtitle_attempt(&id, "BV1subtitle1").unwrap();
    assert_eq!(
        blocking,
        SubtitleAttemptDecision::QueryOnly(SubtitleAttempt {
            id: attempt_id.clone(),
            bvid: "BV1subtitle1".into(),
            status: "uncertain".into(),
        })
    );
    let attempt_count: i64 = db
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM subtitle_attempts WHERE job_id=?",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempt_count, 1, "不确定结果后又创建了第二次 submit");

    // 只读查询一旦看到平台已有 zh，才把 attempt 核对成功。
    db.reconcile_subtitle_attempt(&id, &attempt_id, true)
        .unwrap();
    assert_eq!(
        db.get_job(&id).unwrap().unwrap().status,
        JobStatus::Completed
    );
    let status: String = db
        .conn()
        .query_row(
            "SELECT status FROM subtitle_attempts WHERE id=?",
            [&attempt_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status, "reconciled");
}

#[test]
fn interrupted_subtitle_attempt_becomes_uncertain_after_restart() {
    let t = tempfile::tempdir().unwrap();
    let path = t.path().join("subtitle-interrupted.db");
    let first = Database::open(&path).unwrap();
    let (id, _) = claimed_subtitle_job(&first, "subtitle-interrupted", "BV1subtitle3");
    let attempt_id = match first.begin_subtitle_attempt(&id, "BV1subtitle3").unwrap() {
        SubtitleAttemptDecision::Submit(attempt_id) => attempt_id,
        decision => panic!("首次字幕提交未创建 attempt: {decision:?}"),
    };
    first
        .conn()
        .execute(
            "UPDATE jobs SET claim_expires_at=? WHERE id=?",
            params![
                (Utc::now() - chrono::Duration::seconds(1)).to_rfc3339(),
                &id
            ],
        )
        .unwrap();

    let restarted = Database::open(&path).unwrap();
    restarted.recover_incomplete_jobs().unwrap();
    let attempt = restarted.blocking_subtitle_attempt(&id).unwrap().unwrap();
    assert_eq!(attempt.id, attempt_id);
    assert_eq!(attempt.status, "uncertain");
    restarted
        .claim_next_pending_subtitle_job(16)
        .unwrap()
        .unwrap();
    assert!(matches!(
        restarted
            .begin_subtitle_attempt(&id, "BV1subtitle3")
            .unwrap(),
        SubtitleAttemptDecision::QueryOnly(_)
    ));
    let attempt_count: i64 = restarted
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM subtitle_attempts WHERE job_id=?",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempt_count, 1);
}

#[test]
fn upload_completion_commit_failure_never_reopens_submission() {
    let t = tempfile::tempdir().unwrap();
    let path = t.path().join("upload-commit-failure.db");
    let db = Database::open(&path).unwrap();
    let id = db
        .create_job(NewJob {
            channel_id: None,
            video_id: "upload-commit-failure",
            url: "https://youtu.be/upload-commit-failure",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();
    stage_prepared_upload(
        &db,
        &id,
        &PreparedUpload::Submission {
            video_path: "/tmp/upload-commit-failure.mp4".into(),
            cover_path: "/tmp/upload-commit-failure.jpg".into(),
            mode: TransferMode::Direct,
            completion_status: JobStatus::Completed,
        },
    );
    let attempt_id = db.begin_prepared_upload(&id).unwrap().unwrap();
    db.conn()
        .execute_batch(
            r#"
                CREATE TRIGGER fail_upload_cooldown
                BEFORE INSERT ON settings
                WHEN NEW.key='bilibili.next_submit_at'
                BEGIN
                  SELECT RAISE(ABORT, '模拟平台成功后的本地提交失败');
                END;
                "#,
        )
        .unwrap();

    let error = db
        .finish_upload_attempt(
            &id,
            &attempt_id,
            "BV1uxE16ZE7e",
            JobStatus::Completed,
            TransferMode::Direct,
            UploadCompletionTiming {
                followup_delay_seconds: 90,
                next_submit_at: Some(Utc::now() + chrono::Duration::minutes(30)),
            },
        )
        .unwrap_err();
    assert!(error.to_string().contains("模拟平台成功后的本地提交失败"));
    // 整个完成事务已回滚；调用方随后必须把唯一 attempt 固定在不确定态。
    db.mark_upload_attempt_uncertain(&id, &attempt_id, "平台已成功，本地提交失败")
        .unwrap();
    assert_eq!(
        db.get_job(&id).unwrap().unwrap().status,
        JobStatus::UploadUncertain
    );
    assert!(db.get_setting(NEXT_BILIBILI_SUBMIT_AT).unwrap().is_none());
    drop(db);

    let reopened = Database::open(&path).unwrap();
    assert!(reopened.next_ready_to_upload_job().unwrap().is_none());
    assert!(reopened.begin_prepared_upload(&id).unwrap().is_none());
    let attempts: i64 = reopened
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM upload_attempts WHERE job_id=?",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 1);
}

#[test]
fn discarding_an_unpublished_uncertain_upload_clears_the_maintenance_blocker() {
    let t = tempfile::tempdir().unwrap();
    let db = Database::open(&t.path().join("upload-discard.db")).unwrap();
    let id = db
        .create_job(NewJob {
            channel_id: None,
            video_id: "upload-discard",
            url: "https://youtu.be/upload-discard",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Translated,
        })
        .unwrap()
        .unwrap();
    stage_prepared_upload(
        &db,
        &id,
        &PreparedUpload::Submission {
            video_path: "/tmp/upload-discard.mp4".into(),
            cover_path: "/tmp/upload-discard.jpg".into(),
            mode: TransferMode::Translated,
            completion_status: JobStatus::UploadedOriginalPendingSubtitle,
        },
    );
    let attempt_id = db.begin_prepared_upload(&id).unwrap().unwrap();
    db.mark_upload_attempt_uncertain(&id, &attempt_id, "biliup 传封面时 DNS 失败")
        .unwrap();
    assert_eq!(
        db.get_job(&id).unwrap().unwrap().status,
        JobStatus::UploadUncertain
    );
    // 不确定的 attempt 会永久挡住维护窗口，核对不到稿件时原本没有任何出口。
    assert_maintenance_blocker(
        &db.maintenance_status(None).unwrap(),
        "upload_attempts",
        &attempt_id,
    );

    let status = db
        .discard_uncertain_upload(&id, "人工核对创作中心确认未落地")
        .unwrap();

    assert_eq!(status, JobStatus::ReadyToUpload);
    let job = db.get_job(&id).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::ReadyToUpload);
    assert!(job.error.is_none());
    assert!(job.bvid.is_none());
    let attempt: (String, Option<String>) = db
        .conn()
        .query_row(
            "SELECT status,finished_at FROM upload_attempts WHERE id=?",
            [&attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(attempt.0, "failed");
    assert!(attempt.1.is_some(), "结算后必须写入 finished_at");
    assert!(db.maintenance_status(None).unwrap().idle, "结算后仍不 idle");
    // 上传计划还在，重投直接从 ready_to_upload 继续。
    assert!(db.next_ready_to_upload_job().unwrap().is_some());
    // 已经结算过的 attempt 不能被重复结算。
    assert!(
        db.discard_uncertain_upload(&id, "重复结算")
            .unwrap_err()
            .to_string()
            .contains("不在有效的投稿结果不确定状态")
    );
}

#[test]
fn upload_claim_atomically_observes_deadline_and_maintenance_hold() {
    let t = tempfile::tempdir().unwrap();
    let db = Database::open(&t.path().join("upload-window.db")).unwrap();
    let id = db
        .create_job(NewJob {
            channel_id: None,
            video_id: "upload-window",
            url: "https://youtu.be/upload-window",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();
    stage_prepared_upload(
        &db,
        &id,
        &PreparedUpload::Submission {
            video_path: "/tmp/upload-window.mp4".into(),
            cover_path: "/tmp/upload-window.jpg".into(),
            mode: TransferMode::Direct,
            completion_status: JobStatus::Completed,
        },
    );

    db.set_setting(
        NEXT_BILIBILI_SUBMIT_AT,
        &(Utc::now() + chrono::Duration::minutes(1)).to_rfc3339(),
    )
    .unwrap();
    assert!(db.begin_prepared_upload(&id).unwrap().is_none());
    assert_eq!(
        db.get_job(&id).unwrap().unwrap().status,
        JobStatus::ReadyToUpload
    );

    db.set_setting(
        NEXT_BILIBILI_SUBMIT_AT,
        &(Utc::now() - chrono::Duration::seconds(1)).to_rfc3339(),
    )
    .unwrap();
    assert!(
        db.acquire_maintenance_hold("LIVE_ONCE:test", "一次性直播旁路", 300)
            .unwrap()
    );
    assert!(db.begin_prepared_upload(&id).unwrap().is_none());
    assert_eq!(
        db.get_job(&id).unwrap().unwrap().status,
        JobStatus::ReadyToUpload
    );

    assert!(db.release_maintenance_hold("LIVE_ONCE:test").unwrap());
    assert!(db.begin_prepared_upload(&id).unwrap().is_some());
    assert_eq!(
        db.get_job(&id).unwrap().unwrap().status,
        JobStatus::Uploading
    );
}

#[test]
fn active_upload_lease_is_not_recovered_but_expired_attempt_becomes_uncertain() {
    let t = tempfile::tempdir().unwrap();
    let path = t.path().join("upload-recovery.db");
    let first = Database::open(&path).unwrap();
    let id = first
        .create_job(NewJob {
            channel_id: None,
            video_id: "uncertain-upload",
            url: "https://youtu.be/uncertain-upload",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();
    stage_prepared_upload(
        &first,
        &id,
        &PreparedUpload::Submission {
            video_path: "/tmp/uncertain.mp4".into(),
            cover_path: "/tmp/uncertain.jpg".into(),
            mode: TransferMode::Direct,
            completion_status: JobStatus::Completed,
        },
    );
    let attempt_id = first.begin_prepared_upload(&id).unwrap().unwrap();
    let second = Database::open(&path).unwrap();

    assert_eq!(second.recover_incomplete_jobs().unwrap(), 0);
    assert!(second.begin_prepared_upload(&id).unwrap().is_none());
    assert_eq!(
        second.get_job(&id).unwrap().unwrap().status,
        JobStatus::Uploading
    );
    first
        .conn()
        .execute(
            "UPDATE jobs SET claim_expires_at=? WHERE id=?",
            params![(Utc::now() - chrono::Duration::seconds(1)).to_rfc3339(), id],
        )
        .unwrap();

    assert_eq!(second.recover_incomplete_jobs().unwrap(), 1);
    let job = second.get_job(&id).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::UploadUncertain);
    assert!(second.retry_job(&id).is_err());
    assert!(second.prepared_upload(&id).unwrap().is_some());
    let attempt_status: String = second
        .conn()
        .query_row(
            "SELECT status FROM upload_attempts WHERE id=?",
            [&attempt_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempt_status, "uncertain");
}

#[test]
fn creator_reconciliation_confirms_uncertain_attempt_without_retrying() {
    let t = tempfile::tempdir().unwrap();
    let db = Database::open(&t.path().join("upload-confirm.db")).unwrap();
    let id = db
        .create_job(NewJob {
            channel_id: None,
            video_id: "confirmed-upload",
            url: "https://youtu.be/confirmed-upload",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Translated,
        })
        .unwrap()
        .unwrap();
    stage_prepared_upload(
        &db,
        &id,
        &PreparedUpload::Submission {
            video_path: "/tmp/confirmed.mp4".into(),
            cover_path: "/tmp/confirmed.jpg".into(),
            mode: TransferMode::Translated,
            completion_status: JobStatus::Completed,
        },
    );
    let attempt_id = db.begin_prepared_upload(&id).unwrap().unwrap();
    db.mark_upload_attempt_uncertain(&id, &attempt_id, "lost response")
        .unwrap();
    let next_submit_at = Utc::now() + chrono::Duration::minutes(30);
    assert!(
        db.confirm_uncertain_upload(
            &id,
            "BV17x411w7KC",
            JobStatus::Completed,
            TransferMode::Translated,
            UploadCompletionTiming {
                followup_delay_seconds: 90,
                next_submit_at: Some(next_submit_at),
            },
        )
        .unwrap()
    );

    let job = db.get_job(&id).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::UploadedOriginalPendingSubtitle);
    assert_eq!(job.bvid.as_deref(), Some("BV17x411w7KC"));
    assert!(db.prepared_upload(&id).unwrap().is_none());
    let (status, subtitle_retry_at): (String, Option<String>) = db
        .conn()
        .query_row(
            "SELECT upload_attempts.status,jobs.subtitle_retry_at \
                 FROM upload_attempts JOIN jobs ON jobs.id=upload_attempts.job_id \
                 WHERE upload_attempts.id=?",
            [&attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(status, "reconciled");
    assert!(subtitle_retry_at.is_some(), "核对成功后没有排入字幕队列");
    assert_eq!(
        db.get_setting(NEXT_BILIBILI_SUBMIT_AT).unwrap(),
        Some(format_timestamp(next_submit_at))
    );
}

#[test]
fn retry_job_rejects_completed_active_and_uncertain_upload_states() {
    let t = tempfile::tempdir().unwrap();
    let db = Database::open(&t.path().join("x.db")).unwrap();
    let id = db
        .create_job(NewJob {
            channel_id: None,
            video_id: "unsafe-retry",
            url: "https://youtu.be/unsafe-retry",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();

    for status in [
        JobStatus::Queued,
        JobStatus::Inspecting,
        JobStatus::Processing,
        JobStatus::ReadyToUpload,
        JobStatus::Uploading,
        JobStatus::UploadUncertain,
        JobStatus::UploadRetryWait,
        JobStatus::Completed,
        JobStatus::RetryWait,
    ] {
        if matches!(status, JobStatus::RetryWait | JobStatus::UploadRetryWait) {
            db.defer_job_retry(&id, status, "waiting", 60).unwrap();
        } else {
            db.update_job_status(&id, status, None).unwrap();
        }
        assert!(db.retry_job(&id).is_err(), "{status} 不应允许手动重试");
        assert_eq!(db.get_job(&id).unwrap().unwrap().status, status);
    }

    db.update_job_status(
        &id,
        JobStatus::Paused,
        Some(UNCERTAIN_UPLOAD_RECOVERY_ERROR),
    )
    .unwrap();
    let error = db.retry_job(&id).unwrap_err().to_string();
    assert!(error.contains("投稿结果不确定"));
    assert_eq!(db.get_job(&id).unwrap().unwrap().status, JobStatus::Paused);
}

#[test]
fn retry_job_refuses_videos_published_inside_an_incident_window() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("x.db")).unwrap();
    let start: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
    let end = start + chrono::Duration::hours(2);
    let dead_job = |video_id, published| {
        let id = db
            .create_job(NewJob {
                channel_id: None,
                video_id,
                url: "https://youtu.be/video",
                title: None,
                published,
                updated: None,
                transfer_mode: TransferMode::Direct,
            })
            .unwrap()
            .unwrap();
        db.update_job_status(&id, JobStatus::DeadLetter, Some("网络错误"))
            .unwrap();
        id
    };
    let inside = dead_job("insideVID00", Some(start));
    let kept = dead_job("keptVIDEO00", Some(start));
    let after = dead_job("afterVID000", Some(end));
    let unknown = dead_job("unknownVID0", None);
    db.record_incident(start, end, &["keptVIDEO00".into()])
        .unwrap();

    let error = db.retry_job(&inside).unwrap_err().to_string();
    assert!(error.contains("故障窗口"), "{error}");
    let job = db.get_job(&inside).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::DeadLetter);
    for id in [kept, after, unknown] {
        db.retry_job(&id).unwrap();
        let job = db.get_job(&id).unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Queued);
    }
}

#[test]
fn publication_window_survives_reopen_and_checks_late_arrivals_and_ready_uploads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("windows.db");
    let start: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
    let end = start + chrono::Duration::hours(2);
    let db = Database::open(&path).unwrap();
    let id = maintenance_test_job(&db, "old-ready");
    db.conn()
        .execute(
            "UPDATE jobs SET status='ready_to_upload',published_at=? WHERE id=?",
            params![start.to_rfc3339(), id],
        )
        .unwrap();
    db.observe_probe("youtube", false, start).unwrap();
    db.observe_probe("youtube", false, start + chrono::Duration::minutes(1))
        .unwrap();
    drop(db);
    let db = Database::open(&path).unwrap();
    assert!(db.auth_incident_open().unwrap());
    db.observe_probe("youtube", true, end).unwrap();
    for (video, published, state) in [
        (
            "before",
            Some(start - chrono::Duration::milliseconds(1)),
            GateState::Promoted,
        ),
        ("start", Some(start), GateState::Rejected),
        (
            "inside",
            Some(end - chrono::Duration::milliseconds(1)),
            GateState::Rejected,
        ),
        ("end", Some(end), GateState::Promoted),
        ("unknown", None, GateState::Deferred),
    ] {
        db.insert_video_candidate(NewVideoCandidate {
            video_id: video,
            channel_id: None,
            url: "https://example.com",
            title: None,
            published_at: published,
            source: CandidateSource::Websub,
        })
        .unwrap();
        let candidate = db
            .due_video_candidates(Utc::now(), 16)
            .unwrap()
            .into_iter()
            .find(|candidate| candidate.video_id == video)
            .unwrap();
        assert_eq!(
            db.promote_video_candidate(&candidate, None, published)
                .unwrap(),
            state == GateState::Promoted
        );
        assert_eq!(
            db.conn()
                .query_row(
                    "SELECT gate_state FROM video_candidates WHERE video_id=?",
                    [video],
                    |row| row.get::<_, String>(0),
                )
                .unwrap()
                .parse::<GateState>()
                .unwrap(),
            state
        );
        assert_eq!(
            db.get_job_by_video_id(video).unwrap().is_some(),
            state == GateState::Promoted
        );
    }
    assert!(db.begin_prepared_upload(&id).unwrap().is_none());
    assert_eq!(db.get_job(&id).unwrap().unwrap().status, JobStatus::Paused);
    assert_eq!(
        db.conn()
            .query_row("SELECT COUNT(*) FROM upload_attempts", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn downtime_and_explicit_exceptions_are_scoped_to_their_own_window() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("outage.db")).unwrap();
    let at: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
    let end = at + chrono::Duration::hours(1);
    let keep = "abcdefghijk";
    db.record_incident(at, end, &[keep.into()]).unwrap();
    assert!(db.publication_block(keep, Some(at)).unwrap().is_none());
    assert!(db.publication_block("other", Some(at)).unwrap().is_some());
    db.watch_heartbeat(at).unwrap();
    db.watch_heartbeat(end).unwrap();
    assert!(db.publication_block(keep, Some(at)).unwrap().is_some());
    assert!(db.publication_block(keep, Some(end)).unwrap().is_none());
}

#[test]
fn only_a_crash_or_extended_gap_creates_a_restart_window() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("restart.db")).unwrap();
    let start: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
    let at = |seconds| start + chrono::Duration::seconds(seconds);
    db.watch_started(at(0)).unwrap();
    db.watch_stopped(at(10)).unwrap();
    db.watch_started(at(15)).unwrap();
    assert!(
        db.publication_block("video", Some(at(12)))
            .unwrap()
            .is_none()
    );
    db.watch_heartbeat(at(30)).unwrap();
    db.watch_started(at(40)).unwrap();
    assert!(
        db.publication_block("video", Some(at(35)))
            .unwrap()
            .is_some()
    );
    assert!(
        db.publication_block("video", Some(at(40)))
            .unwrap()
            .is_none()
    );
}

#[test]
fn download_outage_requires_two_channels_and_confirmation_and_survives_restart() {
    use super::download_repair::{DownloadProfile, DownloadStage, FailureSample, RepairKind};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("outage.db");
    let db = Database::open(&path).unwrap();
    let now = Utc::now();
    let fail = |channel, minutes| {
        db.note_download_failure(
            DownloadStage::Prepare,
            FailureSample {
                channel,
                video: "abcdefghijk".into(),
                parser: channel == 1,
                at: now - chrono::Duration::minutes(minutes),
            },
        )
        .unwrap()
    };
    fail(1, 25);
    fail(2, 6);
    fail(2, 5);
    assert!(!db.repair_pending(RepairKind::Download).unwrap());
    db.reset_download_streak(DownloadStage::Prepare).unwrap();
    fail(1, 3);
    assert!(!db.repair_pending(RepairKind::Download).unwrap());
    fail(2, 2);
    assert!(db.repair_pending(RepairKind::Download).unwrap());
    assert!(!db.download_paused().unwrap());
    let job = maintenance_test_job(&db, "outage-test");
    assert!(db.acquire_maintenance_hold("deploy", "test", 60).unwrap());
    assert!(db.claim_download_repair(now).unwrap().is_none());
    db.release_maintenance_hold("deploy").unwrap();
    let lease = db.claim_download_repair(now).unwrap().unwrap();
    assert!(db.claim_download_repair(now).unwrap().is_none());
    assert!(lease.request.sample.parser);
    assert!(!lease.confirmed);
    assert_maintenance_blocker(&db.maintenance_status(None).unwrap(), "download_probe", "");
    db.confirm_download_repair(&lease).unwrap();
    assert!(db.claim_prepare_job(&job).unwrap().is_none());
    db.finish_download_repair(&lease, None, "waiting", false)
        .unwrap();
    assert!(db.maintenance_status(None).unwrap().idle);
    drop(db);
    let db = Database::open(&path).unwrap();
    assert!(db.download_paused().unwrap());
    assert!(db.claim_download_repair(now).unwrap().is_none());
    let next = db
        .claim_download_repair(now + chrono::Duration::minutes(6))
        .unwrap()
        .unwrap();
    assert!(next.confirmed);
    assert!(
        db.finish_download_repair(&lease, None, "stale", true)
            .is_err()
    );
    let mut profile = DownloadProfile {
        family: Some(6),
        family_until: Some(now + chrono::Duration::hours(6)),
        digest: None,
        proxy: false,
    };
    db.finish_download_repair(&next, Some(&profile), "verified", true)
        .unwrap();
    assert!(!db.download_paused().unwrap());
    assert_eq!(db.download_profile().unwrap().effective_family(), Some(6));
    assert!(db.claim_prepare_job(&job).unwrap().is_some());
    assert!(
        db.publication_block("another", Some(now - chrono::Duration::minutes(2)))
            .unwrap()
            .is_some()
    );
    profile.family_until = Some(now);
    assert_eq!(profile.effective_family(), None);
    profile.digest = Some("../other".into());
    assert!(profile.executable("/bin/yt-dlp").is_err());
}

#[test]
fn download_route_updates_keep_the_downloader_digest_and_renew_before_expiry() {
    use super::download_repair::{DownloadProfile, DownloadRoute, PROFILE, ROUTE_TTL_HOURS};
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("route.db")).unwrap();
    let now = Utc::now();
    let digest = "a".repeat(64);
    let expired = DownloadProfile {
        family: Some(4),
        family_until: Some(now - chrono::Duration::hours(1)),
        digest: Some(digest.clone()),
        proxy: false,
    };
    assert_eq!(expired.effective_family(), None);
    assert!(expired.route_due(now));
    assert!(!DownloadProfile::default().route_due(now));
    db.set_setting(PROFILE, &serde_json::to_string(&expired).unwrap())
        .unwrap();

    db.set_download_route(DownloadRoute::Family(4), "renewed")
        .unwrap();
    let renewed = db.download_profile().unwrap();
    assert_eq!(renewed.effective_family(), Some(4));
    assert_eq!(renewed.digest.as_deref(), Some(digest.as_str()));
    assert!(!renewed.route_due(now));
    assert!(
        renewed.route_due(
            now + chrono::Duration::hours(ROUTE_TTL_HOURS) - chrono::Duration::minutes(20)
        )
    );

    db.set_download_route(DownloadRoute::Proxy, "proxy")
        .unwrap();
    let proxied = db.download_profile().unwrap();
    assert_eq!(proxied.effective_route(), DownloadRoute::Proxy);
    assert_eq!((proxied.family, proxied.proxy), (None, true));
    assert_eq!(proxied.digest.as_deref(), Some(digest.as_str()));
    assert!(!proxied.route_due(now));
    // 旧版本二进制没有 proxy 字段，读取时直接忽略，回滚后回落到系统默认路由。
    let raw = db.get_setting(PROFILE).unwrap().unwrap();
    assert!(raw.contains("\"proxy\":true"));

    db.set_download_route(DownloadRoute::Default, "cleared")
        .unwrap();
    let cleared = db.download_profile().unwrap();
    assert_eq!((cleared.family, cleared.family_until), (None, None));
    assert!(!cleared.proxy);
    assert!(!db.get_setting(PROFILE).unwrap().unwrap().contains("proxy"));
    assert_eq!(cleared.digest.as_deref(), Some(digest.as_str()));
    assert!(
        db.set_download_route(DownloadRoute::Family(5), "invalid")
            .is_err()
    );
}

#[test]
fn cover_streak_and_recovery_are_independent_of_media_downloads() {
    use super::download_repair::{DownloadStage, FailureSample, RepairKind};
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("cover.db")).unwrap();
    let now = Utc::now();
    let failure = |stage, channel, video: &str, minutes| {
        db.note_download_failure(
            stage,
            FailureSample {
                channel,
                video: video.into(),
                parser: false,
                at: now - chrono::Duration::minutes(minutes),
            },
        )
        .unwrap()
    };
    failure(DownloadStage::Cover, 1, "aaaaaaaaaaa", 4);
    db.reset_download_streak(DownloadStage::Cover).unwrap();
    failure(DownloadStage::Cover, 2, "bbbbbbbbbbb", 3);
    failure(DownloadStage::Prepare, 1, "ccccccccccc", 2);
    assert!(db.claim_download_repair(now).unwrap().is_none());
    db.reset_download_streak(DownloadStage::Prepare).unwrap();
    failure(DownloadStage::Cover, 3, "ddddddddddd", 1);
    let lease = db.claim_download_repair(now).unwrap().unwrap();
    assert_eq!(lease.kind, RepairKind::Cover);
    assert_eq!(lease.request.other_video.as_deref(), Some("bbbbbbbbbbb"));
    assert!(db.repair_pending(RepairKind::Cover).unwrap());
    assert!(!db.repair_pending(RepairKind::Download).unwrap());
    db.confirm_download_repair(&lease).unwrap();
    let job = maintenance_test_job(&db, "cover-outage");
    assert!(db.claim_prepare_job(&job).unwrap().is_none());
    assert!(!db.download_paused().unwrap()); // 元数据闸门仍可工作。
    db.observe_probe("download", false, now).unwrap();
    db.finish_download_repair(&lease, None, "封面恢复", true)
        .unwrap();
    assert!(db.download_paused().unwrap());
    assert!(db.claim_prepare_job(&job).unwrap().is_none());
    db.observe_probe("download", true, Utc::now()).unwrap();
    assert!(db.claim_prepare_job(&job).unwrap().is_some());
    assert!(
        db.publication_block("late-arrival", Some(now - chrono::Duration::minutes(1)))
            .unwrap()
            .is_some()
    );
}

#[test]
fn sparse_database_is_compacted_without_losing_rows() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("compact.db");
    let db = Database::open(&path).unwrap();
    assert_eq!(db.compact_if_sparse().unwrap(), 0);
    db.conn()
        .execute_batch(
            "CREATE TABLE filler(body TEXT);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<400)
             INSERT INTO filler SELECT hex(randomblob(4096)) FROM n;
             DELETE FROM filler WHERE rowid>1;
             -- 测量主库文件前先把 WAL 写回，不能依赖建表时恰好触发自动检查点。
             PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .unwrap();
    let before = std::fs::metadata(&path).unwrap().len();

    assert!(db.compact_if_sparse().unwrap() > 0);
    assert!(std::fs::metadata(&path).unwrap().len() < before / 2);
    let kept: i64 = db
        .conn()
        .query_row("SELECT COUNT(*) FROM filler", [], |r| r.get(0))
        .unwrap();
    assert_eq!(kept, 1);
    assert_eq!(db.compact_if_sparse().unwrap(), 0);
}

#[test]
fn re_enabling_a_channel_moves_its_baseline_to_now() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("re-enable-baseline.db")).unwrap();
    let id = db
        .add_channel_with_language(
            "UCreenable",
            "re-enable",
            "https://www.youtube.com/@reenable",
            "https://www.youtube.com/feeds/videos.xml?channel_id=UCreenable",
            TransferMode::Direct,
            None,
        )
        .unwrap();
    let old = Utc::now() - chrono::Duration::days(100);
    db.conn()
        .execute(
            "UPDATE channels SET baseline_at=? WHERE id=?",
            params![format_timestamp(old), id],
        )
        .unwrap();

    // 已启用的频道再次 enable 不能挪动基线，否则会漏掉基线和现在之间的新视频。
    db.set_channel_enabled(id, true).unwrap();
    let unchanged = db.channel_baseline(id).unwrap().unwrap();
    assert!((unchanged - old).num_seconds().abs() < 1);

    db.set_channel_enabled(id, false).unwrap();
    assert!(
        (db.channel_baseline(id).unwrap().unwrap() - old)
            .num_seconds()
            .abs()
            < 1
    );

    // 停用期间发布的旧视频不该在重新启用后被当成新视频补搬。
    let before = Utc::now();
    db.set_channel_enabled(id, true).unwrap();
    assert!(db.channel_baseline(id).unwrap().unwrap() >= before - chrono::Duration::seconds(1));
}

#[test]
fn disabled_channel_jobs_are_not_uploaded() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(&temp.path().join("disabled-upload.db")).unwrap();
    let channel = db
        .add_channel_with_language(
            "UCdisabled",
            "disabled",
            "https://www.youtube.com/@disabled",
            "https://www.youtube.com/feeds/videos.xml?channel_id=UCdisabled",
            TransferMode::Direct,
            None,
        )
        .unwrap();
    let id = db
        .create_job(NewJob {
            channel_id: Some(channel),
            video_id: "disabledvid",
            url: "https://youtu.be/disabledvid",
            title: None,
            published: None,
            updated: None,
            transfer_mode: TransferMode::Direct,
        })
        .unwrap()
        .unwrap();
    stage_prepared_upload(
        &db,
        &id,
        &PreparedUpload::Submission {
            video_path: "/tmp/disabled.mp4".into(),
            cover_path: "/tmp/disabled.jpg".into(),
            mode: TransferMode::Direct,
            completion_status: JobStatus::Completed,
        },
    );
    assert_eq!(db.next_ready_to_upload_job().unwrap().unwrap().id, id);

    db.set_channel_enabled(channel, false).unwrap();
    assert!(db.next_ready_to_upload_job().unwrap().is_none());

    // 手动入队、不属于任何频道的任务照常上传。
    let manual = maintenance_test_job(&db, "manualvid01");
    stage_prepared_upload(
        &db,
        &manual,
        &PreparedUpload::Submission {
            video_path: "/tmp/manual.mp4".into(),
            cover_path: "/tmp/manual.jpg".into(),
            mode: TransferMode::Direct,
            completion_status: JobStatus::Completed,
        },
    );
    assert_eq!(db.next_ready_to_upload_job().unwrap().unwrap().id, manual);
}

#[test]
fn v27_removes_legacy_blocks_without_requeuing_paused_or_seen_videos() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.db");
    let db = Database::open(&path)?;
    let id = maintenance_test_job(&db, "pausedVID00");
    db.conn()
        .execute("UPDATE jobs SET status='paused' WHERE id=?", [&id])?;
    db.conn().execute_batch(
        "DELETE FROM schema_migrations WHERE version>26;
         CREATE TABLE blocked_videos(video_id TEXT PRIMARY KEY);
         INSERT INTO blocked_videos VALUES('manualVID00');
         INSERT INTO video_candidates(video_id,url,source,discovered_at,gate_state)
            VALUES('seenVIDEO00','test','websub',CURRENT_TIMESTAMP,'promoted');
         CREATE TRIGGER skip_blocked_candidate BEFORE INSERT ON video_candidates
            BEGIN SELECT RAISE(IGNORE); END;
         CREATE TRIGGER reject_blocked_job BEFORE INSERT ON jobs
            BEGIN SELECT RAISE(ABORT,'blocked'); END;
         CREATE TRIGGER reject_blocked_upload BEFORE INSERT ON upload_attempts
            BEGIN SELECT RAISE(ABORT,'blocked'); END;",
    )?;
    drop(db);
    std::fs::write(path.with_added_extension("blocked-videos"), "manualVID00\n")?;
    for _ in 0..2 {
        let db = Database::open(&path)?;
        assert_eq!(db.schema_version()?, CURRENT_SCHEMA_VERSION);
        assert_eq!(db.conn().query_row(
            "SELECT count(*) FROM sqlite_master WHERE name IN
             ('blocked_videos','skip_blocked_candidate','reject_blocked_job','reject_blocked_upload')",
            [], |r|r.get::<_,i64>(0))?,0);
        db.recover_incomplete_jobs()?;
        assert_eq!(db.get_job(&id)?.unwrap().status, JobStatus::Paused);
        assert!(db.claim_next_prepare_job()?.is_none());
        assert!(db.next_ready_to_upload_job()?.is_none());
        assert!(!db.insert_video_candidate(NewVideoCandidate {
            video_id: "seenVIDEO00",
            channel_id: None,
            url: "test",
            title: None,
            published_at: None,
            source: CandidateSource::Websub,
        })?);
        assert!(db.due_video_candidates(Utc::now(), 10)?.is_empty());
    }
    let db = Database::open(&path)?;
    let manual = maintenance_test_job(&db, "manualVID00");
    db.conn().execute(
        "UPDATE jobs SET status='ready_to_upload' WHERE id=?",
        [&manual],
    )?;
    assert!(db.begin_prepared_upload(&manual)?.is_some());
    Ok(())
}

#[test]
fn quota_reads_do_not_write_or_silently_reset_corrupt_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::open(&dir.path().join("quota.db"))?;
    let now = Utc::now();
    let day = chrono::Duration::days(1);
    let quota = |units| db.consume_discovery_quota(units, 10, now, now + day);
    assert_eq!(quota(3)?.used, 3);
    let changes = db.conn().total_changes();
    assert_eq!(quota(0)?.used, 3);
    assert!(!quota(8)?.allowed);
    assert_eq!(db.conn().total_changes(), changes);
    assert_eq!(quota(1)?.used, 4);
    assert_eq!(db.conn().total_changes(), changes + 1);
    db.exhaust_discovery_quota(10, now, now + day)?;
    assert!(!quota(1)?.allowed);
    let tomorrow = || db.consume_discovery_quota(0, 10, now + day, now + day * 2);
    assert_eq!(tomorrow()?.used, 0);
    for key in ["quota_used_today", "quota_reset_at"] {
        let original = db.get_discovery_state(key)?.unwrap();
        db.set_discovery_state(key, "broken")?;
        assert!(tomorrow().unwrap_err().to_string().contains(key));
        db.set_discovery_state(key, &original)?;
    }
    Ok(())
}
