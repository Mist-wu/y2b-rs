use super::*;

pub(super) fn format_timestamp(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// 把旧库里参与 SQL 比较的时间收成与新写入相同的毫秒 UTC `Z` 文本。
///
/// `ceil_submillis` 用于租约和重试截止时间：亚毫秒余量向上进到下一毫秒，
/// 避免 `.123456+00:00` 在收成三位小数后被同一毫秒的比较时刻提前判到期。
pub(super) fn canonical_sql_timestamp(raw: &str, ceil_submillis: bool) -> Result<String> {
    let mut value = parse_timestamp(raw)?;
    let remainder = value.timestamp_subsec_nanos() % 1_000_000;
    if ceil_submillis && remainder != 0 {
        value += chrono::Duration::nanoseconds(i64::from(1_000_000 - remainder));
    }
    Ok(format_timestamp(value))
}

fn parse_timestamp(raw: &str) -> chrono::ParseResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|value| value.to_utc())
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f").map(|v| v.and_utc())
        })
}

pub(super) fn maintenance_hold_from_row(
    r: &rusqlite::Row<'_>,
) -> rusqlite::Result<MaintenanceHold> {
    Ok(MaintenanceHold {
        owner: r.get(0)?,
        reason: r.get(1)?,
        acquired_at: parse(r.get(2)?)?,
        heartbeat_at: parse(r.get(3)?)?,
        expires_at: parse(r.get(4)?)?,
    })
}

pub(super) fn maintenance_hold_event_from_row(
    r: &rusqlite::Row<'_>,
) -> rusqlite::Result<MaintenanceHoldEvent> {
    Ok(MaintenanceHoldEvent {
        id: r.get(0)?,
        action: r.get(1)?,
        owner: r.get(2)?,
        previous_owner: r.get(3)?,
        reason: r.get(4)?,
        previous_reason: r.get(5)?,
        occurred_at: parse(r.get(6)?)?,
        expires_at: parse_opt(r.get(7)?)?,
    })
}

pub(super) fn query_rows<T>(
    connection: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
    map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let mut query = connection.prepare(sql)?;
    Ok(query
        .query_map(params, map)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

pub(super) fn setting_value(
    connection: &Connection,
    key: &str,
) -> rusqlite::Result<Option<String>> {
    connection
        .query_row("SELECT value FROM settings WHERE key=?", [key], |r| {
            r.get(0)
        })
        .optional()
}

pub(super) fn upsert_setting(
    connection: &Connection,
    key: &str,
    value: &str,
    updated_at: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "INSERT INTO settings(key,value,updated_at) VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",
        params![key, value, updated_at],
    )
}

pub(super) fn insert_event(
    connection: &Connection,
    level: &str,
    message: &str,
    created_at: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "INSERT INTO events(level,message,created_at) VALUES(?,?,?)",
        params![level, message, created_at],
    )
}

/// 读取以文本存储的枚举列；解析失败按该列的转换错误上报。
fn enum_column<T: FromStr<Err = anyhow::Error>>(
    r: &rusqlite::Row<'_>,
    index: usize,
) -> rusqlite::Result<T> {
    T::from_str(&r.get::<_, String>(index)?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, error.into())
    })
}

pub(super) fn push_maintenance_blocker(
    blockers: &mut Vec<MaintenanceBlocker>,
    kind: &str,
    details: Vec<String>,
) {
    if !details.is_empty() {
        blockers.push(MaintenanceBlocker {
            kind: kind.into(),
            count: details.len(),
            details,
        });
    }
}

pub(super) fn channel_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Channel> {
    let transfer_mode = enum_column(r, 5)?;
    let priority = enum_column(r, 6)?;
    Ok(Channel {
        source_lang: r
            .get::<_, Option<String>>(16)?
            .as_deref()
            .map(crate::config::normalize_source_lang)
            .transpose()
            .map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(16, rusqlite::types::Type::Text, e.into())
            })?,
        id: r.get(0)?,
        youtube_channel_id: r.get(1)?,
        name: r.get(2)?,
        url: r.get(3)?,
        enabled: r.get::<_, i64>(4)? != 0,
        transfer_mode,
        priority,
        last_checked_at: parse_opt(r.get(7)?)?,
        last_error: r.get(8)?,
        next_poll_at: parse_opt(r.get(9)?)?,
        consecutive_failures: r.get(10)?,
        uploads_playlist_id: r.get(11)?,
        next_data_api_poll_at: parse_opt(r.get(12)?)?,
        data_api_etag: r.get(13)?,
        websub_lease_expires_at: parse_opt(r.get(14)?)?,
        websub_last_received_at: parse_opt(r.get(15)?)?,
        title_prefix: r.get(17)?,
    })
}

pub(super) fn candidate_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<VideoCandidate> {
    let source = enum_column(r, 5)?;
    let gate_state: GateState = enum_column(r, 7)?;
    Ok(VideoCandidate {
        video_id: r.get(0)?,
        channel_id: r.get(1)?,
        url: r.get(2)?,
        title: r.get(3)?,
        published_at: parse_opt(r.get(4)?)?,
        source,
        discovered_at: parse(r.get(6)?)?,
        gate_state,
        gate_attempts: r.get(8)?,
        next_gate_at: parse_opt(r.get(9)?)?,
        last_error: r.get(10)?,
        source_language: r.get(11)?,
        source_language_mismatch: r.get::<_, i64>(12)? != 0,
    })
}

pub(super) fn websub_channel_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<WebSubChannel> {
    Ok(WebSubChannel {
        id: r.get(0)?,
        youtube_channel_id: r.get(1)?,
        name: r.get(2)?,
        enabled: r.get::<_, i64>(3)? != 0,
        lease_expires_at: parse_opt(r.get(4)?)?,
        secret: r.get(5)?,
        callback_path: r.get(6)?,
        last_received_at: parse_opt(r.get(7)?)?,
    })
}

pub(super) fn parse(s: String) -> rusqlite::Result<DateTime<Utc>> {
    parse_timestamp(&s).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            anyhow::anyhow!("无效时间戳: {s}").into(),
        )
    })
}
pub(super) fn parse_opt(s: Option<String>) -> rusqlite::Result<Option<DateTime<Utc>>> {
    s.map(parse).transpose()
}
pub(super) fn job_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    let status = enum_column(r, 5)?;
    let transfer_mode = enum_column(r, 6)?;
    Ok(Job {
        id: r.get(0)?,
        channel_id: r.get(1)?,
        video_id: r.get(2)?,
        url: r.get(3)?,
        title: r.get(4)?,
        status,
        transfer_mode,
        published_at: parse_opt(r.get(7)?)?,
        youtube_updated_at: parse_opt(r.get(8)?)?,
        discovered_at: parse(r.get(9)?)?,
        is_short: r.get::<_, i64>(10)? != 0,
        duration_seconds: r.get(11)?,
        width: r.get(12)?,
        height: r.get(13)?,
        bvid: r.get(14)?,
        provider: r.get(15)?,
        ai_model: r.get(16)?,
        thinking: r.get(17)?,
        attempt: r.get(18)?,
        error: r.get(19)?,
        subtitle_attempt: r.get(20)?,
    })
}
pub(super) fn usage_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<AiUsage> {
    Ok(AiUsage {
        input: r.get(0)?,
        output: r.get(1)?,
        reasoning: r.get(2)?,
        cache_read: r.get(3)?,
        cache_write: r.get(4)?,
        total: r.get(5)?,
        cost: r.get(6)?,
    })
}
