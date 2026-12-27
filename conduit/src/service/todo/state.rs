//! todo-system 集成持久化状态与时间/窗口/摘要/去重键纯函数。
//!
//! 本模块不访问全局 `services()` 与网络，所有逻辑均为纯函数，便于单元测试。
//! 时间计算统一使用 `chrono::DateTime<Utc>` 与配置中的 UTC 偏移分钟数，
//! 不依赖服务器本地时区数据库。

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// 持久化到 KV 的 todo 集成状态。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TodoState {
    /// 事件轮询游标（JSON 数字或字符串，按服务端返回原样保存）。
    #[serde(default)]
    pub event_cursor: Option<Value>,
    /// 截止提醒去重表：去重键 -> 最近一次发送的 Unix 秒时间戳。
    #[serde(default)]
    pub due_reminders: BTreeMap<String, u64>,
    /// 最近一次发送每日摘要的本地日期（`YYYY-MM-DD`）。
    #[serde(default)]
    pub last_digest_date: Option<String>,
}

/// 将事件游标转换为 `/events?after=` 查询参数。
///
/// - JSON 数字：转为十进制字符串；
/// - JSON 非空字符串：原样返回（仅用于判空时忽略首尾空白）；
/// - 其余类型或空字符串：返回 `None`。
pub fn cursor_to_query(value: &Value) -> Option<String> {
    match value {
        Value::Number(number) => Some(number.to_string()),
        Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
        _ => None,
    }
}

/// 生成截止提醒去重键：`{todo_id}|{due_at}`。
pub fn due_dedup_key(todo_id: &str, due_at: &str) -> String {
    format!("{todo_id}|{due_at}")
}

/// 解析带时区的 RFC3339 时间字符串，并统一转换为 UTC。
///
/// 不带时区、只有日期或空字符串均返回 `None`。
pub fn parse_due_at(s: &str) -> Option<DateTime<Utc>> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    DateTime::parse_from_rfc3339(trimmed)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

/// 判断字符串是否为合法的带时区 RFC3339 时间。
pub fn is_valid_due_at(s: &str) -> bool {
    parse_due_at(s).is_some()
}

/// 将 UTC 偏移分钟数格式化为 `UTC+08:00` / `UTC-05:30` / `UTC`。
pub fn format_utc_offset(offset_minutes: i32) -> String {
    if offset_minutes == 0 {
        return "UTC".to_owned();
    }
    let sign = if offset_minutes > 0 { '+' } else { '-' };
    // 使用 i64 绝对值，避免 i32::MIN 取绝对值时溢出
    let absolute_minutes = i64::from(offset_minutes).unsigned_abs();
    let hours = absolute_minutes / 60;
    let minutes = absolute_minutes % 60;
    format!("UTC{sign}{hours:02}:{minutes:02}")
}

/// 将 UTC 时刻偏移指定分钟数，得到“本地墙上时间”，仍以 UTC 类型承载。
fn shift_to_local(utc: DateTime<Utc>, utc_offset_minutes: i32) -> DateTime<Utc> {
    utc + Duration::minutes(i64::from(utc_offset_minutes))
}

/// 按指定 UTC 偏移格式化截止时间，例如 `2026-12-28 12:00 (UTC+08:00)`。
///
/// 解析失败返回 `None`。
pub fn format_due_at(iso: &str, utc_offset_minutes: i32) -> Option<String> {
    let due = parse_due_at(iso)?;
    let local = shift_to_local(due, utc_offset_minutes);
    Some(format!(
        "{} ({})",
        local.format("%Y-%m-%d %H:%M"),
        format_utc_offset(utc_offset_minutes)
    ))
}

/// 计算指定 UTC 时刻在给定时区偏移下的本地日期与当天分钟数。
///
/// 返回 `(YYYY-MM-DD, 当天分钟数 0..=1439)`，秒数忽略。
pub fn local_date_and_minutes(now: DateTime<Utc>, utc_offset_minutes: i32) -> (String, u32) {
    let local = shift_to_local(now, utc_offset_minutes);
    let date = local.format("%Y-%m-%d").to_string();
    let minutes = local.hour() * 60 + local.minute();
    (date, minutes)
}

/// 严格解析 `HH:MM`（24 小时制）为 `(小时, 分钟)`。
///
/// 必须恰好 5 个 ASCII 字符：两位小时、冒号、两位分钟；小时 00-23，分钟 00-59。
pub fn parse_digest_time(s: &str) -> Option<(u32, u32)> {
    let bytes = s.as_bytes();
    if bytes.len() != 5 || bytes[2] != b':' {
        return None;
    }
    if !bytes[..2].iter().all(|b| b.is_ascii_digit())
        || !bytes[3..].iter().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let hour = u32::from(bytes[0] - b'0') * 10 + u32::from(bytes[1] - b'0');
    let minute = u32::from(bytes[3] - b'0') * 10 + u32::from(bytes[4] - b'0');
    (hour < 24 && minute < 60).then_some((hour, minute))
}

/// 判断当前是否应发送每日摘要。
///
/// 规则：
/// - `digest_time` 非法时永不发送；
/// - 当天（按本地时区偏移计算）已发送过则不再发送；
/// - 当前本地时间到达或超过摘要时间即发送，因此服务晚启动时会在当天补发。
pub fn should_send_digest(
    now: DateTime<Utc>,
    utc_offset_minutes: i32,
    digest_time: &str,
    last_digest_date: Option<&str>,
) -> bool {
    let Some((digest_hour, digest_minute)) = parse_digest_time(digest_time) else {
        return false;
    };
    let (local_date, local_minutes) = local_date_and_minutes(now, utc_offset_minutes);
    if last_digest_date == Some(local_date.as_str()) {
        return false;
    }
    local_minutes >= digest_hour * 60 + digest_minute
}

/// 将 u64 秒数安全转换为 `chrono::Duration`（超范围时钳制到可表示上限）。
fn duration_from_secs(secs: u64) -> Duration {
    // chrono 内部按毫秒存储，先限制在 i64::MAX / 1000 以内避免构造时溢出
    let max_secs = (i64::MAX / 1000) as u64;
    Duration::seconds(secs.min(max_secs) as i64)
}

/// 判断当前时刻是否处于截止提醒窗口 `[due - before_secs, due + grace_secs]`（闭区间）。
///
/// 窗口边界均包含；时间加减溢出时返回 `false`。
pub fn should_remind(
    now: DateTime<Utc>,
    due: DateTime<Utc>,
    before_secs: u64,
    grace_secs: u64,
) -> bool {
    let Some(window_start) = due.checked_sub_signed(duration_from_secs(before_secs)) else {
        return false;
    };
    let Some(window_end) = due.checked_add_signed(duration_from_secs(grace_secs)) else {
        return false;
    };
    now >= window_start && now <= window_end
}

/// 清理截止提醒去重表：仅保留 `active_keys` 中的键；若仍超过 `max_keys`，
/// 按时间戳从新到旧保留最新的 `max_keys` 个（时间戳相同则按 key 升序保留）。
pub fn prune_due_reminders(
    map: &mut BTreeMap<String, u64>,
    active_keys: &BTreeSet<String>,
    max_keys: usize,
) {
    // 先移除已不活跃的去重键
    map.retain(|key, _| active_keys.contains(key));
    if map.len() <= max_keys {
        return;
    }

    let mut entries: Vec<(String, u64)> = map.iter().map(|(key, ts)| (key.clone(), *ts)).collect();
    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    entries.truncate(max_keys);
    *map = entries.into_iter().collect();
}

/// 取 ID 前 8 个字符（按 Unicode 字符计，不足 8 个则返回全部）。
pub fn short_id(id: &str) -> String {
    id.chars().take(8).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
            .single()
            .unwrap()
    }

    // ---------- cursor_to_query ----------

    #[test]
    fn cursor_to_query_handles_number_string_and_invalid_values() {
        assert_eq!(cursor_to_query(&json!(0)), Some("0".to_owned()));
        assert_eq!(cursor_to_query(&json!(1234567890u64)), Some("1234567890".to_owned()));
        assert_eq!(cursor_to_query(&json!("abc-123")), Some("abc-123".to_owned()));
        assert_eq!(cursor_to_query(&json!(" 42 ")), Some(" 42 ".to_owned()));
        assert_eq!(cursor_to_query(&json!("")), None);
        assert_eq!(cursor_to_query(&json!("   ")), None);
        assert_eq!(cursor_to_query(&Value::Null), None);
        assert_eq!(cursor_to_query(&json!(true)), None);
        assert_eq!(cursor_to_query(&json!([1, 2])), None);
        assert_eq!(cursor_to_query(&json!({"id": 1})), None);
    }

    // ---------- 去重键 ----------

    #[test]
    fn due_dedup_key_joins_todo_id_and_due_at() {
        assert_eq!(
            due_dedup_key("todo-1", "2026-12-28T12:00:00.000Z"),
            "todo-1|2026-12-28T12:00:00.000Z"
        );
        assert_eq!(due_dedup_key("", ""), "|");
    }

    // ---------- due 解析与显示 ----------

    #[test]
    fn parse_due_at_requires_timezone_and_converts_to_utc() {
        let zulu = parse_due_at("2026-12-27T07:30:00Z").unwrap();
        assert_eq!(zulu, utc(2026, 12, 27, 7, 30, 0));

        let offset = parse_due_at("2026-12-27T15:30:00+08:00").unwrap();
        assert_eq!(offset, zulu);

        let fractional = parse_due_at("2026-12-27T07:30:00.123Z").unwrap();
        assert_eq!(fractional.timestamp(), zulu.timestamp());

        assert_eq!(parse_due_at("2026-12-27T07:30:00"), None);
        assert_eq!(parse_due_at("2026-12-27 07:30:00"), None);
        assert_eq!(parse_due_at("2026-12-27"), None);
        assert_eq!(parse_due_at(""), None);
        assert_eq!(parse_due_at("not-a-date"), None);
    }

    #[test]
    fn is_valid_due_at_matches_parser() {
        assert!(is_valid_due_at("2026-12-28T12:00:00.000Z"));
        assert!(is_valid_due_at("2026-12-28T20:00:00+08:00"));
        assert!(!is_valid_due_at("2026-12-28 12:00"));
        assert!(!is_valid_due_at(""));
    }

    #[test]
    fn format_utc_offset_formats_sign_and_zero() {
        assert_eq!(format_utc_offset(0), "UTC");
        assert_eq!(format_utc_offset(480), "UTC+08:00");
        assert_eq!(format_utc_offset(-330), "UTC-05:30");
        assert_eq!(format_utc_offset(30), "UTC+00:30");
        assert_eq!(format_utc_offset(-45), "UTC-00:45");
        assert_eq!(format_utc_offset(345), "UTC+05:45");
    }

    #[test]
    fn format_due_at_applies_offset_and_handles_day_rollover() {
        assert_eq!(
            format_due_at("2026-12-27T07:30:00Z", 480),
            Some("2026-12-27 15:30 (UTC+08:00)".to_owned())
        );
        assert_eq!(
            format_due_at("2026-12-27T07:30:00Z", 0),
            Some("2026-12-27 07:30 (UTC)".to_owned())
        );
        assert_eq!(
            format_due_at("2026-12-27T07:30:00Z", -330),
            Some("2026-12-27 02:00 (UTC-05:30)".to_owned())
        );
        assert_eq!(
            format_due_at("2026-12-27T23:30:00Z", 480),
            Some("2026-12-28 07:30 (UTC+08:00)".to_owned())
        );
        assert_eq!(
            format_due_at("2026-12-27T01:00:00+08:00", 480),
            Some("2026-12-27 01:00 (UTC+08:00)".to_owned())
        );
        assert_eq!(format_due_at("invalid", 480), None);
        assert_eq!(format_due_at("2026-12-27T07:30:00", 480), None);
    }

    // ---------- 本地日期/分钟 ----------

    #[test]
    fn local_date_and_minutes_handles_offsets_and_day_boundaries() {
        // UTC 16:00 在东八区已是次日 00:00
        assert_eq!(
            local_date_and_minutes(utc(2026, 12, 27, 16, 0, 0), 480),
            ("2026-12-28".to_owned(), 0)
        );
        // UTC 当日最后一分钟
        assert_eq!(
            local_date_and_minutes(utc(2026, 12, 27, 15, 59, 59), 480),
            ("2026-12-27".to_owned(), 1439)
        );
        // 负偏移跨回前一天
        assert_eq!(
            local_date_and_minutes(utc(2026, 12, 27, 3, 15, 45), -330),
            ("2026-12-26".to_owned(), 21 * 60 + 45)
        );
        // UTC 秒数被忽略
        assert_eq!(
            local_date_and_minutes(utc(2026, 12, 27, 7, 30, 45), 0),
            ("2026-12-27".to_owned(), 450)
        );
    }

    // ---------- 摘要时间 ----------

    #[test]
    fn parse_digest_time_is_strict() {
        assert_eq!(parse_digest_time("09:00"), Some((9, 0)));
        assert_eq!(parse_digest_time("00:00"), Some((0, 0)));
        assert_eq!(parse_digest_time("23:59"), Some((23, 59)));
        assert_eq!(parse_digest_time("24:00"), None);
        assert_eq!(parse_digest_time("09:60"), None);
        assert_eq!(parse_digest_time("9:00"), None);
        assert_eq!(parse_digest_time("09:0"), None);
        assert_eq!(parse_digest_time("09:00:00"), None);
        assert_eq!(parse_digest_time(" 09:00"), None);
        assert_eq!(parse_digest_time("09:00 "), None);
        assert_eq!(parse_digest_time("ab:cd"), None);
        assert_eq!(parse_digest_time(""), None);
    }

    #[test]
    fn should_send_digest_requires_time_and_once_per_local_day() {
        // 东八区 09:00 = UTC 01:00
        let digest = "09:00";
        let offset = 480;

        // 08:59 本地时间：未到点
        assert!(!should_send_digest(utc(2026, 12, 27, 0, 59, 59), offset, digest, None));
        // 09:00 整：到点
        assert!(should_send_digest(utc(2026, 12, 27, 1, 0, 0), offset, digest, None));
        // 当天已发：即使已过点也不再发
        assert!(!should_send_digest(
            utc(2026, 12, 27, 6, 0, 0),
            offset,
            digest,
            Some("2026-12-27")
        ));
        // 昨天已发，今天到点：发送
        assert!(should_send_digest(
            utc(2026, 12, 27, 1, 0, 0),
            offset,
            digest,
            Some("2026-12-26")
        ));
        // 晚启动补发：本地 23:00，从未发送过
        assert!(should_send_digest(utc(2026, 12, 27, 15, 0, 0), offset, digest, None));
        // 跨日但尚未到点：不发送
        assert!(!should_send_digest(
            utc(2026, 12, 27, 23, 30, 0), // 本地 12-28 07:30
            offset,
            digest,
            Some("2026-12-27")
        ));
        // 跨日到点后：发送
        assert!(should_send_digest(
            utc(2026, 12, 28, 1, 0, 0),
            offset,
            digest,
            Some("2026-12-27")
        ));
        // 非法摘要时间：永不发送
        assert!(!should_send_digest(utc(2026, 12, 27, 12, 0, 0), offset, "9:00", None));
    }

    #[test]
    fn should_send_digest_respects_negative_offset() {
        // UTC-05:30 的 09:00 = UTC 14:30
        assert!(!should_send_digest(utc(2026, 12, 27, 14, 29, 59), -330, "09:00", None));
        assert!(should_send_digest(utc(2026, 12, 27, 14, 30, 0), -330, "09:00", None));
        // 本地日期仍是 12-27，若最后发送日期为 12-27 则不发
        assert!(!should_send_digest(
            utc(2026, 12, 27, 20, 0, 0),
            -330,
            "09:00",
            Some("2026-12-27")
        ));
    }

    // ---------- 截止提醒窗口 ----------

    #[test]
    fn should_remind_uses_inclusive_window() {
        let due = utc(2026, 12, 27, 10, 0, 0);
        let before = 900; // 提前 15 分钟
        let grace = 3600; // 宽限 1 小时

        // 窗口起点 09:45:00
        assert!(!should_remind(utc(2026, 12, 27, 9, 44, 59), due, before, grace));
        assert!(should_remind(utc(2026, 12, 27, 9, 45, 0), due, before, grace));
        assert!(should_remind(due, due, before, grace));
        // 窗口终点 11:00:00
        assert!(should_remind(utc(2026, 12, 27, 11, 0, 0), due, before, grace));
        assert!(!should_remind(utc(2026, 12, 27, 11, 0, 1), due, before, grace));
    }

    #[test]
    fn should_remind_handles_zero_and_other_windows() {
        let due = utc(2026, 12, 27, 10, 0, 0);
        assert!(should_remind(due, due, 0, 0));
        assert!(!should_remind(utc(2026, 12, 27, 10, 0, 1), due, 0, 0));
        assert!(!should_remind(utc(2026, 12, 27, 9, 59, 59), due, 0, 0));

        // 已过期但在宽限期内（窗口终点 10:10:00）
        assert!(should_remind(utc(2026, 12, 27, 10, 5, 0), due, 900, 600));
        assert!(should_remind(utc(2026, 12, 27, 10, 10, 0), due, 900, 600));
        assert!(!should_remind(utc(2026, 12, 27, 10, 10, 1), due, 900, 600));
        assert!(!should_remind(utc(2026, 12, 27, 10, 30, 0), due, 900, 600));
        // 提前窗口之外
        assert!(!should_remind(utc(2026, 12, 27, 9, 0, 0), due, 900, 3600));
        // 极大值不会 panic，且不会误报
        assert!(!should_remind(due, due, u64::MAX, u64::MAX));
    }

    // ---------- 去重表清理 ----------

    #[test]
    fn prune_due_reminders_keeps_only_active_keys() {
        let mut map = BTreeMap::from([
            ("a".to_owned(), 1),
            ("b".to_owned(), 2),
            ("c".to_owned(), 3),
        ]);
        let active = BTreeSet::from(["a".to_owned(), "c".to_owned()]);
        prune_due_reminders(&mut map, &active, 10);
        assert_eq!(map, BTreeMap::from([("a".to_owned(), 1), ("c".to_owned(), 3)]));

        let empty = BTreeSet::new();
        prune_due_reminders(&mut map, &empty, 10);
        assert!(map.is_empty());
    }

    #[test]
    fn prune_due_reminders_caps_by_newest_timestamp() {
        let mut map = BTreeMap::from([
            ("old".to_owned(), 100),
            ("mid".to_owned(), 200),
            ("new".to_owned(), 300),
            ("inactive".to_owned(), 999),
        ]);
        let active = BTreeSet::from([
            "old".to_owned(),
            "mid".to_owned(),
            "new".to_owned(),
        ]);
        prune_due_reminders(&mut map, &active, 2);
        assert_eq!(map.len(), 2);
        assert!(map.contains_key("new"));
        assert!(map.contains_key("mid"));
        assert!(!map.contains_key("old"));
        assert!(!map.contains_key("inactive"));
    }

    #[test]
    fn prune_due_reminders_handles_zero_cap_and_tie_break() {
        let mut map = BTreeMap::from([
            ("a".to_owned(), 5),
            ("b".to_owned(), 5),
            ("c".to_owned(), 6),
        ]);
        let active = BTreeSet::from(["a".to_owned(), "b".to_owned(), "c".to_owned()]);
        prune_due_reminders(&mut map, &active, 2);
        assert_eq!(map, BTreeMap::from([("a".to_owned(), 5), ("c".to_owned(), 6)]));

        prune_due_reminders(&mut map, &active, 0);
        assert!(map.is_empty());
    }

    // ---------- short_id ----------

    #[test]
    fn short_id_takes_first_eight_chars() {
        assert_eq!(short_id("1234567890abcdef"), "12345678");
        assert_eq!(short_id("12345678"), "12345678");
        assert_eq!(short_id("abc"), "abc");
        assert_eq!(short_id(""), "");
        // 按字符而非字节截取，不产生非法 UTF-8
        assert_eq!(short_id("任务一二三四五六七八"), "任务一二三四五六");
    }

    // ---------- TodoState 序列化 ----------

    #[test]
    fn todo_state_deserializes_defaults_and_roundtrips() {
        let empty: TodoState = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty, TodoState::default());

        let partial: TodoState = serde_json::from_value(json!({
            "event_cursor": 42,
            "last_digest_date": "2026-12-27"
        }))
        .unwrap();
        assert_eq!(partial.event_cursor, Some(json!(42)));
        assert!(partial.due_reminders.is_empty());
        assert_eq!(partial.last_digest_date.as_deref(), Some("2026-12-27"));

        let state = TodoState {
            event_cursor: Some(json!("cursor-1")),
            due_reminders: BTreeMap::from([("todo-1|2026-12-28T12:00:00Z".to_owned(), 1234)]),
            last_digest_date: Some("2026-12-27".to_owned()),
        };
        let encoded = serde_json::to_string(&state).unwrap();
        let decoded: TodoState = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, state);
    }
}
