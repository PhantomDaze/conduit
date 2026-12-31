use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ruma::{
    OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
    api::{
        client::{
            filter::{RoomEventFilter, UrlFilter},
            search::search_events::{
                self,
                v3::{
                    EventContextResult, ResultCategories, ResultGroupMapsByGroupingKey,
                    ResultRoomEvents, SearchResult,
                },
            },
        },
        error::ErrorKind,
    },
    events::TimelineEventType,
    signatures::{KeyPair as _, SigningKeyAlgorithm, verify_canonical_json_bytes},
};
use serde::Serialize;

use std::{
    collections::BTreeMap,
    iter::Peekable,
    mem::size_of,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{Error, PduEvent, Result, Ruma, services};

/// `/search` 的默认每页结果数。
const DEFAULT_SEARCH_LIMIT: usize = 10;
/// `/search` 允许的最大每页结果数。
const MAX_SEARCH_LIMIT: usize = 100;
/// 搜索词最大字节数，避免超长输入造成不必要的解析与索引扫描。
const MAX_SEARCH_TERM_BYTES: usize = 4096;
/// 搜索词最大 token 数（与倒排索引分词规则保持一致，只统计会被索引的 token）。
const MAX_SEARCH_TOKENS: usize = 128;
/// 单次 `/search` 请求允许检查的候选事件硬上限（计数与分页共用）。
///
/// 未达到该上限时 `count` 是精确的可见结果总数；达到上限后停止计数扫描，
/// 此时返回的 `count` 是近似值（至少不小于本页结果数）。如果分页扫描达到该
/// 上限时仍无法确定当前页或 `next_batch` 语义（例如前面还有未检查的候选），
/// 请求返回明确的 `InvalidParam` 错误，而不是扫描整个倒排索引、静默截断结果
/// 或返回不完整的 `next_batch`。
const SEARCH_SCAN_CANDIDATE_LIMIT: usize = 10_000;

/// 达到候选扫描硬上限且无法安全结束分页时返回的错误文案。
const SEARCH_SCAN_LIMIT_MESSAGE: &str =
    "Search scan limit exceeded; narrow the query or room filter.";

fn search_scan_limit_exceeded() -> Error {
    Error::BadRequest(ErrorKind::InvalidParam, SEARCH_SCAN_LIMIT_MESSAGE)
}

/// 不透明分页游标版本（v3：payload 含过期时间，签名绑定用户、搜索词、规范化过滤器与有效房间）。
const NEXT_BATCH_VERSION: u8 = 3;
/// 分页游标签名域分隔符，避免签名被用于其他用途。
const NEXT_BATCH_DOMAIN: &[u8] = b"conduit.search.next_batch.v3";
/// `next_batch` 有效期（毫秒）：短时 5 分钟。
const NEXT_BATCH_TTL_MS: u64 = 5 * 60 * 1000;
/// 非法、被篡改、过期或上下文不匹配的 `next_batch` 统一返回的错误文案。
const INVALID_NEXT_BATCH_MESSAGE: &str = "Invalid or expired next_batch token.";

fn invalid_next_batch() -> Error {
    Error::BadRequest(ErrorKind::InvalidParam, INVALID_NEXT_BATCH_MESSAGE)
}

/// 过滤器校验失败时统一返回 `400 M_INVALID_PARAM` 与明确错误文案。
fn invalid_filter(message: &'static str) -> Error {
    Error::BadRequest(ErrorKind::InvalidParam, message)
}

const INVALID_FILTER_OBJECT_MESSAGE: &str = "Invalid filter: expected a JSON object.";
const INVALID_SENDER_FILTER_MESSAGE: &str =
    "Invalid sender filter: expected a Matrix user ID string.";
const INVALID_SENDERS_FILTER_MESSAGE: &str =
    "Invalid senders filter: expected an array of Matrix user IDs.";
const INVALID_NOT_SENDERS_FILTER_MESSAGE: &str =
    "Invalid not_senders filter: expected an array of Matrix user IDs.";
const INVALID_TYPES_FILTER_MESSAGE: &str =
    "Invalid types filter: expected an array of non-empty event type strings.";
const INVALID_NOT_TYPES_FILTER_MESSAGE: &str =
    "Invalid not_types filter: expected an array of non-empty event type strings.";
const INVALID_MSGTYPES_FILTER_MESSAGE: &str =
    "Invalid msgtypes filter: expected an array of non-empty message type strings.";
const INVALID_NOT_MSGTYPES_FILTER_MESSAGE: &str =
    "Invalid not_msgtypes filter: expected an array of non-empty message type strings.";
const INVALID_ORIGIN_SERVER_TS_FILTER_MESSAGE: &str =
    "Invalid origin_server_ts filter: expected an object with optional non-negative integer 'from' and 'to'.";
const INVALID_ORIGIN_SERVER_TS_FIELD_MESSAGE: &str =
    "Invalid origin_server_ts filter: only non-negative integer 'from' and 'to' fields are allowed.";
const INVALID_ORIGIN_SERVER_TS_ORDER_MESSAGE: &str =
    "Invalid origin_server_ts filter: 'from' must be less than or equal to 'to'.";
const INVALID_ROOMS_FILTER_MESSAGE: &str =
    "Invalid rooms filter: expected an array of Matrix room IDs.";
const INVALID_NOT_ROOMS_FILTER_MESSAGE: &str =
    "Invalid not_rooms filter: expected an array of Matrix room IDs.";
const INVALID_LIMIT_FILTER_MESSAGE: &str =
    "Invalid limit filter: expected a non-negative integer.";
const INVALID_CONTAINS_URL_FILTER_MESSAGE: &str =
    "Invalid contains_url filter: expected a boolean.";

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

/// 对搜索词做基本保护，不改变正常搜索的分词与匹配行为。
fn validate_search_term(search_term: &str) -> Result<()> {
    if search_term.len() > MAX_SEARCH_TERM_BYTES {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Search term is too long.",
        ));
    }

    let token_count = search_term
        .split_terminator(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .filter(|word| word.len() <= 50)
        .take(MAX_SEARCH_TOKENS + 1)
        .count();
    if token_count > MAX_SEARCH_TOKENS {
        return Err(Error::BadRequest(
            ErrorKind::InvalidParam,
            "Search term has too many tokens.",
        ));
    }

    Ok(())
}

/// 规范化后的 `origin_server_ts` 过滤区间（闭区间，毫秒）。
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
struct OriginServerTsFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    from: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    to: Option<u64>,
}

/// 规范化后的搜索过滤器。
///
/// 标准字段来自 `RoomEventFilter`（或请求原始 JSON），扩展字段
/// (`sender` / `msgtypes` / `not_msgtypes` / `origin_server_ts`) 从原始 JSON 解析。
/// 所有列表都会排序去重，保证同一语义过滤器产生稳定的游标签名上下文。
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
struct SearchFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    sender: Option<OwnedUserId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    senders: Option<Vec<OwnedUserId>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    not_senders: Vec<OwnedUserId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    not_types: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    msgtypes: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    not_msgtypes: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin_server_ts: Option<OriginServerTsFilter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rooms: Option<Vec<OwnedRoomId>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    not_rooms: Vec<OwnedRoomId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    contains_url: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<u64>,
}

fn normalize_user_ids(ids: &mut Vec<OwnedUserId>) {
    ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    ids.dedup();
}

fn normalize_room_ids(ids: &mut Vec<OwnedRoomId>) {
    ids.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    ids.dedup();
}

/// 校验并规范化事件类型 / 消息类型列表。
fn normalize_event_types(
    entries: &[String],
    message: &'static str,
) -> Result<Vec<String>> {
    let mut result = Vec::with_capacity(entries.len());
    for entry in entries {
        if entry.is_empty() || entry.len() > 255 {
            return Err(invalid_filter(message));
        }
        result.push(entry.clone());
    }
    result.sort();
    result.dedup();
    Ok(result)
}

fn parse_event_types_value(value: &serde_json::Value, message: &'static str) -> Result<Vec<String>> {
    let Some(array) = value.as_array() else {
        return Err(invalid_filter(message));
    };
    let mut entries = Vec::with_capacity(array.len());
    for item in array {
        let Some(entry) = item.as_str() else {
            return Err(invalid_filter(message));
        };
        entries.push(entry.to_owned());
    }
    normalize_event_types(&entries, message)
}

fn parse_user_ids_value(
    value: &serde_json::Value,
    message: &'static str,
) -> Result<Vec<OwnedUserId>> {
    let Some(array) = value.as_array() else {
        return Err(invalid_filter(message));
    };
    let mut ids = Vec::with_capacity(array.len());
    for item in array {
        let Some(entry) = item.as_str() else {
            return Err(invalid_filter(message));
        };
        if entry.len() > 255 {
            return Err(invalid_filter(message));
        }
        let user_id = UserId::parse(entry).map_err(|_| invalid_filter(message))?;
        ids.push(user_id.to_owned());
    }
    normalize_user_ids(&mut ids);
    Ok(ids)
}

fn parse_room_ids_value(value: &serde_json::Value, message: &'static str) -> Result<Vec<OwnedRoomId>> {
    let Some(array) = value.as_array() else {
        return Err(invalid_filter(message));
    };
    let mut ids = Vec::with_capacity(array.len());
    for item in array {
        let Some(entry) = item.as_str() else {
            return Err(invalid_filter(message));
        };
        if entry.len() > 255 {
            return Err(invalid_filter(message));
        }
        let room_id = RoomId::parse(entry).map_err(|_| invalid_filter(message))?;
        ids.push(room_id.to_owned());
    }
    normalize_room_ids(&mut ids);
    Ok(ids)
}

fn parse_origin_server_ts_value(value: &serde_json::Value) -> Result<Option<OriginServerTsFilter>> {
    if value.is_null() {
        return Ok(None);
    }
    let Some(object) = value.as_object() else {
        return Err(invalid_filter(INVALID_ORIGIN_SERVER_TS_FILTER_MESSAGE));
    };
    let mut from = None;
    let mut to = None;
    for (key, field_value) in object {
        match key.as_str() {
            "from" => {
                if field_value.is_null() {
                    continue;
                }
                let Some(ts) = field_value.as_u64() else {
                    return Err(invalid_filter(INVALID_ORIGIN_SERVER_TS_FIELD_MESSAGE));
                };
                from = Some(ts);
            }
            "to" => {
                if field_value.is_null() {
                    continue;
                }
                let Some(ts) = field_value.as_u64() else {
                    return Err(invalid_filter(INVALID_ORIGIN_SERVER_TS_FIELD_MESSAGE));
                };
                to = Some(ts);
            }
            _ => return Err(invalid_filter(INVALID_ORIGIN_SERVER_TS_FIELD_MESSAGE)),
        }
    }
    if let (Some(from), Some(to)) = (from, to) {
        if from > to {
            return Err(invalid_filter(INVALID_ORIGIN_SERVER_TS_ORDER_MESSAGE));
        }
    }
    if from.is_none() && to.is_none() {
        Ok(None)
    } else {
        Ok(Some(OriginServerTsFilter { from, to }))
    }
}

fn parse_limit_value(value: &serde_json::Value) -> Result<Option<u64>> {
    if value.is_null() {
        return Ok(None);
    }
    value
        .as_u64()
        .map(Some)
        .ok_or_else(|| invalid_filter(INVALID_LIMIT_FILTER_MESSAGE))
}

fn parse_contains_url_value(value: &serde_json::Value) -> Result<Option<bool>> {
    if value.is_null() {
        return Ok(None);
    }
    value
        .as_bool()
        .map(Some)
        .ok_or_else(|| invalid_filter(INVALID_CONTAINS_URL_FILTER_MESSAGE))
}

/// 从 typed `RoomEventFilter` 构造规范化过滤器（无原始 JSON 时的回退路径）。
fn parse_search_filter_from_typed(typed: &RoomEventFilter) -> Result<SearchFilter> {
    let mut senders = typed.senders.clone();
    if let Some(senders) = &mut senders {
        normalize_user_ids(senders);
    }
    let mut not_senders = typed.not_senders.clone();
    normalize_user_ids(&mut not_senders);
    let types = match &typed.types {
        Some(entries) => Some(normalize_event_types(entries, INVALID_TYPES_FILTER_MESSAGE)?),
        None => None,
    };
    let not_types = normalize_event_types(&typed.not_types, INVALID_NOT_TYPES_FILTER_MESSAGE)?;
    let mut rooms = typed.rooms.clone();
    if let Some(rooms) = &mut rooms {
        normalize_room_ids(rooms);
    }
    let mut not_rooms = typed.not_rooms.clone();
    normalize_room_ids(&mut not_rooms);

    Ok(SearchFilter {
        sender: None,
        senders,
        not_senders,
        types,
        not_types,
        msgtypes: None,
        not_msgtypes: Vec::new(),
        origin_server_ts: None,
        rooms,
        not_rooms,
        contains_url: typed
            .url_filter
            .map(|filter| matches!(filter, UrlFilter::EventsWithUrl)),
        limit: typed.limit.map(u64::from),
    })
}

/// 解析原始 filter JSON，并与 typed filter（若提供）合并。
///
/// 原始 JSON 中出现的字段优先并严格校验；未出现的字段沿用 typed 解析结果，
/// 从而兼容直接构造 `Ruma` 的调用方与真实 HTTP 请求。
fn parse_search_filter_from_value(
    raw: &serde_json::Value,
    typed: Option<&RoomEventFilter>,
) -> Result<SearchFilter> {
    let Some(object) = raw.as_object() else {
        return Err(invalid_filter(INVALID_FILTER_OBJECT_MESSAGE));
    };
    let mut filter = match typed {
        Some(typed) => parse_search_filter_from_typed(typed)?,
        None => SearchFilter::default(),
    };

    // 所有可选过滤器字段统一采用“显式 null 等同于未提供”的语义。
    if let Some(value) = object.get("sender") {
        if value.is_null() {
            filter.sender = None;
        } else {
            let Some(entry) = value.as_str() else {
                return Err(invalid_filter(INVALID_SENDER_FILTER_MESSAGE));
            };
            if entry.len() > 255 {
                return Err(invalid_filter(INVALID_SENDER_FILTER_MESSAGE));
            }
            let sender =
                UserId::parse(entry).map_err(|_| invalid_filter(INVALID_SENDER_FILTER_MESSAGE))?;
            filter.sender = Some(sender.to_owned());
        }
    }
    if let Some(value) = object.get("senders") {
        filter.senders = if value.is_null() {
            None
        } else {
            Some(parse_user_ids_value(value, INVALID_SENDERS_FILTER_MESSAGE)?)
        };
    }
    if let Some(value) = object.get("not_senders") {
        filter.not_senders = if value.is_null() {
            Vec::new()
        } else {
            parse_user_ids_value(value, INVALID_NOT_SENDERS_FILTER_MESSAGE)?
        };
    }
    if let Some(value) = object.get("types") {
        filter.types = if value.is_null() {
            None
        } else {
            Some(parse_event_types_value(value, INVALID_TYPES_FILTER_MESSAGE)?)
        };
    }
    if let Some(value) = object.get("not_types") {
        filter.not_types = if value.is_null() {
            Vec::new()
        } else {
            parse_event_types_value(value, INVALID_NOT_TYPES_FILTER_MESSAGE)?
        };
    }
    if let Some(value) = object.get("msgtypes") {
        filter.msgtypes = if value.is_null() {
            None
        } else {
            Some(parse_event_types_value(value, INVALID_MSGTYPES_FILTER_MESSAGE)?)
        };
    }
    if let Some(value) = object.get("not_msgtypes") {
        filter.not_msgtypes = if value.is_null() {
            Vec::new()
        } else {
            parse_event_types_value(value, INVALID_NOT_MSGTYPES_FILTER_MESSAGE)?
        };
    }
    if let Some(value) = object.get("origin_server_ts") {
        filter.origin_server_ts = parse_origin_server_ts_value(value)?;
    }
    if let Some(value) = object.get("rooms") {
        filter.rooms = if value.is_null() {
            None
        } else {
            Some(parse_room_ids_value(value, INVALID_ROOMS_FILTER_MESSAGE)?)
        };
    }
    if let Some(value) = object.get("not_rooms") {
        filter.not_rooms = if value.is_null() {
            Vec::new()
        } else {
            parse_room_ids_value(value, INVALID_NOT_ROOMS_FILTER_MESSAGE)?
        };
    }
    if let Some(value) = object.get("limit") {
        filter.limit = parse_limit_value(value)?;
    }
    if let Some(value) = object.get("contains_url") {
        filter.contains_url = parse_contains_url_value(value)?;
    }

    Ok(filter)
}

/// 从请求体 JSON 中提取 `search_categories.room_events.filter`。
fn search_filter_value_from_json(
    body: &serde_json::Value,
) -> Result<Option<&serde_json::Value>> {
    let Some(room_events) = body
        .get("search_categories")
        .and_then(|categories| categories.get("room_events"))
    else {
        return Ok(None);
    };
    let Some(filter) = room_events.get("filter") else {
        return Ok(None);
    };
    if filter.is_null() {
        return Ok(None);
    }
    if !filter.is_object() {
        return Err(invalid_filter(INVALID_FILTER_OBJECT_MESSAGE));
    }
    Ok(Some(filter))
}

/// 判断搜索请求体中是否携带非空的过滤器对象。
pub(crate) fn search_request_has_filter(body: &serde_json::Value) -> bool {
    search_filter_value_from_json(body).ok().flatten().is_some()
}

/// 在交给 Ruma typed 反序列化前，移除搜索过滤器对象中的显式 `null` 可选字段，
/// 并移除 `filter: null`。
///
/// Ruma 的 `RoomEventFilter` 对 `not_senders`/`not_types`/`not_rooms` 等 `Vec`
/// 字段只在字段缺失时使用默认值，显式 `null` 会导致 typed 反序列化失败。搜索接口
/// 统一采用“可选字段为 null 视为未提供”的策略，因此这里在反序列化前做等价归一化。
/// 返回是否修改了 JSON。
pub(crate) fn normalize_search_request_json_for_deserialization(
    body: &mut serde_json::Value,
) -> bool {
    let Some(room_events) = body
        .get_mut("search_categories")
        .and_then(|categories| categories.get_mut("room_events"))
        .and_then(|room_events| room_events.as_object_mut())
    else {
        return false;
    };

    if room_events
        .get("filter")
        .is_some_and(serde_json::Value::is_null)
    {
        room_events.remove("filter");
        return true;
    }

    let Some(filter_object) = room_events
        .get_mut("filter")
        .and_then(|filter| filter.as_object_mut())
    else {
        return false;
    };
    let before = filter_object.len();
    filter_object.retain(|_, value| !value.is_null());
    filter_object.len() != before
}

/// 在 HTTP 反序列化前校验原始请求体中的搜索过滤器。
///
/// 这样标准字段类型错误（例如 `types` 不是数组）与扩展字段错误都会统一返回
/// `400 M_INVALID_PARAM`，而不是退化为通用 JSON 解析错误。
pub(crate) fn validate_search_filter_request_json(body: &serde_json::Value) -> Result<()> {
    if let Some(raw_filter) = search_filter_value_from_json(body)? {
        let _ = parse_search_filter_from_value(raw_filter, None)?;
    }
    Ok(())
}

/// 支持 Matrix filter 的 `*` 通配符匹配。
fn wildcard_matches(pattern: &str, value: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == value;
    }

    let mut segments = pattern.split('*');
    let first = segments.next().unwrap_or_default();
    if !value.starts_with(first) {
        return false;
    }
    let mut remaining = &value[first.len()..];
    let rest: Vec<&str> = segments.collect();
    for (index, segment) in rest.iter().enumerate() {
        if index + 1 == rest.len() {
            return remaining.ends_with(segment);
        }
        if segment.is_empty() {
            continue;
        }
        let Some(position) = remaining.find(segment) else {
            return false;
        };
        remaining = &remaining[position + segment.len()..];
    }
    true
}

fn pdu_content_value(pdu: &PduEvent) -> Option<serde_json::Value> {
    serde_json::from_str(pdu.content.get()).ok()
}

impl SearchFilter {
    /// 判断候选事件是否满足全部激活的过滤条件。
    fn matches(&self, pdu: &PduEvent) -> bool {
        if let Some(sender) = &self.sender {
            if &pdu.sender != sender {
                return false;
            }
        }
        if let Some(senders) = &self.senders {
            if !senders.iter().any(|sender| sender == &pdu.sender) {
                return false;
            }
        }
        if self
            .not_senders
            .iter()
            .any(|sender| sender == &pdu.sender)
        {
            return false;
        }

        let event_type = pdu.kind.to_string();
        if let Some(types) = &self.types {
            if !types
                .iter()
                .any(|pattern| wildcard_matches(pattern, &event_type))
            {
                return false;
            }
        }
        if self
            .not_types
            .iter()
            .any(|pattern| wildcard_matches(pattern, &event_type))
        {
            return false;
        }

        if let Some(ts_filter) = &self.origin_server_ts {
            let timestamp = u64::from(pdu.origin_server_ts);
            if ts_filter.from.is_some_and(|from| timestamp < from) {
                return false;
            }
            if ts_filter.to.is_some_and(|to| timestamp > to) {
                return false;
            }
        }

        let needs_content = self.msgtypes.is_some()
            || !self.not_msgtypes.is_empty()
            || self.contains_url.is_some();
        if needs_content {
            let content = pdu_content_value(pdu);
            let msgtype = if pdu.kind == TimelineEventType::RoomMessage {
                content
                    .as_ref()
                    .and_then(|content| content.get("msgtype"))
                    .and_then(|value| value.as_str())
            } else {
                None
            };
            if let Some(msgtypes) = &self.msgtypes {
                let matched = msgtype.is_some_and(|msgtype| {
                    msgtypes
                        .iter()
                        .any(|pattern| wildcard_matches(pattern, msgtype))
                });
                if !matched {
                    return false;
                }
            }
            if let Some(msgtype) = msgtype {
                if self
                    .not_msgtypes
                    .iter()
                    .any(|pattern| wildcard_matches(pattern, msgtype))
                {
                    return false;
                }
            }
            if let Some(expected_url) = self.contains_url {
                let has_url = content
                    .as_ref()
                    .and_then(|content| content.get("url"))
                    .is_some_and(|value| !value.is_null());
                if expected_url != has_url {
                    return false;
                }
            }
        }

        true
    }
}

#[derive(Serialize)]
struct NextBatchFilterContext<'a> {
    filter: &'a SearchFilter,
    rooms: Vec<&'a str>,
}

/// 将规范化过滤器与有效搜索房间编码为规范化 JSON 字节，用于绑定游标签名。
fn next_batch_filter_context_bound(filter: &SearchFilter, effective_rooms: &[OwnedRoomId]) -> Vec<u8> {
    let mut rooms: Vec<&str> = effective_rooms
        .iter()
        .map(|room_id| room_id.as_str())
        .collect();
    rooms.sort_unstable();
    rooms.dedup();
    let context = NextBatchFilterContext { filter, rooms };
    let canonical = ruma::canonical_json::to_canonical_value(&context)
        .expect("search filter context always serializes to canonical JSON");
    serde_json::to_vec(&canonical).expect("canonical JSON value always serializes")
}

/// 构造分页游标的签名输入。
///
/// 签名输入绑定当前用户、搜索词、规范化过滤器（含扩展字段）与有效搜索房间，
/// 避免 token 被其他用户、其他查询、修改后的过滤器或变化后的可见房间范围复用，
/// 也不会在 token 中泄露搜索词、过滤器内容或内部偏移。各字段带长度前缀，避免拼接歧义。
fn next_batch_signing_input_bound(
    user_id: &UserId,
    search_term: &str,
    filter: &SearchFilter,
    effective_rooms: &[OwnedRoomId],
    payload: &[u8],
) -> Vec<u8> {
    let filter_context = next_batch_filter_context_bound(filter, effective_rooms);
    let fields: [&[u8]; 4] = [
        user_id.as_bytes(),
        search_term.as_bytes(),
        filter_context.as_slice(),
        payload,
    ];
    let mut message = Vec::with_capacity(
        NEXT_BATCH_DOMAIN.len()
            + fields
                .iter()
                .map(|field| size_of::<u64>() + field.len())
                .sum::<usize>(),
    );
    message.extend_from_slice(NEXT_BATCH_DOMAIN);
    for field in fields {
        message.extend_from_slice(&(field.len() as u64).to_be_bytes());
        message.extend_from_slice(field);
    }
    message
}

/// 按指定过期时间将事件 ID 编码成不透明、带签名的分页游标。
///
/// payload 格式：`version(1) || expires_at_ms(8, 大端) || event_id`。游标不包含
/// 搜索词、过滤器内容、内部短 ID 或偏移量；签名使用服务器持久化 Ed25519 密钥，
/// 因此伪造、篡改、过期或上下文不匹配的 token 都会被拒绝，服务器重启后仍可验证。
fn encode_next_batch_with_expiry_bound(
    user_id: &UserId,
    search_term: &str,
    filter: &SearchFilter,
    effective_rooms: &[OwnedRoomId],
    after_event_id: &OwnedEventId,
    expires_at_ms: u64,
) -> String {
    let event_id = after_event_id.as_str();
    let mut payload = Vec::with_capacity(1 + size_of::<u64>() + event_id.len());
    payload.push(NEXT_BATCH_VERSION);
    payload.extend_from_slice(&expires_at_ms.to_be_bytes());
    payload.extend_from_slice(event_id.as_bytes());

    let message = next_batch_signing_input_bound(
        user_id,
        search_term,
        filter,
        effective_rooms,
        &payload,
    );
    let signature = services().globals.keypair().sign(&message);

    format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(&payload),
        URL_SAFE_NO_PAD.encode(signature.as_bytes())
    )
}

/// 将上一页最后一条可见结果的 event ID 编码成短时有效的不透明分页游标。
fn encode_next_batch_bound(
    user_id: &UserId,
    search_term: &str,
    filter: &SearchFilter,
    effective_rooms: &[OwnedRoomId],
    after_event_id: &OwnedEventId,
) -> String {
    encode_next_batch_with_expiry_bound(
        user_id,
        search_term,
        filter,
        effective_rooms,
        after_event_id,
        now_unix_ms().saturating_add(NEXT_BATCH_TTL_MS),
    )
}

/// 校验并解析 `next_batch`，返回上一页最后一条可见结果的 event ID。
///
/// 签名校验失败、格式错误、版本不符、已过期或上下文（用户/搜索词/规范化过滤器/
/// 有效房间）不匹配都返回与现有无效 token 一致的 `InvalidParam` 错误。
fn decode_next_batch_bound(
    user_id: &UserId,
    search_term: &str,
    filter: &SearchFilter,
    effective_rooms: &[OwnedRoomId],
    token: &str,
) -> Result<OwnedEventId> {
    let mut parts = token.split('.');
    let payload_part = parts.next().ok_or_else(invalid_next_batch)?;
    let signature_part = parts.next().ok_or_else(invalid_next_batch)?;
    if parts.next().is_some() || payload_part.is_empty() || signature_part.is_empty() {
        return Err(invalid_next_batch());
    }

    let payload = URL_SAFE_NO_PAD
        .decode(payload_part)
        .map_err(|_| invalid_next_batch())?;
    let signature = URL_SAFE_NO_PAD
        .decode(signature_part)
        .map_err(|_| invalid_next_batch())?;

    let Some(&version) = payload.first() else {
        return Err(invalid_next_batch());
    };
    if version != NEXT_BATCH_VERSION {
        return Err(invalid_next_batch());
    }
    let Some(expires_bytes) = payload.get(1..1 + size_of::<u64>()) else {
        return Err(invalid_next_batch());
    };
    let expires_at_ms = u64::from_be_bytes(
        expires_bytes
            .try_into()
            .map_err(|_| invalid_next_batch())?,
    );

    let message = next_batch_signing_input_bound(
        user_id,
        search_term,
        filter,
        effective_rooms,
        &payload,
    );
    verify_canonical_json_bytes(
        &SigningKeyAlgorithm::Ed25519,
        &services().globals.keypair().public_key(),
        &signature,
        &message,
    )
    .map_err(|_| invalid_next_batch())?;

    if expires_at_ms <= now_unix_ms() {
        return Err(invalid_next_batch());
    }

    let event_id = std::str::from_utf8(&payload[1 + size_of::<u64>()..])
        .ok()
        .and_then(|s| ruma::EventId::parse(s).ok())
        .ok_or_else(invalid_next_batch)?;

    Ok(event_id.to_owned())
}

/// 兼容旧测试签名的过滤器上下文编码（不含有效房间范围）。
#[cfg(test)]
#[allow(dead_code)]
fn next_batch_filter_context(filter: &RoomEventFilter) -> Vec<u8> {
    let canonical = ruma::canonical_json::to_canonical_value(filter)
        .expect("RoomEventFilter always serializes to canonical JSON");
    serde_json::to_vec(&canonical).expect("canonical JSON value always serializes")
}

/// 兼容旧测试签名的签名输入构造。
#[cfg(test)]
#[allow(dead_code)]
fn next_batch_signing_input(
    user_id: &UserId,
    search_term: &str,
    filter: &RoomEventFilter,
    payload: &[u8],
) -> Vec<u8> {
    let parsed = parse_search_filter_from_typed(filter).expect("valid typed search filter");
    let rooms = typed_filter_effective_rooms(user_id, filter).expect("rooms lookup");
    next_batch_signing_input_bound(user_id, search_term, &parsed, &rooms, payload)
}

/// 兼容旧测试签名的游标编码。
#[cfg(test)]
#[allow(dead_code)]
fn encode_next_batch_with_expiry(
    user_id: &UserId,
    search_term: &str,
    filter: &RoomEventFilter,
    after_event_id: &OwnedEventId,
    expires_at_ms: u64,
) -> String {
    let parsed = parse_search_filter_from_typed(filter).expect("valid typed search filter");
    let rooms = typed_filter_effective_rooms(user_id, filter).expect("rooms lookup");
    encode_next_batch_with_expiry_bound(
        user_id,
        search_term,
        &parsed,
        &rooms,
        after_event_id,
        expires_at_ms,
    )
}

/// 兼容旧测试签名的游标编码。
#[cfg(test)]
#[allow(dead_code)]
fn encode_next_batch(
    user_id: &UserId,
    search_term: &str,
    filter: &RoomEventFilter,
    after_event_id: &OwnedEventId,
) -> String {
    let parsed = parse_search_filter_from_typed(filter).expect("valid typed search filter");
    let rooms = typed_filter_effective_rooms(user_id, filter).expect("rooms lookup");
    encode_next_batch_bound(user_id, search_term, &parsed, &rooms, after_event_id)
}

/// 兼容旧测试签名的游标解析。
#[cfg(test)]
#[allow(dead_code)]
fn decode_next_batch(
    user_id: &UserId,
    search_term: &str,
    filter: &RoomEventFilter,
    token: &str,
) -> Result<OwnedEventId> {
    let parsed = parse_search_filter_from_typed(filter)?;
    let rooms = typed_filter_effective_rooms(user_id, filter)?;
    decode_next_batch_bound(user_id, search_term, &parsed, &rooms, token)
}

/// 按 typed filter 计算与 `/search` 一致的有效搜索房间集合。
#[allow(dead_code)]
fn typed_filter_effective_rooms(
    user_id: &UserId,
    filter: &RoomEventFilter,
) -> Result<Vec<OwnedRoomId>> {
    let room_ids: Vec<OwnedRoomId> = filter.rooms.clone().unwrap_or_else(|| {
        services()
            .rooms
            .state_cache
            .rooms_joined(user_id)
            .filter_map(|room_id| room_id.ok())
            .collect()
    });
    Ok(room_ids
        .into_iter()
        .filter(|room_id| {
            !filter
                .not_rooms
                .iter()
                .any(|excluded| excluded == room_id)
        })
        .collect())
}

/// 从多个房间的有序（按 pdu_id 降序）迭代器中取出当前最大的 pdu_id。
fn next_merged_pdu_id<'a>(
    streams: &mut [Peekable<Box<dyn Iterator<Item = Vec<u8>> + 'a>>],
) -> Option<Vec<u8>> {
    let mut best: Option<(usize, Vec<u8>)> = None;
    for (index, stream) in streams.iter_mut().enumerate() {
        if let Some(next) = stream.peek() {
            if best
                .as_ref()
                .is_none_or(|(_, best_id)| next > best_id)
            {
                best = Some((index, next.clone()));
            }
        }
    }
    let (index, _) = best?;
    streams[index].next()
}

/// 加载候选 PDU 并在分页前完成脱敏与历史可见性过滤。
///
/// 任何加载错误都按不可见处理（fail closed）；该函数不会返回用户无权查看的事件。
fn load_visible_pdu(user_id: &UserId, pdu_id: &[u8]) -> Option<PduEvent> {
    let pdu = services()
        .rooms
        .timeline
        .get_pdu_from_id(pdu_id)
        .ok()??;

    if pdu.is_redacted() {
        return None;
    }

    if !services()
        .rooms
        .state_accessor
        .user_can_see_event(user_id, &pdu.room_id(), &pdu.event_id)
        .unwrap_or(false)
    {
        return None;
    }

    Some(pdu)
}

/// # `POST /_matrix/client/r0/search`
///
/// Searches rooms for messages.
///
/// - Only searches rooms the user is currently joined to.
/// - Results are filtered by history visibility, redaction and the request filter
///   before pagination and counting, so a page never skips or duplicates visible
///   results because invisible or non-matching candidates were filtered out after
///   slicing.
/// - Supported filter fields: `rooms`, `not_rooms`, `limit`, `senders`,
///   `not_senders`, extension `sender`, `types`, `not_types`, extension
///   `msgtypes`/`not_msgtypes`, extension `origin_server_ts` (`from`/`to`
///   inclusive milliseconds) and `contains_url`.
/// - `count` is the number of visible results matching the active filter found
///   within the bounded candidate scan (`SEARCH_SCAN_CANDIDATE_LIMIT`). It is
///   exact when the scan completes before reaching the limit; once the limit is
///   reached it may be lower than the true total (but is never lower than the
///   returned page size), so clients must treat it as approximate rather than an
///   exact total.
/// - The scan is hard-capped at `SEARCH_SCAN_CANDIDATE_LIMIT` candidates per
///   request; if the limit is reached before the current page and `next_batch`
///   can be determined safely, the request returns an explicit `InvalidParam`
///   error instead of silently truncating results.
/// - `next_batch` is an opaque, server-signed, short-lived cursor bound to the
///   user, search term, normalized filter (including extensions) and effective
///   visible room set; it is only returned when at least one more visible result
///   exists.
pub async fn search_events_route(
    body: Ruma<search_events::v3::Request>,
) -> Result<search_events::v3::Response> {
    search_events_route_with_scan_limit(body, SEARCH_SCAN_CANDIDATE_LIMIT).await
}

/// `/search` 核心实现；扫描上限参数化以便测试硬上限行为。
async fn search_events_route_with_scan_limit(
    body: Ruma<search_events::v3::Request>,
    scan_candidate_limit: usize,
) -> Result<search_events::v3::Response> {
    let sender_user = &body.sender.user_id;

    let Some(search_criteria) = body.search_categories.room_events.as_ref() else {
        return Err(invalid_filter(
            "Missing search_categories.room_events in search request.",
        ));
    };
    let typed_filter = &search_criteria.filter;
    let search_term = &search_criteria.search_term;
    validate_search_term(search_term)?;

    // 优先从原始 JSON 解析扩展过滤器；未携带原始 JSON 时回退到 typed filter。
    let search_filter = match body.json_body.as_ref() {
        Some(json_body) => {
            let body_value = serde_json::to_value(json_body)
                .map_err(|_| invalid_filter(INVALID_FILTER_OBJECT_MESSAGE))?;
            match search_filter_value_from_json(&body_value)? {
                Some(raw_filter) => {
                    parse_search_filter_from_value(raw_filter, Some(typed_filter))?
                }
                None => parse_search_filter_from_typed(typed_filter)?,
            }
        }
        None => parse_search_filter_from_typed(typed_filter)?,
    };

    let room_ids = search_filter.rooms.clone().unwrap_or_else(|| {
        services()
            .rooms
            .state_cache
            .rooms_joined(sender_user)
            .filter_map(|r| r.ok())
            .collect()
    });

    // 先应用 `not_rooms` 得到本次搜索真正使用的房间集合，再做“只搜索当前已加入
    // 房间”的权限检查。被 `not_rooms` 排除的未加入房间不会参与搜索，因此不应
    // 导致整个请求 Forbidden；去重同时保持原有顺序。
    let mut effective_room_ids = Vec::new();
    for room_id in room_ids {
        if search_filter
            .not_rooms
            .iter()
            .any(|excluded| excluded == &room_id)
        {
            continue;
        }
        if !effective_room_ids.contains(&room_id) {
            effective_room_ids.push(room_id);
        }
    }
    for room_id in &effective_room_ids {
        if !services()
            .rooms
            .state_cache
            .is_joined(sender_user, room_id)?
        {
            return Err(Error::BadRequest(
                ErrorKind::Forbidden,
                "You don't have permission to view this room.",
            ));
        }
    }

    // Use limit or else 10, with maximum 100
    let limit = search_filter
        .limit
        .map_or(DEFAULT_SEARCH_LIMIT, |limit| {
            usize::try_from(limit)
                .unwrap_or(MAX_SEARCH_LIMIT)
                .min(MAX_SEARCH_LIMIT)
        });

    let cursor_event_id = body
        .next_batch
        .as_deref()
        .map(|token| {
            decode_next_batch_bound(
                sender_user,
                search_term,
                &search_filter,
                &effective_room_ids,
                token,
            )
        })
        .transpose()?;

    let after_pdu_id = match cursor_event_id {
        Some(event_id) => {
            let pdu_id = services()
                .rooms
                .timeline
                .get_pdu_id(&event_id)?
                .ok_or_else(invalid_next_batch)?;
            let pdu = services()
                .rooms
                .timeline
                .get_pdu_from_id(&pdu_id)?
                .ok_or_else(invalid_next_batch)?;
            let pdu_room_id = pdu.room_id();
            if !effective_room_ids
                .iter()
                .any(|room_id| room_id.as_str() == pdu_room_id.as_str())
            {
                return Err(invalid_next_batch());
            }
            Some(pdu_id)
        }
        None => None,
    };

    let search_service: &'static _ = &services().rooms.search;
    let mut searches: Vec<Peekable<Box<dyn Iterator<Item = Vec<u8>> + 'static>>> = Vec::new();
    for room_id in &effective_room_ids {
        if let Some((search, _words)) = search_service.search_pdus(room_id, search_term)? {
            let search: Box<dyn Iterator<Item = Vec<u8>> + 'static> = Box::new(search);
            searches.push(search.peekable());
        }
    }

    let mut results = Vec::new();
    let mut total_visible: u32 = 0;
    let mut candidates_scanned: usize = 0;
    let mut count_capped = false;
    let mut next_visible_found = false;
    let mut last_returned_event_id: Option<OwnedEventId> = None;

    while let Some(pdu_id) = next_merged_pdu_id(&mut searches) {
        // 还有未处理的候选，但已达到单请求硬上限。若当前页与 next_batch 语义
        // 尚未确定，返回明确错误，避免静默漏结果或返回错误游标。
        if candidates_scanned >= scan_candidate_limit {
            return Err(search_scan_limit_exceeded());
        }
        candidates_scanned += 1;

        let Some(pdu) = load_visible_pdu(sender_user, &pdu_id)
            .filter(|pdu| search_filter.matches(pdu))
        else {
            if !count_capped && candidates_scanned >= scan_candidate_limit {
                count_capped = true;
            }
            let page_done = limit == 0 || next_visible_found;
            if page_done && count_capped {
                break;
            }
            continue;
        };

        if !count_capped {
            total_visible = total_visible.saturating_add(1);
            if candidates_scanned >= scan_candidate_limit {
                count_capped = true;
            }
        }

        // 游标指向上一页最后一条可见结果；严格小于该位置的候选才属于后续页。
        let past_cursor = after_pdu_id
            .as_ref()
            .is_none_or(|cursor| pdu_id.as_slice() < cursor.as_slice());
        if past_cursor {
            if limit > 0 && results.len() < limit {
                last_returned_event_id = Some(pdu.event_id.clone());
                results.push(pdu);
            } else if limit > 0 {
                // 只需要确认下一页至少还有一条可见结果，不把它泄露到当前页。
                next_visible_found = true;
            }
        }

        // limit == 0 时不返回结果也不返回 next_batch，避免生成无法前进的游标；
        // 仍继续计数到计数上限或结果耗尽。
        let page_done = limit == 0 || next_visible_found;
        if page_done && count_capped {
            break;
        }
    }

    let next_batch = if limit > 0 && next_visible_found {
        last_returned_event_id.as_ref().map(|event_id| {
            encode_next_batch_bound(
                sender_user,
                search_term,
                &search_filter,
                &effective_room_ids,
                event_id,
            )
        })
    } else {
        None
    };

    // `count` 为近似总数：未触发候选扫描上限时是精确值；触发上限时只统计已检查
    // 候选，可能小于真实总数，但至少不小于本页返回结果数。
    let count = total_visible.max(results.len() as u32);

    let results = results
        .into_iter()
        .map(|pdu| SearchResult {
            context: EventContextResult {
                end: None,
                events_after: Vec::new(),
                events_before: Vec::new(),
                profile_info: BTreeMap::new(),
                start: None,
            },
            rank: None,
            result: Some(pdu.to_room_event()),
        })
        .collect();

    Ok(search_events::v3::Response::new(ResultCategories {
        room_events: ResultRoomEvents {
            count: Some(count.into()), // 近似总数；超过计数扫描上限时可能小于实际值
            groups: ResultGroupMapsByGroupingKey::new(), // TODO
            next_batch,
            results,
            state: BTreeMap::new(), // TODO
            highlights: search_criteria
                .search_term
                .split_terminator(|c: char| !c.is_alphanumeric())
                .map(str::to_lowercase)
                .collect(),
        },
    }))
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use std::{
        collections::HashSet,
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering},
        },
    };

    use ruma::{
        EventId, OwnedEventId, OwnedRoomId, RoomId, UInt, events::{StateEventType, TimelineEventType},
        room_id, uint, user_id,
    };
    use serde_json::{Value, json};
    use tracing_subscriber::fmt::format::FmtSpan;

    use super::*;
    use crate::{
        api::UserOrAppserviceInfo,
        service::{pdu::EventHash, rooms::state_compressor::CompressedStateEvent},
        test_utils::ensure_test_services,
        utils,
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

    fn unique_event_id() -> OwnedEventId {
        let sequence = TEST_SEQ.fetch_add(1, Ordering::SeqCst);
        EventId::parse(format!("$search-test-{sequence}:example.org"))
            .expect("valid event id")
            .to_owned()
    }

    fn sender(user_id: &UserId) -> UserOrAppserviceInfo {
        UserOrAppserviceInfo {
            user_id: user_id.to_owned(),
            device_id: None,
            appservice_info: None,
        }
    }

    struct InsertedPdu {
        event_id: OwnedEventId,
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_pdu(
        room_id: &RoomId,
        shortroomid: u64,
        sender_user: &UserId,
        kind: TimelineEventType,
        state_key: Option<&str>,
        content: Value,
        body: Option<&str>,
        redacted: bool,
    ) -> InsertedPdu {
        insert_pdu_with_ts(
            room_id,
            shortroomid,
            sender_user,
            kind,
            state_key,
            content,
            body,
            redacted,
            uint!(1),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_pdu_with_ts(
        room_id: &RoomId,
        shortroomid: u64,
        sender_user: &UserId,
        kind: TimelineEventType,
        state_key: Option<&str>,
        content: Value,
        body: Option<&str>,
        redacted: bool,
        origin_server_ts: UInt,
    ) -> InsertedPdu {
        let event_id = unique_event_id();
        let count = services().globals.next_count().unwrap();
        let mut pdu_id = shortroomid.to_be_bytes().to_vec();
        pdu_id.extend_from_slice(&count.to_be_bytes());

        let unsigned = redacted.then(|| {
            serde_json::value::to_raw_value(&json!({
                "redacted_because": {
                    "event_id": "$redaction:example.org",
                    "sender": sender_user,
                    "type": "m.room.redaction",
                    "content": {},
                    "room_id": room_id,
                }
            }))
            .unwrap()
        });

        let pdu = PduEvent {
            event_id: event_id.clone(),
            room_id: Some(room_id.to_owned()),
            sender: sender_user.to_owned(),
            origin_server_ts,
            kind,
            content: serde_json::value::to_raw_value(&content).unwrap(),
            state_key: state_key.map(str::to_owned),
            prev_events: Vec::new(),
            depth: uint!(1),
            auth_events: Vec::new(),
            redacts: None,
            unsigned,
            hashes: EventHash {
                sha256: "test-hash".to_owned(),
            },
            signatures: None,
        };
        let pdu_json = utils::to_canonical_object(&pdu).unwrap();
        services()
            .rooms
            .timeline
            .db
            .append_pdu(&pdu_id, &pdu, &pdu_json, count)
            .unwrap();

        if let Some(body) = body {
            services()
                .rooms
                .search
                .index_pdu(shortroomid, &pdu_id, body)
                .unwrap();
        }

        InsertedPdu { event_id }
    }

    fn insert_state_pdu(
        room_id: &RoomId,
        shortroomid: u64,
        sender_user: &UserId,
        kind: TimelineEventType,
        state_key: &str,
        content: Value,
    ) -> OwnedEventId {
        insert_pdu(
            room_id,
            shortroomid,
            sender_user,
            kind,
            Some(state_key),
            content,
            None,
            false,
        )
        .event_id
    }

    fn create_state_hash(compressed: Vec<CompressedStateEvent>) -> u64 {
        let shortstatehash = services().globals.next_count().unwrap();
        let added: HashSet<CompressedStateEvent> = compressed.into_iter().collect();
        services()
            .rooms
            .state_compressor
            .save_state_from_diff(
                shortstatehash,
                Arc::new(added),
                Arc::new(HashSet::new()),
                1_000_000,
                Vec::new(),
            )
            .unwrap();
        shortstatehash
    }

    fn visibility_state(
        room_id: &RoomId,
        shortroomid: u64,
        sender_user: &UserId,
        user: &UserId,
        history_visibility: &str,
        user_joined_in_state: bool,
    ) -> u64 {
        let visibility_event = insert_state_pdu(
            room_id,
            shortroomid,
            sender_user,
            TimelineEventType::RoomHistoryVisibility,
            "",
            json!({ "history_visibility": history_visibility }),
        );
        let visibility_key = services()
            .rooms
            .short
            .get_or_create_shortstatekey(&StateEventType::RoomHistoryVisibility, "")
            .unwrap();
        let mut compressed = vec![services()
            .rooms
            .state_compressor
            .compress_state_event(visibility_key, &visibility_event)
            .unwrap()];

        if user_joined_in_state {
            let member_event = insert_state_pdu(
                room_id,
                shortroomid,
                sender_user,
                TimelineEventType::RoomMember,
                user.as_str(),
                json!({ "membership": "join" }),
            );
            let member_key = services()
                .rooms
                .short
                .get_or_create_shortstatekey(&StateEventType::RoomMember, user.as_str())
                .unwrap();
            compressed.push(
                services()
                    .rooms
                    .state_compressor
                    .compress_state_event(member_key, &member_event)
                    .unwrap(),
            );
        }

        create_state_hash(compressed)
    }

    fn setup_joined_room(room_id: &RoomId, user: &UserId) -> u64 {
        let shortroomid = services()
            .rooms
            .short
            .get_or_create_shortroomid(room_id)
            .unwrap();
        services()
            .rooms
            .state_cache
            .db
            .mark_as_joined(user, room_id)
            .unwrap();
        shortroomid
    }

    fn set_pdu_state(event_id: &OwnedEventId, state_hash: u64) {
        let shorteventid = services()
            .rooms
            .short
            .get_or_create_shorteventid(event_id)
            .unwrap();
        services()
            .rooms
            .state
            .db
            .set_event_state(shorteventid, state_hash)
            .unwrap();
    }

    fn insert_message(
        room_id: &RoomId,
        shortroomid: u64,
        sender_user: &UserId,
        body: &str,
        state_hash: Option<u64>,
        redacted: bool,
    ) -> InsertedPdu {
        let inserted = insert_pdu(
            room_id,
            shortroomid,
            sender_user,
            TimelineEventType::RoomMessage,
            None,
            json!({ "msgtype": "m.text", "body": body }),
            Some(body),
            redacted,
        );

        if let Some(state_hash) = state_hash {
            set_pdu_state(&inserted.event_id, state_hash);
        }

        inserted
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_message_with(
        room_id: &RoomId,
        shortroomid: u64,
        sender_user: &UserId,
        msgtype: &str,
        body: &str,
        origin_server_ts: u64,
        state_hash: Option<u64>,
        redacted: bool,
    ) -> InsertedPdu {
        let inserted = insert_pdu_with_ts(
            room_id,
            shortroomid,
            sender_user,
            TimelineEventType::RoomMessage,
            None,
            json!({ "msgtype": msgtype, "body": body }),
            Some(body),
            redacted,
            UInt::try_from(origin_server_ts).unwrap(),
        );

        if let Some(state_hash) = state_hash {
            set_pdu_state(&inserted.event_id, state_hash);
        }

        inserted
    }

    /// 构造带原始 JSON 请求体的搜索请求，模拟真实 HTTP 请求中的扩展过滤器。
    fn with_raw_filter(
        mut request: Ruma<search_events::v3::Request>,
        filter: Value,
    ) -> Ruma<search_events::v3::Request> {
        let search_term = request
            .body
            .search_categories
            .room_events
            .as_ref()
            .unwrap()
            .search_term
            .clone();
        let body_json = json!({
            "search_categories": {
                "room_events": {
                    "search_term": search_term,
                    "filter": filter,
                }
            }
        });
        let json_body: ruma::CanonicalJsonValue = serde_json::from_value(body_json).unwrap();
        request.json_body = Some(json_body);
        request
    }

    fn search_request(
        user_id: &UserId,
        search_term: &str,
        limit: u64,
        rooms: Option<Vec<OwnedRoomId>>,
        next_batch: Option<String>,
    ) -> Ruma<search_events::v3::Request> {
        let mut criteria = search_events::v3::Criteria::new(search_term.to_owned());
        criteria.filter.limit = Some(UInt::try_from(limit).unwrap());
        criteria.filter.rooms = rooms;

        let mut categories = search_events::v3::Categories::new();
        categories.room_events = Some(criteria);

        let mut request = search_events::v3::Request::new(categories);
        request.next_batch = next_batch;

        Ruma {
            body: request,
            sender: sender(user_id),
            json_body: None,
        }
    }

    fn response_event_ids(response: &search_events::v3::Response) -> Vec<String> {
        response
            .search_categories
            .room_events
            .results
            .iter()
            .map(|result| {
                let raw = result.result.as_ref().expect("result should have an event");
                let value: Value = serde_json::from_str(raw.json().get()).unwrap();
                value["event_id"].as_str().unwrap().to_owned()
            })
            .collect()
    }

    #[tokio::test]
    async fn search_filters_history_visibility_before_pagination() {
        ensure_test_services().await;

        let room = room_id!("!search-page-history:example.org").to_owned();
        let alice = user_id!("@search-page-alice:example.org").to_owned();
        let bob = user_id!("@search-page-bob:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        setup_joined_room(&room, &bob);

        // 用户当前已加入房间，但旧事件发生在其加入之前（joined 可见性下不可见）。
        let state_before_join =
            visibility_state(&room, shortroomid, &alice, &alice, "joined", false);
        let state_after_join =
            visibility_state(&room, shortroomid, &alice, &alice, "joined", true);

        let hidden_old = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle hidden old",
            Some(state_before_join),
            false,
        );
        let visible_1 = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle visible one",
            Some(state_after_join),
            false,
        );
        let hidden_mid_1 = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle hidden mid one",
            Some(state_before_join),
            false,
        );
        let visible_2 = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle visible two",
            Some(state_after_join),
            false,
        );
        let hidden_mid_2 = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle hidden mid two",
            Some(state_before_join),
            false,
        );
        let visible_3 = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle visible three",
            Some(state_after_join),
            false,
        );
        let visible_4 = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle visible four",
            Some(state_after_join),
            false,
        );
        let redacted = insert_message(
            &room,
            shortroomid,
            &alice,
            "needle redacted",
            Some(state_after_join),
            true,
        );

        // 第一页：最新的 redacted 和中间不可见事件都在分页前被过滤，不能占用 limit。
        let page1 = search_events_route(search_request(&alice, "needle", 2, None, None))
            .await
            .unwrap();
        let room_events_1 = &page1.search_categories.room_events;
        assert_eq!(
            response_event_ids(&page1),
            vec![
                visible_4.event_id.to_string(),
                visible_3.event_id.to_string(),
            ]
        );
        assert_eq!(room_events_1.count, Some(4_u32.into()));
        let next_batch = room_events_1
            .next_batch
            .clone()
            .expect("还有下一页时应返回 next_batch");

        // 游标应为不透明、不可直接伪造的字符串，且不包含搜索词或内部偏移。
        assert!(next_batch.parse::<u64>().is_err());
        assert!(!next_batch.contains("needle"));
        assert!(next_batch.contains('.'));

        // 第二页：跳过中间不可见事件，不重复也不遗漏。
        let page2 = search_events_route(search_request(
            &alice,
            "needle",
            2,
            None,
            Some(next_batch.clone()),
        ))
        .await
        .unwrap();
        let room_events_2 = &page2.search_categories.room_events;
        assert_eq!(
            response_event_ids(&page2),
            vec![
                visible_2.event_id.to_string(),
                visible_1.event_id.to_string(),
            ]
        );
        assert_eq!(room_events_2.count, Some(4_u32.into()));
        assert!(
            room_events_2.next_batch.is_none(),
            "最后一页不应返回 next_batch"
        );

        // 权限/历史不可见事件和已脱敏事件不能泄露到结果或 count 中。
        let all_returned = response_event_ids(&page1)
            .into_iter()
            .chain(response_event_ids(&page2))
            .collect::<Vec<_>>();
        for hidden in [
            &hidden_old,
            &hidden_mid_1,
            &hidden_mid_2,
            &redacted,
        ] {
            assert!(!all_returned.contains(&hidden.event_id.to_string()));
        }

        // 游标指向最后一条可见事件时，后面只剩不可见候选：返回空页、无 next_batch，count 仍正确。
        let same_filter = search_request(&alice, "needle", 2, None, None)
            .body
            .search_categories
            .room_events
            .as_ref()
            .unwrap()
            .filter
            .clone();
        let same_filter = parse_search_filter_from_typed(&same_filter).unwrap();
        let effective_rooms = vec![room.clone()];
        let after_last_token = encode_next_batch_bound(
            &alice,
            "needle",
            &same_filter,
            &effective_rooms,
            &visible_1.event_id,
        );
        let page3 = search_events_route(search_request(
            &alice,
            "needle",
            2,
            None,
            Some(after_last_token),
        ))
        .await
        .unwrap();
        assert!(response_event_ids(&page3).is_empty());
        assert!(page3.search_categories.room_events.next_batch.is_none());
        assert_eq!(
            page3.search_categories.room_events.count,
            Some(4_u32.into())
        );

        // 非法、旧格式、篡改、跨用户与跨查询的 next_batch 都返回清晰的 InvalidParam。
        let (payload_part, signature_part) = next_batch.split_once('.').unwrap();
        let mut signature_bytes = signature_part.as_bytes().to_vec();
        signature_bytes[0] = if signature_bytes[0] == b'A' { b'B' } else { b'A' };
        let tampered = format!(
            "{payload_part}.{}",
            String::from_utf8(signature_bytes).unwrap()
        );

        for invalid in [
            "2".to_owned(),
            "not-a-token".to_owned(),
            String::new(),
            tampered,
            format!("{next_batch}.extra"),
        ] {
            let result = search_events_route(search_request(
                &alice,
                "needle",
                2,
                None,
                Some(invalid),
            ))
            .await;
            match result {
                Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
                other => panic!("非法 next_batch 应返回 InvalidParam，实际为 {other:?}"),
            }
        }

        let wrong_query = search_events_route(search_request(
            &alice,
            "different",
            2,
            None,
            Some(next_batch.clone()),
        ))
        .await;
        match wrong_query {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("跨查询 next_batch 应被拒绝，实际为 {other:?}"),
        }

        // 签名绑定 rooms/filter：修改房间列表或 filter 字段后旧 token 失效。
        let changed_rooms = search_events_route(search_request(
            &alice,
            "needle",
            2,
            Some(vec![room.clone()]),
            Some(next_batch.clone()),
        ))
        .await;
        match changed_rooms {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("修改 rooms 后 next_batch 应被拒绝，实际为 {other:?}"),
        }

        let mut changed_filter = search_request(
            &alice,
            "needle",
            2,
            None,
            Some(next_batch.clone()),
        );
        changed_filter
            .body
            .search_categories
            .room_events
            .as_mut()
            .unwrap()
            .filter
            .senders = Some(vec![alice.clone()]);
        match search_events_route(changed_filter).await {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("修改 filter 后 next_batch 应被拒绝，实际为 {other:?}"),
        }

        // 过期 token（签名仍有效但 expires_at 已过）返回既有无效 next_batch 错误。
        let expired_token = encode_next_batch_with_expiry_bound(
            &alice,
            "needle",
            &same_filter,
            &effective_rooms,
            &visible_1.event_id,
            now_unix_ms().saturating_sub(1),
        );
        match search_events_route(search_request(
            &alice,
            "needle",
            2,
            None,
            Some(expired_token),
        ))
        .await
        {
            Err(Error::BadRequest(ErrorKind::InvalidParam, INVALID_NEXT_BATCH_MESSAGE)) => {}
            other => panic!("过期 next_batch 应返回无效 token 错误，实际为 {other:?}"),
        }

        let other_user = search_events_route(search_request(
            &bob,
            "needle",
            2,
            None,
            Some(next_batch),
        ))
        .await;
        match other_user {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("跨用户 next_batch 应被拒绝，实际为 {other:?}"),
        }
    }

    #[tokio::test]
    async fn search_keeps_joined_room_visibility_policy() {
        ensure_test_services().await;

        let room = room_id!("!search-world-readable:example.org").to_owned();
        let alice = user_id!("@search-world-alice:example.org").to_owned();
        let shortroomid = services()
            .rooms
            .short
            .get_or_create_shortroomid(&room)
            .unwrap();

        // 即使房间为 world_readable，当前策略也只搜索用户已加入的房间。
        let world_readable_state =
            visibility_state(&room, shortroomid, &alice, &alice, "world_readable", false);
        let message = insert_message(
            &room,
            shortroomid,
            &alice,
            "worldneedle secret",
            Some(world_readable_state),
            false,
        );

        let unfiltered = search_events_route(search_request(&alice, "worldneedle", 10, None, None))
            .await
            .unwrap();
        assert!(response_event_ids(&unfiltered).is_empty());
        assert_eq!(
            unfiltered.search_categories.room_events.count,
            Some(0_u32.into())
        );
        assert!(unfiltered.search_categories.room_events.next_batch.is_none());

        let explicit = search_events_route(search_request(
            &alice,
            "worldneedle",
            10,
            Some(vec![room.clone()]),
            None,
        ))
        .await;
        match explicit {
            Err(Error::BadRequest(ErrorKind::Forbidden, _)) => {}
            other => panic!("未加入房间应返回 Forbidden，实际为 {other:?}"),
        }
        assert!(!response_event_ids(&unfiltered).contains(&message.event_id.to_string()));
    }

    #[tokio::test]
    async fn search_multi_room_multi_word_pagination_has_no_duplicates_or_gaps() {
        ensure_test_services().await;

        let room_a = room_id!("!search-multi-a:example.org").to_owned();
        let room_b = room_id!("!search-multi-b:example.org").to_owned();
        let alice = user_id!("@search-multi-alice:example.org").to_owned();
        let short_a = setup_joined_room(&room_a, &alice);
        let short_b = setup_joined_room(&room_b, &alice);

        let state_a = visibility_state(&room_a, short_a, &alice, &alice, "shared", true);
        let state_b = visibility_state(&room_b, short_b, &alice, &alice, "shared", true);

        let a_both_1 = insert_message(
            &room_a,
            short_a,
            &alice,
            "alpha beta",
            Some(state_a),
            false,
        );
        let a_alpha_only = insert_message(
            &room_a,
            short_a,
            &alice,
            "alpha only",
            Some(state_a),
            false,
        );
        let _a_beta_only =
            insert_message(&room_a, short_a, &alice, "beta only", Some(state_a), false);
        let a_both_2 = insert_message(
            &room_a,
            short_a,
            &alice,
            "alpha beta gamma",
            Some(state_a),
            false,
        );
        let b_both_1 = insert_message(
            &room_b,
            short_b,
            &alice,
            "alpha beta",
            Some(state_b),
            false,
        );
        let b_both_2 = insert_message(
            &room_b,
            short_b,
            &alice,
            "beta alpha",
            Some(state_b),
            false,
        );

        let mut collected = Vec::new();
        let mut next_batch = None;
        let mut pages = 0;
        loop {
            pages += 1;
            assert!(pages <= 5, "分页未能终止");
            let response = search_events_route(search_request(
                &alice,
                "alpha beta",
                2,
                None,
                next_batch.clone(),
            ))
            .await
            .unwrap();
            let room_events = &response.search_categories.room_events;
            assert_eq!(room_events.count, Some(4_u32.into()));
            assert!(room_events.results.len() <= 2);
            collected.extend(response_event_ids(&response));
            next_batch = room_events.next_batch.clone();
            if next_batch.is_none() {
                break;
            }
        }

        let expected = [
            a_both_1.event_id.to_string(),
            a_both_2.event_id.to_string(),
            b_both_1.event_id.to_string(),
            b_both_2.event_id.to_string(),
        ];
        collected.sort();
        let mut expected_sorted = expected.to_vec();
        expected_sorted.sort();
        assert_eq!(collected, expected_sorted);
        assert!(!collected.contains(&a_alpha_only.event_id.to_string()));

        // 单词查询回归：返回两个房间包含 alpha 的 5 条事件（不含仅 beta 的事件）。
        let single = search_events_route(search_request(&alice, "alpha", 100, None, None))
            .await
            .unwrap();
        let mut single_ids = response_event_ids(&single);
        single_ids.sort();
        let mut expected_alpha = vec![
            a_both_1.event_id.to_string(),
            a_alpha_only.event_id.to_string(),
            a_both_2.event_id.to_string(),
            b_both_1.event_id.to_string(),
            b_both_2.event_id.to_string(),
        ];
        expected_alpha.sort();
        assert_eq!(single_ids, expected_alpha);
        assert_eq!(
            single.search_categories.room_events.count,
            Some(5_u32.into())
        );
    }

    #[tokio::test]
    async fn search_query_limits_and_zero_limit_do_not_panic() {
        ensure_test_services().await;

        let room = room_id!("!search-limits:example.org").to_owned();
        let alice = user_id!("@search-limits-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);
        let _message =
            insert_message(&room, shortroomid, &alice, "limitneedle", Some(state), false);

        let too_long = "a".repeat(MAX_SEARCH_TERM_BYTES + 1);
        match search_events_route(search_request(&alice, &too_long, 10, None, None)).await {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("过长搜索词应返回 InvalidParam，实际为 {other:?}"),
        }

        let too_many_tokens = (0..=MAX_SEARCH_TOKENS)
            .map(|index| format!("word{index}"))
            .collect::<Vec<_>>()
            .join(" ");
        match search_events_route(search_request(
            &alice,
            &too_many_tokens,
            10,
            None,
            None,
        ))
        .await
        {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("过多搜索词应返回 InvalidParam，实际为 {other:?}"),
        }

        let zero_limit =
            search_events_route(search_request(&alice, "limitneedle", 0, None, None))
                .await
                .unwrap();
        assert!(zero_limit.search_categories.room_events.results.is_empty());
        assert!(zero_limit.search_categories.room_events.next_batch.is_none());
    }

    #[tokio::test]
    async fn search_scan_limit_stops_invisible_candidate_flood_without_leaks() {
        ensure_test_services().await;

        let room = room_id!("!search-scan-hidden:example.org").to_owned();
        let alice = user_id!("@search-scan-hidden-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let hidden_state =
            visibility_state(&room, shortroomid, &alice, &alice, "joined", false);
        let visible_state =
            visibility_state(&room, shortroomid, &alice, &alice, "joined", true);

        let visible = insert_message(
            &room,
            shortroomid,
            &alice,
            "scanneedle visible",
            Some(visible_state),
            false,
        );
        // 较新的 4 条候选都因历史可见性被过滤；倒排索引从新到旧扫描。
        for index in 0..4 {
            insert_message(
                &room,
                shortroomid,
                &alice,
                &format!("scanneedle hidden {index}"),
                Some(hidden_state),
                false,
            );
        }

        let request = search_request(&alice, "scanneedle", 2, None, None);
        match search_events_route_with_scan_limit(request, 3).await {
            Err(Error::BadRequest(ErrorKind::InvalidParam, SEARCH_SCAN_LIMIT_MESSAGE)) => {}
            other => panic!("达到扫描硬上限应返回明确错误，实际为 {other:?}"),
        }

        // 扫描上限足够时仍只返回可见结果，不泄漏被过滤候选。
        let request = search_request(&alice, "scanneedle", 2, None, None);
        let response = search_events_route_with_scan_limit(request, 10)
            .await
            .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![visible.event_id.to_string()]
        );
        assert_eq!(
            response.search_categories.room_events.count,
            Some(1_u32.into())
        );
        assert!(response.search_categories.room_events.next_batch.is_none());
    }

    #[tokio::test]
    async fn search_scan_limit_bounds_pagination_and_preserves_normal_paging() {
        ensure_test_services().await;

        let room = room_id!("!search-scan-paging:example.org").to_owned();
        let alice = user_id!("@search-scan-paging-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);

        let mut inserted = Vec::new();
        for index in 0..6 {
            inserted.push(
                insert_message(
                    &room,
                    shortroomid,
                    &alice,
                    &format!("pagingneedle message {index}"),
                    Some(state),
                    false,
                )
                .event_id
                .to_string(),
            );
        }
        let newest_first: Vec<String> = inserted.into_iter().rev().collect();

        // 扫描上限 4：第一页可以确定 2 条结果和 next_batch，并提前结束计数。
        let page1 = search_events_route_with_scan_limit(
            search_request(&alice, "pagingneedle", 2, None, None),
            4,
        )
        .await
        .unwrap();
        let room_events_1 = &page1.search_categories.room_events;
        assert_eq!(
            response_event_ids(&page1),
            vec![newest_first[0].clone(), newest_first[1].clone()]
        );
        assert!(room_events_1.next_batch.is_some());
        assert_eq!(room_events_1.count, Some(4_u32.into()));

        // 同样上限续页时需要越过游标之前的候选；达到上限仍无法确认下一页则明确报错。
        let token = room_events_1.next_batch.clone().unwrap();
        match search_events_route_with_scan_limit(
            search_request(&alice, "pagingneedle", 2, None, Some(token.clone())),
            4,
        )
        .await
        {
            Err(Error::BadRequest(ErrorKind::InvalidParam, SEARCH_SCAN_LIMIT_MESSAGE)) => {}
            other => panic!("分页扫描达到硬上限应返回明确错误，实际为 {other:?}"),
        }

        // 上限充足时正常翻页，无重复、无遗漏。
        let mut collected = Vec::new();
        let mut next_batch = None;
        for _ in 0..4 {
            let response = search_events_route_with_scan_limit(
                search_request(&alice, "pagingneedle", 2, None, next_batch.clone()),
                10,
            )
            .await
            .unwrap();
            collected.extend(response_event_ids(&response));
            next_batch = response.search_categories.room_events.next_batch.clone();
            if next_batch.is_none() {
                break;
            }
        }
        assert_eq!(collected, newest_first);
    }

    #[derive(Clone)]
    struct BufferWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for BufferWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufferWriter {
        type Writer = BufferWriter;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[tokio::test]
    async fn search_terms_and_bodies_are_not_logged() {
        ensure_test_services().await;

        let room = room_id!("!search-logging:example.org").to_owned();
        let alice = user_id!("@search-logging-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let sentinel = "log-sentinel-secretword";
        let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);
        let _message = insert_message(&room, shortroomid, &alice, sentinel, Some(state), false);

        let buffer = BufferWriter(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_max_level(tracing::Level::TRACE)
            .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            let _ = services()
                .rooms
                .search
                .search_pdus(&room, sentinel)
                .unwrap();
            let dummy_pdu_id = [0_u8; 16];
            services()
                .rooms
                .search
                .index_pdu(shortroomid, &dummy_pdu_id, sentinel)
                .unwrap();
            services()
                .rooms
                .search
                .deindex_pdu(shortroomid, &dummy_pdu_id, sentinel)
                .unwrap();
        });

        let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        assert!(
            !output.contains(sentinel),
            "搜索词/消息体不应写入日志：{output}"
        );
        // 确认确实捕获到了 search 服务的 tracing span，避免测试因未启用日志而空跑。
        assert!(
            output.contains("search_pdus") || output.contains("index_pdu"),
            "未捕获到预期日志：{output}"
        );
    }

    #[tokio::test]
    async fn search_filters_sender_and_event_types() {
        ensure_test_services().await;

        let room = room_id!("!search-filter-sender-types:example.org").to_owned();
        let alice = user_id!("@search-filter-st-alice:example.org").to_owned();
        let bob = user_id!("@search-filter-st-bob:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);

        let alice_text = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.text",
            "senderneedle alice text",
            10,
            Some(state),
            false,
        );
        let bob_text = insert_message_with(
            &room,
            shortroomid,
            &bob,
            "m.text",
            "senderneedle bob text",
            20,
            Some(state),
            false,
        );
        let alice_image = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.image",
            "senderneedle alice image",
            30,
            Some(state),
            false,
        );
        let topic = insert_pdu_with_ts(
            &room,
            shortroomid,
            &alice,
            TimelineEventType::RoomTopic,
            None,
            json!({ "topic": "senderneedle topic" }),
            Some("senderneedle topic"),
            false,
            uint!(40),
        );
        set_pdu_state(&topic.event_id, state);

        // 扩展 sender：精确匹配单个 Matrix 用户 ID。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "senderneedle", 10, None, None),
            json!({ "sender": bob.as_str() }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![bob_text.event_id.to_string()]
        );
        assert_eq!(
            response.search_categories.room_events.count,
            Some(1_u32.into())
        );

        // 保留 typed senders / not_senders。
        let mut typed_senders = search_request(&alice, "senderneedle", 10, None, None);
        typed_senders
            .body
            .search_categories
            .room_events
            .as_mut()
            .unwrap()
            .filter
            .senders = Some(vec![alice.clone()]);
        let response = search_events_route(typed_senders).await.unwrap();
        let mut ids = response_event_ids(&response);
        ids.sort();
        let mut expected = vec![
            alice_text.event_id.to_string(),
            alice_image.event_id.to_string(),
            topic.event_id.to_string(),
        ];
        expected.sort();
        assert_eq!(ids, expected);
        assert_eq!(
            response.search_categories.room_events.count,
            Some(3_u32.into())
        );

        let mut typed_not_senders = search_request(&alice, "senderneedle", 10, None, None);
        typed_not_senders
            .body
            .search_categories
            .room_events
            .as_mut()
            .unwrap()
            .filter
            .not_senders = vec![bob.clone()];
        let response = search_events_route(typed_not_senders).await.unwrap();
        assert_eq!(
            response.search_categories.room_events.count,
            Some(3_u32.into())
        );
        assert!(!response_event_ids(&response).contains(&bob_text.event_id.to_string()));

        // 原始 JSON 的 senders 数组同样生效；与 sender 同时存在时取交集。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "senderneedle", 10, None, None),
            json!({ "senders": [alice.as_str(), bob.as_str()] }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response.search_categories.room_events.count,
            Some(4_u32.into())
        );

        let mut conflicting = search_request(&alice, "senderneedle", 10, None, None);
        conflicting
            .body
            .search_categories
            .room_events
            .as_mut()
            .unwrap()
            .filter
            .senders = Some(vec![alice.clone()]);
        let response = search_events_route(with_raw_filter(
            conflicting,
            json!({ "sender": bob.as_str() }),
        ))
        .await
        .unwrap();
        assert!(response_event_ids(&response).is_empty());
        assert_eq!(
            response.search_categories.room_events.count,
            Some(0_u32.into())
        );

        // 标准 types / not_types（含 `*` 通配符与空数组）。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "senderneedle", 10, None, None),
            json!({ "types": ["m.room.message"] }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response.search_categories.room_events.count,
            Some(3_u32.into())
        );
        assert!(!response_event_ids(&response).contains(&topic.event_id.to_string()));

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "senderneedle", 10, None, None),
            json!({ "not_types": ["m.room.message"] }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![topic.event_id.to_string()]
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "senderneedle", 10, None, None),
            json!({ "types": ["m.room.*"] }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response.search_categories.room_events.count,
            Some(4_u32.into())
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "senderneedle", 10, None, None),
            json!({ "types": [] }),
        ))
        .await
        .unwrap();
        assert!(response_event_ids(&response).is_empty());
        assert_eq!(
            response.search_categories.room_events.count,
            Some(0_u32.into())
        );
    }

    #[tokio::test]
    async fn search_filters_msgtypes() {
        ensure_test_services().await;

        let room = room_id!("!search-filter-msgtypes:example.org").to_owned();
        let alice = user_id!("@search-filter-mt-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);

        let text = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.text",
            "msgtypeneedle text",
            100,
            Some(state),
            false,
        );
        let image = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.image",
            "msgtypeneedle image",
            200,
            Some(state),
            false,
        );
        let file = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.file",
            "msgtypeneedle file",
            300,
            Some(state),
            false,
        );
        let audio = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.audio",
            "msgtypeneedle audio",
            400,
            Some(state),
            false,
        );
        let video = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.video",
            "msgtypeneedle video",
            500,
            Some(state),
            false,
        );
        let topic = insert_pdu_with_ts(
            &room,
            shortroomid,
            &alice,
            TimelineEventType::RoomTopic,
            None,
            json!({ "topic": "msgtypeneedle topic" }),
            Some("msgtypeneedle topic"),
            false,
            uint!(600),
        );
        set_pdu_state(&topic.event_id, state);

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "msgtypeneedle", 10, None, None),
            json!({ "msgtypes": ["m.image", "m.file"] }),
        ))
        .await
        .unwrap();
        let mut ids = response_event_ids(&response);
        ids.sort();
        let mut expected = vec![image.event_id.to_string(), file.event_id.to_string()];
        expected.sort();
        assert_eq!(ids, expected);
        assert_eq!(
            response.search_categories.room_events.count,
            Some(2_u32.into())
        );

        // not_msgtypes 只排除匹配 msgtype 的 m.room.message，不影响非消息事件。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "msgtypeneedle", 10, None, None),
            json!({ "not_msgtypes": ["m.text"] }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response.search_categories.room_events.count,
            Some(5_u32.into())
        );
        let ids = response_event_ids(&response);
        assert!(!ids.contains(&text.event_id.to_string()));
        assert!(ids.contains(&topic.event_id.to_string()));
        assert!(ids.contains(&image.event_id.to_string()));
        assert!(ids.contains(&audio.event_id.to_string()));
        assert!(ids.contains(&video.event_id.to_string()));

        // 通配符与 include/exclude 组合。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "msgtypeneedle", 10, None, None),
            json!({ "msgtypes": ["m.*"] }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response.search_categories.room_events.count,
            Some(5_u32.into())
        );
        assert!(!response_event_ids(&response).contains(&topic.event_id.to_string()));

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "msgtypeneedle", 10, None, None),
            json!({ "msgtypes": ["m.text"], "not_msgtypes": ["m.text"] }),
        ))
        .await
        .unwrap();
        assert!(response_event_ids(&response).is_empty());
        assert_eq!(
            response.search_categories.room_events.count,
            Some(0_u32.into())
        );
    }

    #[tokio::test]
    async fn search_filters_origin_server_ts_and_contains_url() {
        ensure_test_services().await;

        let room = room_id!("!search-filter-ts-url:example.org").to_owned();
        let alice = user_id!("@search-filter-ts-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);

        let early = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.text",
            "tsneedle early",
            100,
            Some(state),
            false,
        );
        let mid = insert_pdu_with_ts(
            &room,
            shortroomid,
            &alice,
            TimelineEventType::RoomMessage,
            None,
            json!({
                "msgtype": "m.text",
                "body": "tsneedle mid",
                "url": "https://example.org/a",
            }),
            Some("tsneedle mid"),
            false,
            uint!(200),
        );
        set_pdu_state(&mid.event_id, state);
        let late = insert_pdu_with_ts(
            &room,
            shortroomid,
            &alice,
            TimelineEventType::RoomMessage,
            None,
            json!({
                "msgtype": "m.image",
                "body": "tsneedle late",
                "url": "https://example.org/b",
            }),
            Some("tsneedle late"),
            false,
            uint!(300),
        );
        set_pdu_state(&late.event_id, state);
        let end = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.file",
            "tsneedle end",
            400,
            Some(state),
            false,
        );

        // 闭区间 [from, to]。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "tsneedle", 10, None, None),
            json!({ "origin_server_ts": { "from": 200, "to": 300 } }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![late.event_id.to_string(), mid.event_id.to_string()]
        );
        assert_eq!(
            response.search_categories.room_events.count,
            Some(2_u32.into())
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "tsneedle", 10, None, None),
            json!({ "origin_server_ts": { "from": 300 } }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![end.event_id.to_string(), late.event_id.to_string()]
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "tsneedle", 10, None, None),
            json!({ "origin_server_ts": { "to": 200 } }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![mid.event_id.to_string(), early.event_id.to_string()]
        );

        // 空对象等价于无时间过滤。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "tsneedle", 10, None, None),
            json!({ "origin_server_ts": {} }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response.search_categories.room_events.count,
            Some(4_u32.into())
        );

        // contains_url 与时间组合。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "tsneedle", 10, None, None),
            json!({ "contains_url": true }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![late.event_id.to_string(), mid.event_id.to_string()]
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "tsneedle", 10, None, None),
            json!({ "contains_url": false }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![end.event_id.to_string(), early.event_id.to_string()]
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "tsneedle", 10, None, None),
            json!({
                "origin_server_ts": { "from": 200 },
                "contains_url": false,
            }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![end.event_id.to_string()]
        );
        assert_eq!(
            response.search_categories.room_events.count,
            Some(1_u32.into())
        );
    }

    #[tokio::test]
    async fn search_filters_validation_errors_are_invalid_param() {
        ensure_test_services().await;

        let alice = user_id!("@search-filter-invalid-alice:example.org").to_owned();

        let cases = vec![
            (json!({ "sender": "not-a-user" }), "sender"),
            (json!({ "sender": 123 }), "sender"),
            (json!({ "senders": "not-an-array" }), "senders"),
            (json!({ "senders": ["bad"] }), "senders"),
            (json!({ "not_senders": ["@bad"] }), "not_senders"),
            (json!({ "types": "m.room.message" }), "types"),
            (json!({ "types": [""] }), "types"),
            (json!({ "types": [1] }), "types"),
            (json!({ "not_types": [""] }), "not_types"),
            (json!({ "msgtypes": "m.text" }), "msgtypes"),
            (json!({ "msgtypes": [""] }), "msgtypes"),
            (json!({ "msgtypes": [1] }), "msgtypes"),
            (json!({ "not_msgtypes": [""] }), "not_msgtypes"),
            (json!({ "origin_server_ts": { "from": -1 } }), "origin_server_ts"),
            (
                json!({ "origin_server_ts": { "from": 10, "to": 5 } }),
                "origin_server_ts",
            ),
            (json!({ "origin_server_ts": { "from": "10" } }), "origin_server_ts"),
            (json!({ "origin_server_ts": [] }), "origin_server_ts"),
            (
                json!({ "origin_server_ts": { "from": 1, "extra": 2 } }),
                "origin_server_ts",
            ),
            (json!({ "rooms": ["not-a-room"] }), "rooms"),
            (json!({ "not_rooms": ["bad"] }), "not_rooms"),
            (json!({ "limit": -1 }), "limit"),
            (json!({ "limit": "10" }), "limit"),
            (json!({ "contains_url": "yes" }), "contains_url"),
            (json!("not-an-object"), "filter"),
        ];

        for (filter, expected_field) in cases {
            let result = search_events_route(with_raw_filter(
                search_request(&alice, "validationneedle", 10, None, None),
                filter.clone(),
            ))
            .await;
            match result {
                Err(Error::BadRequest(ErrorKind::InvalidParam, message)) => {
                    assert!(
                        message.to_ascii_lowercase().contains(expected_field),
                        "过滤器 {filter} 的错误文案应包含 {expected_field}，实际为 {message}"
                    );
                }
                other => panic!("非法过滤器 {filter} 应返回 InvalidParam，实际为 {other:?}"),
            }
        }

        // 浮点数时间戳无法进入 CanonicalJsonValue，但 HTTP 预校验同样必须拒绝。
        let body = json!({
            "search_categories": {
                "room_events": {
                    "search_term": "validationneedle",
                    "filter": { "origin_server_ts": { "from": 1.5 } },
                }
            }
        });
        match validate_search_filter_request_json(&body) {
            Err(Error::BadRequest(ErrorKind::InvalidParam, message)) => {
                assert!(message.contains("origin_server_ts"));
            }
            other => panic!("浮点 origin_server_ts 应返回 InvalidParam，实际为 {other:?}"),
        }

        // 合法过滤器通过预校验，并确认 InvalidParam 映射为 HTTP 400。
        let valid_body = json!({
            "search_categories": {
                "room_events": {
                    "search_term": "validationneedle",
                    "filter": {
                        "sender": alice.as_str(),
                        "msgtypes": ["m.text"],
                        "origin_server_ts": { "from": 0, "to": 10 },
                    },
                }
            }
        });
        validate_search_filter_request_json(&valid_body).unwrap();

        let err = search_events_route(with_raw_filter(
            search_request(&alice, "validationneedle", 10, None, None),
            json!({ "origin_server_ts": { "from": -1 } }),
        ))
        .await
        .unwrap_err();
        match err.to_response().0 {
            ruma::api::client::uiaa::UiaaResponse::MatrixError(error) => {
                assert_eq!(error.status_code, http::StatusCode::BAD_REQUEST);
            }
            other => panic!("应返回 MatrixError，实际为 {other:?}"),
        }
    }

    #[tokio::test]
    async fn search_filters_apply_before_pagination_and_bind_cursor() {
        ensure_test_services().await;

        let room = room_id!("!search-filter-paging:example.org").to_owned();
        let alice = user_id!("@search-filter-paging-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let hidden_state = visibility_state(&room, shortroomid, &alice, &alice, "joined", false);
        let visible_state = visibility_state(&room, shortroomid, &alice, &alice, "joined", true);

        let mut text_ids = Vec::new();
        for index in 0..4 {
            let text = insert_message_with(
                &room,
                shortroomid,
                &alice,
                "m.text",
                &format!("pagefilterneedle text {index}"),
                100 + index * 100,
                Some(visible_state),
                false,
            );
            text_ids.push(text.event_id.to_string());
            let _image = insert_message_with(
                &room,
                shortroomid,
                &alice,
                "m.image",
                &format!("pagefilterneedle image {index}"),
                150 + index * 100,
                Some(visible_state),
                false,
            );
        }
        // 更新的不可见候选：不能占用 limit，也不能进入 count。
        let hidden = insert_message_with(
            &room,
            shortroomid,
            &alice,
            "m.text",
            "pagefilterneedle hidden",
            900,
            Some(hidden_state),
            false,
        );

        let filter = json!({ "msgtypes": ["m.text"] });
        let page1 = search_events_route(with_raw_filter(
            search_request(&alice, "pagefilterneedle", 2, None, None),
            filter.clone(),
        ))
        .await
        .unwrap();
        let room_events_1 = &page1.search_categories.room_events;
        let newest_first: Vec<String> = text_ids.iter().rev().cloned().collect();
        assert_eq!(
            response_event_ids(&page1),
            vec![newest_first[0].clone(), newest_first[1].clone()]
        );
        assert_eq!(room_events_1.count, Some(4_u32.into()));
        let token = room_events_1
            .next_batch
            .clone()
            .expect("还有下一页时应返回 next_batch");

        let page2 = search_events_route(with_raw_filter(
            search_request(&alice, "pagefilterneedle", 2, None, Some(token.clone())),
            filter.clone(),
        ))
        .await
        .unwrap();
        let room_events_2 = &page2.search_categories.room_events;
        assert_eq!(
            response_event_ids(&page2),
            vec![newest_first[2].clone(), newest_first[3].clone()]
        );
        assert_eq!(room_events_2.count, Some(4_u32.into()));
        assert!(room_events_2.next_batch.is_none());
        let all_ids: Vec<String> = response_event_ids(&page1)
            .into_iter()
            .chain(response_event_ids(&page2))
            .collect();
        assert!(!all_ids.contains(&hidden.event_id.to_string()));

        // 复用游标时更改任意过滤器字段（含扩展字段、limit）都必须被拒绝。
        let changed_filters = vec![
            json!({ "msgtypes": ["m.image"] }),
            json!({ "msgtypes": ["m.text"], "sender": alice.as_str() }),
            json!({ "msgtypes": ["m.text"], "types": ["m.room.message"] }),
            json!({
                "msgtypes": ["m.text"],
                "origin_server_ts": { "from": 0 },
            }),
        ];
        for changed_filter in changed_filters {
            let result = search_events_route(with_raw_filter(
                search_request(&alice, "pagefilterneedle", 2, None, Some(token.clone())),
                changed_filter.clone(),
            ))
            .await;
            match result {
                Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
                other => panic!("修改过滤器 {changed_filter} 后 next_batch 应被拒绝，实际为 {other:?}"),
            }
        }

        let changed_limit = search_events_route(with_raw_filter(
            search_request(&alice, "pagefilterneedle", 3, None, Some(token.clone())),
            filter.clone(),
        ))
        .await;
        match changed_limit {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("修改 limit 后 next_batch 应被拒绝，实际为 {other:?}"),
        }

        let changed_term = search_events_route(with_raw_filter(
            search_request(&alice, "otherneedle", 2, None, Some(token.clone())),
            filter.clone(),
        ))
        .await;
        match changed_term {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("修改搜索词后 next_batch 应被拒绝，实际为 {other:?}"),
        }

        // 可见房间范围变化（用户新加入房间）后，旧游标也应失效。
        let new_room = room_id!("!search-filter-paging-new:example.org").to_owned();
        setup_joined_room(&new_room, &alice);
        let changed_visibility = search_events_route(with_raw_filter(
            search_request(&alice, "pagefilterneedle", 2, None, Some(token)),
            filter,
        ))
        .await;
        match changed_visibility {
            Err(Error::BadRequest(ErrorKind::InvalidParam, _)) => {}
            other => panic!("可见房间范围变化后 next_batch 应被拒绝，实际为 {other:?}"),
        }
    }

    #[tokio::test]
    async fn search_filters_not_rooms_excludes_room() {
        ensure_test_services().await;

        let room_a = room_id!("!search-filter-rooms-a:example.org").to_owned();
        let room_b = room_id!("!search-filter-rooms-b:example.org").to_owned();
        let alice = user_id!("@search-filter-rooms-alice:example.org").to_owned();
        let short_a = setup_joined_room(&room_a, &alice);
        let short_b = setup_joined_room(&room_b, &alice);
        let state_a = visibility_state(&room_a, short_a, &alice, &alice, "shared", true);
        let state_b = visibility_state(&room_b, short_b, &alice, &alice, "shared", true);

        let in_a = insert_message_with(
            &room_a,
            short_a,
            &alice,
            "m.text",
            "roomneedle a",
            100,
            Some(state_a),
            false,
        );
        let in_b = insert_message_with(
            &room_b,
            short_b,
            &alice,
            "m.text",
            "roomneedle b",
            200,
            Some(state_b),
            false,
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "roomneedle", 10, None, None),
            json!({ "not_rooms": [room_b.as_str()] }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![in_a.event_id.to_string()]
        );
        assert_eq!(
            response.search_categories.room_events.count,
            Some(1_u32.into())
        );

        let response = search_events_route(with_raw_filter(
            search_request(&alice, "roomneedle", 10, None, None),
            json!({
                "rooms": [room_a.as_str(), room_b.as_str()],
                "not_rooms": [room_b.as_str()],
            }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![in_a.event_id.to_string()]
        );
        assert!(!response_event_ids(&response).contains(&in_b.event_id.to_string()));
    }

    #[test]
    fn search_filters_treat_null_optional_fields_as_absent() {
        let null_fields = [
            json!({ "sender": null }),
            json!({ "senders": null }),
            json!({ "not_senders": null }),
            json!({ "types": null }),
            json!({ "not_types": null }),
            json!({ "msgtypes": null }),
            json!({ "not_msgtypes": null }),
            json!({ "origin_server_ts": null }),
            json!({ "origin_server_ts": { "from": null, "to": null } }),
            json!({ "rooms": null }),
            json!({ "not_rooms": null }),
            json!({ "limit": null }),
            json!({ "contains_url": null }),
        ];

        for filter in null_fields {
            let parsed = parse_search_filter_from_value(&filter, None)
                .unwrap_or_else(|err| panic!("过滤器 {filter} 的 null 字段应视为未提供: {err:?}"));
            assert_eq!(
                parsed,
                SearchFilter::default(),
                "过滤器 {filter} 不应产生任何过滤条件"
            );

            let body = json!({
                "search_categories": {
                    "room_events": {
                        "search_term": "nullneedle",
                        "filter": filter,
                    }
                }
            });
            validate_search_filter_request_json(&body).unwrap();
        }

        let combined = json!({
            "sender": null,
            "senders": null,
            "not_senders": null,
            "types": null,
            "not_types": null,
            "msgtypes": null,
            "not_msgtypes": null,
            "origin_server_ts": null,
            "rooms": null,
            "not_rooms": null,
            "limit": null,
            "contains_url": null,
        });
        assert_eq!(
            parse_search_filter_from_value(&combined, None).unwrap(),
            SearchFilter::default()
        );
    }

    #[tokio::test]
    async fn search_filters_not_rooms_excluded_unjoined_room_does_not_forbid() {
        ensure_test_services().await;

        let room_a = room_id!("!search-notrooms-unjoined-a:example.org").to_owned();
        let room_b = room_id!("!search-notrooms-unjoined-b:example.org").to_owned();
        let alice = user_id!("@search-notrooms-unjoined-alice:example.org").to_owned();
        let short_a = setup_joined_room(&room_a, &alice);
        // 确保未加入房间也存在，但不为 alice 标记 joined。
        let _ = services()
            .rooms
            .short
            .get_or_create_shortroomid(&room_b)
            .unwrap();
        let state_a = visibility_state(&room_a, short_a, &alice, &alice, "shared", true);
        let in_a = insert_message_with(
            &room_a,
            short_a,
            &alice,
            "m.text",
            "notroomsneedle a",
            100,
            Some(state_a),
            false,
        );

        // rooms 含未加入房间，但它同时被 not_rooms 排除：不应返回 Forbidden。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "notroomsneedle", 10, None, None),
            json!({
                "rooms": [room_a.as_str(), room_b.as_str()],
                "not_rooms": [room_b.as_str()],
            }),
        ))
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&response),
            vec![in_a.event_id.to_string()]
        );
        assert_eq!(
            response.search_categories.room_events.count,
            Some(1_u32.into())
        );

        // 只指定未加入且被排除的房间：有效集合为空，返回空结果而不是 Forbidden。
        let response = search_events_route(with_raw_filter(
            search_request(&alice, "notroomsneedle", 10, None, None),
            json!({
                "rooms": [room_b.as_str()],
                "not_rooms": [room_b.as_str()],
            }),
        ))
        .await
        .unwrap();
        assert!(response_event_ids(&response).is_empty());
        assert_eq!(
            response.search_categories.room_events.count,
            Some(0_u32.into())
        );

        // 未加入且未被排除的房间仍然返回 Forbidden。
        let result = search_events_route(with_raw_filter(
            search_request(&alice, "notroomsneedle", 10, None, None),
            json!({ "rooms": [room_b.as_str()] }),
        ))
        .await;
        match result {
            Err(Error::BadRequest(ErrorKind::Forbidden, _)) => {}
            other => panic!("未加入且未被排除的房间应返回 Forbidden，实际为 {other:?}"),
        }
    }

    #[tokio::test]
    async fn search_filters_canonical_equivalent_filters_reuse_cursor_and_not_rooms_invalidates_cursor()
    {
        ensure_test_services().await;

        let room_a = room_id!("!search-equiv-a:example.org").to_owned();
        let room_b = room_id!("!search-equiv-b:example.org").to_owned();
        let alice = user_id!("@search-equiv-alice:example.org").to_owned();
        let bob = user_id!("@search-equiv-bob:example.org").to_owned();
        let short_a = setup_joined_room(&room_a, &alice);
        let short_b = setup_joined_room(&room_b, &alice);
        let state_a = visibility_state(&room_a, short_a, &alice, &alice, "shared", true);
        let state_b = visibility_state(&room_b, short_b, &alice, &alice, "shared", true);

        let a1 = insert_message_with(
            &room_a,
            short_a,
            &alice,
            "m.text",
            "equivneedle a1",
            100,
            Some(state_a),
            false,
        );
        let a2 = insert_message_with(
            &room_a,
            short_a,
            &bob,
            "m.text",
            "equivneedle a2",
            200,
            Some(state_a),
            false,
        );
        let a3 = insert_message_with(
            &room_a,
            short_a,
            &alice,
            "m.image",
            "equivneedle a3",
            300,
            Some(state_a),
            false,
        );
        let _b1 = insert_message_with(
            &room_b,
            short_b,
            &alice,
            "m.text",
            "equivneedle b1",
            400,
            Some(state_b),
            false,
        );

        let filter_first = json!({
            "senders": [bob.as_str(), alice.as_str(), bob.as_str()],
            "types": ["m.room.message", "m.room.message"],
            "rooms": [room_a.as_str(), room_b.as_str(), room_a.as_str()],
            "not_rooms": [room_b.as_str(), room_b.as_str()],
        });
        let page1 = search_events_route(with_raw_filter(
            search_request(&alice, "equivneedle", 1, None, None),
            filter_first,
        ))
        .await
        .unwrap();
        let room_events_1 = &page1.search_categories.room_events;
        assert_eq!(room_events_1.count, Some(3_u32.into()));
        assert_eq!(response_event_ids(&page1), vec![a3.event_id.to_string()]);
        let token = room_events_1
            .next_batch
            .clone()
            .expect("还有下一页时应返回 next_batch");

        // 数组顺序/重复项不同但规范化后等价：应能继续使用同一个游标。
        let filter_equivalent = json!({
            "senders": [alice.as_str(), bob.as_str()],
            "types": ["m.room.message"],
            "rooms": [room_b.as_str(), room_a.as_str()],
            "not_rooms": [room_b.as_str()],
        });
        let page2 = search_events_route(with_raw_filter(
            search_request(&alice, "equivneedle", 1, None, Some(token.clone())),
            filter_equivalent,
        ))
        .await
        .unwrap();
        assert_eq!(response_event_ids(&page2), vec![a2.event_id.to_string()]);
        assert_eq!(
            page2.search_categories.room_events.count,
            Some(3_u32.into())
        );
        let token = page2
            .search_categories
            .room_events
            .next_batch
            .clone()
            .expect("还有第三页时应返回 next_batch");

        // 修改 not_rooms 后，游标签名上下文变化，旧游标必须失效。
        let changed_not_rooms = json!({
            "senders": [alice.as_str(), bob.as_str()],
            "types": ["m.room.message"],
            "rooms": [room_a.as_str(), room_b.as_str()],
            "not_rooms": [room_a.as_str()],
        });
        match search_events_route(with_raw_filter(
            search_request(&alice, "equivneedle", 1, None, Some(token)),
            changed_not_rooms,
        ))
        .await
        {
            Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                INVALID_NEXT_BATCH_MESSAGE,
            )) => {}
            other => panic!("修改 not_rooms 后 next_batch 应被拒绝，实际为 {other:?}"),
        }
        // 确认 a1 也在预期结果集中（避免未使用变量警告）。
        assert_ne!(a1.event_id, a2.event_id);
    }

    #[tokio::test]
    async fn search_scan_limit_boundary_semantics() {
        ensure_test_services().await;

        let room = room_id!("!search-scan-boundary:example.org").to_owned();
        let alice = user_id!("@search-scan-boundary-alice:example.org").to_owned();
        let shortroomid = setup_joined_room(&room, &alice);
        let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);
        let mut ids = Vec::new();
        for index in 0..3 {
            ids.push(
                insert_message_with(
                    &room,
                    shortroomid,
                    &alice,
                    "m.text",
                    &format!("boundaryneedle {index}"),
                    100 + index,
                    Some(state),
                    false,
                )
                .event_id
                .to_string(),
            );
        }
        let newest_first: Vec<String> = ids.into_iter().rev().collect();

        // 候选总数恰好等于扫描上限：完整扫描，count 精确，不报错。
        let exact = search_events_route_with_scan_limit(
            search_request(&alice, "boundaryneedle", 1, None, None),
            3,
        )
        .await
        .unwrap();
        assert_eq!(response_event_ids(&exact), vec![newest_first[0].clone()]);
        assert_eq!(
            exact.search_categories.room_events.count,
            Some(3_u32.into())
        );
        assert!(exact.search_categories.room_events.next_batch.is_some());

        // 扫描上限小于候选总数，但当前页与 next_batch 已可确定：成功返回，
        // count 仅统计已扫描候选，是近似值（小于真实总数 3）。
        let approximate = search_events_route_with_scan_limit(
            search_request(&alice, "boundaryneedle", 1, None, None),
            2,
        )
        .await
        .unwrap();
        assert_eq!(
            response_event_ids(&approximate),
            vec![newest_first[0].clone()]
        );
        assert_eq!(
            approximate.search_categories.room_events.count,
            Some(2_u32.into())
        );
        assert!(
            approximate
                .search_categories
                .room_events
                .next_batch
                .is_some()
        );

        // 达到上限时仍无法确定当前页：明确返回扫描上限错误。
        match search_events_route_with_scan_limit(
            search_request(&alice, "boundaryneedle", 2, None, None),
            2,
        )
        .await
        {
            Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                SEARCH_SCAN_LIMIT_MESSAGE,
            )) => {}
            other => panic!("扫描上限不足且无法确定分页时应返回明确错误，实际为 {other:?}"),
        }

        // limit=0 时不需要分页，达到上限后提前结束计数，返回近似 count 且无 next_batch。
        let zero_limit = search_events_route_with_scan_limit(
            search_request(&alice, "boundaryneedle", 0, None, None),
            2,
        )
        .await
        .unwrap();
        assert!(zero_limit.search_categories.room_events.results.is_empty());
        assert!(zero_limit.search_categories.room_events.next_batch.is_none());
        assert_eq!(
            zero_limit.search_categories.room_events.count,
            Some(2_u32.into())
        );
    }

    #[cfg(feature = "conduit_bin")]
    mod http_tests {
        use super::*;
        use axum::{
            Router,
            body::Body,
            http::{Request, StatusCode},
            routing::post,
        };
        use ruma::device_id;
        use tower::ServiceExt;

        async fn search_handler(
            request: Ruma<search_events::v3::Request>,
        ) -> Result<crate::RumaResponse<search_events::v3::Response>, Error> {
            search_events_route(request).await.map(crate::RumaResponse)
        }

        async fn send_search_request(token: &str, body: String) -> (StatusCode, Value) {
            let request = Request::builder()
                .method(http::Method::POST)
                .uri("/_matrix/client/v3/search")
                .header(
                    http::header::AUTHORIZATION,
                    format!("Bearer {token}"),
                )
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap();
            let app = Router::new().route("/_matrix/client/v3/search", post(search_handler));
            let response = app.oneshot(request).await.expect("HTTP 请求应完成");
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            (status, value)
        }

        async fn ensure_http_user(user: &UserId, device: &ruma::DeviceId, token: &str) {
            if !services().users.exists(user).unwrap() {
                services().users.create(user, None).unwrap();
            }
            services()
                .users
                .create_device(user, device, token, None)
                .unwrap();
        }

        fn response_event_ids_json(response: &Value) -> Vec<String> {
            response["search_categories"]["room_events"]["results"]
                .as_array()
                .unwrap()
                .iter()
                .map(|result| {
                    result["result"]["event_id"]
                        .as_str()
                        .expect("结果应包含 event_id")
                        .to_owned()
                })
                .collect()
        }

        #[tokio::test]
        async fn http_search_applies_valid_extension_filters_and_null_as_absent() {
            ensure_test_services().await;

            let room = room_id!("!search-http-filters:example.org").to_owned();
            let alice = user_id!("@search-http-filters-alice:example.org").to_owned();
            let bob = user_id!("@search-http-filters-bob:example.org").to_owned();
            let shortroomid = setup_joined_room(&room, &alice);
            let state = visibility_state(&room, shortroomid, &alice, &alice, "shared", true);

            let _alice_text = insert_message_with(
                &room,
                shortroomid,
                &alice,
                "m.text",
                "httpfilterneedle alice text",
                100,
                Some(state),
                false,
            );
            let bob_text = insert_message_with(
                &room,
                shortroomid,
                &bob,
                "m.text",
                "httpfilterneedle bob text",
                200,
                Some(state),
                false,
            );
            let alice_image = insert_message_with(
                &room,
                shortroomid,
                &alice,
                "m.image",
                "httpfilterneedle alice image",
                300,
                Some(state),
                false,
            );

            let device = device_id!("SEARCHHTTPDEV");
            let token = "search-http-filter-access-token";
            ensure_http_user(&alice, device, token).await;

            // 合法扩展过滤器：sender
            let body = json!({
                "search_categories": {
                    "room_events": {
                        "search_term": "httpfilterneedle",
                        "filter": { "sender": bob.as_str() },
                    }
                }
            })
            .to_string();
            let (status, response) = send_search_request(token, body).await;
            assert_eq!(status, StatusCode::OK, "response: {response}");
            assert_eq!(
                response_event_ids_json(&response),
                vec![bob_text.event_id.to_string()]
            );
            assert_eq!(response["search_categories"]["room_events"]["count"], 1);

            // 合法扩展过滤器：msgtypes
            let body = json!({
                "search_categories": {
                    "room_events": {
                        "search_term": "httpfilterneedle",
                        "filter": { "msgtypes": ["m.image"] },
                    }
                }
            })
            .to_string();
            let (status, response) = send_search_request(token, body).await;
            assert_eq!(status, StatusCode::OK, "response: {response}");
            assert_eq!(
                response_event_ids_json(&response),
                vec![alice_image.event_id.to_string()]
            );
            assert_eq!(response["search_categories"]["room_events"]["count"], 1);

            // 合法扩展过滤器：origin_server_ts（闭区间）
            let body = json!({
                "search_categories": {
                    "room_events": {
                        "search_term": "httpfilterneedle",
                        "filter": { "origin_server_ts": { "from": 200, "to": 300 } },
                    }
                }
            })
            .to_string();
            let (status, response) = send_search_request(token, body).await;
            assert_eq!(status, StatusCode::OK, "response: {response}");
            assert_eq!(
                response_event_ids_json(&response),
                vec![
                    alice_image.event_id.to_string(),
                    bob_text.event_id.to_string()
                ]
            );
            assert_eq!(response["search_categories"]["room_events"]["count"], 2);

            // 所有可选过滤器字段显式 null 均视为未提供，且 typed 反序列化不应失败。
            let body = json!({
                "search_categories": {
                    "room_events": {
                        "search_term": "httpfilterneedle",
                        "filter": {
                            "sender": null,
                            "senders": null,
                            "not_senders": null,
                            "types": null,
                            "not_types": null,
                            "msgtypes": null,
                            "not_msgtypes": null,
                            "origin_server_ts": null,
                            "rooms": null,
                            "not_rooms": null,
                            "limit": null,
                            "contains_url": null,
                        },
                    }
                }
            })
            .to_string();
            let (status, response) = send_search_request(token, body).await;
            assert_eq!(status, StatusCode::OK, "response: {response}");
            assert_eq!(
                response["search_categories"]["room_events"]["count"],
                3
            );
            assert_eq!(response_event_ids_json(&response).len(), 3);
        }

        #[tokio::test]
        async fn http_search_rejects_non_canonical_body_with_filter() {
            ensure_test_services().await;

            let user = user_id!("@search-http-noncanonical:example.org").to_owned();
            let device = device_id!("SEARCHHTTPNONCANON");
            let token = "search-http-noncanonical-token";
            ensure_http_user(&user, device, token).await;

            for body in [
                r#"{"search_categories":{"room_events":{"search_term":"x","filter":{"sender":"@bob:example.org"}}},"x":1.5}"#,
                r#"{"search_categories":{"room_events":{"search_term":"x","filter":{"msgtypes":["m.text"]}}},"x":18446744073709551615}"#,
            ] {
                let (status, response) = send_search_request(token, body.to_owned()).await;
                assert_eq!(
                    status,
                    StatusCode::BAD_REQUEST,
                    "非 canonical 请求体不应静默忽略过滤器，response: {response}"
                );
                assert_eq!(response["errcode"], "M_INVALID_PARAM");
                let message = response["error"].as_str().unwrap_or_default();
                assert!(
                    message.contains("canonical") && message.contains("filter"),
                    "错误文案应说明 canonical JSON/filter: {message}"
                );
            }
        }
    }

}
