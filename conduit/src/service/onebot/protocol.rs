//! OneBot V12 协议基础定义：常量、错误码、响应与事件封包、Action 解析、消息段与 file_id 编解码。
//!
//! 本模块只包含纯逻辑，不访问全局 `services()`，便于单元测试。

use std::{
    collections::HashMap,
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rand::{Rng as _, distr::Alphanumeric};
use ruma::{OwnedServerName, ServerName};
use serde_json::{Map, Value, json};

/// OneBot 协议版本号。
pub const ONEBOT_VERSION: &str = "12";
/// 实现名称。
pub const IMPL_NAME: &str = "conduit";
/// 平台名称。
pub const PLATFORM: &str = "matrix";

/// 本实现支持的 Action 名称（精确 31 项）。
pub const SUPPORTED_ACTIONS: &[&str] = &[
    "get_latest_events",
    "get_supported_actions",
    "get_status",
    "get_version",
    "send_message",
    "delete_message",
    "get_self_info",
    "get_user_info",
    "get_friend_list",
    "get_group_info",
    "get_group_list",
    "get_group_member_info",
    "get_group_member_list",
    "set_group_name",
    "leave_group",
    "get_guild_info",
    "get_guild_list",
    "set_guild_name",
    "get_guild_member_info",
    "get_guild_member_list",
    "leave_guild",
    "get_channel_info",
    "get_channel_list",
    "set_channel_name",
    "get_channel_member_info",
    "get_channel_member_list",
    "leave_channel",
    "upload_file",
    "upload_file_fragmented",
    "get_file",
    "get_file_fragmented",
];

/// OneBot V12 返回码常量。
pub mod retcode {
    /// 成功。
    pub const OK: i64 = 0;
    /// 请求格式错误（非法 JSON、缺少字段等）。
    pub const BAD_REQUEST: i64 = 10001;
    /// 不支持的动作。
    pub const UNSUPPORTED_ACTION: i64 = 10002;
    /// 参数错误。
    pub const BAD_PARAM: i64 = 10003;
    /// 不支持的参数。
    pub const UNSUPPORTED_PARAM: i64 = 10004;
    /// 不支持的消息段类型。
    pub const UNSUPPORTED_SEGMENT: i64 = 10005;
    /// 消息段数据错误。
    pub const BAD_SEGMENT_DATA: i64 = 10006;
    /// 不支持的消息段数据。
    pub const UNSUPPORTED_SEGMENT_DATA: i64 = 10007;
    /// 无法识别当前用户（V12 规范定义，当前实现不会返回，保留供测试与文档对照）。
    #[allow(dead_code)]
    pub const WHO_AM_I: i64 = 10101;
    /// 未知的 self 用户。
    pub const UNKNOWN_SELF: i64 = 10102;
    /// 动作处理函数错误（V12 规范定义，当前实现不会返回，保留供测试与文档对照）。
    #[allow(dead_code)]
    pub const BAD_HANDLER: i64 = 20001;
    /// 动作处理函数内部错误。
    pub const INTERNAL_HANDLER: i64 = 20002;
    /// 数据库错误。
    pub const DATABASE: i64 = 31001;
    /// 文件系统错误。
    pub const FILESYSTEM: i64 = 32001;
    /// 网络错误。
    pub const NETWORK: i64 = 33001;
    /// 平台错误。
    pub const PLATFORM: i64 = 34001;
    /// 权限不足。
    pub const FORBIDDEN: i64 = 34002;
    /// 逻辑错误。
    pub const LOGIC: i64 = 35001;
}

/// OneBot 错误，包含返回码与可读消息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OneBotError {
    /// OneBot V12 返回码。
    pub retcode: i64,
    /// 错误描述。
    pub message: String,
}

impl OneBotError {
    /// 使用指定返回码与消息构造错误。
    pub fn new(retcode: i64, message: impl Into<String>) -> Self {
        Self {
            retcode,
            message: message.into(),
        }
    }

    /// 请求格式错误（10001）。
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(retcode::BAD_REQUEST, message)
    }

    /// 不支持的动作（10002）。
    pub fn unsupported_action(message: impl Into<String>) -> Self {
        Self::new(retcode::UNSUPPORTED_ACTION, message)
    }

    /// 参数错误（10003）。
    pub fn bad_param(message: impl Into<String>) -> Self {
        Self::new(retcode::BAD_PARAM, message)
    }

    /// 不支持的参数（10004）。
    pub fn unsupported_param(message: impl Into<String>) -> Self {
        Self::new(retcode::UNSUPPORTED_PARAM, message)
    }

    /// 不支持的消息段类型（10005）。
    pub fn unsupported_segment(message: impl Into<String>) -> Self {
        Self::new(retcode::UNSUPPORTED_SEGMENT, message)
    }

    /// 消息段数据错误（10006）。
    pub fn bad_segment_data(message: impl Into<String>) -> Self {
        Self::new(retcode::BAD_SEGMENT_DATA, message)
    }

    /// 不支持的消息段数据（10007）。
    pub fn unsupported_segment_data(message: impl Into<String>) -> Self {
        Self::new(retcode::UNSUPPORTED_SEGMENT_DATA, message)
    }

    /// 未知 self 用户（10102）。
    pub fn unknown_self(message: impl Into<String>) -> Self {
        Self::new(retcode::UNKNOWN_SELF, message)
    }

    /// 内部错误（20002）。
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(retcode::INTERNAL_HANDLER, message)
    }

    /// 数据库错误（31001）。
    pub fn database(message: impl Into<String>) -> Self {
        Self::new(retcode::DATABASE, message)
    }

    /// 文件系统错误（32001）。
    pub fn filesystem(message: impl Into<String>) -> Self {
        Self::new(retcode::FILESYSTEM, message)
    }

    /// 网络错误（33001）。
    pub fn network(message: impl Into<String>) -> Self {
        Self::new(retcode::NETWORK, message)
    }

    /// 平台错误（34001）。
    pub fn platform(message: impl Into<String>) -> Self {
        Self::new(retcode::PLATFORM, message)
    }

    /// 权限不足（34002）。
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(retcode::FORBIDDEN, message)
    }

    /// 逻辑错误（35001）。
    pub fn logic(message: impl Into<String>) -> Self {
        Self::new(retcode::LOGIC, message)
    }
}

/// 构造成功响应。仅当 `echo` 为非空字符串时回带 `echo`。
pub fn ok_response(data: Value, echo: Option<&str>) -> Value {
    let mut obj = Map::new();
    obj.insert("status".to_string(), json!("ok"));
    obj.insert("retcode".to_string(), json!(retcode::OK));
    obj.insert("data".to_string(), data);
    obj.insert("message".to_string(), json!(""));
    if let Some(echo) = echo.filter(|e| !e.is_empty()) {
        obj.insert("echo".to_string(), json!(echo));
    }
    Value::Object(obj)
}

/// 构造失败响应。`data` 为 null，仅当 `echo` 为非空字符串时回带 `echo`。
pub fn error_response(err: &OneBotError, echo: Option<&str>) -> Value {
    let mut obj = Map::new();
    obj.insert("status".to_string(), json!("failed"));
    obj.insert("retcode".to_string(), json!(err.retcode));
    obj.insert("data".to_string(), Value::Null);
    obj.insert("message".to_string(), json!(err.message));
    if let Some(echo) = echo.filter(|e| !e.is_empty()) {
        obj.insert("echo".to_string(), json!(echo));
    }
    Value::Object(obj)
}

/// 当前 Unix 时间（秒，浮点数）。
pub fn now_secs_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// 生成随机且非空的事件 ID。带前缀时为 `prefix_<随机串>`。
pub fn new_event_id(prefix: &str) -> String {
    let random: String = rand::rng()
        .sample_iter(&Alphanumeric)
        .take(16)
        .map(char::from)
        .collect();
    if prefix.is_empty() {
        random
    } else {
        format!("{prefix}_{random}")
    }
}

/// 构造 OneBot 事件封包。`self_user_id` 为 `None` 时不写入 `self`（用于 meta 事件）。
/// `extra` 中的字段会合并到事件顶层。
pub fn event_envelope(
    event_id: &str,
    time: f64,
    event_type: &str,
    detail_type: &str,
    sub_type: &str,
    self_user_id: Option<&str>,
    extra: Map<String, Value>,
) -> Value {
    let mut obj = Map::new();
    obj.insert("id".to_string(), json!(event_id));
    obj.insert("time".to_string(), json!(time));
    obj.insert("type".to_string(), json!(event_type));
    obj.insert("detail_type".to_string(), json!(detail_type));
    obj.insert("sub_type".to_string(), json!(sub_type));
    if let Some(user_id) = self_user_id {
        obj.insert(
            "self".to_string(),
            json!({
                "platform": PLATFORM,
                "user_id": user_id,
            }),
        );
    }
    for (key, value) in extra {
        obj.insert(key, value);
    }
    Value::Object(obj)
}

/// 构造 `meta.connect` 事件。`version` 通常来自 [`get_version_payload`]。
pub fn meta_connect_event(version: Value) -> Value {
    let mut extra = Map::new();
    extra.insert("version".to_string(), version);
    event_envelope(
        &new_event_id("meta"),
        now_secs_f64(),
        "meta",
        "connect",
        "",
        None,
        extra,
    )
}

/// 构造 `meta.heartbeat` 事件，`interval_ms` 为心跳间隔（毫秒）。
pub fn meta_heartbeat_event(interval_ms: i64) -> Value {
    let mut extra = Map::new();
    extra.insert("interval".to_string(), json!(interval_ms));
    event_envelope(
        &new_event_id("meta"),
        now_secs_f64(),
        "meta",
        "heartbeat",
        "",
        None,
        extra,
    )
}

/// 构造 `meta.status_update` 事件。
pub fn meta_status_update_event(status: Value) -> Value {
    let mut extra = Map::new();
    extra.insert("status".to_string(), status);
    event_envelope(
        &new_event_id("meta"),
        now_secs_f64(),
        "meta",
        "status_update",
        "",
        None,
        extra,
    )
}

/// `get_version` 动作的 data 负载。
pub fn get_version_payload() -> Value {
    json!({
        "impl": IMPL_NAME,
        "version": env!("CARGO_PKG_VERSION"),
        "onebot_version": ONEBOT_VERSION,
    })
}

/// `get_status` 动作的 data 负载。
pub fn get_status_payload(self_user_id: &str, online: bool) -> Value {
    json!({
        "good": true,
        "bots": [
            {
                "self": {
                    "platform": PLATFORM,
                    "user_id": self_user_id,
                },
                "online": online,
            }
        ],
    })
}

/// 解析后的 OneBot Action 请求。
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedActionRequest {
    /// 动作名。
    pub action: String,
    /// 动作参数对象。
    pub params: Map<String, Value>,
    /// 非空回带字符串。
    pub echo: Option<String>,
    /// 可选的 self.user_id。
    pub self_user_id: Option<String>,
    /// 可选的 self.platform。
    pub self_platform: Option<String>,
}

/// 解析 OneBot Action 请求文本。未知字段会被忽略。
pub fn parse_action_request(text: &str) -> Result<ParsedActionRequest, OneBotError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|e| OneBotError::bad_request(format!("请求不是合法 JSON: {e}")))?;
    let obj = value
        .as_object()
        .ok_or_else(|| OneBotError::bad_request("请求必须是 JSON 对象"))?;

    let action = match obj.get("action") {
        Some(Value::String(s)) if !s.trim().is_empty() => s.clone(),
        Some(Value::String(_)) => {
            return Err(OneBotError::bad_request("action 不能为空字符串"));
        }
        Some(_) => return Err(OneBotError::bad_request("action 必须是字符串")),
        None => return Err(OneBotError::bad_request("缺少 action 字段")),
    };

    let params = match obj.get("params") {
        Some(Value::Object(m)) => m.clone(),
        Some(_) => return Err(OneBotError::bad_request("params 必须是对象")),
        None => return Err(OneBotError::bad_request("缺少 params 字段")),
    };

    let echo = match obj.get("echo") {
        None => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err(OneBotError::bad_request("echo 必须是字符串")),
    };

    let (self_user_id, self_platform) = match obj.get("self") {
        None => (None, None),
        Some(Value::Object(self_obj)) => {
            let user_id = match self_obj.get("user_id") {
                None => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => {
                    return Err(OneBotError::bad_request("self.user_id 必须是字符串"));
                }
            };
            let platform = match self_obj.get("platform") {
                None => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => {
                    return Err(OneBotError::bad_request("self.platform 必须是字符串"));
                }
            };
            (user_id, platform)
        }
        Some(_) => return Err(OneBotError::bad_request("self 必须是对象")),
    };

    Ok(ParsedActionRequest {
        action,
        params,
        echo,
        self_user_id,
        self_platform,
    })
}

/// 读取必填字符串参数。
pub fn required_string(
    params: &Map<String, Value>,
    key: &str,
) -> Result<String, OneBotError> {
    match params.get(key) {
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(OneBotError::bad_param(format!("参数 {key} 必须是字符串"))),
        None => Err(OneBotError::bad_param(format!("缺少必填参数 {key}"))),
    }
}

/// 读取可选字符串参数；缺省或 null 视为 `None`。
pub fn optional_string(
    params: &Map<String, Value>,
    key: &str,
) -> Result<Option<String>, OneBotError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(OneBotError::bad_param(format!("参数 {key} 必须是字符串"))),
    }
}

/// 读取必填整数参数。
pub fn required_i64(params: &Map<String, Value>, key: &str) -> Result<i64, OneBotError> {
    match params.get(key) {
        Some(Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| OneBotError::bad_param(format!("参数 {key} 必须是整数"))),
        Some(_) => Err(OneBotError::bad_param(format!("参数 {key} 必须是整数"))),
        None => Err(OneBotError::bad_param(format!("缺少必填参数 {key}"))),
    }
}

/// 读取可选整数参数，缺省或 null 时返回 `default`。
pub fn optional_i64(
    params: &Map<String, Value>,
    key: &str,
    default: i64,
) -> Result<i64, OneBotError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| OneBotError::bad_param(format!("参数 {key} 必须是整数"))),
        Some(_) => Err(OneBotError::bad_param(format!("参数 {key} 必须是整数"))),
    }
}

/// 读取可选布尔参数；缺省或 null 视为 `None`。
pub fn optional_bool(
    params: &Map<String, Value>,
    key: &str,
) -> Result<Option<bool>, OneBotError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(OneBotError::bad_param(format!("参数 {key} 必须是布尔值"))),
    }
}

/// 读取必填的标准 Base64 字符串并解码。解码失败返回 10003。
pub fn required_base64(params: &Map<String, Value>, key: &str) -> Result<Vec<u8>, OneBotError> {
    let encoded = required_string(params, key)?;
    STANDARD
        .decode(encoded.as_bytes())
        .map_err(|e| OneBotError::bad_param(format!("参数 {key} 不是合法的 Base64: {e}")))
}

/// 读取必填对象参数（当前仅单测使用）。
#[cfg(test)]
pub fn required_object<'a>(
    params: &'a Map<String, Value>,
    key: &str,
) -> Result<&'a Map<String, Value>, OneBotError> {
    match params.get(key) {
        Some(Value::Object(m)) => Ok(m),
        Some(_) => Err(OneBotError::bad_param(format!("参数 {key} 必须是对象"))),
        None => Err(OneBotError::bad_param(format!("缺少必填参数 {key}"))),
    }
}

/// 读取可选的字符串映射参数（如 headers）；所有值必须是字符串，否则返回 10003。
pub fn optional_string_map(
    params: &Map<String, Value>,
    key: &str,
) -> Result<Option<HashMap<String, String>>, OneBotError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(m)) => {
            let mut out = HashMap::with_capacity(m.len());
            for (k, v) in m {
                match v {
                    Value::String(s) => {
                        out.insert(k.clone(), s.clone());
                    }
                    _ => {
                        return Err(OneBotError::bad_param(format!(
                            "参数 {key}.{k} 必须是字符串"
                        )));
                    }
                }
            }
            Ok(Some(out))
        }
        Some(_) => Err(OneBotError::bad_param(format!("参数 {key} 必须是对象"))),
    }
}

/// 解析后的消息段。
#[derive(Debug, Clone, PartialEq)]
pub struct MessageSegment {
    /// 段类型。
    pub segment_type: String,
    /// 段数据。
    pub data: Map<String, Value>,
}

/// 构造消息段。
pub fn segment(segment_type: impl Into<String>, data: Map<String, Value>) -> MessageSegment {
    MessageSegment {
        segment_type: segment_type.into(),
        data,
    }
}

/// 解析单个消息段值（必须是含非空 `type` 字符串和对象 `data` 的对象）。
fn parse_single_segment(value: &Value) -> Result<MessageSegment, OneBotError> {
    let obj = value
        .as_object()
        .ok_or_else(|| OneBotError::bad_segment_data("消息段必须是对象"))?;
    let segment_type = match obj.get("type") {
        Some(Value::String(s)) if !s.trim().is_empty() => s.clone(),
        Some(Value::String(_)) => {
            return Err(OneBotError::bad_segment_data("消息段 type 不能为空"));
        }
        Some(_) => return Err(OneBotError::bad_segment_data("消息段 type 必须是字符串")),
        None => return Err(OneBotError::bad_segment_data("消息段缺少 type")),
    };
    let data = match obj.get("data") {
        Some(Value::Object(m)) => m.clone(),
        Some(_) => return Err(OneBotError::bad_segment_data("消息段 data 必须是对象")),
        None => return Err(OneBotError::bad_segment_data("消息段缺少 data")),
    };
    Ok(MessageSegment {
        segment_type,
        data,
    })
}

/// 解析消息段输入：字符串视为单个 text 段；对象视为单个段；数组逐项解析。
pub fn parse_message_segments(value: &Value) -> Result<Vec<MessageSegment>, OneBotError> {
    match value {
        Value::String(s) => {
            let mut data = Map::new();
            data.insert("text".to_string(), json!(s));
            Ok(vec![segment("text", data)])
        }
        Value::Object(_) => Ok(vec![parse_single_segment(value)?]),
        Value::Array(items) => items.iter().map(parse_single_segment).collect(),
        _ => Err(OneBotError::bad_segment_data(
            "消息段必须是字符串、对象或数组",
        )),
    }
}

/// 从消息段值数组生成可读的 alt_message。
pub fn alt_message_from_segments(segments: &[Value]) -> String {
    let mut out = String::new();
    for seg in segments {
        let Some(seg_type) = seg.get("type").and_then(Value::as_str) else {
            continue;
        };
        let data = seg.get("data");
        match seg_type {
            "text" => out.push_str(
                data.and_then(|d| d.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or(""),
            ),
            "mention" => {
                out.push('@');
                out.push_str(
                    data.and_then(|d| d.get("user_id"))
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                );
            }
            "mention_all" => out.push_str("@全体成员"),
            "image" => out.push_str("[图片]"),
            "voice" => out.push_str("[语音]"),
            "audio" => out.push_str("[音频]"),
            "video" => out.push_str("[视频]"),
            "file" => out.push_str("[文件]"),
            "location" => {
                let title = data
                    .and_then(|d| d.get("title"))
                    .and_then(Value::as_str)
                    .filter(|t| !t.is_empty());
                match title {
                    Some(title) => {
                        out.push_str("[位置:");
                        out.push_str(title);
                        out.push(']');
                    }
                    None => out.push_str("[位置]"),
                }
            }
            "reply" => out.push_str("[回复]"),
            other => {
                out.push('[');
                out.push_str(other);
                out.push(']');
            }
        }
    }
    out
}

/// 从 [`MessageSegment`] 数组生成 alt_message（当前仅单测使用）。
#[cfg(test)]
pub fn alt_message_from_message_segments(segments: &[MessageSegment]) -> String {
    let values: Vec<Value> = segments
        .iter()
        .map(|s| {
            json!({
                "type": s.segment_type,
                "data": Value::Object(s.data.clone()),
            })
        })
        .collect();
    alt_message_from_segments(&values)
}

/// 解析并校验 `mxc://server/media` 基本格式。
fn parse_mxc_uri(uri: &str) -> Result<(OwnedServerName, String), OneBotError> {
    let rest = uri
        .strip_prefix("mxc://")
        .ok_or_else(|| OneBotError::bad_param("mxc URI 必须以 mxc:// 开头"))?;
    let (server, media) = rest
        .split_once('/')
        .ok_or_else(|| OneBotError::bad_param("mxc URI 缺少媒体 ID"))?;
    if server.is_empty() {
        return Err(OneBotError::bad_param("mxc URI 缺少服务器名"));
    }
    if media.is_empty() {
        return Err(OneBotError::bad_param("mxc URI 缺少媒体 ID"));
    }
    if media.contains('/') || media.chars().any(char::is_whitespace) {
        return Err(OneBotError::bad_param("mxc URI 媒体 ID 非法"));
    }
    let server = ServerName::parse(server)
        .map_err(|_| OneBotError::bad_param("mxc URI 服务器名非法"))?;
    Ok((server, media.to_string()))
}

/// 将 `mxc://server/media` 编码为 `ob12:` 前缀的 file_id（base64url 无填充）。
pub fn encode_file_id(mxc_uri: &str) -> Result<String, OneBotError> {
    // 先校验 mxc URI 基本格式
    parse_mxc_uri(mxc_uri)?;
    Ok(format!("ob12:{}", URL_SAFE_NO_PAD.encode(mxc_uri.as_bytes())))
}

/// 将 `ob12:` 前缀的 file_id 解码为 `(server, media_id)`。
pub fn decode_file_id(file_id: &str) -> Result<(OwnedServerName, String), OneBotError> {
    let encoded = file_id
        .strip_prefix("ob12:")
        .ok_or_else(|| OneBotError::bad_param("file_id 必须以 ob12: 开头"))?;
    if encoded.is_empty() {
        return Err(OneBotError::bad_param("file_id 内容为空"));
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(encoded.as_bytes())
        .map_err(|_| OneBotError::bad_param("file_id 不是合法的 base64url"))?;
    let uri = String::from_utf8(bytes)
        .map_err(|_| OneBotError::bad_param("file_id 解码结果不是 UTF-8"))?;
    parse_mxc_uri(&uri)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supported_actions_exact_count_and_names() {
        assert_eq!(SUPPORTED_ACTIONS.len(), 31);
        let expected = [
            "get_latest_events",
            "get_supported_actions",
            "get_status",
            "get_version",
            "send_message",
            "delete_message",
            "get_self_info",
            "get_user_info",
            "get_friend_list",
            "get_group_info",
            "get_group_list",
            "get_group_member_info",
            "get_group_member_list",
            "set_group_name",
            "leave_group",
            "get_guild_info",
            "get_guild_list",
            "set_guild_name",
            "get_guild_member_info",
            "get_guild_member_list",
            "leave_guild",
            "get_channel_info",
            "get_channel_list",
            "set_channel_name",
            "get_channel_member_info",
            "get_channel_member_list",
            "leave_channel",
            "upload_file",
            "upload_file_fragmented",
            "get_file",
            "get_file_fragmented",
        ];
        assert_eq!(SUPPORTED_ACTIONS, &expected);
        let mut unique = SUPPORTED_ACTIONS.to_vec();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), 31);
    }

    #[test]
    fn response_format_ok_and_error_without_wording() {
        let ok = ok_response(json!({"x": 1}), Some("e1"));
        assert_eq!(ok["status"], "ok");
        assert_eq!(ok["retcode"], 0);
        assert_eq!(ok["data"], json!({"x": 1}));
        assert_eq!(ok["message"], "");
        assert_eq!(ok["echo"], "e1");
        assert!(!ok.as_object().unwrap().contains_key("wording"));

        // 空字符串 echo 不回带
        let no_echo = ok_response(json!(null), Some(""));
        assert!(!no_echo.as_object().unwrap().contains_key("echo"));
        let no_echo2 = ok_response(json!({}), None);
        assert!(!no_echo2.as_object().unwrap().contains_key("echo"));

        let err = OneBotError::bad_param("坏了");
        let failed = error_response(&err, Some("abc"));
        assert_eq!(failed["status"], "failed");
        assert_eq!(failed["retcode"], 10003);
        assert!(failed["data"].is_null());
        assert_eq!(failed["message"], "坏了");
        assert_eq!(failed["echo"], "abc");
        assert!(!failed.as_object().unwrap().contains_key("wording"));

        let failed_no_echo = error_response(&err, Some(""));
        assert!(!failed_no_echo.as_object().unwrap().contains_key("echo"));
    }

    #[test]
    fn error_constructors_use_expected_retcodes() {
        assert_eq!(OneBotError::new(1, "x").retcode, 1);
        assert_eq!(OneBotError::bad_request("").retcode, 10001);
        assert_eq!(OneBotError::unsupported_action("").retcode, 10002);
        assert_eq!(OneBotError::bad_param("").retcode, 10003);
        assert_eq!(OneBotError::unsupported_param("").retcode, 10004);
        assert_eq!(OneBotError::unsupported_segment("").retcode, 10005);
        assert_eq!(OneBotError::bad_segment_data("").retcode, 10006);
        assert_eq!(
            OneBotError::unsupported_segment_data("").retcode,
            10007
        );
        assert_eq!(OneBotError::unknown_self("").retcode, 10102);
        assert_eq!(OneBotError::internal("").retcode, 20002);
        assert_eq!(OneBotError::database("").retcode, 31001);
        assert_eq!(OneBotError::filesystem("").retcode, 32001);
        assert_eq!(OneBotError::network("").retcode, 33001);
        assert_eq!(OneBotError::platform("").retcode, 34001);
        assert_eq!(OneBotError::forbidden("").retcode, 34002);
        assert_eq!(OneBotError::logic("").retcode, 35001);
        assert_eq!(retcode::OK, 0);
        assert_eq!(retcode::WHO_AM_I, 10101);
        assert_eq!(retcode::BAD_HANDLER, 20001);
    }

    #[test]
    fn parse_action_valid_with_echo_and_self() {
        let parsed = parse_action_request(
            r#"{"action":"get_status","params":{"a":1},"echo":"e","self":{"user_id":"@b:x","platform":"matrix"},"unknown":true}"#,
        )
        .unwrap();
        assert_eq!(parsed.action, "get_status");
        assert_eq!(parsed.params["a"], 1);
        assert_eq!(parsed.echo.as_deref(), Some("e"));
        assert_eq!(parsed.self_user_id.as_deref(), Some("@b:x"));
        assert_eq!(parsed.self_platform.as_deref(), Some("matrix"));
    }

    #[test]
    fn parse_action_echo_empty_or_missing_and_self_partial() {
        let parsed =
            parse_action_request(r#"{"action":"get_status","params":{},"echo":""}"#).unwrap();
        assert_eq!(parsed.echo, None);
        assert_eq!(parsed.self_user_id, None);
        assert_eq!(parsed.self_platform, None);

        let parsed = parse_action_request(
            r#"{"action":"get_status","params":{},"self":{"platform":"matrix"}}"#,
        )
        .unwrap();
        assert_eq!(parsed.self_user_id, None);
        assert_eq!(parsed.self_platform.as_deref(), Some("matrix"));

        let parsed = parse_action_request(
            r#"{"action":"get_status","params":{},"self":{"user_id":"u"}}"#,
        )
        .unwrap();
        assert_eq!(parsed.self_user_id.as_deref(), Some("u"));
        assert_eq!(parsed.self_platform, None);
    }

    #[test]
    fn parse_action_invalid_cases() {
        let cases = [
            "not json",
            "[]",
            r#""str""#,
            r#"{"params":{}}"#,
            r#"{"action":123,"params":{}}"#,
            r#"{"action":"","params":{}}"#,
            r#"{"action":"   ","params":{}}"#,
            r#"{"action":"get_status"}"#,
            r#"{"action":"get_status","params":[]}"#,
            r#"{"action":"get_status","params":null}"#,
            r#"{"action":"get_status","params":{},"echo":1}"#,
            r#"{"action":"get_status","params":{},"echo":null}"#,
            r#"{"action":"get_status","params":{},"self":"x"}"#,
            r#"{"action":"get_status","params":{},"self":null}"#,
            r#"{"action":"get_status","params":{},"self":{"user_id":1}}"#,
            r#"{"action":"get_status","params":{},"self":{"platform":true}}"#,
        ];
        for case in cases {
            let err = parse_action_request(case).unwrap_err();
            assert_eq!(err.retcode, 10001, "case: {case}");
        }
    }

    #[test]
    fn param_helpers() {
        let params: Map<String, Value> = serde_json::from_value(json!({
            "s": "hello",
            "i": -7,
            "b": true,
            "b64": STANDARD.encode(b"abc"),
            "obj": {"k": 1},
            "map": {"X-A": "1"},
            "null": null,
        }))
        .unwrap();

        assert_eq!(required_string(&params, "s").unwrap(), "hello");
        assert_eq!(required_string(&params, "missing").unwrap_err().retcode, 10003);
        assert_eq!(required_string(&params, "i").unwrap_err().retcode, 10003);
        assert_eq!(required_string(&params, "null").unwrap_err().retcode, 10003);

        assert_eq!(optional_string(&params, "s").unwrap().as_deref(), Some("hello"));
        assert_eq!(optional_string(&params, "missing").unwrap(), None);
        assert_eq!(optional_string(&params, "null").unwrap(), None);
        assert_eq!(optional_string(&params, "i").unwrap_err().retcode, 10003);

        assert_eq!(required_i64(&params, "i").unwrap(), -7);
        assert_eq!(required_i64(&params, "s").unwrap_err().retcode, 10003);
        assert_eq!(required_i64(&params, "missing").unwrap_err().retcode, 10003);

        assert_eq!(optional_i64(&params, "i", 5).unwrap(), -7);
        assert_eq!(optional_i64(&params, "missing", 5).unwrap(), 5);
        assert_eq!(optional_i64(&params, "null", 5).unwrap(), 5);
        assert_eq!(optional_i64(&params, "s", 5).unwrap_err().retcode, 10003);

        assert_eq!(optional_bool(&params, "b").unwrap(), Some(true));
        assert_eq!(optional_bool(&params, "missing").unwrap(), None);
        assert_eq!(optional_bool(&params, "null").unwrap(), None);
        assert_eq!(optional_bool(&params, "s").unwrap_err().retcode, 10003);

        assert_eq!(required_base64(&params, "b64").unwrap(), b"abc");
        assert_eq!(required_base64(&params, "s").unwrap_err().retcode, 10003);
        assert_eq!(required_base64(&params, "missing").unwrap_err().retcode, 10003);

        assert_eq!(required_object(&params, "obj").unwrap()["k"], 1);
        assert_eq!(required_object(&params, "s").unwrap_err().retcode, 10003);
        assert_eq!(required_object(&params, "missing").unwrap_err().retcode, 10003);

        let map = optional_string_map(&params, "map").unwrap().unwrap();
        assert_eq!(map.get("X-A").map(String::as_str), Some("1"));
        assert_eq!(optional_string_map(&params, "missing").unwrap(), None);
        assert_eq!(optional_string_map(&params, "null").unwrap(), None);
        assert_eq!(optional_string_map(&params, "obj").unwrap_err().retcode, 10003);
        let bad: Map<String, Value> = serde_json::from_value(json!({"h": {"a": 1}})).unwrap();
        assert_eq!(optional_string_map(&bad, "h").unwrap_err().retcode, 10003);
    }

    #[test]
    fn parse_segments_string_object_array_and_invalid() {
        let from_str = parse_message_segments(&json!("你好")).unwrap();
        assert_eq!(from_str.len(), 1);
        assert_eq!(from_str[0].segment_type, "text");
        assert_eq!(from_str[0].data["text"], "你好");

        let from_obj =
            parse_message_segments(&json!({"type":"image","data":{"file_id":"ob12:x"}})).unwrap();
        assert_eq!(from_obj.len(), 1);
        assert_eq!(from_obj[0].segment_type, "image");
        assert_eq!(from_obj[0].data["file_id"], "ob12:x");

        let from_arr = parse_message_segments(&json!([
            {"type":"text","data":{"text":"a"}},
            {"type":"mention","data":{"user_id":"u"}}
        ]))
        .unwrap();
        assert_eq!(from_arr.len(), 2);
        assert_eq!(from_arr[1].segment_type, "mention");

        let empty_arr = parse_message_segments(&json!([])).unwrap();
        assert!(empty_arr.is_empty());

        for bad in [
            json!(123),
            json!(null),
            json!(true),
            json!([{"type":"text"}]),
            json!([{"data":{}}]),
            json!([{"type":"","data":{}}]),
            json!([{"type":1,"data":{}}]),
            json!([{"type":"text","data":[]}]),
            json!([{"type":"text","data":null}]),
            json!(["str"]),
        ] {
            let err = parse_message_segments(&bad).unwrap_err();
            assert_eq!(err.retcode, 10006, "bad: {bad}");
        }

        let seg = segment("text", {
            let mut m = Map::new();
            m.insert("text".to_string(), json!("hi"));
            m
        });
        assert_eq!(seg.segment_type, "text");
    }

    #[test]
    fn alt_message_maps_all_segment_types() {
        let segs = vec![
            json!({"type":"reply","data":{"message_id":"m1","user_id":"u1"}}),
            json!({"type":"mention","data":{"user_id":"u1"}}),
            json!({"type":"mention_all","data":{}}),
            json!({"type":"text","data":{"text":"hello "}}),
            json!({"type":"image","data":{"file_id":"x"}}),
            json!({"type":"voice","data":{"file_id":"x"}}),
            json!({"type":"audio","data":{"file_id":"x"}}),
            json!({"type":"video","data":{"file_id":"x"}}),
            json!({"type":"file","data":{"file_id":"x"}}),
            json!({"type":"location","data":{"title":""}}),
            json!({"type":"location","data":{"title":"公司"}}),
            json!({"type":"custom_thing","data":{}}),
        ];
        assert_eq!(
            alt_message_from_segments(&segs),
            "[回复]@u1@全体成员hello [图片][语音][音频][视频][文件][位置][位置:公司][custom_thing]"
        );

        // MessageSegment 版本
        let msgs = parse_message_segments(&json!([
            {"type":"text","data":{"text":"a"}},
            {"type":"image","data":{}}
        ]))
        .unwrap();
        assert_eq!(alt_message_from_message_segments(&msgs), "a[图片]");
    }

    #[test]
    fn file_id_roundtrip_and_invalid_values() {
        let encoded = encode_file_id("mxc://example.org/abc123").unwrap();
        assert!(encoded.starts_with("ob12:"));
        assert!(!encoded.contains('='));
        let (server, media) = decode_file_id(&encoded).unwrap();
        assert_eq!(server.as_str(), "example.org");
        assert_eq!(media, "abc123");

        // 带端口的服务器与复杂 media id
        let encoded2 = encode_file_id("mxc://example.org:8448/media_ABC-123").unwrap();
        let (server2, media2) = decode_file_id(&encoded2).unwrap();
        assert_eq!(server2.as_str(), "example.org:8448");
        assert_eq!(media2, "media_ABC-123");

        for bad in [
            "",
            "mxc://",
            "mxc://example.org",
            "mxc://example.org/",
            "mxc:///abc",
            "mxc://bad server/abc",
            "mxc://example.org/a/b",
            "https://example.org/abc",
        ] {
            let err = encode_file_id(bad).unwrap_err();
            assert_eq!(err.retcode, 10003, "bad mxc: {bad}");
        }

        // 非 ob12 前缀
        assert_eq!(decode_file_id("ob11:abc").unwrap_err().retcode, 10003);
        assert_eq!(decode_file_id("ob12:").unwrap_err().retcode, 10003);
        assert_eq!(decode_file_id("ob12:!!!not-base64").unwrap_err().retcode, 10003);
        // 解码后不是合法 mxc URI
        let forged = format!("ob12:{}", URL_SAFE_NO_PAD.encode(b"https://example.org/x"));
        assert_eq!(decode_file_id(&forged).unwrap_err().retcode, 10003);
        let forged2 = format!("ob12:{}", URL_SAFE_NO_PAD.encode(b"mxc://"));
        assert_eq!(decode_file_id(&forged2).unwrap_err().retcode, 10003);
    }

    #[test]
    fn event_envelope_and_meta_events() {
        let mut extra = Map::new();
        extra.insert("foo".to_string(), json!("bar"));
        let ev = event_envelope(
            "evt1",
            123.5,
            "message",
            "private",
            "",
            Some("@bot:example.org"),
            extra,
        );
        assert_eq!(ev["id"], "evt1");
        assert_eq!(ev["time"], 123.5);
        assert_eq!(ev["type"], "message");
        assert_eq!(ev["detail_type"], "private");
        assert_eq!(ev["sub_type"], "");
        assert_eq!(ev["foo"], "bar");
        assert_eq!(ev["self"]["platform"], "matrix");
        assert_eq!(ev["self"]["user_id"], "@bot:example.org");

        let connect = meta_connect_event(get_version_payload());
        assert_eq!(connect["type"], "meta");
        assert_eq!(connect["detail_type"], "connect");
        assert_eq!(connect["sub_type"], "");
        assert!(connect.get("self").is_none());
        assert!(connect["id"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(connect["time"].as_f64().unwrap() > 0.0);
        assert_eq!(connect["version"]["impl"], "conduit");
        assert_eq!(connect["version"]["onebot_version"], "12");

        let hb = meta_heartbeat_event(30000);
        assert_eq!(hb["type"], "meta");
        assert_eq!(hb["detail_type"], "heartbeat");
        assert_eq!(hb["sub_type"], "");
        assert_eq!(hb["interval"], 30000);
        assert!(hb.get("self").is_none());

        let status = get_status_payload("@bot:example.org", true);
        let su = meta_status_update_event(status.clone());
        assert_eq!(su["type"], "meta");
        assert_eq!(su["detail_type"], "status_update");
        assert_eq!(su["sub_type"], "");
        assert_eq!(su["status"], status);
        assert!(su.get("self").is_none());
    }

    #[test]
    fn payloads_and_ids() {
        let version = get_version_payload();
        assert_eq!(version["impl"], "conduit");
        assert_eq!(version["onebot_version"], "12");
        assert!(version["version"].as_str().is_some());

        let status = get_status_payload("@bot:example.org", false);
        assert_eq!(status["good"], true);
        assert_eq!(status["bots"][0]["self"]["platform"], "matrix");
        assert_eq!(status["bots"][0]["self"]["user_id"], "@bot:example.org");
        assert_eq!(status["bots"][0]["online"], false);

        let a = new_event_id("evt");
        let b = new_event_id("evt");
        assert!(a.starts_with("evt_"));
        assert!(!a.is_empty());
        assert_ne!(a, b);
        assert!(!new_event_id("").is_empty());
        assert!(now_secs_f64() > 0.0);
    }
}
