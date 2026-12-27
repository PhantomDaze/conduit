//! Matrix 事件/消息内容到 OneBot V12 事件与消息段的纯转换逻辑。
//!
//! 本模块不访问全局 `services()`，所有函数均为纯函数，便于单元测试。
//! 除 OneBot V12 标准事件外，还定义了几个文档化的扩展 notice 事件：
//! `matrix.message_edit`、`matrix.reaction`，以及 `matrix.knock` 子类型等。

use ruma::{OwnedRoomId, OwnedUserId};
use serde_json::{Map, Value, json};

use super::protocol::{self, OneBotError, encode_file_id};

/// 房间类型分类。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoomKind {
    /// 私聊房间（可选的对方用户 ID）。
    Private {
        /// 对方用户 ID。
        peer: Option<OwnedUserId>,
    },
    /// 群组房间。
    Group,
    /// 频道（属于某个 guild/space）。
    Channel {
        /// 所属 guild（Matrix space）的房间 ID。
        guild_id: OwnedRoomId,
    },
    /// Guild（Matrix space 本身）。
    Guild,
}

/// 转换后的消息：OneBot 消息段数组与 alt_message。
#[derive(Debug, Clone, PartialEq)]
pub struct ConvertedMessage {
    /// OneBot 消息段数组，每个元素形如 `{"type": ..., "data": {...}}`。
    pub segments: Vec<Value>,
    /// 可读文本摘要。
    pub alt_message: String,
}

/// 构造消息段值。
fn segment(seg_type: &str, data: Value) -> Value {
    json!({
        "type": seg_type,
        "data": data,
    })
}

/// 判断内容是否为编辑（`m.replace` 或包含 `m.new_content`）。
fn is_edit_content(content: &Value) -> bool {
    if content.get("m.new_content").is_some() {
        return true;
    }
    content
        .get("m.relates_to")
        .and_then(|r| r.get("rel_type"))
        .and_then(Value::as_str)
        == Some("m.replace")
}

/// 提取被回复的事件 ID（支持新式 `m.relates_to.m.in_reply_to` 与旧式 `m.in_reply_to`）。
fn reply_event_id(content: &Value) -> Option<&str> {
    content
        .get("m.relates_to")
        .and_then(|r| r.get("m.in_reply_to"))
        .and_then(|i| i.get("event_id"))
        .and_then(Value::as_str)
        .or_else(|| {
            content
                .get("m.in_reply_to")
                .and_then(|i| i.get("event_id"))
                .and_then(Value::as_str)
        })
}

/// 媒体来源分类。
enum MediaSource<'a> {
    /// 合法的 mxc URL。
    Mxc(&'a str),
    /// 存在加密 file 对象但没有 url，无法解密。
    EncryptedUnavailable,
    /// url 非 mxc 或缺失。
    Missing,
}

/// 从消息内容提取媒体 URL。
fn media_source(content: &Value) -> MediaSource<'_> {
    // 顶层 url 优先
    if let Some(url) = content.get("url").and_then(Value::as_str) {
        if url.starts_with("mxc://") {
            return MediaSource::Mxc(url);
        }
        return MediaSource::Missing;
    }

    // 加密附件通常放在 file 对象中
    if let Some(file) = content.get("file").and_then(Value::as_object) {
        if let Some(url) = file.get("url").and_then(Value::as_str) {
            if url.starts_with("mxc://") {
                return MediaSource::Mxc(url);
            }
            return MediaSource::Missing;
        }
        return MediaSource::EncryptedUnavailable;
    }

    MediaSource::Missing
}

/// 追加媒体段；非法/缺失 url 或加密不可用时降级为 text 占位。
///
/// `from_bridge = true` 表示内容来自 E2EE 桥接服务解密事件：v1 不支持加密媒体，
/// 即使 content 中带有 mxc URL（可能仍是密文地址）也一律输出占位文本，不生成 file_id。
fn push_media_segment(
    segments: &mut Vec<Value>,
    content: &Value,
    seg_type: &str,
    placeholder: &str,
    from_bridge: bool,
) -> Result<(), OneBotError> {
    if from_bridge {
        segments.push(segment("text", json!({ "text": "[加密附件不可用]" })));
        return Ok(());
    }
    match media_source(content) {
        MediaSource::Mxc(uri) => {
            let file_id = encode_file_id(uri)?;
            segments.push(segment(seg_type, json!({ "file_id": file_id })));
        }
        MediaSource::EncryptedUnavailable => {
            segments.push(segment("text", json!({ "text": "[加密附件不可用]" })));
        }
        MediaSource::Missing => {
            segments.push(segment("text", json!({ "text": placeholder })));
        }
    }
    Ok(())
}

/// 解析 `geo:lat,lon`（兼容 geo URI 参数 `;u=...`）。
fn parse_geo_uri(content: &Value) -> Option<(f64, f64)> {
    let uri = content
        .get("geo_uri")
        .and_then(Value::as_str)
        .or_else(|| {
            content
                .get("org.matrix.msc3488.location")
                .and_then(|l| l.get("uri"))
                .and_then(Value::as_str)
        })?;
    let rest = uri.strip_prefix("geo:")?;
    let coords = rest.split(';').next().unwrap_or(rest);
    let (lat_str, lon_str) = coords.split_once(',')?;
    let lat: f64 = lat_str.trim().parse().ok()?;
    let lon: f64 = lon_str.trim().parse().ok()?;
    if !lat.is_finite() || !lon.is_finite() {
        return None;
    }
    if !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
        return None;
    }
    Some((lat, lon))
}

/// 将 Matrix 消息内容转换为 OneBot 消息段与 alt_message。
///
/// 返回 `Ok(None)` 表示该内容不应生成消息（例如编辑事件，由调用方另行处理）。
#[allow(dead_code)] // 公开辅助函数，供测试与外部复用
pub fn content_to_message(
    content: &Value,
    bot_user_id: &str,
    reply_sender: Option<&str>,
) -> Result<Option<ConvertedMessage>, OneBotError> {
    content_to_message_with_bridge(content, bot_user_id, reply_sender, false)
}

/// 将 E2EE 桥接服务解密后的 Matrix 消息内容转换为 OneBot 消息段。
///
/// 与 [`content_to_message`] 的唯一区别：所有媒体类型（image/audio/voice/video/file）
/// 均输出 `[加密附件不可用]` 占位文本，绝不把可能仍是密文的 mxc URL 编码为 file_id。
#[allow(dead_code)] // 公开辅助函数，供测试与外部复用
pub fn content_to_message_from_bridge(
    content: &Value,
    bot_user_id: &str,
    reply_sender: Option<&str>,
) -> Result<Option<ConvertedMessage>, OneBotError> {
    content_to_message_with_bridge(content, bot_user_id, reply_sender, true)
}

fn content_to_message_with_bridge(
    content: &Value,
    _bot_user_id: &str,
    reply_sender: Option<&str>,
    from_bridge: bool,
) -> Result<Option<ConvertedMessage>, OneBotError> {
    let Some(obj) = content.as_object() else {
        return Ok(None);
    };

    // 编辑事件由 convert_edit_event 处理
    if is_edit_content(content) {
        return Ok(None);
    }

    let mut segments: Vec<Value> = Vec::new();

    // 1. 回复段
    if let Some(reply_id) = reply_event_id(content) {
        segments.push(segment(
            "reply",
            json!({
                "message_id": reply_id,
                "user_id": reply_sender.unwrap_or(""),
            }),
        ));
    }

    // 2. mention / mention_all 段
    if let Some(mentions) = obj.get("m.mentions").and_then(Value::as_object) {
        if let Some(user_ids) = mentions.get("user_ids").and_then(Value::as_array) {
            for uid in user_ids {
                let Some(uid) = uid.as_str().filter(|s| !s.is_empty()) else {
                    continue;
                };
                // 跳过与 reply_sender 重复的 mention
                if Some(uid) == reply_sender {
                    continue;
                }
                segments.push(segment("mention", json!({ "user_id": uid })));
            }
        }
        if mentions.get("room").and_then(Value::as_bool) == Some(true) {
            segments.push(segment("mention_all", json!({})));
        }
    }

    // 3. 主体内容
    let msgtype = obj.get("msgtype").and_then(Value::as_str);
    let body = obj.get("body").and_then(Value::as_str);
    match msgtype {
        Some("m.text" | "m.notice" | "m.emote") => {
            if let Some(body) = body {
                segments.push(segment("text", json!({ "text": body })));
            }
        }
        Some("m.image") => {
            push_media_segment(&mut segments, content, "image", "[图片]", from_bridge)?;
        }
        Some("m.audio") | Some("m.voice") => {
            let is_voice = msgtype == Some("m.voice")
                || obj.contains_key("org.matrix.msc3245.voice");
            if is_voice {
                push_media_segment(&mut segments, content, "voice", "[语音]", from_bridge)?;
            } else {
                push_media_segment(&mut segments, content, "audio", "[音频]", from_bridge)?;
            }
        }
        Some("m.video") => {
            push_media_segment(&mut segments, content, "video", "[视频]", from_bridge)?;
        }
        Some("m.file") => {
            push_media_segment(&mut segments, content, "file", "[文件]", from_bridge)?;
        }
        Some("m.location") => {
            if let Some((latitude, longitude)) = parse_geo_uri(content) {
                let title = obj
                    .get("title")
                    .and_then(Value::as_str)
                    .or_else(|| body)
                    .unwrap_or("");
                let content_text = obj
                    .get("content")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        obj.get("org.matrix.msc3488.location")
                            .and_then(|l| l.get("description"))
                            .and_then(Value::as_str)
                    })
                    .or_else(|| obj.get("description").and_then(Value::as_str))
                    .or_else(|| body)
                    .unwrap_or("");
                segments.push(segment(
                    "location",
                    json!({
                        "latitude": latitude,
                        "longitude": longitude,
                        "title": title,
                        "content": content_text,
                    }),
                ));
            } else {
                // geo URI 无效时降级为文本
                let text = body.filter(|s| !s.is_empty()).unwrap_or("[位置]");
                segments.push(segment("text", json!({ "text": text })));
            }
        }
        // 未知或缺失 msgtype：只要 body 是字符串就降级为 text
        _ => {
            if let Some(body) = body {
                segments.push(segment("text", json!({ "text": body })));
            }
        }
    }

    if segments.is_empty() {
        return Ok(None);
    }

    let alt_message = protocol::alt_message_from_segments(&segments);
    Ok(Some(ConvertedMessage {
        segments,
        alt_message,
    }))
}

/// 根据 RoomKind 向事件 extra 中追加 group_id / channel_id / guild_id 字段。
fn insert_kind_fields(kind: &RoomKind, room_id: &str, extra: &mut Map<String, Value>) {
    match kind {
        RoomKind::Private { .. } | RoomKind::Guild => {}
        RoomKind::Group => {
            extra.insert("group_id".to_string(), json!(room_id));
        }
        RoomKind::Channel { guild_id } => {
            extra.insert("guild_id".to_string(), json!(guild_id.as_str()));
            extra.insert("channel_id".to_string(), json!(room_id));
        }
    }
}

/// 构造 notice 事件。
fn notice_event(
    event_id: &str,
    timestamp_ms: u64,
    detail_type: &str,
    sub_type: &str,
    bot_user_id: &str,
    extra: Map<String, Value>,
) -> Value {
    protocol::event_envelope(
        event_id,
        timestamp_ms as f64 / 1000.0,
        "notice",
        detail_type,
        sub_type,
        Some(bot_user_id),
        extra,
    )
}

/// 将 Matrix 房间消息事件转换为 OneBot message 事件。
///
/// 过滤：加密事件、自身发送的消息、编辑事件、Guild 房间消息均返回 `None`。
#[allow(clippy::too_many_arguments)]
pub fn convert_message_event(
    event_id: &str,
    room_id: &str,
    sender: &str,
    timestamp_ms: u64,
    event_type: &str,
    content: &Value,
    kind: &RoomKind,
    bot_user_id: &str,
    reply_sender: Option<&str>,
) -> Option<Value> {
    convert_message_event_with_bridge(
        event_id,
        room_id,
        sender,
        timestamp_ms,
        event_type,
        content,
        kind,
        bot_user_id,
        reply_sender,
        false,
    )
}

/// 将 E2EE 桥接解密后的 `m.room.message`（非编辑）转换为 OneBot message 事件。
///
/// 媒体内容按 bridge 策略输出占位文本；其余字段与明文 PDU 路径一致。
#[allow(clippy::too_many_arguments)]
pub fn convert_message_event_from_bridge(
    event_id: &str,
    room_id: &str,
    sender: &str,
    timestamp_ms: u64,
    content: &Value,
    kind: &RoomKind,
    bot_user_id: &str,
    reply_sender: Option<&str>,
) -> Option<Value> {
    convert_message_event_with_bridge(
        event_id,
        room_id,
        sender,
        timestamp_ms,
        ALLOWED_BRIDGE_EVENT_TYPE,
        content,
        kind,
        bot_user_id,
        reply_sender,
        true,
    )
}

/// 桥接解密事件 v1 唯一允许的事件类型。
const ALLOWED_BRIDGE_EVENT_TYPE: &str = "m.room.message";

#[allow(clippy::too_many_arguments)]
fn convert_message_event_with_bridge(
    event_id: &str,
    room_id: &str,
    sender: &str,
    timestamp_ms: u64,
    event_type: &str,
    content: &Value,
    kind: &RoomKind,
    bot_user_id: &str,
    reply_sender: Option<&str>,
    from_bridge: bool,
) -> Option<Value> {
    // 加密事件不转换（无法解密）
    if event_type == "m.room.encrypted" {
        return None;
    }
    // 自身消息不回推，防止回环
    if sender == bot_user_id {
        return None;
    }
    // Guild 不产生标准消息事件
    if matches!(kind, RoomKind::Guild) {
        return None;
    }
    // 编辑事件不产生 message 事件
    if is_edit_content(content) {
        return None;
    }

    let converted = content_to_message_with_bridge(content, bot_user_id, reply_sender, from_bridge)
        .ok()??;

    let (detail_type, mut extra) = match kind {
        RoomKind::Private { .. } => ("private", Map::new()),
        RoomKind::Group => ("group", Map::new()),
        RoomKind::Channel { .. } => ("channel", Map::new()),
        RoomKind::Guild => return None,
    };
    insert_kind_fields(kind, room_id, &mut extra);
    extra.insert("message_id".to_string(), json!(event_id));
    extra.insert("message".to_string(), Value::Array(converted.segments));
    extra.insert("alt_message".to_string(), json!(converted.alt_message));
    // 私聊/群组/频道的标准消息事件均带 user_id（发送者）
    extra.insert("user_id".to_string(), json!(sender));

    Some(protocol::event_envelope(
        event_id,
        timestamp_ms as f64 / 1000.0,
        "message",
        detail_type,
        "",
        Some(bot_user_id),
        extra,
    ))
}

/// 将 Matrix 编辑事件（`m.replace`）转换为扩展 notice 事件 `matrix.message_edit`。
#[allow(clippy::too_many_arguments)]
pub fn convert_edit_event(
    event_id: &str,
    room_id: &str,
    sender: &str,
    timestamp_ms: u64,
    content: &Value,
    kind: &RoomKind,
    bot_user_id: &str,
    reply_sender: Option<&str>,
) -> Option<Value> {
    convert_edit_event_with_bridge(
        event_id,
        room_id,
        sender,
        timestamp_ms,
        content,
        kind,
        bot_user_id,
        reply_sender,
        false,
    )
}

/// 将 E2EE 桥接解密后的编辑事件（`m.replace`）转换为 `matrix.message_edit` notice。
#[allow(clippy::too_many_arguments)]
pub fn convert_edit_event_from_bridge(
    event_id: &str,
    room_id: &str,
    sender: &str,
    timestamp_ms: u64,
    content: &Value,
    kind: &RoomKind,
    bot_user_id: &str,
    reply_sender: Option<&str>,
) -> Option<Value> {
    convert_edit_event_with_bridge(
        event_id,
        room_id,
        sender,
        timestamp_ms,
        content,
        kind,
        bot_user_id,
        reply_sender,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn convert_edit_event_with_bridge(
    event_id: &str,
    room_id: &str,
    sender: &str,
    timestamp_ms: u64,
    content: &Value,
    kind: &RoomKind,
    bot_user_id: &str,
    reply_sender: Option<&str>,
    from_bridge: bool,
) -> Option<Value> {
    if sender == bot_user_id || matches!(kind, RoomKind::Guild) {
        return None;
    }

    let relates = content.get("m.relates_to")?;
    let replaces = relates.get("event_id")?.as_str()?;
    let new_content = content.get("m.new_content")?;
    let converted =
        content_to_message_with_bridge(new_content, bot_user_id, reply_sender, from_bridge)
            .ok()??;

    let mut extra = Map::new();
    extra.insert("message_id".to_string(), json!(event_id));
    extra.insert("matrix.replaces".to_string(), json!(replaces));
    extra.insert("user_id".to_string(), json!(sender));
    extra.insert("message".to_string(), Value::Array(converted.segments));
    extra.insert("alt_message".to_string(), json!(converted.alt_message));
    extra.insert("matrix.room_id".to_string(), json!(room_id));
    insert_kind_fields(kind, room_id, &mut extra);

    Some(notice_event(
        event_id,
        timestamp_ms,
        "matrix.message_edit",
        "",
        bot_user_id,
        extra,
    ))
}

/// 计算成员变动 notice 的 sub_type。
fn membership_sub_type(membership: &str, sender: &str, target: &str) -> &'static str {
    match membership {
        "join" if sender == target => "join",
        "join" => "invite",
        "invite" => "invite",
        "leave" if sender == target => "leave",
        "leave" | "ban" => "kick",
        "knock" => "matrix.knock",
        _ => "",
    }
}

/// 将 Matrix 成员状态变化转换为 OneBot 成员变动 notice 事件。
///
/// membership 未变化（如仅 profile 变化）时返回 `None`。
#[allow(clippy::too_many_arguments)]
pub fn convert_member_notice(
    event_id: &str,
    sender: &str,
    timestamp_ms: u64,
    room_id: &str,
    target_user_id: &str,
    membership: &str,
    prev_membership: Option<&str>,
    kind: &RoomKind,
    bot_user_id: &str,
) -> Option<Value> {
    let membership = membership.to_ascii_lowercase();

    // 成员状态未变化（例如仅显示名/头像变化）=> 不产生事件
    if let Some(prev) = prev_membership {
        if prev.eq_ignore_ascii_case(&membership) {
            return None;
        }
    }

    let is_increase = matches!(membership.as_str(), "join" | "invite" | "knock");
    let is_decrease = matches!(membership.as_str(), "leave" | "ban");
    if !is_increase && !is_decrease {
        return None;
    }

    match kind {
        RoomKind::Private { .. } => {
            // 私聊只关心对方（非 bot 自身）的加入/离开
            if target_user_id == bot_user_id {
                return None;
            }
            let detail_type = match membership.as_str() {
                "join" | "invite" => "friend_increase",
                "leave" | "ban" => "friend_decrease",
                // 私聊不处理 knock 等其他状态
                _ => return None,
            };
            let mut extra = Map::new();
            extra.insert("user_id".to_string(), json!(target_user_id));
            Some(notice_event(
                event_id,
                timestamp_ms,
                detail_type,
                "",
                bot_user_id,
                extra,
            ))
        }
        RoomKind::Group => {
            let detail_type = if is_increase {
                "group_member_increase"
            } else {
                "group_member_decrease"
            };
            let mut extra = Map::new();
            extra.insert("group_id".to_string(), json!(room_id));
            extra.insert("user_id".to_string(), json!(target_user_id));
            extra.insert("operator_id".to_string(), json!(sender));
            let sub_type = membership_sub_type(&membership, sender, target_user_id);
            Some(notice_event(
                event_id,
                timestamp_ms,
                detail_type,
                sub_type,
                bot_user_id,
                extra,
            ))
        }
        RoomKind::Channel { guild_id } => {
            let detail_type = if is_increase {
                "channel_member_increase"
            } else {
                "channel_member_decrease"
            };
            let mut extra = Map::new();
            extra.insert("guild_id".to_string(), json!(guild_id.as_str()));
            extra.insert("channel_id".to_string(), json!(room_id));
            extra.insert("user_id".to_string(), json!(target_user_id));
            extra.insert("operator_id".to_string(), json!(sender));
            let sub_type = membership_sub_type(&membership, sender, target_user_id);
            Some(notice_event(
                event_id,
                timestamp_ms,
                detail_type,
                sub_type,
                bot_user_id,
                extra,
            ))
        }
        RoomKind::Guild => {
            let detail_type = if is_increase {
                "guild_member_increase"
            } else {
                "guild_member_decrease"
            };
            let mut extra = Map::new();
            extra.insert("guild_id".to_string(), json!(room_id));
            extra.insert("user_id".to_string(), json!(target_user_id));
            extra.insert("operator_id".to_string(), json!(sender));
            let sub_type = membership_sub_type(&membership, sender, target_user_id);
            Some(notice_event(
                event_id,
                timestamp_ms,
                detail_type,
                sub_type,
                bot_user_id,
                extra,
            ))
        }
    }
}

/// 将 Matrix 撤回/删除事件转换为 OneBot 消息删除 notice 事件。
#[allow(clippy::too_many_arguments)]
pub fn convert_redaction_notice(
    event_id: &str,
    sender: &str,
    timestamp_ms: u64,
    room_id: &str,
    target_message_id: &str,
    original_sender: Option<&str>,
    kind: &RoomKind,
    bot_user_id: &str,
) -> Option<Value> {
    let user_id = original_sender.unwrap_or("");
    match kind {
        RoomKind::Private { .. } => {
            let mut extra = Map::new();
            extra.insert("message_id".to_string(), json!(target_message_id));
            extra.insert("user_id".to_string(), json!(user_id));
            Some(notice_event(
                event_id,
                timestamp_ms,
                "private_message_delete",
                "",
                bot_user_id,
                extra,
            ))
        }
        RoomKind::Group => {
            let sub_type = if original_sender == Some(sender) {
                "recall"
            } else {
                "delete"
            };
            let mut extra = Map::new();
            extra.insert("group_id".to_string(), json!(room_id));
            extra.insert("message_id".to_string(), json!(target_message_id));
            extra.insert("user_id".to_string(), json!(user_id));
            extra.insert("operator_id".to_string(), json!(sender));
            Some(notice_event(
                event_id,
                timestamp_ms,
                "group_message_delete",
                sub_type,
                bot_user_id,
                extra,
            ))
        }
        RoomKind::Channel { guild_id } => {
            let sub_type = if original_sender == Some(sender) {
                "recall"
            } else {
                "delete"
            };
            let mut extra = Map::new();
            extra.insert("guild_id".to_string(), json!(guild_id.as_str()));
            extra.insert("channel_id".to_string(), json!(room_id));
            extra.insert("message_id".to_string(), json!(target_message_id));
            extra.insert("user_id".to_string(), json!(user_id));
            extra.insert("operator_id".to_string(), json!(sender));
            Some(notice_event(
                event_id,
                timestamp_ms,
                "channel_message_delete",
                sub_type,
                bot_user_id,
                extra,
            ))
        }
        RoomKind::Guild => None,
    }
}

/// 将 Matrix 表情反应事件转换为扩展 notice 事件 `matrix.reaction`。
pub fn convert_reaction_notice(
    event_id: &str,
    sender: &str,
    timestamp_ms: u64,
    room_id: &str,
    content: &Value,
    kind: &RoomKind,
    bot_user_id: &str,
) -> Option<Value> {
    if matches!(kind, RoomKind::Guild) {
        return None;
    }
    let relates = content.get("m.relates_to")?;
    if relates.get("rel_type").and_then(Value::as_str) != Some("m.annotation") {
        return None;
    }
    let target_event_id = relates.get("event_id")?.as_str()?;
    let key = relates.get("key")?.as_str()?;

    let mut extra = Map::new();
    extra.insert("message_id".to_string(), json!(target_event_id));
    extra.insert("user_id".to_string(), json!(sender));
    extra.insert("matrix.room_id".to_string(), json!(room_id));
    extra.insert("matrix.event_id".to_string(), json!(event_id));
    extra.insert("matrix.key".to_string(), json!(key));
    extra.insert("matrix.sender".to_string(), json!(sender));
    insert_kind_fields(kind, room_id, &mut extra);

    Some(notice_event(
        event_id,
        timestamp_ms,
        "matrix.reaction",
        "",
        bot_user_id,
        extra,
    ))
}

/// 将 Matrix space 子房间状态事件转换为 channel_create / channel_delete notice 事件。
/// `content` 为空对象表示删除，否则表示创建。
pub fn convert_space_child_notice(
    event_id: &str,
    sender: &str,
    timestamp_ms: u64,
    guild_id: &str,
    child_room_id: &str,
    content: &Value,
    bot_user_id: &str,
) -> Option<Value> {
    let is_empty = content
        .as_object()
        .map(|m| m.is_empty())
        .unwrap_or(true);
    let detail_type = if is_empty {
        "channel_delete"
    } else {
        "channel_create"
    };
    let mut extra = Map::new();
    extra.insert("guild_id".to_string(), json!(guild_id));
    extra.insert("channel_id".to_string(), json!(child_room_id));
    extra.insert("operator_id".to_string(), json!(sender));
    Some(notice_event(
        event_id,
        timestamp_ms,
        detail_type,
        "",
        bot_user_id,
        extra,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    fn uid(s: &str) -> OwnedUserId {
        ruma::UserId::parse(s).unwrap().to_owned()
    }

    fn rid(s: &str) -> OwnedRoomId {
        ruma::RoomId::parse(s).unwrap().to_owned()
    }

    fn private() -> RoomKind {
        RoomKind::Private {
            peer: Some(uid("@alice:example.org")),
        }
    }

    fn channel() -> RoomKind {
        RoomKind::Channel {
            guild_id: rid("!guild:example.org"),
        }
    }

    const BOT: &str = "@bot:example.org";
    const ROOM: &str = "!room:example.org";
    const GUILD: &str = "!guild:example.org";
    const SENDER: &str = "@alice:example.org";
    const TARGET: &str = "@bob:example.org";

    fn seg_types(converted: &ConvertedMessage) -> Vec<&str> {
        converted
            .segments
            .iter()
            .map(|s| s["type"].as_str().unwrap())
            .collect()
    }

    #[test]
    fn convert_all_ten_segment_types_from_matrix_content() {
        // 1. text / notice / emote
        for msgtype in ["m.text", "m.notice", "m.emote"] {
            let c = content_to_message(
                &json!({"msgtype": msgtype, "body": "你好"}),
                BOT,
                None,
            )
            .unwrap()
            .unwrap();
            assert_eq!(c.segments, vec![json!({"type":"text","data":{"text":"你好"}})]);
            assert_eq!(c.alt_message, "你好");
        }

        // 2. image
        let c = content_to_message(
            &json!({"msgtype":"m.image","body":"pic.png","url":"mxc://example.org/img1"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["image"]);
        let file_id = c.segments[0]["data"]["file_id"].as_str().unwrap();
        assert!(file_id.starts_with("ob12:"));
        let (server, media) = protocol::decode_file_id(file_id).unwrap();
        assert_eq!(server.as_str(), "example.org");
        assert_eq!(media, "img1");
        assert_eq!(c.alt_message, "[图片]");

        // 3. audio
        let c = content_to_message(
            &json!({"msgtype":"m.audio","url":"mxc://example.org/a1"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["audio"]);
        assert_eq!(c.alt_message, "[音频]");

        // 4. voice（msgtype == m.voice 或存在 org.matrix.msc3245.voice）
        let c = content_to_message(
            &json!({
                "msgtype":"m.audio",
                "url":"mxc://example.org/v1",
                "org.matrix.msc3245.voice": {}
            }),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["voice"]);
        assert_eq!(c.alt_message, "[语音]");

        let c = content_to_message(
            &json!({"msgtype":"m.voice","url":"mxc://example.org/v2"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["voice"]);

        // 5. video
        let c = content_to_message(
            &json!({"msgtype":"m.video","url":"mxc://example.org/vid"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["video"]);
        assert_eq!(c.alt_message, "[视频]");

        // 6. file
        let c = content_to_message(
            &json!({"msgtype":"m.file","url":"mxc://example.org/f1"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["file"]);
        assert_eq!(c.alt_message, "[文件]");

        // 7. location
        let c = content_to_message(
            &json!({
                "msgtype":"m.location",
                "body":"北京市朝阳区",
                "geo_uri":"geo:39.9042,116.4074",
                "title":"北京"
            }),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["location"]);
        assert_eq!(c.segments[0]["data"]["latitude"], 39.9042);
        assert_eq!(c.segments[0]["data"]["longitude"], 116.4074);
        assert_eq!(c.segments[0]["data"]["title"], "北京");
        assert_eq!(c.segments[0]["data"]["content"], "北京市朝阳区");
        assert_eq!(c.alt_message, "[位置:北京]");

        // 8. reply
        let c = content_to_message(
            &json!({
                "msgtype":"m.text",
                "body":"回复",
                "m.relates_to": {
                    "m.in_reply_to": {"event_id":"$orig"}
                }
            }),
            BOT,
            Some(SENDER),
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["reply", "text"]);
        assert_eq!(
            c.segments[0]["data"],
            json!({"message_id":"$orig","user_id":SENDER})
        );
        assert_eq!(c.alt_message, "[回复]回复");

        // 旧式 m.in_reply_to
        let c = content_to_message(
            &json!({
                "msgtype":"m.text",
                "body":"旧式回复",
                "m.in_reply_to": {"event_id":"$old"}
            }),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(c.segments[0]["type"], "reply");
        assert_eq!(c.segments[0]["data"]["message_id"], "$old");
        assert_eq!(c.segments[0]["data"]["user_id"], "");

        // 9. mention
        let c = content_to_message(
            &json!({
                "msgtype":"m.text",
                "body":"hi bob",
                "m.mentions":{"user_ids":[TARGET]}
            }),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["mention", "text"]);
        assert_eq!(c.segments[0]["data"], json!({"user_id": TARGET}));
        assert_eq!(c.alt_message, "@@bob:example.orghi bob");

        // 10. mention_all
        let c = content_to_message(
            &json!({
                "msgtype":"m.text",
                "body":"通知",
                "m.mentions":{"room":true}
            }),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["mention_all", "text"]);
        assert_eq!(c.segments[0]["data"], json!({}));
        assert_eq!(c.alt_message, "@全体成员通知");
    }

    #[test]
    fn reply_and_mention_dedupe_and_mention_all() {
        let content = json!({
            "msgtype":"m.text",
            "body":"hello",
            "m.relates_to": {
                "m.in_reply_to": {"event_id":"$orig"}
            },
            "m.mentions": {
                "user_ids": [SENDER, TARGET, TARGET],
                "room": true
            }
        });
        let c = content_to_message(&content, BOT, Some(SENDER)).unwrap().unwrap();
        assert_eq!(
            seg_types(&c),
            vec!["reply", "mention", "mention", "mention_all", "text"]
        );
        // 与 reply_sender 重复的 mention 被跳过，其余保留
        assert_eq!(c.segments[1]["data"]["user_id"], TARGET);
        assert_eq!(c.segments[2]["data"]["user_id"], TARGET);
        assert_eq!(c.segments[3]["type"], "mention_all");
        assert_eq!(c.alt_message, "[回复]@@bob:example.org@@bob:example.org@全体成员hello");
    }

    #[test]
    fn alt_message_aggregates_segments() {
        let content = json!({
            "msgtype":"m.image",
            "url":"mxc://example.org/i",
            "m.mentions":{"user_ids":[TARGET],"room":true},
            "m.relates_to":{"m.in_reply_to":{"event_id":"$e"}}
        });
        let c = content_to_message(&content, BOT, Some(SENDER)).unwrap().unwrap();
        assert_eq!(c.alt_message, "[回复]@@bob:example.org@全体成员[图片]");
    }

    #[test]
    fn media_placeholders_and_encrypted_file() {
        // 非 mxc url 降级为 text 占位
        let c = content_to_message(
            &json!({"msgtype":"m.image","url":"https://example.org/x.png"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(c.segments, vec![json!({"type":"text","data":{"text":"[图片]"}})]);

        // 缺失 url
        let c = content_to_message(&json!({"msgtype":"m.video"}), BOT, None)
            .unwrap()
            .unwrap();
        assert_eq!(c.segments, vec![json!({"type":"text","data":{"text":"[视频]"}})]);

        // 加密 file 对象但无 url
        let c = content_to_message(
            &json!({
                "msgtype":"m.file",
                "file": {"key":"k","iv":"i","hashes":{"sha256":"h"}}
            }),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            c.segments,
            vec![json!({"type":"text","data":{"text":"[加密附件不可用]"}})]
        );

        // 加密 file 对象内带 mxc url 仍可编码
        let c = content_to_message(
            &json!({
                "msgtype":"m.image",
                "file": {"url":"mxc://example.org/enc"}
            }),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["image"]);
        let (_, media) =
            protocol::decode_file_id(c.segments[0]["data"]["file_id"].as_str().unwrap()).unwrap();
        assert_eq!(media, "enc");
    }

    #[test]
    fn location_invalid_geo_falls_back_to_text() {
        let c = content_to_message(
            &json!({"msgtype":"m.location","body":"bad","geo_uri":"geo:abc,def"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(c.segments, vec![json!({"type":"text","data":{"text":"bad"}})]);

        let c = content_to_message(
            &json!({"msgtype":"m.location","geo_uri":"geo:200,10"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(c.segments, vec![json!({"type":"text","data":{"text":"[位置]"}})]);

        // 无 geo_uri 但有 body
        let c = content_to_message(&json!({"msgtype":"m.location","body":"某地"}), BOT, None)
            .unwrap()
            .unwrap();
        assert_eq!(seg_types(&c), vec!["text"]);

        // geo 带参数 ;u=
        let c = content_to_message(
            &json!({"msgtype":"m.location","geo_uri":"geo:1.5,-2.5;u=10","body":"某地"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(seg_types(&c), vec!["location"]);
        assert_eq!(c.segments[0]["data"]["latitude"], 1.5);
        assert_eq!(c.segments[0]["data"]["longitude"], -2.5);
    }

    #[test]
    fn unknown_and_invalid_content_is_safe() {
        // 未知 msgtype 但 body 为字符串 -> text
        let c = content_to_message(
            &json!({"msgtype":"org.example.custom","body":"自定义"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(c.segments, vec![json!({"type":"text","data":{"text":"自定义"}})]);

        // 缺失 msgtype 但 body 为字符串 -> text
        let c = content_to_message(&json!({"body":"无类型"}), BOT, None)
            .unwrap()
            .unwrap();
        assert_eq!(c.segments, vec![json!({"type":"text","data":{"text":"无类型"}})]);

        // 缺失 body 的 m.text -> None
        assert!(content_to_message(&json!({"msgtype":"m.text"}), BOT, None)
            .unwrap()
            .is_none());

        // 非对象内容 -> None，不 panic
        for bad in [json!(null), json!("str"), json!(123), json!([]), json!(true)] {
            assert!(content_to_message(&bad, BOT, None).unwrap().is_none());
        }

        // 非法 mxc url 返回错误而不是 panic
        let err = content_to_message(
            &json!({"msgtype":"m.image","url":"mxc://example.org/"}),
            BOT,
            None,
        )
        .unwrap_err();
        assert_eq!(err.retcode, 10003);

        // 编辑内容 -> None
        assert!(content_to_message(
            &json!({
                "msgtype":"m.text",
                "body":"* new",
                "m.relates_to":{"rel_type":"m.replace","event_id":"$old"},
                "m.new_content":{"msgtype":"m.text","body":"new"}
            }),
            BOT,
            None
        )
        .unwrap()
        .is_none());
        assert!(content_to_message(
            &json!({"msgtype":"m.text","body":"x","m.new_content":{"body":"y"}}),
            BOT,
            None
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn message_event_private_group_channel_fields() {
        let content = json!({
            "msgtype":"m.text",
            "body":"hello",
            "m.mentions":{"user_ids":[TARGET]}
        });

        // private
        let ev = convert_message_event(
            "$ev1", ROOM, SENDER, 1_700_000_000_123, "m.room.message", &content,
            &private(), BOT, None,
        )
        .unwrap();
        assert_eq!(ev["id"], "$ev1");
        assert_eq!(ev["type"], "message");
        assert_eq!(ev["detail_type"], "private");
        assert_eq!(ev["sub_type"], "");
        assert_eq!(ev["time"], 1_700_000_000.123);
        assert_eq!(ev["message_id"], "$ev1");
        assert_eq!(ev["user_id"], SENDER);
        assert_eq!(ev["self"]["platform"], "matrix");
        assert_eq!(ev["self"]["user_id"], BOT);
        assert_eq!(ev["message"][0]["type"], "mention");
        assert_eq!(ev["message"][1]["type"], "text");
        assert_eq!(ev["alt_message"], "@@bob:example.orghello");
        assert!(ev.get("group_id").is_none());
        assert!(ev.get("channel_id").is_none());
        assert!(ev.get("guild_id").is_none());

        // group
        let ev = convert_message_event(
            "$ev2", ROOM, SENDER, 1000, "m.room.message", &content,
            &RoomKind::Group, BOT, None,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group");
        assert_eq!(ev["group_id"], ROOM);
        assert_eq!(ev["user_id"], SENDER);
        assert!(ev.get("channel_id").is_none());

        // channel
        let ev = convert_message_event(
            "$ev3", ROOM, SENDER, 2000, "m.room.message", &content,
            &channel(), BOT, None,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "channel");
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);
        assert_eq!(ev["user_id"], SENDER);

        // 私聊字段 user_id 显式为发送者（即使 peer 不同）
        let ev = convert_message_event(
            "$ev4", ROOM, TARGET, 3000, "m.room.message",
            &json!({"msgtype":"m.text","body":"hi"}), &private(), BOT, None,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "private");
        assert_eq!(ev["user_id"], TARGET);
    }

    #[test]
    fn message_event_filters() {
        let content = json!({"msgtype":"m.text","body":"hello"});

        // 加密事件
        assert!(convert_message_event(
            "$e", ROOM, SENDER, 1000, "m.room.encrypted", &content,
            &private(), BOT, None
        )
        .is_none());

        // 自身消息
        assert!(convert_message_event(
            "$e", ROOM, BOT, 1000, "m.room.message", &content,
            &private(), BOT, None
        )
        .is_none());

        // Guild
        assert!(convert_message_event(
            "$e", ROOM, SENDER, 1000, "m.room.message", &content,
            &RoomKind::Guild, BOT, None
        )
        .is_none());

        // 编辑事件不产生 message 事件
        assert!(convert_message_event(
            "$e", ROOM, SENDER, 1000, "m.room.message",
            &json!({
                "msgtype":"m.text",
                "body":"* new",
                "m.relates_to":{"rel_type":"m.replace","event_id":"$old"},
                "m.new_content":{"msgtype":"m.text","body":"new"}
            }),
            &private(), BOT, None
        )
        .is_none());

        // 无法生成任何段
        assert!(convert_message_event(
            "$e", ROOM, SENDER, 1000, "m.room.message", &json!({"msgtype":"m.text"}),
            &private(), BOT, None
        )
        .is_none());
    }

    #[test]
    fn edit_event_conversion() {
        let content = json!({
            "msgtype":"m.text",
            "body":"* 修改后",
            "m.relates_to":{"rel_type":"m.replace","event_id":"$orig"},
            "m.new_content":{"msgtype":"m.text","body":"修改后"}
        });

        let ev = convert_edit_event(
            "$edit", ROOM, SENDER, 5_000, &content, &RoomKind::Group, BOT, None,
        )
        .unwrap();
        assert_eq!(ev["id"], "$edit");
        assert_eq!(ev["type"], "notice");
        assert_eq!(ev["detail_type"], "matrix.message_edit");
        assert_eq!(ev["sub_type"], "");
        assert_eq!(ev["time"], 5.0);
        assert_eq!(ev["message_id"], "$edit");
        assert_eq!(ev["matrix.replaces"], "$orig");
        assert_eq!(ev["user_id"], SENDER);
        assert_eq!(ev["matrix.room_id"], ROOM);
        assert_eq!(ev["group_id"], ROOM);
        assert_eq!(ev["message"], json!([{"type":"text","data":{"text":"修改后"}}]));
        assert_eq!(ev["alt_message"], "修改后");
        assert_eq!(ev["self"]["user_id"], BOT);

        // 频道附带 guild_id/channel_id
        let ev = convert_edit_event(
            "$edit2", ROOM, SENDER, 6000, &content, &channel(), BOT, None,
        )
        .unwrap();
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);

        // 私聊也可转换
        let ev = convert_edit_event(
            "$edit3", ROOM, SENDER, 7000, &content, &private(), BOT, None,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "matrix.message_edit");
        assert_eq!(ev["user_id"], SENDER);

        // 过滤：自身、Guild
        assert!(convert_edit_event(
            "$e", ROOM, BOT, 1000, &content, &private(), BOT, None
        )
        .is_none());
        assert!(convert_edit_event(
            "$e", ROOM, SENDER, 1000, &content, &RoomKind::Guild, BOT, None
        )
        .is_none());

        // 缺少 m.new_content / m.relates_to
        assert!(convert_edit_event(
            "$e", ROOM, SENDER, 1000,
            &json!({"msgtype":"m.text","body":"x","m.relates_to":{"rel_type":"m.replace","event_id":"$o"}}),
            &private(), BOT, None
        )
        .is_none());
        assert!(convert_edit_event(
            "$e", ROOM, SENDER, 1000,
            &json!({"m.new_content":{"msgtype":"m.text","body":"x"}}),
            &private(), BOT, None
        )
        .is_none());
    }

    #[test]
    fn member_notice_private_friend_events() {
        // join -> friend_increase
        for m in ["join", "invite"] {
            let ev = convert_member_notice(
                "$m", TARGET, 1000, ROOM, TARGET, m, Some("leave"), &private(), BOT,
            )
            .unwrap();
            assert_eq!(ev["type"], "notice");
            assert_eq!(ev["detail_type"], "friend_increase");
            assert_eq!(ev["sub_type"], "");
            assert_eq!(ev["user_id"], TARGET);
            assert_eq!(ev["id"], "$m");
            assert_eq!(ev["self"]["user_id"], BOT);
        }
        // leave/ban -> friend_decrease
        for m in ["leave", "ban"] {
            let ev = convert_member_notice(
                "$m", TARGET, 1000, ROOM, TARGET, m, Some("join"), &private(), BOT,
            )
            .unwrap();
            assert_eq!(ev["detail_type"], "friend_decrease");
            assert_eq!(ev["sub_type"], "");
            assert_eq!(ev["user_id"], TARGET);
        }
        // 私聊 knock 不产生好友事件
        assert!(convert_member_notice(
            "$m", TARGET, 1000, ROOM, TARGET, "knock", Some("leave"), &private(), BOT
        )
        .is_none());
        // 目标 bot 自身不产生私聊好友事件
        assert!(convert_member_notice(
            "$m", TARGET, 1000, ROOM, BOT, "join", Some("leave"), &private(), BOT
        )
        .is_none());
        assert!(convert_member_notice(
            "$m", TARGET, 1000, ROOM, BOT, "leave", Some("join"), &private(), BOT
        )
        .is_none());
    }

    #[test]
    fn member_notice_unchanged_and_subtypes() {
        // membership 未变化（仅 profile 变化）
        assert!(convert_member_notice(
            "$m", SENDER, 1000, ROOM, TARGET, "join", Some("join"), &RoomKind::Group, BOT
        )
        .is_none());
        assert!(convert_member_notice(
            "$m", SENDER, 1000, ROOM, TARGET, "leave", Some("leave"), &RoomKind::Group, BOT
        )
        .is_none());
        // 未知 membership
        assert!(convert_member_notice(
            "$m", SENDER, 1000, ROOM, TARGET, "weird", Some("join"), &RoomKind::Group, BOT
        )
        .is_none());

        // join sender == target => join
        let ev = convert_member_notice(
            "$m", TARGET, 1000, ROOM, TARGET, "join", Some("leave"), &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_member_increase");
        assert_eq!(ev["sub_type"], "join");
        assert_eq!(ev["group_id"], ROOM);
        assert_eq!(ev["user_id"], TARGET);
        assert_eq!(ev["operator_id"], TARGET);

        // join sender != target => invite
        let ev = convert_member_notice(
            "$m", SENDER, 1000, ROOM, TARGET, "join", Some("leave"), &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_member_increase");
        assert_eq!(ev["sub_type"], "invite");
        assert_eq!(ev["operator_id"], SENDER);

        // invite => invite（即使 sender == target）
        for sender in [SENDER, TARGET] {
            let ev = convert_member_notice(
                "$m", sender, 1000, ROOM, TARGET, "invite", None, &RoomKind::Group, BOT,
            )
            .unwrap();
            assert_eq!(ev["detail_type"], "group_member_increase");
            assert_eq!(ev["sub_type"], "invite");
        }

        // leave sender == target => leave
        let ev = convert_member_notice(
            "$m", TARGET, 1000, ROOM, TARGET, "leave", Some("join"), &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_member_decrease");
        assert_eq!(ev["sub_type"], "leave");

        // leave sender != target => kick
        let ev = convert_member_notice(
            "$m", SENDER, 1000, ROOM, TARGET, "leave", Some("join"), &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_member_decrease");
        assert_eq!(ev["sub_type"], "kick");

        // ban sender != target => kick
        let ev = convert_member_notice(
            "$m", SENDER, 1000, ROOM, TARGET, "ban", Some("join"), &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_member_decrease");
        assert_eq!(ev["sub_type"], "kick");

        // knock => matrix.knock（归入 increase）
        let ev = convert_member_notice(
            "$m", TARGET, 1000, ROOM, TARGET, "knock", None, &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_member_increase");
        assert_eq!(ev["sub_type"], "matrix.knock");
    }

    #[test]
    fn member_notice_channel_and_guild() {
        // Channel join
        let ev = convert_member_notice(
            "$m", TARGET, 2000, ROOM, TARGET, "join", Some("leave"), &channel(), BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "channel_member_increase");
        assert_eq!(ev["sub_type"], "join");
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);
        assert_eq!(ev["user_id"], TARGET);
        assert_eq!(ev["operator_id"], TARGET);

        // Channel ban by operator
        let ev = convert_member_notice(
            "$m", SENDER, 2000, ROOM, TARGET, "ban", Some("join"), &channel(), BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "channel_member_decrease");
        assert_eq!(ev["sub_type"], "kick");
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);
        assert_eq!(ev["operator_id"], SENDER);

        // Guild invite
        let ev = convert_member_notice(
            "$m", SENDER, 3000, GUILD, TARGET, "invite", None, &RoomKind::Guild, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "guild_member_increase");
        assert_eq!(ev["sub_type"], "invite");
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["user_id"], TARGET);
        assert_eq!(ev["operator_id"], SENDER);
        assert!(ev.get("channel_id").is_none());

        // Guild leave by self
        let ev = convert_member_notice(
            "$m", TARGET, 3000, GUILD, TARGET, "leave", Some("join"), &RoomKind::Guild, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "guild_member_decrease");
        assert_eq!(ev["sub_type"], "leave");
        assert_eq!(ev["guild_id"], GUILD);
    }

    #[test]
    fn redaction_notice_all_kinds() {
        // Private
        let ev = convert_redaction_notice(
            "$red", SENDER, 1000, ROOM, "$target", Some(SENDER), &private(), BOT,
        )
        .unwrap();
        assert_eq!(ev["type"], "notice");
        assert_eq!(ev["detail_type"], "private_message_delete");
        assert_eq!(ev["sub_type"], "");
        assert_eq!(ev["message_id"], "$target");
        assert_eq!(ev["user_id"], SENDER);
        assert!(ev.get("operator_id").is_none());

        // Private 无 original_sender
        let ev = convert_redaction_notice(
            "$red", SENDER, 1000, ROOM, "$target", None, &private(), BOT,
        )
        .unwrap();
        assert_eq!(ev["user_id"], "");

        // Group recall
        let ev = convert_redaction_notice(
            "$red", SENDER, 2000, ROOM, "$target", Some(SENDER), &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_message_delete");
        assert_eq!(ev["sub_type"], "recall");
        assert_eq!(ev["group_id"], ROOM);
        assert_eq!(ev["message_id"], "$target");
        assert_eq!(ev["user_id"], SENDER);
        assert_eq!(ev["operator_id"], SENDER);

        // Group delete（管理员删除他人消息）
        let ev = convert_redaction_notice(
            "$red", SENDER, 2000, ROOM, "$target", Some(TARGET), &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "group_message_delete");
        assert_eq!(ev["sub_type"], "delete");
        assert_eq!(ev["user_id"], TARGET);
        assert_eq!(ev["operator_id"], SENDER);

        // Channel recall
        let ev = convert_redaction_notice(
            "$red", SENDER, 3000, ROOM, "$target", Some(SENDER), &channel(), BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "channel_message_delete");
        assert_eq!(ev["sub_type"], "recall");
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);
        assert_eq!(ev["message_id"], "$target");
        assert_eq!(ev["user_id"], SENDER);
        assert_eq!(ev["operator_id"], SENDER);

        // Channel delete
        let ev = convert_redaction_notice(
            "$red", SENDER, 3000, ROOM, "$target", Some(TARGET), &channel(), BOT,
        )
        .unwrap();
        assert_eq!(ev["sub_type"], "delete");

        // Guild -> None
        assert!(convert_redaction_notice(
            "$red", SENDER, 3000, GUILD, "$target", Some(SENDER), &RoomKind::Guild, BOT
        )
        .is_none());
    }

    #[test]
    fn reaction_notice_extension() {
        let content = json!({
            "m.relates_to": {
                "rel_type":"m.annotation",
                "event_id":"$orig",
                "key":"👍"
            }
        });

        let ev = convert_reaction_notice(
            "$react", SENDER, 4000, ROOM, &content, &RoomKind::Group, BOT,
        )
        .unwrap();
        assert_eq!(ev["type"], "notice");
        assert_eq!(ev["detail_type"], "matrix.reaction");
        assert_eq!(ev["sub_type"], "");
        assert_eq!(ev["message_id"], "$orig");
        assert_eq!(ev["user_id"], SENDER);
        assert_eq!(ev["matrix.room_id"], ROOM);
        assert_eq!(ev["matrix.event_id"], "$react");
        assert_eq!(ev["matrix.key"], "👍");
        assert_eq!(ev["matrix.sender"], SENDER);
        assert_eq!(ev["group_id"], ROOM);

        // Channel 附带 guild_id/channel_id
        let ev = convert_reaction_notice(
            "$react", SENDER, 4000, ROOM, &content, &channel(), BOT,
        )
        .unwrap();
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);

        // Private
        let ev = convert_reaction_notice(
            "$react", SENDER, 4000, ROOM, &content, &private(), BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "matrix.reaction");
        assert_eq!(ev["matrix.room_id"], ROOM);
        assert!(ev.get("group_id").is_none());

        // Guild -> None
        assert!(convert_reaction_notice(
            "$react", SENDER, 4000, GUILD, &content, &RoomKind::Guild, BOT
        )
        .is_none());

        // 非 annotation 关系 -> None
        let not_annotation = json!({
            "m.relates_to": {"rel_type":"m.replace","event_id":"$orig","key":"👍"}
        });
        assert!(convert_reaction_notice(
            "$react", SENDER, 4000, ROOM, &not_annotation, &RoomKind::Group, BOT
        )
        .is_none());

        // 缺少字段 / 非对象 -> None
        for bad in [
            json!({}),
            json!({"m.relates_to":{"rel_type":"m.annotation"}}),
            json!({"m.relates_to":{"rel_type":"m.annotation","event_id":"$orig"}}),
            json!({"m.relates_to":{"rel_type":"m.annotation","event_id":1,"key":"x"}}),
            json!("bad"),
            json!(null),
        ] {
            assert!(convert_reaction_notice(
                "$react", SENDER, 4000, ROOM, &bad, &RoomKind::Group, BOT
            )
            .is_none());
        }
    }

    #[test]
    fn space_child_notice_create_and_delete() {
        let ev = convert_space_child_notice(
            "$space", SENDER, 5000, GUILD, ROOM, &json!({}), BOT,
        )
        .unwrap();
        assert_eq!(ev["type"], "notice");
        assert_eq!(ev["detail_type"], "channel_delete");
        assert_eq!(ev["sub_type"], "");
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);
        assert_eq!(ev["operator_id"], SENDER);
        assert_eq!(ev["self"]["user_id"], BOT);

        let ev = convert_space_child_notice(
            "$space", SENDER, 5000, GUILD, ROOM, &json!({"via":["example.org"]}), BOT,
        )
        .unwrap();
        assert_eq!(ev["detail_type"], "channel_create");
        assert_eq!(ev["sub_type"], "");
        assert_eq!(ev["guild_id"], GUILD);
        assert_eq!(ev["channel_id"], ROOM);
        assert_eq!(ev["operator_id"], SENDER);

        // 非对象内容不 panic，按空处理
        let ev = convert_space_child_notice("$space", SENDER, 5000, GUILD, ROOM, &json!(null), BOT)
            .unwrap();
        assert_eq!(ev["detail_type"], "channel_delete");
    }

    #[test]
    fn file_id_in_segments_roundtrip() {
        let c = content_to_message(
            &json!({"msgtype":"m.image","url":"mxc://example.org/media_42"}),
            BOT,
            None,
        )
        .unwrap()
        .unwrap();
        let file_id = c.segments[0]["data"]["file_id"].as_str().unwrap();
        let (server, media) = protocol::decode_file_id(file_id).unwrap();
        assert_eq!(server.as_str(), "example.org");
        assert_eq!(media, "media_42");
        // 确认使用 base64url 无填充
        assert_eq!(file_id, format!("ob12:{}", URL_SAFE_NO_PAD.encode(b"mxc://example.org/media_42")));
    }

    #[test]
    fn bridge_text_conversion_matches_plaintext_pdu() {
        let content = json!({
            "msgtype": "m.text",
            "body": "hello",
            "m.relates_to": {"m.in_reply_to": {"event_id": "$orig"}},
            "m.mentions": {"user_ids": [TARGET], "room": true}
        });
        let plain = convert_message_event(
            "$ev", ROOM, SENDER, 1000, "m.room.message", &content,
            &RoomKind::Group, BOT, Some(SENDER),
        )
        .unwrap();
        let bridge = convert_message_event_from_bridge(
            "$ev", ROOM, SENDER, 1000, &content, &RoomKind::Group, BOT, Some(SENDER),
        )
        .unwrap();
        assert_eq!(plain, bridge);
        assert_eq!(bridge["message"][0]["type"], "reply");
        assert_eq!(bridge["message"][1]["type"], "mention");
        assert_eq!(bridge["message"][2]["type"], "mention_all");
        assert_eq!(bridge["message"][3]["type"], "text");
    }

    #[test]
    fn bridge_edit_conversion_matches_plaintext_edit() {
        let content = json!({
            "msgtype": "m.text",
            "body": "* 修改后",
            "m.relates_to": {"rel_type": "m.replace", "event_id": "$orig"},
            "m.new_content": {"msgtype": "m.text", "body": "修改后"}
        });
        let plain = convert_edit_event(
            "$edit", ROOM, SENDER, 5000, &content, &RoomKind::Group, BOT, None,
        )
        .unwrap();
        let bridge = convert_edit_event_from_bridge(
            "$edit", ROOM, SENDER, 5000, &content, &RoomKind::Group, BOT, None,
        )
        .unwrap();
        assert_eq!(plain, bridge);
    }

    #[test]
    fn bridge_media_uses_placeholder_and_never_encodes_file_id() {
        let media_cases = [
            (json!({"msgtype":"m.image","body":"a.png","url":"mxc://example.org/plain","file":{"url":"mxc://example.org/cipher","key":"k","iv":"i","hashes":{"sha256":"h"}}}), "image"),
            (json!({"msgtype":"m.file","file":{"url":"mxc://example.org/cipher","key":"k","iv":"i"}}), "file"),
            (json!({"msgtype":"m.audio","file":{"url":"mxc://example.org/cipher","key":"k","iv":"i"}}), "audio"),
            (json!({"msgtype":"m.video","file":{"url":"mxc://example.org/cipher","key":"k","iv":"i"}}), "video"),
            (json!({"msgtype":"m.voice","file":{"url":"mxc://example.org/cipher"}}), "voice"),
        ];

        for (content, expected_plain_type) in media_cases {
            // 桥接来源：统一占位文本，绝不产生 file_id
            let bridge = content_to_message_from_bridge(&content, BOT, None)
                .unwrap()
                .unwrap();
            assert_eq!(
                bridge.segments,
                vec![json!({"type":"text","data":{"text":"[加密附件不可用]"}})],
                "content={content}"
            );
            assert_eq!(bridge.alt_message, "[加密附件不可用]");

            // 明文 PDU 路径行为不变：仍按原逻辑编码 mxc URL
            let plain = content_to_message(&content, BOT, None).unwrap().unwrap();
            assert_eq!(plain.segments[0]["type"], expected_plain_type);
            assert!(plain.segments[0]["data"]["file_id"].is_string());
        }

        // 编辑内容的 m.new_content 为加密媒体时同样输出占位
        let edit = json!({
            "msgtype":"m.image",
            "body":"* a.png",
            "m.relates_to":{"rel_type":"m.replace","event_id":"$orig"},
            "m.new_content":{
                "msgtype":"m.image",
                "body":"a.png",
                "file":{"url":"mxc://example.org/cipher","key":"k","iv":"i"}
            }
        });
        let bridge = convert_edit_event_from_bridge(
            "$edit", ROOM, SENDER, 5000, &edit, &RoomKind::Group, BOT, None,
        )
        .unwrap();
        assert_eq!(
            bridge["message"],
            json!([{"type":"text","data":{"text":"[加密附件不可用]"}}])
        );

        // 桥接来源的 location 不属于媒体，正常转换
        let location = json!({
            "msgtype":"m.location",
            "body":"某地",
            "geo_uri":"geo:1.5,-2.5"
        });
        let bridge = convert_message_event_from_bridge(
            "$loc", ROOM, SENDER, 1000, &location, &private(), BOT, None,
        )
        .unwrap();
        let plain = convert_message_event(
            "$loc", ROOM, SENDER, 1000, "m.room.message", &location, &private(), BOT, None,
        )
        .unwrap();
        assert_eq!(bridge, plain);
        assert_eq!(bridge["message"][0]["type"], "location");
    }
}
