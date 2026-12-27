//! OneBot V12 动作层：实现全部 31 个标准动作与统一调度入口。
//!
//! 设计约定：
//! - 所有动作以 `ctx.bot.user_id` 对应的虚拟 Matrix 用户身份调用内部服务，
//!   绝不创建或使用 Matrix access token / device；
//! - 所有 RoomId / UserId / EventId 均使用 ruma 解析，解析失败返回 10003；
//! - 写 PDU 前先获取房间 state 锁，且不在 std 锁内 await；
//! - 内部 `crate::Error` 只按 discriminant 记录日志，响应中不泄露内部错误细节；
//! - E2EE：配置 `[global.e2ee_bridge]` 后，加密房间的文本类消息经桥接服务加密发送
//!   （返回真实 event_id/time）；加密媒体发送返回 34001；未配置桥时加密房间发送仍
//!   返回 34001。房间改名等状态事件不加密，允许在加密房间执行；撤回（redaction）与
//!   离开房间（membership）不携带加密消息内容，允许在加密房间执行；
//! - 私聊只复用已存在的 DM 房间，不自动创建；找不到返回 35001；
//! - 一条消息最多包含一个媒体/位置段（Matrix 单个 `m.room.message` 无法表达多附件），
//!   多个返回 10007；
//! - 回复只写入规范字段 `m.relates_to.m.in_reply_to`，不写旧式 `m.in_reply_to`；
//!   不预先校验被回复事件是否存在及是否同一房间，交由 Matrix 处理。

use std::{
    collections::BTreeSet,
    path::Path,
    sync::Arc,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UserId,
    api::error::ErrorKind,
    events::{
        StateEventType, TimelineEventType,
        room::{
            member::MembershipState, name::RoomNameEventContent,
            redaction::RoomRedactionEventContent,
        },
    },
    profile::DisplayName,
};
use serde_json::{Map, Value, json, value::to_raw_value};
use tracing::warn;

use crate::{
    Error,
    service::{
        bots::BotRecord,
        e2ee_bridge::{self, BridgeError, BridgeSendResponse},
        onebot::{
            classify,
            convert::RoomKind,
            files,
            protocol::{self, MessageSegment, OneBotError, ParsedActionRequest},
        },
        pdu::PduBuilder,
    },
    services,
};

/// 加密房间错误提示（未配置桥或桥不可用时保留原错误；也用于 append_message_pdu 防线）。
fn encrypted_message_error() -> OneBotError {
    OneBotError::platform("加密房间不支持发送消息（encrypted rooms are not supported）")
}

/// 加密房间媒体发送错误提示（v1 不支持加密媒体）。
fn encrypted_media_error() -> OneBotError {
    OneBotError::platform(
        "加密房间不支持发送媒体消息（encrypted media is not supported in encrypted rooms）",
    )
}

/// 将桥接服务错误映射为 OneBot 错误（不包含正文或令牌；未配置/不可用返回 34001）。
///
/// 未启用返回旧 `34001` 文案；已启用但配置无效返回带原因（不含密钥）的 `34001`；
/// 桥接网络不可达/超时返回 `33001`。
fn map_bridge_error(error: &BridgeError) -> OneBotError {
    match error {
        BridgeError::Disabled => encrypted_message_error(),
        BridgeError::Misconfigured(message) => {
            OneBotError::platform(format!("E2EE 桥接配置无效：{message}"))
        }
        BridgeError::Network(_) => OneBotError::network("E2EE 桥接服务不可达"),
        BridgeError::Upstream { status, .. } => {
            warn!(status, "OneBot encrypted send failed via E2EE bridge");
            OneBotError::platform(format!("E2EE 桥接服务发送失败（HTTP {status}）"))
        }
        BridgeError::InvalidResponse(_) => {
            warn!("OneBot encrypted send got invalid E2EE bridge response");
            OneBotError::platform("E2EE 桥接服务响应异常")
        }
    }
}

/// 动作执行上下文：由 WebSocket / HTTP 接入层提供。
#[derive(Clone)]
pub struct ActionContext {
    /// OneBot app_id（bot 记录标识）。
    pub app_id: String,
    /// 当前 bot 的持久化记录。
    pub bot: BotRecord,
    /// 对外可访问的基础 URL，用于生成文件下载地址。
    pub base_url: String,
}

/// meta 动作：忽略请求中的 `self` 字段。
fn is_meta_action(action: &str) -> bool {
    matches!(
        action,
        "get_latest_events" | "get_supported_actions" | "get_status" | "get_version"
    )
}

/// 校验客户端传入的 `self` 选择是否指向当前 bot。
///
/// meta 动作完全忽略 `self`；其它动作只允许 `self.user_id == bot.user_id` 且
/// `self.platform == "matrix"`（字段可省略）。
fn validate_self_selection(
    action: &str,
    self_user_id: Option<&str>,
    self_platform: Option<&str>,
    bot_user_id: &str,
) -> Result<(), OneBotError> {
    if is_meta_action(action) {
        return Ok(());
    }
    if let Some(user_id) = self_user_id
        && user_id != bot_user_id
    {
        return Err(OneBotError::unknown_self("self.user_id 与当前 bot 不匹配"));
    }
    if let Some(platform) = self_platform
        && platform != protocol::PLATFORM
    {
        return Err(OneBotError::unknown_self("self.platform 与当前平台不匹配"));
    }
    Ok(())
}

/// 处理一条已解析的 OneBot Action 请求，返回带 `echo` 与规范字段的响应值。
pub async fn handle_action(ctx: &ActionContext, request: ParsedActionRequest) -> Value {
    let echo = request.echo.clone();

    if let Err(error) = validate_self_selection(
        &request.action,
        request.self_user_id.as_deref(),
        request.self_platform.as_deref(),
        ctx.bot.user_id.as_str(),
    ) {
        return protocol::error_response(&error, echo.as_deref());
    }

    match execute_action(ctx, &request.action, &request.params).await {
        Ok(data) => protocol::ok_response(data, echo.as_deref()),
        Err(error) => protocol::error_response(&error, echo.as_deref()),
    }
}

/// 按动作名分发到具体实现。
pub(crate) async fn execute_action(
    ctx: &ActionContext,
    action: &str,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    match action {
        // meta
        "get_latest_events" => get_latest_events(ctx, params).await,
        "get_supported_actions" => get_supported_actions(),
        "get_status" => Ok(protocol::get_status_payload(ctx.bot.user_id.as_str(), true)),
        "get_version" => Ok(protocol::get_version_payload()),
        // message
        "send_message" => send_message(ctx, params).await,
        "delete_message" => delete_message(ctx, params).await,
        // user
        "get_self_info" => get_self_info(ctx),
        "get_user_info" => get_user_info(params),
        "get_friend_list" => get_friend_list(ctx).await,
        // group
        "get_group_info" => get_group_info(ctx, params).await,
        "get_group_list" => get_group_list(ctx).await,
        "get_group_member_info" => get_group_member_info(ctx, params).await,
        "get_group_member_list" => get_group_member_list(ctx, params).await,
        "set_group_name" => set_group_name(ctx, params).await,
        "leave_group" => leave_group(ctx, params).await,
        // guild / channel
        "get_guild_info" => get_guild_info(ctx, params).await,
        "get_guild_list" => get_guild_list(ctx).await,
        "set_guild_name" => set_guild_name(ctx, params).await,
        "get_guild_member_info" => get_guild_member_info(ctx, params).await,
        "get_guild_member_list" => get_guild_member_list(ctx, params).await,
        "leave_guild" => leave_guild(ctx, params).await,
        "get_channel_info" => get_channel_info(ctx, params).await,
        "get_channel_list" => get_channel_list(ctx, params).await,
        "set_channel_name" => set_channel_name(ctx, params).await,
        "get_channel_member_info" => get_channel_member_info(ctx, params).await,
        "get_channel_member_list" => get_channel_member_list(ctx, params).await,
        "leave_channel" => leave_channel(ctx, params).await,
        // file
        "upload_file" => upload_file(ctx, params).await,
        "upload_file_fragmented" => upload_file_fragmented(ctx, params).await,
        "get_file" => get_file(ctx, params).await,
        "get_file_fragmented" => get_file_fragmented(ctx, params).await,
        other => Err(OneBotError::unsupported_action(format!(
            "不支持的动作: {other}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// 通用辅助：错误映射、参数解析、房间校验
// ---------------------------------------------------------------------------

/// 将内部 `crate::Error` 映射为 OneBot 错误；日志仅记录 discriminant。
fn map_crate_error(error: Error) -> OneBotError {
    let mapped = match &error {
        Error::BadRequest(kind, _) => match kind {
            ErrorKind::Forbidden => OneBotError::forbidden("没有权限执行该操作"),
            ErrorKind::NotFound | ErrorKind::Unrecognized => {
                OneBotError::logic("目标不存在或无法识别")
            }
            ErrorKind::InvalidParam | ErrorKind::BadJson | ErrorKind::MissingParam => {
                OneBotError::bad_param("请求参数无效")
            }
            ErrorKind::TooLarge => OneBotError::bad_param("请求内容过大"),
            _ => OneBotError::platform("平台处理失败"),
        },
        Error::BadDatabase(_) => OneBotError::database("数据库操作失败"),
        Error::IoError { .. } => OneBotError::filesystem("文件系统操作失败"),
        Error::ReqwestError { .. } => OneBotError::network("网络请求失败"),
        _ => OneBotError::platform("平台处理失败"),
    };
    warn!(
        error = ?std::mem::discriminant(&error),
        retcode = mapped.retcode,
        "OneBot 动作执行遇到内部错误"
    );
    mapped
}

fn parse_room_id_param(params: &Map<String, Value>, key: &str) -> Result<OwnedRoomId, OneBotError> {
    let raw = protocol::required_string(params, key)?;
    RoomId::parse(&raw).map_err(|_| OneBotError::bad_param(format!("参数 {key} 不是合法的房间 ID")))
}

fn parse_user_id_param(params: &Map<String, Value>, key: &str) -> Result<OwnedUserId, OneBotError> {
    let raw = protocol::required_string(params, key)?;
    UserId::parse(&raw).map_err(|_| OneBotError::bad_param(format!("参数 {key} 不是合法的用户 ID")))
}

fn parse_event_id_param(
    params: &Map<String, Value>,
    key: &str,
) -> Result<OwnedEventId, OneBotError> {
    let raw = protocol::required_string(params, key)?;
    EventId::parse(&raw)
        .map_err(|_| OneBotError::bad_param(format!("参数 {key} 不是合法的事件 ID")))
}

fn parse_room_display_name(
    params: &Map<String, Value>,
    key: &str,
) -> Result<String, OneBotError> {
    let name = protocol::required_string(params, key)?;
    if name.trim().is_empty() {
        return Err(OneBotError::bad_param(format!("参数 {key} 不能为空")));
    }
    if name.chars().count() > 255 {
        return Err(OneBotError::bad_param(format!(
            "参数 {key} 长度不能超过 255 字符"
        )));
    }
    Ok(name)
}

fn user_is_joined(user_id: &UserId, room_id: &RoomId) -> Result<bool, OneBotError> {
    classify::is_joined(user_id, room_id).map_err(map_crate_error)
}

/// 获取 bot 当前已加入的房间（排序去重）。
fn joined_rooms(user_id: &UserId) -> Result<Vec<OwnedRoomId>, OneBotError> {
    let mut rooms: Vec<OwnedRoomId> = services()
        .rooms
        .state_cache
        .rooms_joined(user_id)
        .filter_map(Result::ok)
        .collect();
    rooms.sort();
    rooms.dedup();
    Ok(rooms)
}

/// 要求目标房间中 bot 已加入且房间分类严格等于 `expected`。
async fn ensure_joined_room_kind(
    bot_user: &UserId,
    room_id: &RoomId,
    expected: &RoomKind,
    error_message: &'static str,
) -> Result<(), OneBotError> {
    if !user_is_joined(bot_user, room_id)? {
        return Err(OneBotError::logic("Bot 未加入目标房间"));
    }
    let kind = classify::classify_room(bot_user, room_id)
        .await
        .map_err(map_crate_error)?;
    if &kind != expected {
        return Err(OneBotError::logic(error_message));
    }
    Ok(())
}

/// 校验 guild 已加入且为 Guild，且 channel 是 guild 的有效子房间（不要求 bot 已加入 channel）。
async fn ensure_guild_and_child(
    ctx: &ActionContext,
    guild_id: &RoomId,
    channel_id: &RoomId,
) -> Result<(), OneBotError> {
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        guild_id,
        &RoomKind::Guild,
        "目标群组不是 guild",
    )
    .await?;
    let children = classify::space_children(guild_id)
        .await
        .map_err(map_crate_error)?;
    if !children.contains(&channel_id.to_owned()) {
        return Err(OneBotError::logic("目标频道不属于指定群组"));
    }
    Ok(())
}

/// 校验 guild/channel 关系、bot 已加入 channel，且 channel 分类为 `Channel { guild_id }`。
async fn ensure_joined_guild_channel(
    ctx: &ActionContext,
    guild_id: &RoomId,
    channel_id: &RoomId,
) -> Result<(), OneBotError> {
    ensure_guild_and_child(ctx, guild_id, channel_id).await?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        channel_id,
        &RoomKind::Channel {
            guild_id: guild_id.to_owned(),
        },
        "目标房间不是该群组下的频道",
    )
    .await
}

/// 校验目标用户当前是房间的已加入成员。
fn ensure_room_member_joined(room_id: &RoomId, user_id: &UserId) -> Result<(), OneBotError> {
    let member = services()
        .rooms
        .state_accessor
        .get_member(room_id, user_id)
        .map_err(map_crate_error)?;
    let is_member = member.is_some_and(|member| member.membership == MembershipState::Join);
    if is_member {
        return Ok(());
    }
    let in_joined_list = classify::joined_members(room_id)
        .map_err(map_crate_error)?
        .iter()
        .any(|member| member == user_id);
    if in_joined_list {
        Ok(())
    } else {
        Err(OneBotError::logic("目标用户不是该房间的成员"))
    }
}

// ---------------------------------------------------------------------------
// meta 动作
// ---------------------------------------------------------------------------

async fn get_latest_events(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let limit = protocol::optional_i64(params, "limit", 0)?;
    if limit < 0 {
        return Err(OneBotError::bad_param("参数 limit 不能为负数"));
    }
    let timeout = protocol::optional_i64(params, "timeout", 0)?;
    if timeout < 0 {
        return Err(OneBotError::bad_param("参数 timeout 不能为负数"));
    }
    let timeout = timeout.min(60);
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);

    let events = if timeout == 0 {
        services()
            .onebot
            .state
            .event_hub
            .snapshot(&ctx.app_id, limit)
    } else {
        services()
            .onebot
            .state
            .event_hub
            .wait_latest(&ctx.app_id, limit, Duration::from_secs(timeout as u64))
            .await
    };

    Ok(Value::Array(events))
}

fn get_supported_actions() -> Result<Value, OneBotError> {
    Ok(Value::Array(
        protocol::SUPPORTED_ACTIONS
            .iter()
            .map(|action| json!(action))
            .collect(),
    ))
}

// ---------------------------------------------------------------------------
// user 动作
// ---------------------------------------------------------------------------

fn profile_display_name(user_id: &UserId) -> String {
    services()
        .users
        .static_profile_field::<DisplayName>(user_id)
        .ok()
        .flatten()
        .map(|name| name.to_string())
        .unwrap_or_default()
}

fn get_self_info(ctx: &ActionContext) -> Result<Value, OneBotError> {
    Ok(json!({
        "user_id": ctx.bot.user_id.as_str(),
        "user_name": ctx.bot.user_id.localpart(),
        "user_displayname": profile_display_name(&ctx.bot.user_id),
    }))
}

fn get_user_info(params: &Map<String, Value>) -> Result<Value, OneBotError> {
    let user_id = parse_user_id_param(params, "user_id")?;
    Ok(user_info_payload(&user_id, profile_display_name(&user_id)))
}

fn user_info_payload(user_id: &UserId, displayname: String) -> Value {
    json!({
        "user_id": user_id.as_str(),
        "user_name": user_id.localpart(),
        "user_displayname": displayname,
        "user_remark": "",
    })
}

fn member_payload(user_id: &UserId, displayname: String) -> Value {
    json!({
        "user_id": user_id.as_str(),
        "user_name": user_id.localpart(),
        "user_displayname": displayname,
    })
}

async fn get_friend_list(ctx: &ActionContext) -> Result<Value, OneBotError> {
    let mut friends: BTreeSet<OwnedUserId> = BTreeSet::new();

    let direct = classify::direct_map(&ctx.bot.user_id).map_err(map_crate_error)?;
    friends.extend(direct.into_keys());

    for room_id in joined_rooms(&ctx.bot.user_id)? {
        let kind = classify::classify_room(&ctx.bot.user_id, &room_id)
            .await
            .map_err(map_crate_error)?;
        if let RoomKind::Private { peer: Some(peer) } = kind {
            friends.insert(peer);
        }
    }

    let list = friends
        .into_iter()
        .map(|peer| user_info_payload(&peer, profile_display_name(&peer)))
        .collect();
    Ok(Value::Array(list))
}

// ---------------------------------------------------------------------------
// group 动作
// ---------------------------------------------------------------------------

async fn get_group_info(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let room_id = parse_room_id_param(params, "group_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &room_id,
        &RoomKind::Group,
        "目标房间不是群组",
    )
    .await?;
    Ok(json!({
        "group_id": room_id.as_str(),
        "group_name": classify::room_name(&room_id),
    }))
}

async fn get_group_list(ctx: &ActionContext) -> Result<Value, OneBotError> {
    let mut result = Vec::new();
    for room_id in joined_rooms(&ctx.bot.user_id)? {
        let kind = classify::classify_room(&ctx.bot.user_id, &room_id)
            .await
            .map_err(map_crate_error)?;
        if kind == RoomKind::Group {
            result.push(json!({
                "group_id": room_id.as_str(),
                "group_name": classify::room_name(&room_id),
            }));
        }
    }
    Ok(Value::Array(result))
}

async fn get_group_member_info(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let group_id = parse_room_id_param(params, "group_id")?;
    let user_id = parse_user_id_param(params, "user_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &group_id,
        &RoomKind::Group,
        "目标房间不是群组",
    )
    .await?;
    ensure_room_member_joined(&group_id, &user_id)?;
    Ok(member_payload(
        &user_id,
        classify::display_name_for(Some(&group_id), &user_id),
    ))
}

async fn get_group_member_list(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let group_id = parse_room_id_param(params, "group_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &group_id,
        &RoomKind::Group,
        "目标房间不是群组",
    )
    .await?;
    room_member_list_payload(&group_id)
}

fn room_member_list_payload(room_id: &RoomId) -> Result<Value, OneBotError> {
    let mut members = classify::joined_members(room_id).map_err(map_crate_error)?;
    members.sort();
    members.dedup();
    let list = members
        .into_iter()
        .map(|user_id| {
            let display = classify::display_name_for(Some(room_id), &user_id);
            member_payload(&user_id, display)
        })
        .collect();
    Ok(Value::Array(list))
}

async fn set_group_name(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let group_id = parse_room_id_param(params, "group_id")?;
    let group_name = parse_room_display_name(params, "group_name")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &group_id,
        &RoomKind::Group,
        "目标房间不是群组",
    )
    .await?;
    set_room_name_pdu(ctx, &group_id, &group_name).await?;
    Ok(Value::Null)
}

async fn leave_group(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let group_id = parse_room_id_param(params, "group_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &group_id,
        &RoomKind::Group,
        "目标房间不是群组",
    )
    .await?;
    crate::api::client_server::leave_room(&ctx.bot.user_id, &group_id, None)
        .await
        .map_err(map_crate_error)?;
    Ok(Value::Null)
}

// ---------------------------------------------------------------------------
// guild / channel 动作
// ---------------------------------------------------------------------------

async fn get_guild_info(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &guild_id,
        &RoomKind::Guild,
        "目标房间不是 guild",
    )
    .await?;
    Ok(json!({
        "guild_id": guild_id.as_str(),
        "guild_name": classify::room_name(&guild_id),
    }))
}

async fn get_guild_list(ctx: &ActionContext) -> Result<Value, OneBotError> {
    let mut result = Vec::new();
    for room_id in joined_rooms(&ctx.bot.user_id)? {
        let kind = classify::classify_room(&ctx.bot.user_id, &room_id)
            .await
            .map_err(map_crate_error)?;
        if kind == RoomKind::Guild {
            result.push(json!({
                "guild_id": room_id.as_str(),
                "guild_name": classify::room_name(&room_id),
            }));
        }
    }
    Ok(Value::Array(result))
}

async fn set_guild_name(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let guild_name = parse_room_display_name(params, "guild_name")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &guild_id,
        &RoomKind::Guild,
        "目标房间不是 guild",
    )
    .await?;
    set_room_name_pdu(ctx, &guild_id, &guild_name).await?;
    Ok(Value::Null)
}

async fn get_guild_member_info(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let user_id = parse_user_id_param(params, "user_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &guild_id,
        &RoomKind::Guild,
        "目标房间不是 guild",
    )
    .await?;
    ensure_room_member_joined(&guild_id, &user_id)?;
    Ok(member_payload(
        &user_id,
        classify::display_name_for(Some(&guild_id), &user_id),
    ))
}

async fn get_guild_member_list(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &guild_id,
        &RoomKind::Guild,
        "目标房间不是 guild",
    )
    .await?;
    room_member_list_payload(&guild_id)
}

async fn leave_guild(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &guild_id,
        &RoomKind::Guild,
        "目标房间不是 guild",
    )
    .await?;
    crate::api::client_server::leave_room(&ctx.bot.user_id, &guild_id, None)
        .await
        .map_err(map_crate_error)?;
    Ok(Value::Null)
}

async fn get_channel_info(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let channel_id = parse_room_id_param(params, "channel_id")?;
    ensure_guild_and_child(ctx, &guild_id, &channel_id).await?;
    let joined = user_is_joined(&ctx.bot.user_id, &channel_id)?;
    let channel_name = if joined {
        classify::room_name(&channel_id)
    } else {
        String::new()
    };
    Ok(json!({
        "channel_id": channel_id.as_str(),
        "channel_name": channel_name,
    }))
}

async fn get_channel_list(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let joined_only = protocol::optional_bool(params, "joined_only")?.unwrap_or(false);
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &guild_id,
        &RoomKind::Guild,
        "目标房间不是 guild",
    )
    .await?;

    let children = classify::space_children(&guild_id)
        .await
        .map_err(map_crate_error)?;
    let mut result = Vec::new();
    for channel_id in children {
        let joined = user_is_joined(&ctx.bot.user_id, &channel_id)?;
        if joined_only && !joined {
            continue;
        }
        // 未加入的子房间不读取名称，避免泄露不可见房间信息
        let channel_name = if joined {
            classify::room_name(&channel_id)
        } else {
            String::new()
        };
        result.push(json!({
            "channel_id": channel_id.as_str(),
            "channel_name": channel_name,
        }));
    }
    Ok(Value::Array(result))
}

async fn set_channel_name(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let channel_id = parse_room_id_param(params, "channel_id")?;
    let channel_name = parse_room_display_name(params, "channel_name")?;
    ensure_joined_guild_channel(ctx, &guild_id, &channel_id).await?;
    set_room_name_pdu(ctx, &channel_id, &channel_name).await?;
    Ok(Value::Null)
}

async fn get_channel_member_info(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let channel_id = parse_room_id_param(params, "channel_id")?;
    let user_id = parse_user_id_param(params, "user_id")?;
    ensure_joined_guild_channel(ctx, &guild_id, &channel_id).await?;
    ensure_room_member_joined(&channel_id, &user_id)?;
    Ok(member_payload(
        &user_id,
        classify::display_name_for(Some(&channel_id), &user_id),
    ))
}

async fn get_channel_member_list(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let channel_id = parse_room_id_param(params, "channel_id")?;
    ensure_joined_guild_channel(ctx, &guild_id, &channel_id).await?;
    room_member_list_payload(&channel_id)
}

async fn leave_channel(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let channel_id = parse_room_id_param(params, "channel_id")?;
    ensure_joined_guild_channel(ctx, &guild_id, &channel_id).await?;
    crate::api::client_server::leave_room(&ctx.bot.user_id, &channel_id, None)
        .await
        .map_err(map_crate_error)?;
    Ok(Value::Null)
}

/// 校验房间改名权限（不检查房间是否加密：状态事件不加密，加密房间允许改名）。
fn check_room_name_preconditions(joined: bool, can_send_state: bool) -> Result<(), OneBotError> {
    if !joined {
        return Err(OneBotError::logic("Bot 未加入目标房间"));
    }
    if !can_send_state {
        return Err(OneBotError::forbidden("Bot 没有修改房间名称的权限"));
    }
    Ok(())
}

/// 发送 `m.room.name` 状态事件（调用方负责校验房间分类与成员关系）。
async fn set_room_name_pdu(
    ctx: &ActionContext,
    room_id: &RoomId,
    room_name: &str,
) -> Result<(), OneBotError> {
    let joined = user_is_joined(&ctx.bot.user_id, room_id)?;
    if !joined {
        return check_room_name_preconditions(false, false);
    }
    // 状态事件不加密，加密房间同样允许改名（仅校验成员关系与 power levels）

    let power_levels = services()
        .rooms
        .state_accessor
        .power_levels(room_id)
        .map_err(map_crate_error)?;
    let can_send_state = power_levels.user_can_send_state(&ctx.bot.user_id, StateEventType::RoomName);
    check_room_name_preconditions(joined, can_send_state)?;

    let content = to_raw_value(&RoomNameEventContent::new(room_name.to_owned()))
        .map_err(|_| OneBotError::internal("房间名称内容序列化失败"))?;

    let mutex_state = Arc::clone(
        services()
            .globals
            .roomid_mutex_state
            .write()
            .await
            .entry(room_id.to_owned())
            .or_default(),
    );
    let state_lock = mutex_state.lock().await;
    let result = services()
        .rooms
        .timeline
        .build_and_append_pdu(
            PduBuilder {
                event_type: TimelineEventType::RoomName,
                content,
                unsigned: None,
                state_key: Some(String::new()),
                redacts: None,
                timestamp: None,
            },
            &ctx.bot.user_id,
            room_id,
            &state_lock,
        )
        .await;
    drop(state_lock);
    result.map_err(map_crate_error)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// message 动作
// ---------------------------------------------------------------------------

/// 发送消息的 `detail_type`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SendDetailType {
    Private,
    Group,
    Channel,
}

fn parse_detail_type(params: &Map<String, Value>) -> Result<SendDetailType, OneBotError> {
    let raw = protocol::required_string(params, "detail_type")?;
    match raw.as_str() {
        "private" => Ok(SendDetailType::Private),
        "group" => Ok(SendDetailType::Group),
        "channel" => Ok(SendDetailType::Channel),
        other => Err(OneBotError::unsupported_param(format!(
            "不支持的 detail_type: {other}"
        ))),
    }
}

/// 媒体段类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MediaKind {
    Image,
    Voice,
    Audio,
    Video,
    File,
}

impl MediaKind {
    fn from_segment_type(segment_type: &str) -> Option<Self> {
        match segment_type {
            "image" => Some(Self::Image),
            "voice" => Some(Self::Voice),
            "audio" => Some(Self::Audio),
            "video" => Some(Self::Video),
            "file" => Some(Self::File),
            _ => None,
        }
    }

    fn msgtype(self) -> &'static str {
        match self {
            Self::Image => "m.image",
            Self::Voice | Self::Audio => "m.audio",
            Self::Video => "m.video",
            Self::File => "m.file",
        }
    }

    fn default_body(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Voice => "voice",
            Self::Audio => "audio",
            Self::Video => "video",
            Self::File => "file",
        }
    }
}

/// 位置段解析结果。
#[derive(Debug, Clone, PartialEq)]
struct LocationData {
    latitude: f64,
    longitude: f64,
    title: String,
    content: String,
}

/// 纯解析后的消息草稿，尚未填充媒体元数据。
#[derive(Debug, Clone, PartialEq)]
struct ParsedMessage {
    /// 由所有 text 段直接拼接得到的 body。
    body: String,
    /// 去重后的 mention 用户 ID（保留首次出现顺序）。
    mentions: Vec<OwnedUserId>,
    /// 是否包含 mention_all。
    mention_all: bool,
    /// 唯一的媒体段（类型 + file_id）。
    media: Option<(MediaKind, String)>,
    /// 唯一的位置段。
    location: Option<LocationData>,
    /// 第一个 reply 段的目标事件 ID。
    reply: Option<OwnedEventId>,
}

/// 媒体元数据解析结果（来自授权解码与本地 media 查询）。
#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedMedia {
    mxc_url: String,
    filename: Option<String>,
    content_type: Option<String>,
    size: Option<u64>,
}

fn location_number(data: &Map<String, Value>, key: &str) -> Result<f64, OneBotError> {
    let value = data
        .get(key)
        .and_then(Value::as_f64)
        .filter(|number| number.is_finite())
        .ok_or_else(|| {
            OneBotError::bad_segment_data(format!("location 段的 data.{key} 必须是数字"))
        })?;
    Ok(value)
}

fn optional_location_string(
    data: &Map<String, Value>,
    key: &str,
) -> Result<String, OneBotError> {
    match data.get(key) {
        None => Ok(String::new()),
        Some(Value::String(value)) => Ok(value.clone()),
        Some(_) => Err(OneBotError::bad_segment_data(format!(
            "location 段的 data.{key} 必须是字符串"
        ))),
    }
}

/// 校验并解析消息段为纯数据结构。
fn parse_message_draft(segments: &[MessageSegment]) -> Result<ParsedMessage, OneBotError> {
    let mut body = String::new();
    let mut mentions: Vec<OwnedUserId> = Vec::new();
    let mut mention_all = false;
    let mut media: Option<(MediaKind, String)> = None;
    let mut location: Option<LocationData> = None;
    let mut reply: Option<OwnedEventId> = None;
    let mut attachment_count = 0usize;

    for segment in segments {
        match segment.segment_type.as_str() {
            "text" => {
                let text = segment
                    .data
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| OneBotError::bad_segment_data("text 段的 data.text 必须是字符串"))?;
                body.push_str(text);
            }
            "mention" => {
                let raw = match segment.data.get("user_id") {
                    Some(Value::String(value)) => value,
                    _ => {
                        return Err(OneBotError::bad_segment_data(
                            "mention 段的 data.user_id 必须是字符串",
                        ));
                    }
                };
                let user_id = UserId::parse(raw).map_err(|_| {
                    OneBotError::bad_segment_data("mention 段的 data.user_id 不是合法的用户 ID")
                })?;
                if !mentions.contains(&user_id) {
                    mentions.push(user_id);
                }
            }
            "mention_all" => {
                // parse_message_segments 已保证 data 为对象
                mention_all = true;
            }
            segment_type @ ("image" | "voice" | "audio" | "video" | "file") => {
                let kind = MediaKind::from_segment_type(segment_type)
                    .ok_or_else(|| OneBotError::unsupported_segment("不支持的媒体段类型"))?;
                let file_id = match segment.data.get("file_id") {
                    Some(Value::String(value)) if !value.is_empty() => value.clone(),
                    _ => {
                        return Err(OneBotError::bad_segment_data(format!(
                            "{segment_type} 段的 data.file_id 必须是非空字符串"
                        )));
                    }
                };
                attachment_count += 1;
                if attachment_count > 1 {
                    return Err(OneBotError::unsupported_segment_data(
                        "一条消息最多包含一个媒体或位置段",
                    ));
                }
                media = Some((kind, file_id));
            }
            "location" => {
                let latitude = location_number(&segment.data, "latitude")?;
                if !(-90.0..=90.0).contains(&latitude) {
                    return Err(OneBotError::bad_segment_data(
                        "location 段的 latitude 必须在 [-90, 90] 范围内",
                    ));
                }
                let longitude = location_number(&segment.data, "longitude")?;
                if !(-180.0..=180.0).contains(&longitude) {
                    return Err(OneBotError::bad_segment_data(
                        "location 段的 longitude 必须在 [-180, 180] 范围内",
                    ));
                }
                let title = optional_location_string(&segment.data, "title")?;
                let content = optional_location_string(&segment.data, "content")?;
                attachment_count += 1;
                if attachment_count > 1 {
                    return Err(OneBotError::unsupported_segment_data(
                        "一条消息最多包含一个媒体或位置段",
                    ));
                }
                location = Some(LocationData {
                    latitude,
                    longitude,
                    title,
                    content,
                });
            }
            "reply" => {
                let raw = match segment.data.get("message_id") {
                    Some(Value::String(value)) => value,
                    _ => {
                        return Err(OneBotError::bad_segment_data(
                            "reply 段的 data.message_id 必须是字符串",
                        ));
                    }
                };
                let event_id = EventId::parse(raw).map_err(|_| {
                    OneBotError::bad_segment_data("reply 段的 data.message_id 不是合法的事件 ID")
                })?;
                if let Some(user_id) = segment.data.get("user_id")
                    && !user_id.is_string()
                {
                    return Err(OneBotError::bad_segment_data(
                        "reply 段的 data.user_id 必须是字符串",
                    ));
                }
                if reply.is_none() {
                    reply = Some(event_id);
                }
            }
            other => {
                return Err(OneBotError::unsupported_segment(format!(
                    "不支持的消息段类型: {other}"
                )));
            }
        }
    }

    if body.is_empty() && media.is_none() && location.is_none() {
        return Err(OneBotError::bad_segment_data("消息内容为空"));
    }

    Ok(ParsedMessage {
        body,
        mentions,
        mention_all,
        media,
        location,
        reply,
    })
}

/// 将解析后的消息与媒体元数据转换为 Matrix `m.room.message` content（纯函数）。
fn build_message_content(
    draft: &ParsedMessage,
    media: Option<&ResolvedMedia>,
) -> Result<Value, OneBotError> {
    if draft.media.is_some() && draft.location.is_some() {
        return Err(OneBotError::unsupported_segment_data(
            "一条消息最多包含一个媒体或位置段",
        ));
    }

    let mut content = Map::new();
    let mut body = draft.body.clone();

    if let Some((kind, _)) = &draft.media {
        let resolved = media.ok_or_else(|| OneBotError::internal("缺少媒体解析结果"))?;
        if body.is_empty() {
            body = resolved
                .filename
                .clone()
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| kind.default_body().to_owned());
        }
        content.insert("msgtype".to_owned(), json!(kind.msgtype()));
        content.insert("url".to_owned(), json!(resolved.mxc_url));

        let mut info = Map::new();
        if let Some(content_type) = resolved
            .content_type
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            info.insert("mimetype".to_owned(), json!(content_type));
        }
        if let Some(size) = resolved.size {
            info.insert("size".to_owned(), json!(size));
        }
        if !info.is_empty() {
            content.insert("info".to_owned(), Value::Object(info));
        }
        if *kind == MediaKind::Voice {
            content.insert("org.matrix.msc3245.voice".to_owned(), json!({}));
        }
    } else if let Some(location) = &draft.location {
        if body.is_empty() {
            body = if !location.title.is_empty() {
                location.title.clone()
            } else if !location.content.is_empty() {
                location.content.clone()
            } else {
                "location".to_owned()
            };
        }
        content.insert("msgtype".to_owned(), json!("m.location"));
        content.insert(
            "geo_uri".to_owned(),
            json!(format!("geo:{},{}", location.latitude, location.longitude)),
        );
    } else {
        content.insert("msgtype".to_owned(), json!("m.text"));
    }

    content.insert("body".to_owned(), json!(body));

    if !draft.mentions.is_empty() || draft.mention_all {
        let mut mentions = Map::new();
        let user_ids: Vec<&str> = draft.mentions.iter().map(|user| user.as_str()).collect();
        mentions.insert("user_ids".to_owned(), json!(user_ids));
        if draft.mention_all {
            mentions.insert("room".to_owned(), json!(true));
        }
        content.insert("m.mentions".to_owned(), Value::Object(mentions));
    }

    if let Some(event_id) = &draft.reply {
        content.insert(
            "m.relates_to".to_owned(),
            json!({
                "m.in_reply_to": {
                    "event_id": event_id.as_str(),
                }
            }),
        );
    }

    Ok(Value::Object(content))
}

/// 授权并解析媒体元数据：校验访问权限、解码 mxc URL，并尝试读取本地媒体信息。
async fn resolve_media(ctx: &ActionContext, file_id: &str) -> Result<ResolvedMedia, OneBotError> {
    let (server, media_id) =
        files::authorize_file_access(&ctx.app_id, &ctx.bot.user_id, file_id).await?;
    let mxc_url = format!("mxc://{}/{}", server.as_str(), media_id);

    let mut filename = None;
    let mut content_type = None;
    let mut size = None;
    if let Ok(query) = services().media.query(&server, &media_id)
        && let Some(source) = query.source_file
    {
        filename = source.filename.filter(|value| !value.is_empty());
        content_type = source.content_type.filter(|value| !value.is_empty());
        size = source.file_info.map(|info| info.size);
    }

    Ok(ResolvedMedia {
        mxc_url,
        filename,
        content_type,
        size,
    })
}

/// 从本地媒体数据库读取文件名（远程/缺失返回 None）。
fn media_filename(server: &OwnedServerName, media_id: &str) -> Option<String> {
    let query = services().media.query(server, media_id).ok()?;
    query
        .source_file?
        .filename
        .filter(|name| !name.is_empty())
}

/// 为加密房间构造待加密发送的 Matrix content。
///
/// 由于 `build_message_content` 在存在媒体段时要求 ResolvedMedia，这里在 resolve_media
/// 之前显式拒绝媒体段，避免解析/发送任何明文媒体；仅保留文本、reply、mention、
/// mention_all 与位置段。
fn build_encrypted_message_content(draft: &ParsedMessage) -> Result<Value, OneBotError> {
    if draft.media.is_some() {
        return Err(encrypted_media_error());
    }
    build_message_content(draft, None)
}

/// 将桥接服务的成功响应转换为 OneBot `send_message` 的 data 负载。
fn bridge_response_to_action(response: BridgeSendResponse) -> Value {
    json!({
        "message_id": response.event_id.as_str(),
        "time": response.origin_server_ts as f64 / 1000.0,
    })
}

/// 经注入的桥接客户端发送加密消息（单测使用，验证请求字段与返回值转换）。
#[cfg(test)]
async fn deliver_encrypted_message(
    client: &e2ee_bridge::BridgeClient,
    ctx: &ActionContext,
    room_id: &OwnedRoomId,
    content: Value,
) -> Result<Value, OneBotError> {
    // bot user_id 只能取自当前连接的 bot 记录，不接受客户端指定
    let response = client
        .send_event(&ctx.bot.user_id, room_id, "m.room.message", &content, None)
        .await
        .map_err(|error| map_bridge_error(&error))?;
    Ok(bridge_response_to_action(response))
}

/// 加密房间文本类消息发送：未配置桥或配置无效时返回 34001，否则经桥接服务发送。
async fn send_encrypted_message(
    ctx: &ActionContext,
    room_id: &OwnedRoomId,
    content: Value,
) -> Result<Value, OneBotError> {
    // bot user_id 只能取自当前连接的 bot 记录，不接受客户端指定
    let response = e2ee_bridge::send_bot_event(
        &ctx.bot.user_id,
        room_id,
        "m.room.message",
        content,
        None,
    )
    .await
    .map_err(|error| map_bridge_error(&error))?;
    Ok(bridge_response_to_action(response))
}

async fn send_message(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let detail_type = parse_detail_type(params)?;
    let message_value = params
        .get("message")
        .ok_or_else(|| OneBotError::bad_param("缺少必填参数 message"))?;
    let segments = protocol::parse_message_segments(message_value)?;
    let draft = parse_message_draft(&segments)?;

    // 先解析目标房间（含严格分类与成员关系）
    let room_id = match detail_type {
        SendDetailType::Private => resolve_private_target(ctx, params).await?,
        SendDetailType::Group => resolve_group_target(ctx, params).await?,
        SendDetailType::Channel => resolve_channel_target(ctx, params).await?,
    };

    if classify::is_encrypted_room(&room_id) {
        // 加密房间：媒体段直接拒绝（不 resolve_media），文本类消息经桥接服务发送
        let content = build_encrypted_message_content(&draft)?;
        return send_encrypted_message(ctx, &room_id, content).await;
    }

    let resolved_media = match &draft.media {
        Some((_, file_id)) => Some(resolve_media(ctx, file_id).await?),
        None => None,
    };
    let content = build_message_content(&draft, resolved_media.as_ref())?;

    append_message_pdu(ctx, &room_id, &content).await
}

async fn resolve_group_target(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<OwnedRoomId, OneBotError> {
    let room_id = parse_room_id_param(params, "group_id")?;
    ensure_joined_room_kind(
        &ctx.bot.user_id,
        &room_id,
        &RoomKind::Group,
        "目标房间不是群组",
    )
    .await?;
    Ok(room_id)
}

async fn resolve_channel_target(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<OwnedRoomId, OneBotError> {
    let guild_id = parse_room_id_param(params, "guild_id")?;
    let channel_id = parse_room_id_param(params, "channel_id")?;
    ensure_joined_guild_channel(ctx, &guild_id, &channel_id).await?;
    Ok(channel_id)
}

async fn resolve_private_target(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<OwnedRoomId, OneBotError> {
    let peer = parse_user_id_param(params, "user_id")?;
    if peer == ctx.bot.user_id {
        return Err(OneBotError::bad_param("不能向 bot 自己发送私聊消息"));
    }

    // 1. 优先使用 m.direct 中该 peer 对应的现有房间
    let direct = classify::direct_map(&ctx.bot.user_id).map_err(map_crate_error)?;
    if let Some(rooms) = direct.get(&peer) {
        let mut rooms = rooms.clone();
        rooms.sort();
        rooms.dedup();
        for room_id in rooms {
            if user_is_joined(&ctx.bot.user_id, &room_id)?
                && user_is_joined(&peer, &room_id)?
            {
                // 不在目标解析阶段过滤加密房间：加密私聊会由 send_message 统一
                // 走桥接发送或返回 34001，避免误报成“私聊不存在”。
                return Ok(room_id);
            }
        }
    }

    // 2. 回退遍历 bot 已加入的私聊房间
    for room_id in joined_rooms(&ctx.bot.user_id)? {
        let kind = classify::classify_room(&ctx.bot.user_id, &room_id)
            .await
            .map_err(map_crate_error)?;
        let is_private_with_peer = matches!(
            &kind,
            RoomKind::Private { peer: Some(found) } if found == &peer
        );
        if is_private_with_peer && user_is_joined(&peer, &room_id)? {
            return Ok(room_id);
        }
    }

    Err(OneBotError::logic(
        "No existing direct room with user; automatic DM creation is not supported",
    ))
}

async fn append_message_pdu(
    ctx: &ActionContext,
    room_id: &RoomId,
    content: &Value,
) -> Result<Value, OneBotError> {
    if !user_is_joined(&ctx.bot.user_id, room_id)? {
        return Err(OneBotError::logic("Bot 未加入目标房间"));
    }
    // 最后防线：绝不把明文 m.room.message 直接写进加密房间
    if classify::is_encrypted_room(room_id) {
        return Err(encrypted_message_error());
    }

    let content = to_raw_value(content)
        .map_err(|_| OneBotError::internal("消息内容序列化失败"))?;

    let mutex_state = Arc::clone(
        services()
            .globals
            .roomid_mutex_state
            .write()
            .await
            .entry(room_id.to_owned())
            .or_default(),
    );
    let state_lock = mutex_state.lock().await;
    let result = services()
        .rooms
        .timeline
        .build_and_append_pdu(
            PduBuilder {
                event_type: TimelineEventType::RoomMessage,
                content,
                unsigned: None,
                state_key: None,
                redacts: None,
                timestamp: None,
            },
            &ctx.bot.user_id,
            room_id,
            &state_lock,
        )
        .await;
    drop(state_lock);
    let event_id = result.map_err(map_crate_error)?;

    let time = services()
        .rooms
        .timeline
        .get_pdu(&event_id)
        .ok()
        .flatten()
        .map(|pdu| u64::from(pdu.origin_server_ts) as f64 / 1000.0)
        .unwrap_or_else(protocol::now_secs_f64);

    Ok(json!({
        "message_id": event_id.as_str(),
        "time": time,
    }))
}

async fn delete_message(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let event_id = parse_event_id_param(params, "message_id")?;

    let pdu = services()
        .rooms
        .timeline
        .get_pdu(&event_id)
        .map_err(map_crate_error)?
        .ok_or_else(|| OneBotError::logic("消息不存在"))?;
    let room_id = pdu
        .room_id
        .clone()
        .ok_or_else(|| OneBotError::logic("消息没有关联房间"))?;

    if !user_is_joined(&ctx.bot.user_id, &room_id)? {
        return Err(OneBotError::logic("Bot 未加入目标房间"));
    }

    let can_redact = services()
        .rooms
        .state_accessor
        .user_can_redact(&event_id, &ctx.bot.user_id, &room_id, false)
        .map_err(map_crate_error)?;
    if !can_redact {
        return Err(OneBotError::forbidden("Bot 没有撤回该消息的权限"));
    }

    // 加密房间的撤回事件不包含加密消息内容，允许执行
    let content = to_raw_value(&RoomRedactionEventContent {
        redacts: Some(event_id.clone()),
        reason: None,
    })
    .map_err(|_| OneBotError::internal("撤回内容序列化失败"))?;

    let mutex_state = Arc::clone(
        services()
            .globals
            .roomid_mutex_state
            .write()
            .await
            .entry(room_id.to_owned())
            .or_default(),
    );
    let state_lock = mutex_state.lock().await;
    let result = services()
        .rooms
        .timeline
        .build_and_append_pdu(
            PduBuilder {
                event_type: TimelineEventType::RoomRedaction,
                content,
                unsigned: None,
                state_key: None,
                redacts: Some(event_id),
                timestamp: None,
            },
            &ctx.bot.user_id,
            &room_id,
            &state_lock,
        )
        .await;
    drop(state_lock);
    result.map_err(map_crate_error)?;

    Ok(Value::Null)
}

// ---------------------------------------------------------------------------
// file 动作
// ---------------------------------------------------------------------------

/// `upload_file` 的来源类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadType {
    Url,
    Path,
    Data,
}

fn parse_upload_type(params: &Map<String, Value>) -> Result<UploadType, OneBotError> {
    let raw = protocol::required_string(params, "type")?;
    match raw.as_str() {
        "url" => Ok(UploadType::Url),
        "path" => Ok(UploadType::Path),
        "data" => Ok(UploadType::Data),
        other => Err(OneBotError::unsupported_param(format!(
            "不支持的 upload_file type: {other}"
        ))),
    }
}

fn parse_optional_sha256(params: &Map<String, Value>) -> Result<Option<String>, OneBotError> {
    let Some(sha256) = protocol::optional_string(params, "sha256")? else {
        return Ok(None);
    };
    files::validate_sha256_hex(&sha256)?;
    Ok(Some(sha256))
}

fn verify_sha256_optional(expected: Option<&str>, bytes: &[u8]) -> Result<(), OneBotError> {
    if let Some(expected) = expected {
        let actual = files::sha256_hex(bytes);
        if !actual.eq_ignore_ascii_case(expected) {
            return Err(OneBotError::platform("文件 SHA-256 校验失败"));
        }
    }
    Ok(())
}

async fn upload_file(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let upload_type = parse_upload_type(params)?;
    let name = protocol::required_string(params, "name")?;
    files::validate_upload_name(&name)?;
    let expected_sha256 = parse_optional_sha256(params)?;

    let file_id = match upload_type {
        UploadType::Url => {
            let url = protocol::required_string(params, "url")?;
            let headers = protocol::optional_string_map(params, "headers")?.unwrap_or_default();
            let (bytes, content_type) =
                files::download_url_bytes(&url, &headers, files::MAX_UPLOAD_BYTES).await?;
            verify_sha256_optional(expected_sha256.as_deref(), &bytes)?;
            files::upload_bytes_for_bot(
                &ctx.bot.user_id,
                &name,
                content_type.as_deref(),
                &bytes,
            )
            .await?
        }
        UploadType::Path => {
            let path = protocol::required_string(params, "path")?;
            let database_path = Path::new(&services().globals.config.database_path);
            let (bytes, filename) =
                files::read_local_upload_file(database_path, &path).await?;
            let content_type = files::guess_content_type(&filename);
            verify_sha256_optional(expected_sha256.as_deref(), &bytes)?;
            files::upload_bytes_for_bot(
                &ctx.bot.user_id,
                &name,
                Some(&content_type),
                &bytes,
            )
            .await?
        }
        UploadType::Data => {
            let bytes = protocol::required_base64(params, "data")?;
            files::validate_upload_size(bytes.len())?;
            let content_type = files::guess_content_type(&name);
            verify_sha256_optional(expected_sha256.as_deref(), &bytes)?;
            files::upload_bytes_for_bot(
                &ctx.bot.user_id,
                &name,
                Some(&content_type),
                &bytes,
            )
            .await?
        }
    };

    Ok(json!({ "file_id": file_id }))
}

/// `upload_file_fragmented` 的阶段。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadFragmentStage {
    Prepare,
    Transfer,
    Finish,
}

fn parse_upload_fragment_stage(
    params: &Map<String, Value>,
) -> Result<UploadFragmentStage, OneBotError> {
    let raw = protocol::required_string(params, "stage")?;
    match raw.as_str() {
        "prepare" => Ok(UploadFragmentStage::Prepare),
        "transfer" => Ok(UploadFragmentStage::Transfer),
        "finish" => Ok(UploadFragmentStage::Finish),
        other => Err(OneBotError::unsupported_param(format!(
            "不支持的 upload_file_fragmented stage: {other}"
        ))),
    }
}

fn parse_non_negative_u64(
    params: &Map<String, Value>,
    key: &str,
) -> Result<u64, OneBotError> {
    let value = protocol::required_i64(params, key)?;
    if value < 0 {
        return Err(OneBotError::bad_param(format!("参数 {key} 不能为负数")));
    }
    u64::try_from(value).map_err(|_| OneBotError::bad_param(format!("参数 {key} 超出范围")))
}

async fn upload_file_fragmented(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    match parse_upload_fragment_stage(params)? {
        UploadFragmentStage::Prepare => {
            let name = protocol::required_string(params, "name")?;
            files::validate_upload_name(&name)?;
            let total_size = parse_non_negative_u64(params, "total_size")?;
            let file_id = services()
                .onebot
                .state
                .upload_sessions
                .prepare(&ctx.app_id, &name, total_size)?;
            Ok(json!({ "file_id": file_id }))
        }
        UploadFragmentStage::Transfer => {
            let file_id = protocol::required_string(params, "file_id")?;
            let offset = parse_non_negative_u64(params, "offset")?;
            let bytes = protocol::required_base64(params, "data")?;
            services()
                .onebot
                .state
                .upload_sessions
                .transfer(&ctx.app_id, &file_id, offset, &bytes)?;
            Ok(Value::Null)
        }
        UploadFragmentStage::Finish => {
            let file_id = protocol::required_string(params, "file_id")?;
            let sha256 = protocol::required_string(params, "sha256")?;
            files::validate_sha256_hex(&sha256)?;
            let (name, bytes) = services()
                .onebot
                .state
                .upload_sessions
                .finish(&ctx.app_id, &file_id, &sha256)?;
            let content_type = files::guess_content_type(&name);
            // 永久 file_id 本身已编码 mxc URI，无需额外缓存映射
            let permanent_file_id = files::upload_bytes_for_bot(
                &ctx.bot.user_id,
                &name,
                Some(&content_type),
                &bytes,
            )
            .await?;
            Ok(json!({ "file_id": permanent_file_id }))
        }
    }
}

/// `get_file` 返回类型（明确不支持 `path`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GetFileType {
    Url,
    Data,
}

fn parse_get_file_type(params: &Map<String, Value>) -> Result<GetFileType, OneBotError> {
    let raw = protocol::required_string(params, "type")?;
    match raw.as_str() {
        "url" => Ok(GetFileType::Url),
        "data" => Ok(GetFileType::Data),
        "path" => Err(OneBotError::unsupported_param(
            "不支持 type=path：不提供本地路径文件获取",
        )),
        other => Err(OneBotError::unsupported_param(format!(
            "不支持的 get_file type: {other}"
        ))),
    }
}

async fn get_file(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    let file_id = protocol::required_string(params, "file_id")?;
    let file_type = parse_get_file_type(params)?;

    let (server, media_id) =
        files::authorize_file_access(&ctx.app_id, &ctx.bot.user_id, &file_id).await?;

    match file_type {
        GetFileType::Data => {
            let media = files::fetch_media_for_bot(&ctx.bot.user_id, &file_id).await?;
            files::validate_media_data_size(media.bytes.len())?;
            let data = STANDARD.encode(&media.bytes);
            let name = media.filename.unwrap_or_else(|| "file".to_owned());
            Ok(json!({
                "name": name,
                "data": data,
                "sha256": media.sha256,
            }))
        }
        GetFileType::Url => {
            // 只签发短时下载令牌，不预下载远程文件
            let name = media_filename(&server, &media_id).unwrap_or_else(|| "file".to_owned());
            let token = services().onebot.state.download_tokens.issue(
                &ctx.app_id,
                ctx.bot.user_id.clone(),
                &file_id,
            );
            let url = format!(
                "{}/_neboer/onebot/v12/file/{token}",
                ctx.base_url.trim_end_matches('/')
            );
            Ok(json!({
                "name": name,
                "url": url,
            }))
        }
    }
}

/// `get_file_fragmented` 的阶段（仅支持 prepare / transfer）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GetFileFragmentStage {
    Prepare,
    Transfer,
}

fn parse_get_file_fragment_stage(
    params: &Map<String, Value>,
) -> Result<GetFileFragmentStage, OneBotError> {
    let raw = protocol::required_string(params, "stage")?;
    match raw.as_str() {
        "prepare" => Ok(GetFileFragmentStage::Prepare),
        "transfer" => Ok(GetFileFragmentStage::Transfer),
        "finish" => Err(OneBotError::unsupported_param(
            "get_file_fragmented 不支持 stage=finish",
        )),
        other => Err(OneBotError::unsupported_param(format!(
            "不支持的 get_file_fragmented stage: {other}"
        ))),
    }
}

async fn get_file_fragmented(
    ctx: &ActionContext,
    params: &Map<String, Value>,
) -> Result<Value, OneBotError> {
    match parse_get_file_fragment_stage(params)? {
        GetFileFragmentStage::Prepare => {
            let file_id = protocol::required_string(params, "file_id")?;
            files::authorize_file_access(&ctx.app_id, &ctx.bot.user_id, &file_id).await?;
            let media = files::fetch_media_for_bot(&ctx.bot.user_id, &file_id).await?;
            let name = media.filename.unwrap_or_else(|| "file".to_owned());
            Ok(json!({
                "name": name,
                "total_size": media.size,
                "sha256": media.sha256,
            }))
        }
        GetFileFragmentStage::Transfer => {
            let file_id = protocol::required_string(params, "file_id")?;
            let offset = parse_non_negative_u64(params, "offset")?;
            let size = parse_non_negative_u64(params, "size")?;

            files::authorize_file_access(&ctx.app_id, &ctx.bot.user_id, &file_id).await?;
            if size > files::MAX_FRAGMENT_BYTES as u64 {
                return Err(OneBotError::unsupported_param("分片大小超过 4 MiB 限制"));
            }

            let media = files::fetch_media_for_bot(&ctx.bot.user_id, &file_id).await?;
            let start = usize::try_from(offset)
                .map_err(|_| OneBotError::bad_param("offset 超出可寻址范围"))?;
            let length = usize::try_from(size)
                .map_err(|_| OneBotError::bad_param("size 超出可寻址范围"))?;
            let end = start
                .checked_add(length)
                .ok_or_else(|| OneBotError::bad_param("分片范围溢出"))?;
            if end > media.bytes.len() {
                return Err(OneBotError::bad_param("分片超出文件大小"));
            }

            let data = STANDARD.encode(&media.bytes[start..end]);
            Ok(json!({ "data": data }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::onebot::protocol::{self, MessageSegment};

    fn test_bot() -> BotRecord {
        BotRecord {
            app_id: "012345678901".to_owned(),
            name: "test-bot".to_owned(),
            user_id: UserId::parse("@bot_012345678901:example.org").unwrap(),
            api_key_hash: "0".repeat(64),
            api_key_prefix: "abcdef".to_owned(),
            created_by: UserId::parse("@admin:example.org").unwrap(),
            created_at: 0,
            auto_accept_invites: true,
            enabled: true,
        }
    }

    fn test_context() -> ActionContext {
        ActionContext {
            app_id: "012345678901".to_owned(),
            bot: test_bot(),
            base_url: "https://example.org".to_owned(),
        }
    }

    fn request(
        action: &str,
        params: Value,
        echo: Option<&str>,
        self_user_id: Option<&str>,
        self_platform: Option<&str>,
    ) -> ParsedActionRequest {
        ParsedActionRequest {
            action: action.to_owned(),
            params: params.as_object().cloned().unwrap_or_default(),
            echo: echo.map(str::to_owned),
            self_user_id: self_user_id.map(str::to_owned),
            self_platform: self_platform.map(str::to_owned),
        }
    }

    fn parse_draft(value: Value) -> Result<ParsedMessage, OneBotError> {
        let segments: Vec<MessageSegment> = protocol::parse_message_segments(&value)?;
        parse_message_draft(&segments)
    }

    fn err_code<T: std::fmt::Debug>(result: Result<T, OneBotError>) -> i64 {
        result.expect_err("应返回错误").retcode
    }

    // ---------- 调度 / self / echo ----------

    #[test]
    fn meta_actions_detection() {
        for action in [
            "get_latest_events",
            "get_supported_actions",
            "get_status",
            "get_version",
        ] {
            assert!(is_meta_action(action));
        }
        assert!(!is_meta_action("send_message"));
        assert!(!is_meta_action("unknown_action"));
    }

    #[test]
    fn self_selection_rules() {
        let bot = "@bot:example.org";
        assert!(validate_self_selection("get_version", Some("@other:example.org"), Some("x"), bot).is_ok());
        assert!(validate_self_selection("send_message", Some(bot), Some("matrix"), bot).is_ok());
        assert!(validate_self_selection("send_message", None, None, bot).is_ok());
        assert_eq!(
            validate_self_selection("send_message", Some("@other:example.org"), None, bot)
                .unwrap_err()
                .retcode,
            10102
        );
        assert_eq!(
            validate_self_selection("send_message", None, Some("discord"), bot)
                .unwrap_err()
                .retcode,
            10102
        );
    }

    #[tokio::test]
    async fn handle_action_unknown_action_returns_10002_with_echo() {
        let ctx = test_context();
        let resp = handle_action(
            &ctx,
            request("no_such_action", json!({}), Some("echo-1"), None, None),
        )
        .await;
        assert_eq!(resp["status"], "failed");
        assert_eq!(resp["retcode"], 10002);
        assert_eq!(resp["data"], Value::Null);
        assert_eq!(resp["echo"], "echo-1");
        assert!(resp.as_object().unwrap().contains_key("message"));
    }

    #[tokio::test]
    async fn handle_action_self_mismatch_returns_10102_with_echo() {
        let ctx = test_context();
        let resp = handle_action(
            &ctx,
            request(
                "get_self_info",
                json!({}),
                Some("e"),
                Some("@stranger:example.org"),
                None,
            ),
        )
        .await;
        assert_eq!(resp["status"], "failed");
        assert_eq!(resp["retcode"], 10102);
        assert_eq!(resp["data"], Value::Null);
        assert_eq!(resp["echo"], "e");

        let resp_platform = handle_action(
            &ctx,
            request("get_self_info", json!({}), None, None, Some("other")),
        )
        .await;
        assert_eq!(resp_platform["retcode"], 10102);
    }

    #[tokio::test]
    async fn handle_action_echo_is_omitted_when_empty_or_absent() {
        let ctx = test_context();
        let resp = handle_action(
            &ctx,
            request("no_such_action", json!({}), Some(""), None, None),
        )
        .await;
        assert!(!resp.as_object().unwrap().contains_key("echo"));
        let resp2 = handle_action(
            &ctx,
            request("no_such_action", json!({}), None, None, None),
        )
        .await;
        assert!(!resp2.as_object().unwrap().contains_key("echo"));
    }

    #[tokio::test]
    async fn handle_action_meta_ignores_self_and_returns_payload() {
        let ctx = test_context();

        let version = handle_action(
            &ctx,
            request(
                "get_version",
                json!({}),
                Some("v"),
                Some("@stranger:example.org"),
                Some("slack"),
            ),
        )
        .await;
        assert_eq!(version["status"], "ok");
        assert_eq!(version["retcode"], 0);
        assert_eq!(version["echo"], "v");
        assert_eq!(version["data"], protocol::get_version_payload());

        let actions = handle_action(
            &ctx,
            request("get_supported_actions", json!({}), None, None, None),
        )
        .await;
        assert_eq!(actions["status"], "ok");
        let list = actions["data"].as_array().unwrap();
        assert_eq!(list.len(), 31);
        assert!(list.iter().any(|item| item == "get_file_fragmented"));

        let status = handle_action(
            &ctx,
            request("get_status", json!({}), None, None, None),
        )
        .await;
        assert_eq!(status["status"], "ok");
        assert_eq!(
            status["data"],
            protocol::get_status_payload(ctx.bot.user_id.as_str(), true)
        );
    }

    // ---------- 消息段校验与转换 ----------

    #[test]
    fn message_text_string_and_concatenation() {
        let draft = parse_draft(json!("hello")).unwrap();
        assert_eq!(draft.body, "hello");
        assert!(draft.media.is_none());
        assert!(draft.location.is_none());
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(content["msgtype"], "m.text");
        assert_eq!(content["body"], "hello");
        assert!(content.get("m.mentions").is_none());
        assert!(content.get("m.relates_to").is_none());

        let draft = parse_draft(json!([
            {"type": "text", "data": {"text": "你"}},
            {"type": "text", "data": {"text": "好"}}
        ]))
        .unwrap();
        assert_eq!(draft.body, "你好");
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(content["body"], "你好");
    }

    #[test]
    fn message_text_segment_data_validation() {
        assert_eq!(
            err_code(parse_draft(json!([{"type": "text", "data": {"text": 123}}]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([{"type": "text", "data": {}}]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([{"type": "text", "data": {"text": null}}]))),
            10006
        );
    }

    #[test]
    fn message_unknown_segment_type_is_10005() {
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "text", "data": {"text": "x"}},
                {"type": "dice", "data": {}}
            ]))),
            10005
        );
    }

    #[test]
    fn message_empty_and_only_non_content_segments_are_10006() {
        assert_eq!(err_code(parse_draft(json!(""))), 10006);
        assert_eq!(err_code(parse_draft(json!([]))), 10006);
        // 只有 reply / mention / mention_all 但没有正文、媒体或位置
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "reply", "data": {"message_id": "$event:example.org"}}
            ]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "mention_all", "data": {}}
            ]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "mention", "data": {"user_id": "@u:example.org"}}
            ]))),
            10006
        );
    }

    #[test]
    fn message_mention_and_mention_all() {
        let draft = parse_draft(json!([
            {"type": "text", "data": {"text": "hi "}},
            {"type": "mention", "data": {"user_id": "@alice:example.org"}},
            {"type": "mention", "data": {"user_id": "@alice:example.org"}},
            {"type": "mention", "data": {"user_id": "@bob:example.org"}}
        ]))
        .unwrap();
        assert_eq!(draft.mentions.len(), 2);
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(
            content["m.mentions"],
            json!({"user_ids": ["@alice:example.org", "@bob:example.org"]})
        );
        assert!(content["m.mentions"].get("room").is_none());

        let draft_all = parse_draft(json!([
            {"type": "text", "data": {"text": "hi"}},
            {"type": "mention_all", "data": {}}
        ]))
        .unwrap();
        let content_all = build_message_content(&draft_all, None).unwrap();
        assert_eq!(
            content_all["m.mentions"],
            json!({"user_ids": [], "room": true})
        );
    }

    #[test]
    fn message_mention_invalid_data() {
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "text", "data": {"text": "x"}},
                {"type": "mention", "data": {"user_id": "not-a-user"}}
            ]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "text", "data": {"text": "x"}},
                {"type": "mention", "data": {"user_id": 42}}
            ]))),
            10006
        );
        // mention_all data 缺失或非对象时由 parse_message_segments 返回 10006
        assert_eq!(
            err_code(parse_draft(json!([{"type": "mention_all", "data": "oops"}]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([{"type": "text", "data": {"text": "x"}}, {"type": "mention_all"}]))),
            10006
        );
    }

    #[test]
    fn message_reply_conversion_first_wins_and_no_legacy_field() {
        let draft = parse_draft(json!([
            {"type": "text", "data": {"text": "re"}},
            {"type": "reply", "data": {"message_id": "$first:example.org", "user_id": "@a:example.org"}},
            {"type": "reply", "data": {"message_id": "$second:example.org"}}
        ]))
        .unwrap();
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(
            content["m.relates_to"],
            json!({"m.in_reply_to": {"event_id": "$first:example.org"}})
        );
        assert!(content.get("m.in_reply_to").is_none());
    }

    #[test]
    fn message_reply_invalid_data() {
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "text", "data": {"text": "x"}},
                {"type": "reply", "data": {"message_id": "bad"}}
            ]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "text", "data": {"text": "x"}},
                {"type": "reply", "data": {"message_id": 1}}
            ]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "text", "data": {"text": "x"}},
                {"type": "reply", "data": {"message_id": "$e:example.org", "user_id": 7}}
            ]))),
            10006
        );
    }

    fn resolved(filename: Option<&str>, content_type: Option<&str>, size: Option<u64>) -> ResolvedMedia {
        ResolvedMedia {
            mxc_url: "mxc://example.org/abc123".to_owned(),
            filename: filename.map(str::to_owned),
            content_type: content_type.map(str::to_owned),
            size,
        }
    }

    #[test]
    fn message_media_conversion_all_kinds() {
        let cases = [
            ("image", "m.image", "pic.png", None),
            ("voice", "m.audio", "voice.ogg", Some("org.matrix.msc3245.voice")),
            ("audio", "m.audio", "audio.mp3", None),
            ("video", "m.video", "clip.mp4", None),
            ("file", "m.file", "doc.pdf", None),
        ];
        for (seg_type, msgtype, filename, extra_key) in cases {
            let draft = parse_draft(json!([
                {"type": seg_type, "data": {"file_id": "ob12:whatever"}}
            ]))
            .unwrap();
            let media = resolved(Some(filename), Some("application/octet-stream"), Some(99));
            let content = build_message_content(&draft, Some(&media)).unwrap();
            assert_eq!(content["msgtype"], msgtype, "segment {seg_type}");
            assert_eq!(content["body"], filename);
            assert_eq!(content["url"], "mxc://example.org/abc123");
            assert_eq!(content["info"]["mimetype"], "application/octet-stream");
            assert_eq!(content["info"]["size"], 99);
            if let Some(key) = extra_key {
                assert_eq!(content[key], json!({}));
            } else {
                assert!(content.get("org.matrix.msc3245.voice").is_none());
            }
        }
    }

    #[test]
    fn message_media_fallbacks_and_text_body() {
        let draft = parse_draft(json!([
            {"type": "text", "data": {"text": "caption"}},
            {"type": "image", "data": {"file_id": "ob12:x"}}
        ]))
        .unwrap();
        let media = resolved(Some("pic.png"), Some("image/png"), Some(12));
        let content = build_message_content(&draft, Some(&media)).unwrap();
        assert_eq!(content["body"], "caption");
        assert_eq!(content["msgtype"], "m.image");

        let draft = parse_draft(json!([
            {"type": "file", "data": {"file_id": "ob12:x"}}
        ]))
        .unwrap();
        let content = build_message_content(&draft, Some(&resolved(None, None, None))).unwrap();
        assert_eq!(content["body"], "file");
        assert!(content.get("info").is_none());
        assert_eq!(content["url"], "mxc://example.org/abc123");

        let draft = parse_draft(json!([
            {"type": "image", "data": {"file_id": "ob12:x"}}
        ]))
        .unwrap();
        let content = build_message_content(
            &draft,
            Some(&resolved(None, Some("image/png"), None)),
        )
        .unwrap();
        assert_eq!(content["body"], "image");
        assert_eq!(content["info"], json!({"mimetype": "image/png"}));
    }

    #[test]
    fn message_media_segment_validation() {
        assert_eq!(
            err_code(parse_draft(json!([{"type": "image", "data": {}}]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([{"type": "image", "data": {"file_id": ""}}]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([{"type": "image", "data": {"file_id": 1}}]))),
            10006
        );
    }

    #[test]
    fn message_multiple_attachments_rejected_with_10007() {
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "image", "data": {"file_id": "ob12:a"}},
                {"type": "image", "data": {"file_id": "ob12:b"}}
            ]))),
            10007
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "text", "data": {"text": "x"}},
                {"type": "image", "data": {"file_id": "ob12:a"}},
                {"type": "location", "data": {"latitude": 1, "longitude": 2}}
            ]))),
            10007
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "voice", "data": {"file_id": "ob12:a"}},
                {"type": "file", "data": {"file_id": "ob12:b"}}
            ]))),
            10007
        );
    }

    #[test]
    fn message_location_conversion() {
        let draft = parse_draft(json!([
            {"type": "location", "data": {"latitude": 39.5, "longitude": -116.25, "title": "公司"}}
        ]))
        .unwrap();
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(content["msgtype"], "m.location");
        assert_eq!(content["geo_uri"], "geo:39.5,-116.25");
        assert_eq!(content["body"], "公司");

        let draft = parse_draft(json!([
            {"type": "location", "data": {"latitude": 0, "longitude": 0, "content": "描述"}}
        ]))
        .unwrap();
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(content["body"], "描述");
        assert_eq!(content["geo_uri"], "geo:0,0");

        let draft = parse_draft(json!([
            {"type": "location", "data": {"latitude": 90, "longitude": 180}}
        ]))
        .unwrap();
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(content["body"], "location");
        assert_eq!(content["geo_uri"], "geo:90,180");
    }

    #[test]
    fn message_location_validation_and_ranges() {
        for data in [
            json!({"latitude": 90.1, "longitude": 0}),
            json!({"latitude": -90.1, "longitude": 0}),
            json!({"latitude": 0, "longitude": 180.1}),
            json!({"latitude": 0, "longitude": -180.1}),
            json!({"latitude": "1", "longitude": 2}),
            json!({"longitude": 2}),
            json!({"latitude": 1}),
        ] {
            assert_eq!(
                err_code(parse_draft(json!([
                    {"type": "location", "data": data}
                ]))),
                10006
            );
        }
        // title/content 类型错误
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "location", "data": {"latitude": 1, "longitude": 2, "title": 3}}
            ]))),
            10006
        );
        assert_eq!(
            err_code(parse_draft(json!([
                {"type": "location", "data": {"latitude": 1, "longitude": 2, "content": null}}
            ]))),
            10006
        );
        // 边界值合法
        assert!(parse_draft(json!([
            {"type": "location", "data": {"latitude": -90, "longitude": -180}}
        ]))
        .is_ok());
    }

    #[test]
    fn message_reply_mention_location_combined() {
        let draft = parse_draft(json!([
            {"type": "text", "data": {"text": "看这里"}},
            {"type": "reply", "data": {"message_id": "$orig:example.org"}},
            {"type": "mention", "data": {"user_id": "@bob:example.org"}},
            {"type": "mention_all", "data": {}}
        ]))
        .unwrap();
        let content = build_message_content(&draft, None).unwrap();
        assert_eq!(content["body"], "看这里");
        assert_eq!(
            content["m.relates_to"]["m.in_reply_to"]["event_id"],
            "$orig:example.org"
        );
        assert_eq!(
            content["m.mentions"],
            json!({"user_ids": ["@bob:example.org"], "room": true})
        );
    }

    // ---------- 参数与校验纯函数 ----------

    #[test]
    fn detail_type_validation() {
        assert_eq!(err_code(parse_detail_type(&Map::new())), 10003);
        let mut params = Map::new();
        params.insert("detail_type".to_owned(), json!(1));
        assert_eq!(err_code(parse_detail_type(&params)), 10003);
        for (value, expected) in [
            ("private", SendDetailType::Private),
            ("group", SendDetailType::Group),
            ("channel", SendDetailType::Channel),
        ] {
            let mut params = Map::new();
            params.insert("detail_type".to_owned(), json!(value));
            assert_eq!(parse_detail_type(&params).unwrap(), expected);
        }
        let mut params = Map::new();
        params.insert("detail_type".to_owned(), json!("guild"));
        assert_eq!(err_code(parse_detail_type(&params)), 10004);
    }

    #[test]
    fn room_display_name_validation() {
        let mut params = Map::new();
        assert_eq!(err_code(parse_room_display_name(&params, "group_name")), 10003);
        params.insert("group_name".to_owned(), json!(""));
        assert_eq!(err_code(parse_room_display_name(&params, "group_name")), 10003);
        params.insert("group_name".to_owned(), json!("   "));
        assert_eq!(err_code(parse_room_display_name(&params, "group_name")), 10003);
        params.insert("group_name".to_owned(), json!("a".repeat(256)));
        assert_eq!(err_code(parse_room_display_name(&params, "group_name")), 10003);
        params.insert("group_name".to_owned(), json!("a".repeat(255)));
        assert_eq!(
            parse_room_display_name(&params, "group_name").unwrap(),
            "a".repeat(255)
        );
        params.insert("group_name".to_owned(), json!("正常名称"));
        assert_eq!(
            parse_room_display_name(&params, "group_name").unwrap(),
            "正常名称"
        );
    }

    #[test]
    fn upload_type_validation() {
        assert_eq!(err_code(parse_upload_type(&Map::new())), 10003);
        let mut params = Map::new();
        params.insert("type".to_owned(), json!(7));
        assert_eq!(err_code(parse_upload_type(&params)), 10003);
        for (value, expected) in [
            ("url", UploadType::Url),
            ("path", UploadType::Path),
            ("data", UploadType::Data),
        ] {
            params.insert("type".to_owned(), json!(value));
            assert_eq!(parse_upload_type(&params).unwrap(), expected);
        }
        params.insert("type".to_owned(), json!("ftp"));
        assert_eq!(err_code(parse_upload_type(&params)), 10004);
    }

    #[test]
    fn upload_fragment_stage_validation() {
        assert_eq!(err_code(parse_upload_fragment_stage(&Map::new())), 10003);
        let mut params = Map::new();
        for (value, expected) in [
            ("prepare", UploadFragmentStage::Prepare),
            ("transfer", UploadFragmentStage::Transfer),
            ("finish", UploadFragmentStage::Finish),
        ] {
            params.insert("stage".to_owned(), json!(value));
            assert_eq!(parse_upload_fragment_stage(&params).unwrap(), expected);
        }
        params.insert("stage".to_owned(), json!("abort"));
        assert_eq!(err_code(parse_upload_fragment_stage(&params)), 10004);
    }

    #[test]
    fn get_file_stage_and_type_validation() {
        assert_eq!(err_code(parse_get_file_fragment_stage(&Map::new())), 10003);
        let mut params = Map::new();
        params.insert("stage".to_owned(), json!("prepare"));
        assert_eq!(
            parse_get_file_fragment_stage(&params).unwrap(),
            GetFileFragmentStage::Prepare
        );
        params.insert("stage".to_owned(), json!("transfer"));
        assert_eq!(
            parse_get_file_fragment_stage(&params).unwrap(),
            GetFileFragmentStage::Transfer
        );
        params.insert("stage".to_owned(), json!("finish"));
        assert_eq!(err_code(parse_get_file_fragment_stage(&params)), 10004);
        params.insert("stage".to_owned(), json!("bad"));
        assert_eq!(err_code(parse_get_file_fragment_stage(&params)), 10004);

        let mut type_params = Map::new();
        assert_eq!(err_code(parse_get_file_type(&type_params)), 10003);
        type_params.insert("type".to_owned(), json!("url"));
        assert_eq!(parse_get_file_type(&type_params).unwrap(), GetFileType::Url);
        type_params.insert("type".to_owned(), json!("data"));
        assert_eq!(parse_get_file_type(&type_params).unwrap(), GetFileType::Data);
        type_params.insert("type".to_owned(), json!("path"));
        assert_eq!(err_code(parse_get_file_type(&type_params)), 10004);
        type_params.insert("type".to_owned(), json!("base64"));
        assert_eq!(err_code(parse_get_file_type(&type_params)), 10004);
    }

    #[test]
    fn non_negative_param_validation() {
        let mut params = Map::new();
        assert_eq!(err_code(parse_non_negative_u64(&params, "offset")), 10003);
        params.insert("offset".to_owned(), json!(-1));
        assert_eq!(err_code(parse_non_negative_u64(&params, "offset")), 10003);
        params.insert("offset".to_owned(), json!(1.5));
        assert_eq!(err_code(parse_non_negative_u64(&params, "offset")), 10003);
        params.insert("offset".to_owned(), json!(0));
        assert_eq!(parse_non_negative_u64(&params, "offset").unwrap(), 0);
        params.insert("offset".to_owned(), json!(4096));
        assert_eq!(parse_non_negative_u64(&params, "offset").unwrap(), 4096);
    }

    #[test]
    fn sha256_validation_and_matching() {
        let bytes = b"hello world";
        let expected = files::sha256_hex(bytes);
        assert!(verify_sha256_optional(None, bytes).is_ok());
        assert!(verify_sha256_optional(Some(&expected), bytes).is_ok());
        assert_eq!(
            verify_sha256_optional(Some(&"0".repeat(64)), bytes)
                .unwrap_err()
                .retcode,
            34001
        );

        let mut params = Map::new();
        assert!(parse_optional_sha256(&params).unwrap().is_none());
        params.insert("sha256".to_owned(), json!(expected));
        assert_eq!(
            parse_optional_sha256(&params).unwrap().as_deref(),
            Some(expected.as_str())
        );
        params.insert("sha256".to_owned(), json!("abc"));
        assert_eq!(err_code(parse_optional_sha256(&params)), 10003);
    }

    #[test]
    fn payload_shapes() {
        let user_id = UserId::parse("@alice:example.org").unwrap();
        assert_eq!(
            member_payload(&user_id, "Alice".to_owned()),
            json!({
                "user_id": "@alice:example.org",
                "user_name": "alice",
                "user_displayname": "Alice",
            })
        );
        assert_eq!(
            user_info_payload(&user_id, String::new()),
            json!({
                "user_id": "@alice:example.org",
                "user_name": "alice",
                "user_displayname": "",
                "user_remark": "",
            })
        );
    }

    #[test]
    fn encrypted_message_content_rejects_media_and_keeps_text_segments() {
        // 媒体段（image/video/audio/file）在加密房间一律返回 34001
        for segment in [
            json!({"type": "image", "data": {"file_id": "ob12:aaa"}}),
            json!({"type": "video", "data": {"file_id": "ob12:aaa"}}),
            json!({"type": "audio", "data": {"file_id": "ob12:aaa"}}),
            json!({"type": "file", "data": {"file_id": "ob12:aaa"}}),
        ] {
            let draft = parse_draft(segment).unwrap();
            let error = build_encrypted_message_content(&draft).unwrap_err();
            assert_eq!(error.retcode, 34001);
            assert!(error.message.contains("媒体"));
        }

        // 文本 + reply + mention + mention_all
        let draft = parse_draft(json!([
            {"type": "reply", "data": {"message_id": "$orig:example.org"}},
            {"type": "mention", "data": {"user_id": "@bob:example.org"}},
            {"type": "mention_all", "data": {}},
            {"type": "text", "data": {"text": "hi"}}
        ]))
        .unwrap();
        let content = build_encrypted_message_content(&draft).unwrap();
        assert_eq!(content["msgtype"], "m.text");
        assert_eq!(content["body"], "hi");
        assert_eq!(
            content["m.relates_to"]["m.in_reply_to"]["event_id"],
            "$orig:example.org"
        );
        assert_eq!(content["m.mentions"]["user_ids"], json!(["@bob:example.org"]));
        assert_eq!(content["m.mentions"]["room"], true);

        // 位置段允许
        let draft = parse_draft(json!([
            {"type": "location", "data": {"latitude": 1.5, "longitude": -2.5, "title": "某地"}}
        ]))
        .unwrap();
        let content = build_encrypted_message_content(&draft).unwrap();
        assert_eq!(content["msgtype"], "m.location");
        assert_eq!(content["geo_uri"], "geo:1.5,-2.5");
    }

    #[test]
    fn bridge_error_mapping_does_not_use_forbidden_retcodes() {
        let disabled = map_bridge_error(&BridgeError::Disabled);
        assert_eq!(disabled.retcode, 34001);
        assert!(disabled.message.contains("加密房间不支持发送消息"));

        let misconfigured = map_bridge_error(&BridgeError::Misconfigured(
            "outbound_token 只能包含可见 ASCII 字符".to_owned(),
        ));
        assert_eq!(misconfigured.retcode, 34001);
        assert!(misconfigured.message.contains("E2EE 桥接配置无效"));
        assert!(misconfigured.message.contains("可见 ASCII"));

        let network = map_bridge_error(&BridgeError::Network("x".to_owned()));
        assert_eq!(network.retcode, 33001);
        assert!(network.message.contains("桥接服务不可达"));

        assert_eq!(
            map_bridge_error(&BridgeError::Upstream {
                status: 500,
                message: "x".to_owned()
            })
            .retcode,
            34001
        );
        assert_eq!(
            map_bridge_error(&BridgeError::InvalidResponse("x".to_owned())).retcode,
            34001
        );
    }

    #[tokio::test]
    async fn deliver_encrypted_message_sends_via_bridge_and_returns_event_info() {
        use axum::{Json, Router, routing::post};
        use conduit_config::E2eeBridgeConfig;

        let captured = Arc::new(std::sync::Mutex::new(None::<Value>));
        let captured_for_handler = Arc::clone(&captured);

        async fn handler(
            axum::extract::State(captured): axum::extract::State<
                Arc<std::sync::Mutex<Option<Value>>>,
            >,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            *captured.lock().unwrap() = Some(body);
            Json(json!({
                "event_id": "$enc:example.org",
                "origin_server_ts": 1_700_000_002_500u64
            }))
        }

        let app = Router::new()
            .route("/v1/send", post(handler))
            .with_state(captured_for_handler);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = E2eeBridgeConfig {
            enabled: true,
            base_url: format!("http://{addr}"),
            outbound_token: "outbound-secret-token-123".to_owned(),
            inbound_secret: "inbound-secret-token-456".to_owned(),
            request_timeout_secs: 5,
        };
        let client = e2ee_bridge::BridgeClient::from_config(&cfg).unwrap();
        let ctx = test_context();
        let room_id = test_room();

        let content = json!({"msgtype": "m.text", "body": "secret body"});
        let result = deliver_encrypted_message(&client, &ctx, &room_id, content.clone())
            .await
            .unwrap();
        assert_eq!(result["message_id"], "$enc:example.org");
        assert_eq!(result["time"], 1_700_000_002.5);

        let sent = captured.lock().unwrap().clone().unwrap();
        assert_eq!(sent["bot_user_id"], ctx.bot.user_id.as_str());
        assert_eq!(sent["room_id"], room_id.as_str());
        assert_eq!(sent["event_type"], "m.room.message");
        assert_eq!(sent["content"], content);
        assert!(sent.get("idempotency_key").is_none());
    }

    fn test_room() -> OwnedRoomId {
        RoomId::parse("!room:example.org").unwrap().to_owned()
    }

    #[test]
    fn room_name_state_event_permissions_do_not_block_encrypted_rooms() {
        // 改名是状态事件（不加密）：满足成员关系与权限即可，函数不包含加密状态判断
        assert!(check_room_name_preconditions(true, true).is_ok());

        let not_joined = check_room_name_preconditions(false, false).unwrap_err();
        assert_eq!(not_joined.retcode, 35001);

        let forbidden = check_room_name_preconditions(true, false).unwrap_err();
        assert_eq!(forbidden.retcode, 34002);
    }
}
