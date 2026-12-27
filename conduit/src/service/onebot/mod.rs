//! 内置 OneBot V12 正向 WebSocket 网关服务。
//!
//! 设计要点：
//! - 事件接入只做同步的非阻塞入队（[`Service::on_pdu`]），由独立 dispatcher 任务转换并分发；
//! - 每个 bot 可有多条并发 WS 连接，事件推送走有界队列，慢连接会被断开；
//! - 不向 OneBot 客户端暴露 Matrix access token，所有动作均以 bot 虚拟用户身份调用内部服务。
//!
//! E2EE：Conduit 本身不解密 Megolm；明文 `m.room.encrypted` PDU 仍不推送。
//! 配置 `[global.e2ee_bridge]` 后，桥接服务回调的解密 `m.room.message` 会以
//! [`EventInput::Decrypted`] 进入同一 dispatcher 并推送事件；v1 仅支持文本类消息，
//! 加密媒体接收为占位文本，发送加密媒体会被拒绝。

pub mod actions;
pub mod classify;
pub mod connection;
pub mod convert;
pub mod files;
pub mod handshake;
pub mod protocol;
pub mod state;

use std::sync::{
    Arc, Mutex as StdMutex,
    atomic::{AtomicU64, Ordering},
};

use ruma::{
    EventId, OwnedUserId, RoomId, UserId,
    events::{TimelineEventType, room::redaction::RoomRedactionEventContent},
};
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::{
    PduEvent,
    service::{
        bots::BotRecord,
        e2ee_bridge::{
            BoundedEventDedup, DecryptedEvent, DecryptedEventKey, PushOutcome, QueueFull,
            TargetedDecryptedEvent,
        },
    },
    services,
};

use self::{
    classify::{classify_room, is_joined},
    connection::{ConnectionRegistry, MAX_CONNECTIONS_PER_BOT},
    convert::{
        RoomKind, convert_edit_event, convert_edit_event_from_bridge, convert_member_notice,
        convert_message_event, convert_message_event_from_bridge, convert_reaction_notice,
        convert_redaction_notice, convert_space_child_notice,
    },
    state::OneBotState,
};

/// 事件分发队列容量。队列满时在 `on_pdu` 中丢弃并限频告警，绝不阻塞房间事件写入。
pub const DISPATCH_QUEUE_CAPACITY: usize = 4096;

/// 桥接解密事件的有界去重容量。
pub const DECRYPTED_EVENT_DEDUP_CAPACITY: usize = 4096;

/// 进入 dispatcher 的事件来源。
///
/// 手写 `Debug` 不输出 PDU/解密事件的明文 `content`。
#[derive(Clone)]
pub enum EventInput {
    /// 本地/联邦写入的原始 PDU（含明文事件与仍需过滤的 `m.room.encrypted`）。
    Timeline(PduEvent),
    /// E2EE 桥接服务回调的解密后事件（携带目标 bot 用户 ID）。
    Decrypted(TargetedDecryptedEvent),
}

impl std::fmt::Debug for EventInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeline(pdu) => f
                .debug_struct("Timeline")
                .field("event_id", &pdu.event_id)
                .field("room_id", &pdu.room_id)
                .field("sender", &pdu.sender)
                .field("kind", &pdu.kind)
                .finish(),
            Self::Decrypted(target) => f
                .debug_struct("Decrypted")
                .field("bot_user_id", &target.bot_user_id)
                .field("event", &target.event)
                .finish(),
        }
    }
}

impl EventInput {
    /// 事件所属房间 ID。
    pub fn room_id(&self) -> Option<&ruma::OwnedRoomId> {
        match self {
            Self::Timeline(pdu) => pdu.room_id.as_ref(),
            Self::Decrypted(target) => Some(&target.event.room_id),
        }
    }

    /// 解密来源事件绑定的目标 bot 用户 ID；原始 PDU 来源返回 `None`。
    pub fn target_bot_user_id(&self) -> Option<&OwnedUserId> {
        match self {
            Self::Timeline(_) => None,
            Self::Decrypted(target) => Some(&target.bot_user_id),
        }
    }
}

/// 判断一条事件输入是否应投递给指定 bot。
///
/// 原始 Timeline 事件仍按原行为广播给所有已加入房间的 bot；
/// 桥接解密事件只投递给回调指定的目标 bot，避免同房间多 bot 互相收到明文。
fn should_deliver_to_bot(input: &EventInput, bot_user_id: &UserId) -> bool {
    match input.target_bot_user_id() {
        Some(target) => target.as_str() == bot_user_id.as_str(),
        None => true,
    }
}

/// 事件分发服务。
pub struct Service {
    /// 连接注册表（按 app_id 管理多条并发连接）。
    pub registry: Arc<ConnectionRegistry>,
    /// 共享状态：事件环形缓冲、媒体访问缓存、下载令牌、分片上传会话、握手限流。
    pub state: Arc<OneBotState>,
    /// 事件入队端；dispatcher 任务持有接收端。
    dispatcher_tx: mpsc::Sender<EventInput>,
    /// 队列满时丢弃的事件计数（仅用于限频日志）。
    dropped_events: AtomicU64,
    /// 桥接解密事件的有界去重表（键为 `event_id + bot_user_id`，入队成功才记录）。
    decrypted_dedup: StdMutex<BoundedEventDedup<DecryptedEventKey>>,
}

impl Service {
    /// 构建服务并启动后台 dispatcher 任务。
    ///
    /// 必须在 Tokio runtime 上下文中调用（`Services::build` 位于异步初始化流程内）。
    pub fn build() -> Self {
        let registry = Arc::new(ConnectionRegistry::new(MAX_CONNECTIONS_PER_BOT));
        let state = Arc::new(OneBotState::new());
        let (dispatcher_tx, dispatcher_rx) = mpsc::channel(DISPATCH_QUEUE_CAPACITY);

        let dispatcher_registry = Arc::clone(&registry);
        let dispatcher_state = Arc::clone(&state);
        tokio::spawn(async move {
            dispatcher_loop(dispatcher_rx, dispatcher_registry, dispatcher_state).await;
        });

        Self {
            registry,
            state,
            dispatcher_tx,
            dropped_events: AtomicU64::new(0),
            decrypted_dedup: StdMutex::new(BoundedEventDedup::new(
                DECRYPTED_EVENT_DEDUP_CAPACITY,
            )),
        }
    }

    /// 房间 PDU 写入后的非阻塞挂接点。
    ///
    /// 只做一次 `try_send`：不 await、不获取房间锁、不访问网络，因此可以在
    /// `timeline::append_pdu` 的 `state_lock` 作用域内安全调用。
    pub fn on_pdu(&self, pdu: &PduEvent) {
        if pdu.room_id.is_none() {
            return;
        }

        if self
            .dispatcher_tx
            .try_send(EventInput::Timeline(pdu.clone()))
            .is_err()
        {
            let dropped = self.dropped_events.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped == 1 || dropped.is_multiple_of(100) {
                warn!(
                    dropped,
                    "OneBot event dispatch queue is full; dropping Matrix events"
                );
            }
        }
    }

    /// 桥接服务解密事件的非阻塞入队入口。
    ///
    /// - 按 `event_id + bot_user_id` 有界去重：同一 bot 重复回调返回
    ///   [`PushOutcome::Duplicate`]，不同 bot 的同一 `event_id` 互不影响；
    /// - 仅在入队成功后才写入去重表，队列满返回 [`QueueFull`] 供回调端点返回 503；
    /// - 不访问网络、不 await，可在回调 handler 中安全调用。
    pub fn try_push_decrypted(
        &self,
        target: TargetedDecryptedEvent,
    ) -> Result<PushOutcome, QueueFull> {
        let mut dedup = self
            .decrypted_dedup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = target.dedup_key();
        if dedup.contains(&key) {
            return Ok(PushOutcome::Duplicate);
        }
        self.dispatcher_tx
            .try_send(EventInput::Decrypted(target))
            .map_err(|_| QueueFull)?;
        dedup.insert(key);
        Ok(PushOutcome::Accepted)
    }

    /// 断开指定 bot 的全部 WS 连接（删除 bot、轮换密钥、禁用时调用）。
    pub fn disconnect_bot(&self, app_id: &str) -> usize {
        self.registry.disconnect_bot(app_id)
    }

    /// 断开全部 WS 连接（服务关闭时调用）。
    pub fn disconnect_all(&self) -> usize {
        self.registry.disconnect_all()
    }
}

/// dispatcher 主循环：串行消费 PDU，保证同一 bot 收到事件的相对顺序。
async fn dispatcher_loop(
    mut rx: mpsc::Receiver<EventInput>,
    registry: Arc<ConnectionRegistry>,
    state: Arc<OneBotState>,
) {
    while let Some(input) = rx.recv().await {
        let connected = registry.connected_bots();
        if connected.is_empty() {
            continue;
        }

        let Some(room_id) = input.room_id().cloned() else {
            continue;
        };

        for app_id in connected {
            // 每次分发前重新读取记录，确保已删除/禁用的 bot 不会继续收到事件。
            let bot = match services().bots.get_bot(&app_id) {
                Ok(Some(bot)) if bot.enabled => bot,
                Ok(_) => continue,
                Err(error) => {
                    warn!(
                        app_id,
                        error = ?std::mem::discriminant(&error),
                        "OneBot dispatch failed to load bot record"
                    );
                    continue;
                }
            };

            // 解密来源只投递给回调指定的目标 bot；Timeline 来源保持原广播行为。
            if !should_deliver_to_bot(&input, &bot.user_id) {
                continue;
            }

            // 只向已加入该房间的 bot 推送事件。
            if !is_joined(&bot.user_id, &room_id).unwrap_or(false) {
                continue;
            }

            let Some(event) = build_event_for_bot(&input, &room_id, &bot).await else {
                continue;
            };

            // 先写入每 bot 环形缓冲（供 get_latest_events），再推送到该 bot 的所有连接。
            state.event_hub.push(&app_id, event.clone());

            if let Ok(text) = serde_json::to_string(&event) {
                let report = registry.send_to_bot(&app_id, &text);
                if report.disconnected > 0 {
                    debug!(
                        app_id,
                        disconnected = report.disconnected,
                        "Disconnected slow OneBot WebSocket connection(s)"
                    );
                }
            }
        }
    }
}

/// 将一条事件输入转换为指定 bot 的 OneBot V12 事件。
async fn build_event_for_bot(
    input: &EventInput,
    room_id: &RoomId,
    bot: &BotRecord,
) -> Option<Value> {
    match input {
        EventInput::Timeline(pdu) => build_timeline_event_for_bot(pdu, room_id, bot).await,
        EventInput::Decrypted(target) => {
            build_decrypted_event_for_bot(&target.event, room_id, bot).await
        }
    }
}

/// 将桥接解密后的 `m.room.message` 转换为 OneBot 事件（不写 timeline/DB）。
async fn build_decrypted_event_for_bot(
    event: &DecryptedEvent,
    room_id: &RoomId,
    bot: &BotRecord,
) -> Option<Value> {
    // v1 仅允许 m.room.message（包括编辑内容 m.replace）
    if event.event_type != "m.room.message" {
        return None;
    }
    let event_id = event.event_id.as_str();
    let sender = event.sender.as_str();
    let timestamp_ms = event.origin_server_ts;
    let bot_user_id = bot.user_id.as_str();
    let content = &event.content;
    let kind = classify_room(&bot.user_id, room_id).await.ok()?;
    let reply_sender = resolve_reply_sender(content, room_id);

    let converted = if is_edit_content(content) {
        convert_edit_event_from_bridge(
            event_id,
            room_id.as_str(),
            sender,
            timestamp_ms,
            content,
            &kind,
            bot_user_id,
            reply_sender.as_deref(),
        )?
    } else {
        convert_message_event_from_bridge(
            event_id,
            room_id.as_str(),
            sender,
            timestamp_ms,
            content,
            &kind,
            bot_user_id,
            reply_sender.as_deref(),
        )?
    };

    record_event_media_access(&bot.app_id, &converted, room_id);
    Some(converted)
}

/// 将一条原始 PDU 转换为指定 bot 的 OneBot V12 事件。
async fn build_timeline_event_for_bot(
    pdu: &PduEvent,
    room_id: &RoomId,
    bot: &BotRecord,
) -> Option<Value> {
    let event_id = pdu.event_id.as_str();
    let sender = pdu.sender.as_str();
    let timestamp_ms = u64::from(pdu.origin_server_ts);
    let bot_user_id = bot.user_id.as_str();

    let content: Value = serde_json::from_str(pdu.content.get()).ok()?;
    let kind = classify_room(&bot.user_id, room_id).await.ok()?;

    let event = match pdu.kind {
        TimelineEventType::RoomMessage => {
            let reply_sender = resolve_reply_sender(&content, room_id);
            let is_edit = is_edit_content(&content);
            let event = if is_edit {
                convert_edit_event(
                    event_id,
                    room_id.as_str(),
                    sender,
                    timestamp_ms,
                    &content,
                    &kind,
                    bot_user_id,
                    reply_sender.as_deref(),
                )
            } else {
                convert_message_event(
                    event_id,
                    room_id.as_str(),
                    sender,
                    timestamp_ms,
                    pdu.kind.to_string().as_str(),
                    &content,
                    &kind,
                    bot_user_id,
                    reply_sender.as_deref(),
                )
            }?;

            record_event_media_access(&bot.app_id, &event, room_id);
            event
        }
        TimelineEventType::RoomEncrypted => {
            // 没有 Olm/Megolm 密钥，无法解密，安全策略：不推送任何内容事件。
            return None;
        }
        TimelineEventType::RoomMember => {
            let target_user_id = pdu.state_key.as_deref()?;
            let membership = content.get("membership")?.as_str()?;
            let prev_membership = previous_membership(pdu);
            convert_member_notice(
                event_id,
                sender,
                timestamp_ms,
                room_id.as_str(),
                target_user_id,
                membership,
                prev_membership.as_deref(),
                &kind,
                bot_user_id,
            )?
        }
        TimelineEventType::RoomRedaction => {
            let target_id = redaction_target(pdu, &content)?;
            let original_sender = EventId::parse(&target_id)
                .ok()
                .and_then(|id| services().rooms.timeline.get_pdu(&id).ok().flatten())
                .map(|original| original.sender.to_string());
            convert_redaction_notice(
                event_id,
                sender,
                timestamp_ms,
                room_id.as_str(),
                &target_id,
                original_sender.as_deref(),
                &kind,
                bot_user_id,
            )?
        }
        TimelineEventType::Reaction => convert_reaction_notice(
            event_id,
            sender,
            timestamp_ms,
            room_id.as_str(),
            &content,
            &kind,
            bot_user_id,
        )?,
        TimelineEventType::SpaceChild => {
            // 仅 Space 自身的 m.space.child 状态事件映射为 channel_create / channel_delete。
            if !matches!(kind, RoomKind::Guild) {
                return None;
            }
            let child_room_id = pdu.state_key.as_deref()?;
            RoomId::parse(child_room_id).ok()?;
            convert_space_child_notice(
                event_id,
                sender,
                timestamp_ms,
                room_id.as_str(),
                child_room_id,
                &content,
                bot_user_id,
            )?
        }
        _ => return None,
    };

    Some(event)
}

/// 判断内容是否为消息编辑（`m.replace`）。
pub fn is_edit_content(content: &Value) -> bool {
    content.get("m.new_content").is_some()
        || content
            .get("m.relates_to")
            .and_then(|relates| relates.get("rel_type"))
            .and_then(Value::as_str)
            == Some("m.replace")
}

/// 从 `unsigned` 对象中读取上一版成员状态（纯函数，便于单测）。
pub fn extract_previous_membership(unsigned: &Value) -> Option<String> {
    unsigned
        .get("prev_content")?
        .get("membership")?
        .as_str()
        .map(str::to_owned)
}

/// 读取该成员事件写入前的 membership。
///
/// 本地发送时调用方传入的 `PduEvent.unsigned` 可能为空，而 `append_pdu` 会把
/// `prev_content` 写入存储的 PDU JSON 的 `unsigned` 中，因此这里做一次回退读取。
/// 仅在 dispatcher 的异步任务中调用，不会持有房间 state_lock。
pub fn previous_membership(pdu: &PduEvent) -> Option<String> {
    if let Some(unsigned) = pdu.unsigned.as_ref()
        && let Ok(value) = serde_json::from_str::<Value>(unsigned.get())
        && let Some(membership) = extract_previous_membership(&value)
    {
        return Some(membership);
    }

    let stored = services()
        .rooms
        .timeline
        .get_pdu_json(&pdu.event_id)
        .ok()
        .flatten()?;
    let unsigned = stored.get("unsigned")?;
    let value = serde_json::to_value(unsigned).ok()?;
    extract_previous_membership(&value)
}

/// 从 redaction PDU 读取被撤回事件 ID（兼容 `pdu.redacts` 与 content 内的 `redacts`）。
pub fn redaction_target(pdu: &PduEvent, content: &Value) -> Option<String> {
    if let Some(redacts) = &pdu.redacts {
        return Some(redacts.to_string());
    }
    if let Ok(parsed) = serde_json::from_str::<RoomRedactionEventContent>(pdu.content.get())
        && let Some(redacts) = parsed.redacts
    {
        return Some(redacts.to_string());
    }
    content.get("redacts")?.as_str().map(str::to_owned)
}

/// 在房间内解析回复目标的发送者，供 reply 消息段填充 `user_id`。
fn resolve_reply_sender(content: &Value, room_id: &RoomId) -> Option<String> {
    let reply_id = content
        .get("m.relates_to")
        .and_then(|relates| relates.get("m.in_reply_to"))
        .and_then(|reply| reply.get("event_id"))
        .or_else(|| {
            content
                .get("m.in_reply_to")
                .and_then(|reply| reply.get("event_id"))
        })?
        .as_str()?;

    let event_id = EventId::parse(reply_id).ok()?;
    let original = services().rooms.timeline.get_pdu(&event_id).ok().flatten()?;
    (original.room_id().as_ref() == room_id).then(|| original.sender.to_string())
}

/// 扫描事件 JSON 中所有消息段的 `file_id`，登记该 bot 通过此事件获得的媒体访问权。
fn record_event_media_access(app_id: &str, event: &Value, room_id: &RoomId) {
    let mut file_ids = Vec::new();
    collect_file_ids(event, &mut file_ids);
    for file_id in file_ids {
        services().onebot.state.media_access.record(app_id, &file_id, &room_id.to_owned());
    }
}

/// 递归收集 JSON 中所有键为 `file_id` 的字符串值（仅遍历对象/数组，限制深度）。
pub fn collect_file_ids(value: &Value, out: &mut Vec<String>) {
    fn walk(value: &Value, out: &mut Vec<String>, depth: usize) {
        if depth > 16 {
            return;
        }
        match value {
            Value::Object(map) => {
                for (key, child) in map {
                    if key == "file_id"
                        && let Some(file_id) = child.as_str()
                        && !file_id.is_empty()
                    {
                        out.push(file_id.to_owned());
                    } else {
                        walk(child, out, depth + 1);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, out, depth + 1);
                }
            }
            _ => {}
        }
    }

    walk(value, out, 0);
    out.sort();
    out.dedup();
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        connection::ConnectionRegistry, collect_file_ids, extract_previous_membership,
        is_edit_content, state::OneBotState, *,
    };

    #[test]
    fn collect_file_ids_walks_message_segments_only_once() {
        let event = json!({
            "message": [
                {"type": "reply", "data": {"message_id": "$e", "user_id": "@a:x"}},
                {"type": "image", "data": {"file_id": "ob12:aaa"}},
                {"type": "file", "data": {"file_id": "ob12:bbb"}},
            ],
            "matrix": {"file_id": "ob12:aaa"}
        });
        let mut ids = Vec::new();
        collect_file_ids(&event, &mut ids);
        assert_eq!(ids, vec!["ob12:aaa", "ob12:bbb"]);
    }

    #[test]
    fn previous_membership_is_extracted_from_prev_content() {
        let unsigned = json!({
            "prev_content": {"membership": "invite", "displayname": "Old"}
        });
        assert_eq!(
            extract_previous_membership(&unsigned).as_deref(),
            Some("invite")
        );
        assert_eq!(extract_previous_membership(&json!({})), None);
        assert_eq!(extract_previous_membership(&json!(null)), None);
    }

    #[test]
    fn edit_content_detected_by_relation_or_new_content() {
        assert!(is_edit_content(&json!({
            "m.relates_to": {"rel_type": "m.replace", "event_id": "$x"}
        })));
        assert!(is_edit_content(&json!({ "m.new_content": {"body": "new"} })));
        assert!(!is_edit_content(&json!({
            "m.relates_to": {"m.in_reply_to": {"event_id": "$x"}}
        })));
    }

    #[test]
    fn event_input_exposes_room_id_and_target_bot_for_decrypted_source() {
        use crate::service::e2ee_bridge::{DecryptedEvent, TargetedDecryptedEvent};

        let bot_a = UserId::parse("@bot_a:example.org").unwrap().to_owned();
        let bot_b = UserId::parse("@bot_b:example.org").unwrap().to_owned();
        let decrypted = DecryptedEvent {
            room_id: RoomId::parse("!room:example.org").unwrap().to_owned(),
            event_id: EventId::parse("$e:example.org").unwrap().to_owned(),
            sender: UserId::parse("@a:example.org").unwrap().to_owned(),
            event_type: "m.room.message".to_owned(),
            content: json!({"msgtype": "m.text", "body": "hi"}),
            origin_server_ts: 1,
            unsigned: json!({}),
        };
        let input = EventInput::Decrypted(TargetedDecryptedEvent {
            bot_user_id: bot_a.clone(),
            event: decrypted,
        });
        assert_eq!(input.room_id().unwrap().as_str(), "!room:example.org");
        assert_eq!(input.target_bot_user_id(), Some(&bot_a));

        // 多 bot 场景：仅目标 bot 命中投递条件
        assert!(should_deliver_to_bot(&input, &bot_a));
        assert!(!should_deliver_to_bot(&input, &bot_b));
    }

    #[test]
    fn decrypted_event_debug_redacts_plaintext_content() {
        let bot = UserId::parse("@bot_a:example.org").unwrap().to_owned();
        let input = EventInput::Decrypted(TargetedDecryptedEvent {
            bot_user_id: bot,
            event: DecryptedEvent {
                room_id: RoomId::parse("!room:example.org").unwrap().to_owned(),
                event_id: EventId::parse("$e:example.org").unwrap().to_owned(),
                sender: UserId::parse("@a:example.org").unwrap().to_owned(),
                event_type: "m.room.message".to_owned(),
                content: json!({"msgtype": "m.text", "body": "TOP-SECRET-PLAINTEXT"}),
                origin_server_ts: 1,
                unsigned: json!({"x": "UNSIGNED-SECRET"}),
            },
        });
        let debug = format!("{input:?}");
        assert!(!debug.contains("TOP-SECRET-PLAINTEXT"));
        assert!(!debug.contains("UNSIGNED-SECRET"));
        assert!(debug.contains("redacted"));
    }

    #[tokio::test]
    async fn try_push_decrypted_dedups_and_reports_queue_full() {
        use crate::service::e2ee_bridge::{
            DecryptedEvent, PushOutcome, QueueFull, TargetedDecryptedEvent,
        };

        let (tx, mut rx) = mpsc::channel(2);
        let service = Service {
            registry: Arc::new(ConnectionRegistry::new(1)),
            state: Arc::new(OneBotState::new()),
            dispatcher_tx: tx,
            dropped_events: AtomicU64::new(0),
            decrypted_dedup: StdMutex::new(BoundedEventDedup::new(
                DECRYPTED_EVENT_DEDUP_CAPACITY,
            )),
        };

        let bot_a = UserId::parse("@bot_a:example.org").unwrap().to_owned();
        let bot_b = UserId::parse("@bot_b:example.org").unwrap().to_owned();
        let make_target = |bot: &OwnedUserId, id: &str| TargetedDecryptedEvent {
            bot_user_id: bot.clone(),
            event: DecryptedEvent {
                room_id: RoomId::parse("!room:example.org").unwrap().to_owned(),
                event_id: EventId::parse(id).unwrap().to_owned(),
                sender: UserId::parse("@a:example.org").unwrap().to_owned(),
                event_type: "m.room.message".to_owned(),
                content: json!({"msgtype": "m.text", "body": "hi"}),
                origin_server_ts: 1,
                unsigned: json!({}),
            },
        };

        assert_eq!(
            service.try_push_decrypted(make_target(&bot_a, "$e1:example.org")).unwrap(),
            PushOutcome::Accepted
        );
        // 同一 bot 相同 event_id 重复入队不会占用额外队列槽位
        assert_eq!(
            service.try_push_decrypted(make_target(&bot_a, "$e1:example.org")).unwrap(),
            PushOutcome::Duplicate
        );
        // 不同 bot 回传同一 event_id 不应互相吞掉
        assert_eq!(
            service.try_push_decrypted(make_target(&bot_b, "$e1:example.org")).unwrap(),
            PushOutcome::Accepted
        );
        // 队列已满
        assert_eq!(
            service.try_push_decrypted(make_target(&bot_a, "$e2:example.org")),
            Err(QueueFull)
        );

        // 消费一个槽位后，同一 event_id 可重试成功（队列满时未记录去重）
        assert!(rx.recv().await.is_some());
        assert_eq!(
            service.try_push_decrypted(make_target(&bot_a, "$e2:example.org")).unwrap(),
            PushOutcome::Accepted
        );

        // 收到的两条不同 bot 事件保留了各自目标 bot
        let first = rx.recv().await.unwrap();
        let second = rx.recv().await.unwrap();
        assert_eq!(first.target_bot_user_id(), Some(&bot_b));
        assert_eq!(second.target_bot_user_id(), Some(&bot_a));
    }
}
