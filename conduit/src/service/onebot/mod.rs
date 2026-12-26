//! 内置 OneBot V12 正向 WebSocket 网关服务。
//!
//! 设计要点：
//! - 事件接入只做同步的非阻塞入队（[`Service::on_pdu`]），由独立 dispatcher 任务转换并分发；
//! - 每个 bot 可有多条并发 WS 连接，事件推送走有界队列，慢连接会被断开；
//! - 不向 OneBot 客户端暴露 Matrix access token，所有动作均以 bot 虚拟用户身份调用内部服务。
//!
//! E2EE 限制：Conduit 无法为 bot 解密 Megolm 事件，因此不会推送 `m.room.encrypted`
//! 内容事件，向加密房间 `send_message` 会返回 OneBot 平台错误。

pub mod actions;
pub mod classify;
pub mod connection;
pub mod convert;
pub mod files;
pub mod handshake;
pub mod protocol;
pub mod state;

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use ruma::{
    EventId, RoomId,
    events::{TimelineEventType, room::redaction::RoomRedactionEventContent},
};
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::{PduEvent, service::bots::BotRecord, services};

use self::{
    classify::{classify_room, is_joined},
    connection::{ConnectionRegistry, MAX_CONNECTIONS_PER_BOT},
    convert::{
        RoomKind, convert_edit_event, convert_member_notice, convert_message_event,
        convert_reaction_notice, convert_redaction_notice, convert_space_child_notice,
    },
    state::OneBotState,
};

/// 原始 PDU 分发队列容量。队列满时在 `on_pdu` 中丢弃并限频告警，绝不阻塞房间事件写入。
pub const DISPATCH_QUEUE_CAPACITY: usize = 4096;

/// 事件分发服务。
pub struct Service {
    /// 连接注册表（按 app_id 管理多条并发连接）。
    pub registry: Arc<ConnectionRegistry>,
    /// 共享状态：事件环形缓冲、媒体访问缓存、下载令牌、分片上传会话、握手限流。
    pub state: Arc<OneBotState>,
    /// 原始 PDU 入队端；dispatcher 任务持有接收端。
    dispatcher_tx: mpsc::Sender<PduEvent>,
    /// 队列满时丢弃的事件计数（仅用于限频日志）。
    dropped_events: AtomicU64,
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

        if self.dispatcher_tx.try_send(pdu.clone()).is_err() {
            let dropped = self.dropped_events.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped == 1 || dropped.is_multiple_of(100) {
                warn!(
                    dropped,
                    "OneBot event dispatch queue is full; dropping Matrix events"
                );
            }
        }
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
    mut rx: mpsc::Receiver<PduEvent>,
    registry: Arc<ConnectionRegistry>,
    state: Arc<OneBotState>,
) {
    while let Some(pdu) = rx.recv().await {
        let connected = registry.connected_bots();
        if connected.is_empty() {
            continue;
        }

        let Some(room_id) = pdu.room_id.clone() else {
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

            // 只向已加入该房间的 bot 推送事件。
            if !is_joined(&bot.user_id, &room_id).unwrap_or(false) {
                continue;
            }

            let Some(event) = build_event_for_bot(&pdu, &room_id, &bot).await else {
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

/// 将一条 PDU 转换为指定 bot 的 OneBot V12 事件。
async fn build_event_for_bot(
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

    use super::{collect_file_ids, extract_previous_membership, is_edit_content};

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
}
