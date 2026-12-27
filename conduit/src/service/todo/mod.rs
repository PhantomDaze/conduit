//! Todo 集成服务：事件轮询、通知/截止提醒/每日摘要发送与 bot 房间命令处理。
//!
//! 设计要点：
//! - `Service::build` 只在配置已启用且校验通过时启动后台任务；后台任务先等待全局
//!   `SERVICES` 就绪，再访问其它服务（bot、房间、timeline、reqwest 客户端等）；
//! - 房间事件挂接 `on_pdu` 只做一次 `try_send`，不 await、不持锁，避免阻塞事件写入；
//! - 状态（事件游标、截止提醒去重表、最近摘要日期）由 `tokio::sync::Mutex<TodoState>`
//!   保护，并在锁内完成 KV 持久化；
//! - 所有日志都不输出 api_key、请求头或消息正文。

pub mod client;
pub mod commands;
pub mod notify;
pub mod state;

use std::{
    fmt,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use conduit_config::TodoConfig;
use ruma::{
    OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, ServerName, UserId,
    events::TimelineEventType,
};
use serde_json::Value;
use tokio::sync::{Mutex, mpsc};
use tracing::{error, info, warn};

use crate::{
    PduEvent, Result,
    service::{
        e2ee_bridge::{
            self, BoundedEventDedup, BridgeError, BridgeSendResponse, DecryptedEvent,
            DecryptedEventKey, PushOutcome, QueueFull, TargetedDecryptedEvent,
        },
        onebot::classify,
        pdu::PduBuilder,
    },
    services,
};

use self::{
    client::{TodoApiError, TodoClient, TodoSnapshot},
    notify::{
        LinkLookup, build_digest, build_event_notification, build_message_content,
        format_due_reminder,
    },
    state::{
        TodoState, cursor_to_query, due_dedup_key, local_date_and_minutes, parse_due_at,
        prune_due_reminders, should_remind, should_send_digest,
    },
};

/// bot 命令事件队列容量。队列满时 `on_pdu` 丢弃并限频告警，绝不阻塞房间事件写入。
pub const COMMAND_QUEUE_CAPACITY: usize = 512;

/// 桥接解密命令事件的有界去重容量。
pub const DECRYPTED_COMMAND_DEDUP_CAPACITY: usize = 1024;

/// 单页最多拉取的事件条数（与 todo-system `/events` 上限 200 对齐，留有余量）。
const EVENTS_PAGE_LIMIT: u32 = 100;
/// 单次轮询最多连续处理的页数，避免异常情况下长期占用后台任务。
const MAX_EVENT_PAGES_PER_POLL: usize = 20;
/// 截止提醒去重表最多保留的键数。
const MAX_DUE_REMINDERS: usize = 4096;
/// 每日摘要中每个用户最多显示的任务条数。
const MAX_DIGEST_ITEMS_PER_USER: usize = 10;

/// Todo 集成的持久化数据抽象（由 KV 数据库实现）。
pub trait Data: Send + Sync {
    /// 读取持久化状态字节；尚未保存过时返回 `Ok(None)`。
    fn load_state(&self) -> Result<Option<Vec<u8>>>;
    /// 覆盖保存持久化状态字节。
    fn save_state(&self, bytes: &[u8]) -> Result<()>;
}

/// 向房间发送 bot 消息时的失败原因（不包含消息正文与密钥）。
#[derive(Debug)]
enum SendMessageError {
    /// 找不到配置的 bot。
    BotNotFound,
    /// bot 已被禁用。
    BotDisabled,
    /// 读取 bot 记录失败。
    BotLookupFailed,
    /// bot 尚未加入目标房间。
    BotNotJoined,
    /// 目标房间启用了加密。
    EncryptedRoom,
    /// 消息内容序列化失败。
    InvalidContent,
    /// 写入 timeline 失败。
    Timeline(String),
    /// 经 E2EE 桥接服务发送失败（不含正文与密钥）。
    Bridge(String),
    /// E2EE 桥接已启用但配置无效（与“未启用”区分）。
    Misconfigured(String),
}

impl fmt::Display for SendMessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BotNotFound => f.write_str("配置的 Todo bot 不存在"),
            Self::BotDisabled => f.write_str("配置的 Todo bot 已被禁用"),
            Self::BotLookupFailed => f.write_str("读取 Todo bot 记录失败"),
            Self::BotNotJoined => f.write_str("Todo bot 尚未加入目标房间"),
            Self::EncryptedRoom => f.write_str("目标房间已启用加密，无法发送消息"),
            Self::InvalidContent => f.write_str("消息内容序列化失败"),
            Self::Timeline(message) => write!(f, "写入房间消息失败：{message}"),
            Self::Bridge(message) => write!(f, "E2EE 桥接发送失败：{message}"),
            Self::Misconfigured(message) => write!(f, "E2EE 桥接配置无效：{message}"),
        }
    }
}

impl std::error::Error for SendMessageError {}

/// 进入命令 worker 的事件来源。
///
/// 手写 `Debug` 不输出明文 `content`。
#[derive(Clone)]
pub enum TodoEventInput {
    /// 房间时间线写入的原始 PDU（仅 m.room.message）；加密房间仍忽略（旧行为）。
    Timeline {
        /// 房间 ID。
        room_id: OwnedRoomId,
        /// 事件 ID（保留给后续按事件去重/审计使用）。
        #[allow(dead_code)]
        event_id: OwnedEventId,
        /// 发送者。
        sender: OwnedUserId,
        /// 已解析的消息 content。
        content: Value,
    },
    /// E2EE 桥接服务回调的解密事件。
    Bridge(DecryptedEvent),
}

impl fmt::Debug for TodoEventInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeline {
                room_id,
                event_id,
                sender,
                ..
            } => f
                .debug_struct("Timeline")
                .field("room_id", room_id)
                .field("event_id", event_id)
                .field("sender", sender)
                .field("content", &"<redacted>")
                .finish(),
            Self::Bridge(event) => f.debug_tuple("Bridge").field(event).finish(),
        }
    }
}

/// 命令事件的来源类型（用于加密房间门控）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommandSource {
    Timeline,
    Bridge,
}

/// Todo 集成服务。
pub struct Service {
    /// 校验后的完整配置；`Debug` 时请勿整体输出（包含 api_key）。
    config: TodoConfig,
    /// 持久化状态，由 tokio Mutex 保护；后台任务通过全局服务读取它。
    state: Arc<Mutex<TodoState>>,
    /// bot 命令事件入队端；未启用或配置无效时为 `None`。
    command_tx: Option<mpsc::Sender<TodoEventInput>>,
    /// 是否启用了后台任务（配置已启用且通过校验）。
    active: bool,
    /// 队列满时丢弃的命令事件计数（仅用于限频日志）。
    dropped_commands: AtomicU64,
    /// 桥接解密事件的有界去重表（键为 `event_id + bot_user_id`，入队成功才记录）。
    decrypted_dedup: StdMutex<BoundedEventDedup<DecryptedEventKey>>,
    /// 配置的 Todo bot（`bot_app_id`）对应的 Matrix 用户 ID；用于校验回调 `bot_user_id`。
    expected_bot_user_id: Option<OwnedUserId>,
}

impl Service {
    /// 构建服务；仅在配置启用且校验通过时启动后台轮询与命令任务。
    ///
    /// 配置无效时只记录错误日志，不阻塞服务端启动；此时 `check_ready()` 会返回
    /// 对应的错误，后台任务不会启动。
    pub fn build(db: &'static dyn Data, config: TodoConfig, server_name: &ServerName) -> Self {
        let state = Arc::new(Mutex::new(load_initial_state(db)));

        // 由 bot_app_id 推导配置 Todo bot 的用户 ID（@bot_<app_id>:<server_name>），
        // 用于桥接回调时校验 bot_user_id 归属；app_id 非法时视为无法匹配任何回调。
        let expected_bot_user_id = if config.bot_app_id.trim().is_empty() {
            None
        } else {
            UserId::parse_with_server_name(
                format!("bot_{}", config.bot_app_id.trim()),
                server_name,
            )
            .ok()
            .map(|user_id| user_id.to_owned())
        };

        if !config.enabled {
            info!("Todo 集成未启用");
            return Self {
                config,
                state,
                command_tx: None,
                active: false,
                dropped_commands: AtomicU64::new(0),
                decrypted_dedup: StdMutex::new(BoundedEventDedup::new(
                    DECRYPTED_COMMAND_DEDUP_CAPACITY,
                )),
                expected_bot_user_id,
            };
        }

        if let Some(message) = config.config_error() {
            // config_error 不会包含 api_key 明文
            error!(error = %message, "Todo 集成配置无效，后台任务未启动");
            return Self {
                config,
                state,
                command_tx: None,
                active: false,
                dropped_commands: AtomicU64::new(0),
                decrypted_dedup: StdMutex::new(BoundedEventDedup::new(
                    DECRYPTED_COMMAND_DEDUP_CAPACITY,
                )),
                expected_bot_user_id,
            };
        }

        let (command_tx, command_rx) = mpsc::channel(COMMAND_QUEUE_CAPACITY);

        // 调度任务：负责事件轮询、截止提醒与每日摘要
        let scheduler_config = config.clone();
        tokio::spawn(async move {
            scheduler_loop(db, scheduler_config).await;
        });

        // 命令 worker：处理通知/命令房间中的 `!todo` 命令
        let worker_config = config.clone();
        tokio::spawn(async move {
            command_worker_loop(worker_config, command_rx).await;
        });

        info!("Todo 集成已启用，后台轮询与命令任务已启动");

        Self {
            config,
            state,
            command_tx: Some(command_tx),
            active: true,
            dropped_commands: AtomicU64::new(0),
            decrypted_dedup: StdMutex::new(BoundedEventDedup::new(
                DECRYPTED_COMMAND_DEDUP_CAPACITY,
            )),
            expected_bot_user_id,
        }
    }

    /// 检查集成是否可用：未启用返回 `Disabled`，配置错误返回 `Misconfigured`。
    pub fn check_ready(&self) -> std::result::Result<(), TodoApiError> {
        if !self.config.enabled {
            return Err(TodoApiError::Disabled);
        }
        if let Some(message) = self.config.config_error() {
            return Err(TodoApiError::Misconfigured(message));
        }
        Ok(())
    }

    /// 构造集成客户端（供管理员命令与客户端 API 使用）。
    pub fn client(&self) -> std::result::Result<TodoClient, TodoApiError> {
        self.check_ready()?;
        TodoClient::new(&self.config, services().globals.default_client())
    }

    /// 房间 PDU 写入后的非阻塞挂接点。
    ///
    /// 仅对 `m.room.message` 做一次 `try_send`：不 await、不获取房间锁、不访问网络，
    /// 因此可以在 `timeline::append_pdu` 的 `state_lock` 作用域内安全调用。
    pub fn on_pdu(&self, pdu: &PduEvent) {
        if !self.active {
            return;
        }
        let Some(room_id) = pdu.room_id.clone() else {
            return;
        };
        if pdu.kind != TimelineEventType::RoomMessage {
            return;
        }
        let Some(command_tx) = &self.command_tx else {
            return;
        };
        let Ok(content) = serde_json::from_str::<Value>(pdu.content.get()) else {
            return;
        };

        let input = TodoEventInput::Timeline {
            room_id,
            event_id: pdu.event_id.clone(),
            sender: pdu.sender.clone(),
            content,
        };
        if command_tx.try_send(input).is_err() {
            let dropped = self.dropped_commands.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped == 1 || dropped.is_multiple_of(100) {
                warn!(
                    dropped,
                    "Todo command queue is full; dropping Matrix message events"
                );
            }
        }
    }

    /// 桥接服务解密事件的非阻塞入队入口。
    ///
    /// - 服务未启用时返回 [`PushOutcome::Inactive`]（不影响 OneBot 投递）；
    /// - 回调 `bot_user_id` 必须等于配置 Todo bot 的用户 ID，否则返回
    ///   [`PushOutcome::Ignored`]（不进入去重表，避免其他 bot 回调污染去重）；
    /// - 按 `event_id + bot_user_id` 有界去重，重复返回 [`PushOutcome::Duplicate`]；
    /// - 仅在入队成功后才记录去重，队列满返回 [`QueueFull`] 供回调端点返回 503。
    pub fn try_push_decrypted(
        &self,
        target: TargetedDecryptedEvent,
    ) -> Result<PushOutcome, QueueFull> {
        if !self.active {
            return Ok(PushOutcome::Inactive);
        }
        let Some(command_tx) = &self.command_tx else {
            return Ok(PushOutcome::Inactive);
        };
        let Some(expected_bot_user_id) = &self.expected_bot_user_id else {
            return Ok(PushOutcome::Ignored);
        };
        if expected_bot_user_id.as_str() != target.bot_user_id.as_str() {
            return Ok(PushOutcome::Ignored);
        }
        let mut dedup = self
            .decrypted_dedup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = target.dedup_key();
        if dedup.contains(&key) {
            return Ok(PushOutcome::Duplicate);
        }
        command_tx
            .try_send(TodoEventInput::Bridge(target.event))
            .map_err(|_| QueueFull)?;
        dedup.insert(key);
        Ok(PushOutcome::Accepted)
    }
}

/// 从 KV 加载初始状态；读取或解析失败时记录错误并回退为空状态。
fn load_initial_state(db: &'static dyn Data) -> TodoState {
    match db.load_state() {
        Ok(Some(bytes)) => match serde_json::from_slice::<TodoState>(&bytes) {
            Ok(state) => state,
            Err(error) => {
                error!(%error, "解析 Todo 集成状态失败，将使用空状态");
                TodoState::default()
            }
        },
        Ok(None) => TodoState::default(),
        Err(error) => {
            error!(%error, "读取 Todo 集成状态失败，将使用空状态");
            TodoState::default()
        }
    }
}

/// 在状态锁内序列化并持久化状态。
fn persist_state(db: &'static dyn Data, state: &TodoState) {
    match serde_json::to_vec(state) {
        Ok(bytes) => {
            if let Err(error) = db.save_state(&bytes) {
                error!(%error, "保存 Todo 集成状态失败");
            }
        }
        Err(error) => error!(%error, "序列化 Todo 集成状态失败"),
    }
}

/// 更新事件游标并立即持久化（在状态锁内完成 KV 写入）。
async fn update_state_cursor(
    db: &'static dyn Data,
    state: &Arc<Mutex<TodoState>>,
    cursor: &Value,
) {
    let mut guard = state.lock().await;
    guard.event_cursor = Some(cursor.clone());
    persist_state(db, &guard);
}

/// 等待全局 `SERVICES` 完成初始化，再访问其它服务。
async fn wait_for_services() {
    loop {
        let ready = crate::SERVICES
            .read()
            .ok()
            .and_then(|guard| *guard)
            .is_some();
        if ready {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 把桥接调用错误映射为发送错误：未启用保留旧 `EncryptedRoom`，
/// 配置无效单独返回 `Misconfigured`，其余返回桥接错误。
fn map_bridge_send_error(error: BridgeError) -> SendMessageError {
    match error {
        BridgeError::Disabled => SendMessageError::EncryptedRoom,
        BridgeError::Misconfigured(message) => SendMessageError::Misconfigured(message),
        other => SendMessageError::Bridge(other.user_message()),
    }
}

/// 将桥接调用结果映射为 Todo 发送结果（供生产路径与单测复用）。
fn bridge_send_result(
    result: std::result::Result<BridgeSendResponse, BridgeError>,
) -> std::result::Result<(), SendMessageError> {
    result.map(|_| ()).map_err(map_bridge_send_error)
}

/// 经注入的桥接客户端发送一条加密房间消息（单测辅助）。
#[cfg(test)]
async fn send_bot_message_with_bridge_client(
    client: &e2ee_bridge::BridgeClient,
    bot_user_id: &UserId,
    room_id: &RoomId,
    content: Value,
) -> std::result::Result<(), SendMessageError> {
    bridge_send_result(
        client
            .send_event(bot_user_id, room_id, "m.room.message", &content, None)
            .await,
    )
}

/// 以配置的 bot 身份向目标房间发送一条 `m.room.message`。
///
/// 发送前会检查：bot 存在且启用、bot 已加入房间。加密房间在配置了可用
/// `[global.e2ee_bridge]` 时经桥接服务加密发送，未配置桥则返回
/// [`SendMessageError::EncryptedRoom`]（保留旧行为）；非加密房间直接写入 timeline。
/// 通知使用 `m.text` + mentions，命令回复使用 `m.notice` 且不传 mentions。
async fn send_bot_message(
    config: &TodoConfig,
    room_id: &RoomId,
    msgtype: &str,
    body: &str,
    mentions: &[String],
) -> std::result::Result<(), SendMessageError> {
    // 每次发送前重新读取 bot 记录，确保已删除或禁用的 bot 不会继续发言
    let bot = match services().bots.get_bot(&config.bot_app_id) {
        Ok(Some(bot)) if bot.enabled => bot,
        Ok(Some(_)) => return Err(SendMessageError::BotDisabled),
        Ok(None) => return Err(SendMessageError::BotNotFound),
        Err(_) => return Err(SendMessageError::BotLookupFailed),
    };

    if !classify::is_joined(&bot.user_id, room_id).unwrap_or(false) {
        return Err(SendMessageError::BotNotJoined);
    }

    let content = build_message_content(msgtype, body, mentions);

    if classify::is_encrypted_room(room_id) {
        // 加密房间：配置可用时走桥接服务，否则保留旧错误
        let result = e2ee_bridge::send_bot_event(
            &bot.user_id,
            room_id,
            "m.room.message",
            content,
            None,
        )
        .await;
        return bridge_send_result(result);
    }

    let content = serde_json::value::to_raw_value(&content)
        .map_err(|_| SendMessageError::InvalidContent)?;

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
            &bot.user_id,
            room_id,
            &state_lock,
        )
        .await;
    drop(state_lock);

    result
        .map(|_| ())
        .map_err(|error| SendMessageError::Timeline(error.to_string()))
}

/// 后台调度循环：等待 SERVICES 就绪后周期执行事件轮询、截止提醒和每日摘要。
async fn scheduler_loop(db: &'static dyn Data, config: TodoConfig) {
    wait_for_services().await;

    let client = match TodoClient::new(&config, services().globals.default_client()) {
        Ok(client) => client,
        Err(error) => {
            error!(%error, "Todo 集成客户端初始化失败，后台轮询任务退出");
            return;
        }
    };

    let notification_room = match RoomId::parse(config.notification_room_id.trim()) {
        Ok(room_id) => room_id.to_owned(),
        Err(_) => {
            error!("Todo 集成 notification_room_id 无效，后台轮询任务退出");
            return;
        }
    };

    // 通过全局服务读取状态（Service 在 build 中已创建，此处 SERVICES 已就绪）
    let state = Arc::clone(&services().todo.state);
    let interval = Duration::from_secs(config.poll_interval_secs.max(1));

    loop {
        // 各环节相互独立：单个环节失败不影响其它环节在下一周期重试
        poll_events_once(&config, &client, &state, db, &notification_room).await;

        let active_todos = match client.active_todos().await {
            Ok(response) => Some(response.todos),
            Err(error) => {
                warn!(%error, "拉取 Todo 活跃任务失败");
                None
            }
        };

        if let Some(todos) = active_todos.as_deref() {
            check_due_reminders(&config, todos, &state, db, &notification_room).await;
            maybe_send_daily_digest(&config, todos, &state, db, &notification_room).await;
        }

        tokio::time::sleep(interval).await;
    }
}

/// 单页事件的处理进度。
///
/// 将“最后一条成功处理的事件”与“是否发送失败”分开记录，使游标推进规则可以直接
/// 单元测试：失败时只能推进到成功前缀的末尾，成功时才允许采用服务端 `nextCursor`。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct PageProgress {
    /// 本页最后一条已成功处理的事件 ID（通知已发送或无需发送）。
    last_processed: Option<Value>,
    /// 本页是否因通知发送失败而中止。
    send_failed: bool,
}

impl PageProgress {
    /// 记录一条已成功处理的事件。
    fn mark_processed(&mut self, event_id: &Value) {
        self.last_processed = Some(event_id.clone());
    }

    /// 标记本页因通知发送失败而中止。
    fn mark_failed(&mut self) {
        self.send_failed = true;
    }

    /// 计算本页结束后可持久化的游标；返回 `None` 表示不修改已持久化的游标。
    ///
    /// - 发送失败：只使用通过校验的最后一条成功处理事件 ID，绝不使用 `nextCursor`
    ///   （否则会跳过未处理事件）；首条事件即失败时游标不变，下个周期重试整页；
    /// - 整页成功：优先使用通过 [`cursor_to_query`] 校验的 `nextCursor`，缺失或非法
    ///   时退回通过校验的最后一条已处理事件 ID。
    fn cursor_to_persist(&self, page_next_cursor: Option<&Value>) -> Option<Value> {
        // 事件 ID 也必须能转换为查询参数才会被持久化
        let last_valid = || {
            self.last_processed
                .as_ref()
                .filter(|value| cursor_to_query(value).is_some())
                .cloned()
        };
        if self.send_failed {
            return last_valid();
        }
        page_next_cursor
            .filter(|value| cursor_to_query(value).is_some())
            .cloned()
            .or_else(last_valid)
    }
}

/// 拉取并分发 todo 事件。
///
/// - 首次运行（无有效游标）调用 `/status`，用 `latestEventId` 固定起始游标，
///   避免把启用前的历史事件全部补发；
/// - 之后按游标调用 `/events?after=...` 分页拉取；
/// - 每页记录处理进度：某条事件通知发送失败时立即停止本页，绝不使用服务端
///   `nextCursor`（否则会跳过未处理事件），而是只把游标推进到最后一条成功处理的事件；
///   下个周期从失败事件继续重试。若首条事件即失败（无成功前缀），游标保持不变；
/// - 整页成功后优先使用合法的 `nextCursor`，缺失或非法时退回最后一条已处理事件 ID；
/// - 每页处理结束后只在游标合法时持久化，服务重启后可继续续传；发送成功后、持久化前
///   若进程崩溃可能重发个别事件，整体保持至少一次（不丢事件）语义。
async fn poll_events_once(
    config: &TodoConfig,
    client: &TodoClient,
    state: &Arc<Mutex<TodoState>>,
    db: &'static dyn Data,
    notification_room: &RoomId,
) {
    let current_cursor = { state.lock().await.event_cursor.clone() };
    let mut cursor = match current_cursor {
        Some(value) if cursor_to_query(&value).is_some() => value,
        _ => match client.status().await {
            Ok(status) => {
                let Some(latest) = status
                    .latest_event_id
                    .clone()
                    .filter(|value| cursor_to_query(value).is_some())
                else {
                    warn!("Todo 集成 /status 未返回有效的 latestEventId，将在下个周期重试");
                    return;
                };
                update_state_cursor(db, state, &latest).await;
                info!("Todo 集成已初始化事件游标");
                latest
            }
            Err(error) => {
                warn!(%error, "获取 Todo 集成状态失败，将在下个周期重试");
                return;
            }
        },
    };

    let mut links_cache: Option<LinkLookup> = None;

    for _ in 0..MAX_EVENT_PAGES_PER_POLL {
        let Some(after) = cursor_to_query(&cursor) else {
            warn!("Todo 集成事件游标无法转换为查询参数，将在下个周期重建");
            return;
        };

        let page = match client.events(&after, EVENTS_PAGE_LIMIT).await {
            Ok(page) => page,
            Err(error) => {
                warn!(%error, "拉取 Todo 事件失败，将在下个周期重试");
                return;
            }
        };

        if page.events.is_empty() {
            return;
        }

        // 仅当本页包含 todo.assigned 事件时才需要绑定列表来解析目标用户；
        // 其它事件的通知不依赖 /links，避免该接口暂时不可用阻塞所有事件通知。
        let need_links = page
            .events
            .iter()
            .any(|event| event.kind == "todo.assigned");
        if need_links && links_cache.is_none() {
            match client.links().await {
                Ok(links) => links_cache = Some(LinkLookup::from_links(&links)),
                Err(error) => {
                    warn!(%error, "拉取 Todo 绑定列表失败，本轮不推进事件游标");
                    return;
                }
            }
        }
        let default_links = LinkLookup::default();
        let links = links_cache.as_ref().unwrap_or(&default_links);

        let mut progress = PageProgress::default();

        for event in &page.events {
            if let Some(notification) =
                build_event_notification(event, config.utc_offset_minutes, links)
            {
                if let Err(error) = send_bot_message(
                    config,
                    notification_room,
                    "m.text",
                    &notification.body,
                    &notification.mentions,
                )
                .await
                {
                    // 通知发送失败：停止处理本页，只保留失败前已成功处理的事件前缀
                    warn!(%error, "发送 Todo 事件通知失败，停止处理本页并仅保留成功前缀游标");
                    progress.mark_failed();
                    break;
                }
            }
            // 发送成功或无需通知（created/未绑定/操作者是接收者等）才推进
            progress.mark_processed(&event.id);
        }

        // 失败时只持久化成功前缀（首条即失败则无游标可存，保持原游标不变）；
        // 整页成功时优先使用合法的 nextCursor，否则退回最后一条已处理事件 ID
        if let Some(next) = progress.cursor_to_persist(page.next_cursor.as_ref()) {
            cursor = next;
            update_state_cursor(db, state, &cursor).await;
        }

        if progress.send_failed {
            // 失败事件未被标记为已处理，下个周期从它重新开始，保证至少一次送达
            return;
        }

        if !page.has_more {
            return;
        }
    }
}

/// 检查并发送截止提醒。
async fn check_due_reminders(
    config: &TodoConfig,
    todos: &[TodoSnapshot],
    state: &Arc<Mutex<TodoState>>,
    db: &'static dyn Data,
    notification_room: &RoomId,
) {
    let now = Utc::now();
    let now_secs = now.timestamp().max(0) as u64;

    // 读取当前去重表快照，避免在 await 期间持有状态锁
    let existing = { state.lock().await.due_reminders.clone() };

    let mut active_keys = std::collections::BTreeSet::new();
    let mut new_keys: Vec<(String, u64)> = Vec::new();

    for todo in todos {
        // 已完成的任务不再提醒，也不保留其去重键（重新打开后可再次提醒）
        if todo.completed {
            continue;
        }
        let Some(due_at_raw) = todo
            .due_at
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let Some(due) = parse_due_at(due_at_raw) else {
            // 截止时间解析失败：跳过并记录警告（不输出任务标题与正文）
            warn!(todo_id = %todo.id, "Todo 截止时间格式无效，跳过截止提醒");
            continue;
        };

        let key = due_dedup_key(&todo.id, due_at_raw);
        let in_window = should_remind(
            now,
            due,
            config.due_remind_before_secs,
            config.due_reminder_grace_secs,
        );
        // 只有仍处于提醒窗口内的任务才保留去重键，超出窗口的旧键会被清理
        if in_window {
            active_keys.insert(key.clone());
        }

        if existing.contains_key(&key) || new_keys.iter().any(|(item, _)| item == &key) {
            continue;
        }
        if !in_window {
            continue;
        }

        let Some(notification) = format_due_reminder(todo, config.utc_offset_minutes) else {
            continue;
        };

        match send_bot_message(
            config,
            notification_room,
            "m.text",
            &notification.body,
            &notification.mentions,
        )
        .await
        {
            Ok(()) => new_keys.push((key, now_secs)),
            Err(error) => {
                // 发送失败不记录去重键，下个周期重试
                warn!(%error, "发送 Todo 截止提醒失败，将在下个周期重试");
            }
        }
    }

    // 在锁内合并去重记录、清理过期键并持久化
    let mut guard = state.lock().await;
    let mut changed = false;
    for (key, timestamp) in new_keys {
        if !guard.due_reminders.contains_key(&key) {
            guard.due_reminders.insert(key, timestamp);
            changed = true;
        }
    }
    let before_len = guard.due_reminders.len();
    prune_due_reminders(&mut guard.due_reminders, &active_keys, MAX_DUE_REMINDERS);
    if guard.due_reminders.len() != before_len {
        changed = true;
    }
    if changed {
        persist_state(db, &guard);
    }
}

/// 检查并发送每日摘要（本地时间到达摘要时间且当天尚未记录时）。
async fn maybe_send_daily_digest(
    config: &TodoConfig,
    todos: &[TodoSnapshot],
    state: &Arc<Mutex<TodoState>>,
    db: &'static dyn Data,
    notification_room: &RoomId,
) {
    let digest_time = config.daily_digest_time.trim();
    if digest_time.is_empty() {
        return;
    }

    let now = Utc::now();
    let last_digest_date = { state.lock().await.last_digest_date.clone() };
    if !should_send_digest(
        now,
        config.utc_offset_minutes,
        digest_time,
        last_digest_date.as_deref(),
    ) {
        return;
    }

    let (local_date, _) = local_date_and_minutes(now, config.utc_offset_minutes);

    match build_digest(
        todos,
        config.utc_offset_minutes,
        &local_date,
        MAX_DIGEST_ITEMS_PER_USER,
    ) {
        None => {
            // 无任务时同样记录当天已处理，避免每个周期重复检查
            let mut guard = state.lock().await;
            guard.last_digest_date = Some(local_date);
            persist_state(db, &guard);
        }
        Some(notification) => {
            match send_bot_message(
                config,
                notification_room,
                "m.text",
                &notification.body,
                &notification.mentions,
            )
            .await
            {
                Ok(()) => {
                    let mut guard = state.lock().await;
                    guard.last_digest_date = Some(local_date);
                    persist_state(db, &guard);
                }
                Err(error) => {
                    // 发送失败不记录日期，下个周期重试
                    warn!(%error, "发送每日 Todo 摘要失败，将在下个周期重试");
                }
            }
        }
    }
}

/// bot 命令 worker 主循环。
async fn command_worker_loop(config: TodoConfig, mut rx: mpsc::Receiver<TodoEventInput>) {
    wait_for_services().await;

    let client = match services().todo.client() {
        Ok(client) => client,
        Err(error) => {
            error!(%error, "Todo 集成命令任务获取客户端失败，命令任务退出");
            return;
        }
    };

    while let Some(input) = rx.recv().await {
        handle_command_input(&config, &client, &input).await;
    }
}

/// 按来源决定是否处理房间命令（加密房间门控 + 忽略 bot 自己）。
fn should_handle_command(
    source: CommandSource,
    room_encrypted: bool,
    sender_is_bot: bool,
) -> bool {
    if sender_is_bot {
        return false;
    }
    match source {
        // 旧行为：Timeline 来源的加密房间事件不处理
        CommandSource::Timeline => !room_encrypted,
        // bridge 来源：仅处理确实加密的房间
        CommandSource::Bridge => room_encrypted,
    }
}

/// 从事件内容提取 `!todo` 命令正文；bridge 来源仅允许 `m.room.message`。
fn extract_command_body<'a>(
    source: CommandSource,
    event_type: Option<&str>,
    content: &'a Value,
) -> Option<&'a str> {
    if source == CommandSource::Bridge && event_type != Some("m.room.message") {
        return None;
    }
    let body = content.get("body")?.as_str()?.trim();
    body.starts_with("!todo").then_some(body)
}

/// 处理一条候选命令事件；按来源门控后执行命令并回复 `m.notice`。
async fn handle_command_input(config: &TodoConfig, client: &TodoClient, input: &TodoEventInput) {
    match input {
        TodoEventInput::Timeline {
            room_id,
            sender,
            content,
            ..
        } => {
            handle_command_event(
                config,
                client,
                CommandSource::Timeline,
                room_id,
                sender,
                None,
                content,
            )
            .await;
        }
        TodoEventInput::Bridge(event) => {
            handle_command_event(
                config,
                client,
                CommandSource::Bridge,
                &event.room_id,
                &event.sender,
                Some(event.event_type.as_str()),
                &event.content,
            )
            .await;
        }
    }
}

/// 处理一条命令事件；满足全部条件且正文以 `!todo` 开头时执行命令并回复 `m.notice`。
async fn handle_command_event(
    config: &TodoConfig,
    client: &TodoClient,
    source: CommandSource,
    room_id: &RoomId,
    sender: &UserId,
    event_type: Option<&str>,
    content: &Value,
) {
    // 仅 bot 存在且启用时处理
    let bot = match services().bots.get_bot(&config.bot_app_id) {
        Ok(Some(bot)) if bot.enabled => bot,
        _ => return,
    };

    let sender_is_bot = sender == bot.user_id;
    let encrypted = classify::is_encrypted_room(room_id);
    if !should_handle_command(source, encrypted, sender_is_bot) {
        return;
    }
    if !classify::is_joined(&bot.user_id, room_id).unwrap_or(false) {
        return;
    }

    let Some(trimmed) = extract_command_body(source, event_type, content) else {
        return;
    };

    let reply = match commands::parse_command(trimmed) {
        Ok(command) => commands::execute_command(client, sender.as_str(), &command).await,
        Err(error) => commands::usage_reply(&error),
    };

    // 命令回复使用 m.notice，不带 mentions；加密房间自动经桥接服务发送
    if let Err(error) = send_bot_message(config, room_id, "m.notice", &reply, &[]).await {
        warn!(%error, "发送 !todo 命令回复失败");
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// 按事件顺序模拟单页处理：遇到指定失败事件时停止并标记失败。
    fn simulate_page(events: &[Value], failing_event: Option<&Value>) -> PageProgress {
        let mut progress = PageProgress::default();
        for event_id in events {
            if failing_event == Some(event_id) {
                progress.mark_failed();
                break;
            }
            progress.mark_processed(event_id);
        }
        progress
    }

    #[test]
    fn page_failure_persists_successful_prefix_and_retries_failed_event() {
        let events = [json!(1), json!(2)];
        // 事件 1 成功、事件 2 发送失败；即使服务端返回 nextCursor=2 也不能采用
        let progress = simulate_page(&events, Some(&json!(2)));
        assert!(progress.send_failed);
        assert_eq!(progress.last_processed, Some(json!(1)));

        let persisted = progress
            .cursor_to_persist(Some(&json!(2)))
            .expect("应持久化事件 1 的游标");
        assert_eq!(persisted, json!(1));
        assert_eq!(cursor_to_query(&persisted).as_deref(), Some("1"));

        // 下一轮以 after=1 查询，服务端从事件 2 开始继续下发（失败事件不会丢失）
        let start = events
            .iter()
            .position(|event_id| event_id == &persisted)
            .expect("游标应存在于本页事件中")
            + 1;
        assert_eq!(events[start], json!(2));
    }

    #[test]
    fn first_event_failure_leaves_persisted_cursor_unchanged() {
        let events = [json!(1), json!(2)];
        // 首条事件即失败：没有成功前缀，不能推进游标，也不能使用 nextCursor
        let progress = simulate_page(&events, Some(&json!(1)));
        assert!(progress.send_failed);
        assert_eq!(progress.last_processed, None);
        assert_eq!(progress.cursor_to_persist(Some(&json!(2))), None);
        assert_eq!(progress.cursor_to_persist(Some(&json!("cursor-2"))), None);
    }

    #[test]
    fn full_success_prefers_valid_next_cursor() {
        let events = [json!(1), json!(2)];
        let progress = simulate_page(&events, None);
        assert!(!progress.send_failed);
        assert_eq!(progress.last_processed, Some(json!(2)));

        // 整页成功：合法 nextCursor 优先于最后一条已处理事件 ID
        assert_eq!(
            progress.cursor_to_persist(Some(&json!(10))),
            Some(json!(10))
        );
        assert_eq!(
            progress.cursor_to_persist(Some(&json!("cursor-10"))),
            Some(json!("cursor-10"))
        );
    }

    #[test]
    fn full_success_falls_back_to_last_processed_event_when_next_cursor_missing_or_invalid() {
        let events = [json!(1), json!(2)];
        let progress = simulate_page(&events, None);
        assert!(!progress.send_failed);

        // nextCursor 缺失时退回最后一条已处理事件 ID
        assert_eq!(progress.cursor_to_persist(None), Some(json!(2)));
        // nextCursor 非法（空字符串 / null / 布尔）时同样退回
        assert_eq!(
            progress.cursor_to_persist(Some(&json!("   "))),
            Some(json!(2))
        );
        assert_eq!(progress.cursor_to_persist(Some(&json!(null))), Some(json!(2)));
        assert_eq!(progress.cursor_to_persist(Some(&json!(true))), Some(json!(2)));
    }

    #[test]
    fn invalid_last_processed_event_never_persisted() {
        // 事件 ID 无法转换为查询参数时不要持久化非法游标
        let mut progress = PageProgress::default();
        progress.mark_processed(&json!(""));
        assert_eq!(progress.cursor_to_persist(Some(&json!(null))), None);
    }

    #[test]
    fn command_source_gate_handles_encrypted_rooms_and_bot_self() {
        // Timeline 来源：加密房间仍忽略（旧行为）
        assert!(!should_handle_command(CommandSource::Timeline, true, false));
        assert!(should_handle_command(CommandSource::Timeline, false, false));

        // Bridge 来源：仅处理确实加密的房间
        assert!(should_handle_command(CommandSource::Bridge, true, false));
        assert!(!should_handle_command(CommandSource::Bridge, false, false));

        // 忽略 bot 自己发送的消息（避免桥回传 bot 回复形成回环）
        assert!(!should_handle_command(CommandSource::Timeline, false, true));
        assert!(!should_handle_command(CommandSource::Bridge, true, true));
    }

    #[test]
    fn extract_command_body_gates_bridge_event_type_and_prefix() {
        let command = serde_json::json!({"msgtype": "m.text", "body": "  !todo help  "});
        assert_eq!(
            extract_command_body(CommandSource::Timeline, None, &command),
            Some("!todo help")
        );
        assert_eq!(
            extract_command_body(CommandSource::Bridge, Some("m.room.message"), &command),
            Some("!todo help")
        );
        // bridge 仅允许 m.room.message
        assert_eq!(
            extract_command_body(CommandSource::Bridge, Some("m.room.encrypted"), &command),
            None
        );
        assert_eq!(
            extract_command_body(CommandSource::Bridge, None, &command),
            None
        );
        // 非命令消息忽略
        assert_eq!(
            extract_command_body(
                CommandSource::Bridge,
                Some("m.room.message"),
                &serde_json::json!({"msgtype": "m.text", "body": "hello"})
            ),
            None
        );
        // 无 body 或非字符串
        assert_eq!(
            extract_command_body(
                CommandSource::Bridge,
                Some("m.room.message"),
                &serde_json::json!({"msgtype": "m.text"})
            ),
            None
        );
    }

    #[test]
    fn bridge_source_command_passes_gate_and_extracts_todo_command() {
        let content = serde_json::json!({"msgtype": "m.text", "body": "!todo list"});
        assert!(should_handle_command(CommandSource::Bridge, true, false));
        assert_eq!(
            extract_command_body(CommandSource::Bridge, Some("m.room.message"), &content),
            Some("!todo list")
        );
        // Timeline 来源在加密房间仍忽略
        assert!(!should_handle_command(CommandSource::Timeline, true, false));
        assert_eq!(
            extract_command_body(CommandSource::Timeline, None, &content),
            Some("!todo list")
        );
    }

    #[test]
    fn bridge_send_error_mapping_keeps_encrypted_error_when_unavailable() {
        assert!(matches!(
            map_bridge_send_error(BridgeError::Disabled),
            SendMessageError::EncryptedRoom
        ));
        // 配置无效与未启用区分，错误信息含原因但不含密钥
        match map_bridge_send_error(BridgeError::Misconfigured(
            "outbound_token 只能包含可见 ASCII 字符".to_owned(),
        )) {
            SendMessageError::Misconfigured(message) => {
                assert!(message.contains("可见 ASCII"));
                assert!(!message.contains("super-secret"));
            }
            other => panic!("期望 Misconfigured 错误，实际为 {other:?}"),
        }
        match map_bridge_send_error(BridgeError::Upstream {
            status: 500,
            message: "boom".to_owned(),
        }) {
            SendMessageError::Bridge(message) => {
                assert!(message.contains("HTTP 500"));
                assert!(!message.contains("super-secret"));
            }
            other => panic!("期望 Bridge 错误，实际为 {other:?}"),
        }
    }

    #[tokio::test]
    async fn encrypted_notification_sends_via_bridge_with_mentions() {
        use axum::{Json, Router, routing::post};

        let captured = Arc::new(StdMutex::new(None::<Value>));

        async fn handler(
            axum::extract::State(captured): axum::extract::State<
                Arc<StdMutex<Option<Value>>>,
            >,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            *captured.lock().unwrap() = Some(body);
            Json(serde_json::json!({
                "event_id": "$todoEnc:example.org",
                "origin_server_ts": 1234
            }))
        }

        let app = Router::new()
            .route("/v1/send", post(handler))
            .with_state(Arc::clone(&captured));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = conduit_config::E2eeBridgeConfig {
            enabled: true,
            base_url: format!("http://{addr}"),
            outbound_token: "outbound-secret-token-123".to_owned(),
            inbound_secret: "inbound-secret-token-456".to_owned(),
            request_timeout_secs: 5,
        };
        let client = e2ee_bridge::BridgeClient::from_config(&cfg).unwrap();
        let bot_user = UserId::parse("@bot_123456789012:example.org").unwrap();
        let room_id = RoomId::parse("!encrypted:example.org").unwrap();
        let content = build_message_content(
            "m.text",
            "待办提醒",
            &["@alice:example.org".to_owned()],
        );

        send_bot_message_with_bridge_client(&client, &bot_user, &room_id, content.clone())
            .await
            .unwrap();

        let sent = captured.lock().unwrap().clone().unwrap();
        assert_eq!(sent["bot_user_id"], bot_user.as_str());
        assert_eq!(sent["room_id"], room_id.as_str());
        assert_eq!(sent["event_type"], "m.room.message");
        assert_eq!(sent["content"]["msgtype"], "m.text");
        assert_eq!(sent["content"]["body"], "待办提醒");
        assert_eq!(
            sent["content"]["m.mentions"]["user_ids"],
            serde_json::json!(["@alice:example.org"])
        );
        assert_eq!(sent["content"], content);
    }

    #[tokio::test]
    async fn try_push_decrypted_binds_bot_dedups_and_reports_queue_full() {
        use crate::service::e2ee_bridge::{PushOutcome, QueueFull, TargetedDecryptedEvent};

        let (tx, mut rx) = mpsc::channel(2);
        let todo_bot = UserId::parse("@bot_123456789012:example.org").unwrap().to_owned();
        let other_bot = UserId::parse("@bot_999999999999:example.org").unwrap().to_owned();
        let service = Service {
            config: TodoConfig::default(),
            state: Arc::new(Mutex::new(TodoState::default())),
            command_tx: Some(tx),
            active: true,
            dropped_commands: AtomicU64::new(0),
            decrypted_dedup: StdMutex::new(BoundedEventDedup::new(
                DECRYPTED_COMMAND_DEDUP_CAPACITY,
            )),
            expected_bot_user_id: Some(todo_bot.clone()),
        };

        let make_target = |bot: &OwnedUserId, id: &str| TargetedDecryptedEvent {
            bot_user_id: bot.clone(),
            event: DecryptedEvent {
                room_id: RoomId::parse("!room:example.org").unwrap().to_owned(),
                event_id: ruma::EventId::parse(id).unwrap().to_owned(),
                sender: UserId::parse("@alice:example.org").unwrap().to_owned(),
                event_type: "m.room.message".to_owned(),
                content: serde_json::json!({"msgtype": "m.text", "body": "!todo help"}),
                origin_server_ts: 1,
                unsigned: serde_json::json!({}),
            },
        };

        // 其他 bot 的回调被忽略，且不会占用 Todo bot 的去重记录
        assert_eq!(
            service
                .try_push_decrypted(make_target(&other_bot, "$e1:example.org"))
                .unwrap(),
            PushOutcome::Ignored
        );
        // 配置 Todo bot 收到同一 event_id 时仍为首次接受
        assert_eq!(
            service
                .try_push_decrypted(make_target(&todo_bot, "$e1:example.org"))
                .unwrap(),
            PushOutcome::Accepted
        );
        assert_eq!(
            service
                .try_push_decrypted(make_target(&todo_bot, "$e1:example.org"))
                .unwrap(),
            PushOutcome::Duplicate
        );
        assert_eq!(
            service
                .try_push_decrypted(make_target(&todo_bot, "$e2:example.org"))
                .unwrap(),
            PushOutcome::Accepted
        );
        assert_eq!(
            service.try_push_decrypted(make_target(&todo_bot, "$e3:example.org")),
            Err(QueueFull)
        );
        assert!(rx.recv().await.is_some());
        assert_eq!(
            service
                .try_push_decrypted(make_target(&todo_bot, "$e3:example.org"))
                .unwrap(),
            PushOutcome::Accepted
        );

        // 未启用服务返回 Inactive，不占用去重表
        let disabled = Service {
            config: TodoConfig::default(),
            state: Arc::new(Mutex::new(TodoState::default())),
            command_tx: None,
            active: false,
            dropped_commands: AtomicU64::new(0),
            decrypted_dedup: StdMutex::new(BoundedEventDedup::new(
                DECRYPTED_COMMAND_DEDUP_CAPACITY,
            )),
            expected_bot_user_id: None,
        };
        assert_eq!(
            disabled
                .try_push_decrypted(make_target(&todo_bot, "$e4:example.org"))
                .unwrap(),
            PushOutcome::Inactive
        );
    }

    #[test]
    fn command_input_debug_redacts_plaintext_content() {
        let timeline = TodoEventInput::Timeline {
            room_id: RoomId::parse("!room:example.org").unwrap().to_owned(),
            event_id: ruma::EventId::parse("$e:example.org").unwrap().to_owned(),
            sender: UserId::parse("@alice:example.org").unwrap().to_owned(),
            content: serde_json::json!({"msgtype": "m.text", "body": "TOP-SECRET"}),
        };
        let debug = format!("{timeline:?}");
        assert!(!debug.contains("TOP-SECRET"));
        assert!(debug.contains("redacted"));

        let bridge = TodoEventInput::Bridge(DecryptedEvent {
            room_id: RoomId::parse("!room:example.org").unwrap().to_owned(),
            event_id: ruma::EventId::parse("$e:example.org").unwrap().to_owned(),
            sender: UserId::parse("@alice:example.org").unwrap().to_owned(),
            event_type: "m.room.message".to_owned(),
            content: serde_json::json!({"msgtype": "m.text", "body": "BRIDGE-SECRET"}),
            origin_server_ts: 1,
            unsigned: serde_json::json!({}),
        });
        let debug = format!("{bridge:?}");
        assert!(!debug.contains("BRIDGE-SECRET"));
        assert!(debug.contains("redacted"));
    }
}
