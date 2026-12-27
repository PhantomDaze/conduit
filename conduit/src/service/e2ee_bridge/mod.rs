//! 独立 E2EE 桥接服务的共享客户端与 DTO。
//!
//! 设计要点：
//! - Conduit 侧不持有 Olm/Megolm 密钥；加密房间的收发由独立桥接服务完成，
//!   本模块只负责调用 `POST {base_url}/v1/send` 以及定义回调共享数据结构；
//! - 从不跟随 HTTP 重定向，超时按 `[global.e2ee_bridge] request_timeout_secs`；
//! - `outbound_token` / `inbound_secret` 绝不写入日志、错误消息或 `Debug` 输出；
//! - 明文的解密后事件内容也不写入日志。

use std::{
    collections::{HashSet, VecDeque},
    fmt,
    hash::Hash,
    time::Duration,
};

use conduit_config::E2eeBridgeConfig;
use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::services;

/// 上游错误消息最多保留的字符数。
const MAX_ERROR_MESSAGE_CHARS: usize = 500;

/// 回调请求体（桥接服务解密后回调 Conduit）。
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct BridgeCallbackRequest {
    /// 接收事件的 bot 用户 ID。
    pub bot_user_id: OwnedUserId,
    /// 解密后的 Matrix 事件字段。
    #[serde(flatten)]
    pub event: DecryptedEvent,
}

/// 已绑定目标 bot 的解密事件（用于按 bot 投递与去重）。
#[derive(Debug, Clone, PartialEq)]
pub struct TargetedDecryptedEvent {
    /// 接收该事件的 bot 用户 ID。
    pub bot_user_id: OwnedUserId,
    /// 解密后的 Matrix 事件。
    pub event: DecryptedEvent,
}

/// 解密事件的去重键：目标 bot 用户 ID + 原始事件 ID。
///
/// 不同 bot 的桥接服务回传同一 event_id 时互不吞掉。
pub type DecryptedEventKey = (OwnedUserId, OwnedEventId);

impl TargetedDecryptedEvent {
    /// 计算解密事件去重键。
    pub fn dedup_key(&self) -> DecryptedEventKey {
        (self.bot_user_id.clone(), self.event.event_id.clone())
    }
}

/// 解密后的 Matrix 事件（由桥接服务提供，不来自本地 PDU 明文）。
///
/// 手写 `Debug` 对 `content`/`unsigned` 脱敏，避免明文通过日志/调试输出泄露。
#[derive(Clone, PartialEq, Deserialize)]
pub struct DecryptedEvent {
    /// 房间 ID。
    pub room_id: OwnedRoomId,
    /// 事件 ID（原始 `m.room.encrypted` PDU 的 ID）。
    pub event_id: OwnedEventId,
    /// 事件发送者。
    pub sender: OwnedUserId,
    /// Matrix 事件类型（v1 仅允许 `m.room.message`）。
    #[serde(rename = "type")]
    pub event_type: String,
    /// 解密后的 Matrix content。
    pub content: Value,
    /// 事件时间戳（毫秒）。
    #[serde(default)]
    pub origin_server_ts: u64,
    /// 事件 unsigned 字段（可为空对象）。
    #[serde(default = "default_unsigned")]
    pub unsigned: Value,
}

impl fmt::Debug for DecryptedEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DecryptedEvent")
            .field("room_id", &self.room_id)
            .field("event_id", &self.event_id)
            .field("sender", &self.sender)
            .field("event_type", &self.event_type)
            .field("content", &"<redacted>")
            .field("origin_server_ts", &self.origin_server_ts)
            .field("unsigned", &"<redacted>")
            .finish()
    }
}

fn default_unsigned() -> Value {
    json!({})
}

/// 桥接服务 `/v1/send` 成功响应。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BridgeSendResponse {
    /// 桥接服务发送后得到的真实 Matrix 事件 ID。
    pub event_id: OwnedEventId,
    /// 事件时间戳（毫秒）。
    pub origin_server_ts: u64,
}

/// 调用 E2EE 桥接服务失败的分类（不包含令牌、密钥或明文内容）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BridgeError {
    /// `[global.e2ee_bridge] enabled = false`。
    Disabled,
    /// 已启用但配置不完整或非法，携带中文说明（不含密钥）。
    Misconfigured(String),
    /// 连接、超时或请求构造失败。
    Network(String),
    /// 桥接服务返回非 2xx 状态码。
    Upstream {
        /// HTTP 状态码。
        status: u16,
        /// 桥接服务错误消息（截断后，不含本地密钥）。
        message: String,
    },
    /// 响应不是合法 JSON 或缺少必需字段。
    InvalidResponse(String),
}

impl BridgeError {
    /// 返回中文可读错误文案（绝不包含 token/secret）。
    pub fn user_message(&self) -> String {
        match self {
            Self::Disabled => "E2EE 桥接未启用".to_owned(),
            Self::Misconfigured(message) => format!("E2EE 桥接配置错误：{message}"),
            Self::Network(message) => {
                let detail = message.trim();
                let detail = if detail.is_empty() {
                    "网络请求失败"
                } else {
                    detail
                };
                format!("无法访问 E2EE 桥接服务：{detail}")
            }
            Self::Upstream { status, message } => {
                let detail = message.trim();
                let detail = if detail.is_empty() { "未知错误" } else { detail };
                format!("E2EE 桥接服务返回错误（HTTP {status}）：{detail}")
            }
            Self::InvalidResponse(message) => {
                let detail = message.trim();
                let detail = if detail.is_empty() {
                    "响应格式无效"
                } else {
                    detail
                };
                format!("E2EE 桥接服务响应异常：{detail}")
            }
        }
    }
}

impl fmt::Display for BridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.user_message())
    }
}

impl std::error::Error for BridgeError {}

/// 解密事件投递到某个消费服务的结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    /// 首次入队成功。
    Accepted,
    /// 同一 bot 的同一 event_id 已入队/处理过（幂等重复回调）。
    Duplicate,
    /// 服务未启用或未启动队列。
    Inactive,
    /// 回调的目标 bot 与消费服务配置不匹配，按忽略处理（不占用去重表）。
    Ignored,
}

/// 消费服务事件队列已满；调用方（回调端点）应返回 503 让桥接服务重试。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueFull;

impl fmt::Display for QueueFull {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("event queue is full")
    }
}

impl std::error::Error for QueueFull {}

/// 有界去重集合（按插入顺序淘汰最旧记录）。
///
/// 默认键为 `OwnedEventId`；解密事件使用 [`DecryptedEventKey`]（`event_id + bot_user_id`）。
#[derive(Debug)]
pub struct BoundedEventDedup<K = OwnedEventId> {
    capacity: usize,
    set: HashSet<K>,
    order: VecDeque<K>,
}

impl<K: Eq + Hash + Clone> BoundedEventDedup<K> {
    /// 创建指定容量的去重集合；容量为 0 时不做任何记录。
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            set: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    /// 判断键是否已记录。
    pub fn contains(&self, key: &K) -> bool {
        self.set.contains(key)
    }

    /// 记录键；超过容量时淘汰最旧记录。
    pub fn insert(&mut self, key: K) {
        if self.capacity == 0 {
            return;
        }
        if !self.set.insert(key.clone()) {
            return;
        }
        self.order.push_back(key);
        while self.order.len() > self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
    }

    /// 当前记录的键数量（测试辅助）。
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.set.len()
    }
}

/// E2EE 桥接 HTTP 客户端。
///
/// 手写 `Debug` 对 outbound_token 脱敏。
#[derive(Clone)]
pub struct BridgeClient {
    http: reqwest::Client,
    base_url: String,
    outbound_token: String,
    timeout: Duration,
}

impl fmt::Debug for BridgeClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BridgeClient")
            .field("base_url", &self.base_url)
            .field("outbound_token", &redacted_state(&self.outbound_token))
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl BridgeClient {
    /// 基于配置构造客户端；HTTP 客户端不跟随重定向，超时按配置。
    pub fn from_config(cfg: &E2eeBridgeConfig) -> Result<Self, BridgeError> {
        if !cfg.enabled {
            return Err(BridgeError::Disabled);
        }
        if let Some(message) = cfg.config_error() {
            return Err(BridgeError::Misconfigured(message));
        }

        let timeout = Duration::from_secs(cfg.request_timeout_secs.max(1));
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()
            .map_err(|_| BridgeError::Network("请求客户端初始化失败".to_owned()))?;

        Self::with_http(cfg, http)
    }

    /// 使用给定的 reqwest 客户端构造（供测试注入）。
    pub fn with_http(cfg: &E2eeBridgeConfig, http: reqwest::Client) -> Result<Self, BridgeError> {
        if !cfg.enabled {
            return Err(BridgeError::Disabled);
        }
        if let Some(message) = cfg.config_error() {
            return Err(BridgeError::Misconfigured(message));
        }

        let base_url = cfg.base_url_trimmed().trim().trim_end_matches('/').to_owned();
        if base_url.is_empty() {
            return Err(BridgeError::Misconfigured("base_url 不能为空".to_owned()));
        }

        Ok(Self {
            http,
            base_url,
            // 与配置校验一致：使用原值，不 trim
            outbound_token: cfg.outbound_token.clone(),
            timeout: Duration::from_secs(cfg.request_timeout_secs.max(1)),
        })
    }

    /// 将 reqwest 错误映射为不含敏感信息的 [`BridgeError::Network`]。
    fn map_network_error(&self, error: &reqwest::Error) -> BridgeError {
        let message = if error.is_timeout() {
            format!("请求超时（{} 秒）", self.timeout.as_secs())
        } else if error.is_connect() {
            "无法连接到 E2EE 桥接服务".to_owned()
        } else if error.is_builder() {
            "请求构造失败".to_owned()
        } else if error.is_body() || error.is_decode() {
            "读取响应失败".to_owned()
        } else {
            "请求发送失败".to_owned()
        };
        BridgeError::Network(message)
    }

    /// 调用 `POST {base_url}/v1/send` 让桥接服务加密并发送事件。
    pub async fn send_event(
        &self,
        bot_user_id: &UserId,
        room_id: &RoomId,
        event_type: &str,
        content: &Value,
        idempotency_key: Option<&str>,
    ) -> Result<BridgeSendResponse, BridgeError> {
        #[derive(Serialize)]
        struct SendRequestBody<'a> {
            bot_user_id: &'a str,
            room_id: &'a str,
            event_type: &'a str,
            content: &'a Value,
            #[serde(skip_serializing_if = "Option::is_none")]
            idempotency_key: Option<&'a str>,
        }

        let body = serde_json::to_vec(&SendRequestBody {
            bot_user_id: bot_user_id.as_str(),
            room_id: room_id.as_str(),
            event_type,
            content,
            idempotency_key,
        })
        .map_err(|_| BridgeError::Network("请求体序列化失败".to_owned()))?;

        let url = format!("{}/v1/send", self.base_url);
        let request = self
            .http
            .post(url)
            .header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {}", self.outbound_token),
            )
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/json")
            .timeout(self.timeout)
            .body(body);

        let response = request
            .send()
            .await
            .map_err(|error| self.map_network_error(&error))?;

        let status = response.status();
        if !status.is_success() {
            // 读取错误体失败时仍返回 Upstream，避免把 HTTP 错误吞成网络错误
            let body = response.bytes().await.unwrap_or_default();
            return Err(parse_upstream_error(status.as_u16(), &body));
        }

        let body = response
            .bytes()
            .await
            .map_err(|error| self.map_network_error(&error))?;
        serde_json::from_slice::<BridgeSendResponse>(&body).map_err(|error| {
            BridgeError::InvalidResponse(format!(
                "响应 JSON 解析失败：{}",
                truncate_chars(&error.to_string(), 200)
            ))
        })
    }
}

/// 全局便捷函数：读取 `[global.e2ee_bridge]` 配置并调用桥接服务 `/v1/send`。
pub async fn send_bot_event(
    bot_user_id: &UserId,
    room_id: &RoomId,
    event_type: &str,
    content: Value,
    idempotency_key: Option<&str>,
) -> Result<BridgeSendResponse, BridgeError> {
    let cfg = services().globals.config.e2ee_bridge.clone();
    let client = BridgeClient::from_config(&cfg)?;
    client
        .send_event(bot_user_id, room_id, event_type, &content, idempotency_key)
        .await
}

/// 将非 2xx 响应体解析为 [`BridgeError::Upstream`]。
fn parse_upstream_error(status: u16, body: &[u8]) -> BridgeError {
    let message = extract_error_message(body);
    BridgeError::Upstream { status, message }
}

/// 从错误体提取 `error.message`（兼容 `error` 为字符串）；失败返回“未知错误”。
fn extract_error_message(body: &[u8]) -> String {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return "未知错误".to_owned();
    };
    let message = match value.get("error") {
        Some(Value::Object(object)) => object.get("message").and_then(Value::as_str),
        Some(Value::String(message)) => Some(message.as_str()),
        _ => None,
    };
    message
        .map(str::trim)
        .filter(|message| !message.is_empty())
        .map(|message| truncate_chars(message, MAX_ERROR_MESSAGE_CHARS))
        .unwrap_or_else(|| "未知错误".to_owned())
}

/// 按 Unicode 字符数截断字符串。
fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        text.to_owned()
    } else {
        text.chars().take(max_chars).collect()
    }
}

fn redacted_state(value: &str) -> &'static str {
    if value.trim().is_empty() {
        "not set"
    } else {
        "set (redacted)"
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex as StdMutex};

    use ruma::EventId;

    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        routing::post,
    };
    use serde_json::json;

    use super::*;

    fn test_config(base_url: String) -> E2eeBridgeConfig {
        E2eeBridgeConfig {
            enabled: true,
            base_url,
            outbound_token: "outbound-secret-token-123".to_owned(),
            inbound_secret: "inbound-secret-token-456".to_owned(),
            request_timeout_secs: 5,
        }
    }

    #[derive(Clone, Default)]
    struct Captured {
        authorization: Option<String>,
        content_type: Option<String>,
        body: Option<Value>,
    }

    async fn spawn_mock(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    fn bot() -> OwnedUserId {
        UserId::parse("@bot_123:example.org").unwrap().to_owned()
    }

    fn room() -> OwnedRoomId {
        RoomId::parse("!room:example.org").unwrap().to_owned()
    }

    #[test]
    fn disabled_or_invalid_config_returns_error() {
        let mut cfg = E2eeBridgeConfig::default();
        assert!(matches!(BridgeClient::from_config(&cfg), Err(BridgeError::Disabled)));

        cfg.enabled = true;
        assert!(matches!(
            BridgeClient::from_config(&cfg),
            Err(BridgeError::Misconfigured(_))
        ));

        // 全空配置会合并报告多项错误，且不包含任何密钥
        cfg.base_url = String::new();
        let error = BridgeClient::from_config(&cfg).unwrap_err();
        let message = error.user_message();
        assert!(message.contains("base_url"));
        assert!(message.contains("outbound_token"));
        assert!(message.contains("inbound_secret"));
    }

    #[test]
    fn client_debug_redacts_token() {
        let cfg = test_config("http://127.0.0.1:29318".to_owned());
        let client = BridgeClient::from_config(&cfg).unwrap();
        let debug = format!("{client:?}");
        assert!(!debug.contains("outbound-secret-token-123"));
        assert!(debug.contains("redacted"));
        assert_eq!(client.timeout, Duration::from_secs(5));
        // 运行时使用配置原值，不做 trim
        assert_eq!(client.outbound_token, cfg.outbound_token);
    }

    #[test]
    fn timeout_uses_at_least_one_second() {
        let mut cfg = test_config("http://127.0.0.1:29318".to_owned());
        cfg.request_timeout_secs = 0;
        let client = BridgeClient::from_config(&cfg).unwrap();
        assert_eq!(client.timeout, Duration::from_secs(1));
    }

    #[tokio::test]
    async fn send_event_sends_bearer_header_and_json_fields() {
        let captured = Arc::new(StdMutex::new(Captured::default()));

        async fn handler(
            State(captured): State<Arc<StdMutex<Captured>>>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            {
                let mut captured = captured.lock().unwrap();
                captured.authorization = headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                captured.content_type = headers
                    .get("content-type")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                captured.body = Some(body);
            }
            Json(json!({
                "event_id": "$sent:example.org",
                "origin_server_ts": 1_700_000_000_123u64
            }))
        }

        let app = Router::new()
            .route("/v1/send", post(handler))
            .with_state(Arc::clone(&captured));
        let base_url = spawn_mock(app).await;
        let client = BridgeClient::from_config(&test_config(base_url)).unwrap();

        let content = json!({"msgtype": "m.text", "body": "hello"});
        let response = client
            .send_event(&bot(), &room(), "m.room.message", &content, Some("idem-1"))
            .await
            .unwrap();

        assert_eq!(response.event_id.as_str(), "$sent:example.org");
        assert_eq!(response.origin_server_ts, 1_700_000_000_123);

        let captured = captured.lock().unwrap();
        assert_eq!(
            captured.authorization.as_deref(),
            Some("Bearer outbound-secret-token-123")
        );
        assert_eq!(captured.content_type.as_deref(), Some("application/json"));
        let sent = captured.body.as_ref().unwrap();
        assert_eq!(sent["bot_user_id"], "@bot_123:example.org");
        assert_eq!(sent["room_id"], "!room:example.org");
        assert_eq!(sent["event_type"], "m.room.message");
        assert_eq!(sent["content"], content);
        assert_eq!(sent["idempotency_key"], "idem-1");
    }

    #[tokio::test]
    async fn send_event_omits_absent_idempotency_key() {
        let captured = Arc::new(StdMutex::new(Captured::default()));

        async fn handler(
            State(captured): State<Arc<StdMutex<Captured>>>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            captured.lock().unwrap().body = Some(body);
            Json(json!({
                "event_id": "$sent:example.org",
                "origin_server_ts": 1000
            }))
        }

        let app = Router::new()
            .route("/v1/send", post(handler))
            .with_state(Arc::clone(&captured));
        let base_url = spawn_mock(app).await;
        let client = BridgeClient::from_config(&test_config(base_url)).unwrap();

        client
            .send_event(&bot(), &room(), "m.room.message", &json!({}), None)
            .await
            .unwrap();
        let captured = captured.lock().unwrap();
        assert!(captured.body.as_ref().unwrap().get("idempotency_key").is_none());
    }

    #[tokio::test]
    async fn upstream_error_is_parsed_without_leaking_secrets() {
        async fn handler() -> (StatusCode, Json<Value>) {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": {"message": "bad token"}})),
            )
        }

        let app = Router::new().route("/v1/send", post(handler));
        let base_url = spawn_mock(app).await;
        let client = BridgeClient::from_config(&test_config(base_url)).unwrap();

        let error = client
            .send_event(&bot(), &room(), "m.room.message", &json!({}), None)
            .await
            .unwrap_err();
        match &error {
            BridgeError::Upstream { status, message } => {
                assert_eq!(*status, 401);
                assert_eq!(message, "bad token");
            }
            other => panic!("期望 Upstream 错误，实际为 {other:?}"),
        }
        let rendered = format!("{error} {error:?}");
        assert!(!rendered.contains("outbound-secret-token-123"));
        assert!(!rendered.contains("inbound-secret-token-456"));
    }

    #[tokio::test]
    async fn invalid_response_is_reported() {
        async fn handler() -> Json<Value> {
            Json(json!({"unexpected": true}))
        }

        let app = Router::new().route("/v1/send", post(handler));
        let base_url = spawn_mock(app).await;
        let client = BridgeClient::from_config(&test_config(base_url)).unwrap();

        let error = client
            .send_event(&bot(), &room(), "m.room.message", &json!({}), None)
            .await
            .unwrap_err();
        assert!(matches!(error, BridgeError::InvalidResponse(_)));
        assert!(!error.user_message().contains("outbound-secret-token-123"));
    }

    #[tokio::test]
    async fn network_error_does_not_leak_token() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let client =
            BridgeClient::from_config(&test_config(format!("http://{addr}"))).unwrap();
        let error = client
            .send_event(&bot(), &room(), "m.room.message", &json!({}), None)
            .await
            .unwrap_err();
        assert!(matches!(error, BridgeError::Network(_)));
        assert!(!error.user_message().contains("outbound-secret-token-123"));
    }

    #[tokio::test]
    async fn redirects_are_not_followed() {
        async fn handler() -> impl axum::response::IntoResponse {
            (
                StatusCode::FOUND,
                [(http::header::LOCATION, "http://127.0.0.1:1/elsewhere")],
                "redirect",
            )
        }

        let app = Router::new().route("/v1/send", post(handler));
        let base_url = spawn_mock(app).await;
        let client = BridgeClient::from_config(&test_config(base_url)).unwrap();

        let error = client
            .send_event(&bot(), &room(), "m.room.message", &json!({}), None)
            .await
            .unwrap_err();
        match error {
            BridgeError::Upstream { status, .. } => assert_eq!(status, 302),
            other => panic!("期望不跟随重定向并返回 Upstream 302，实际为 {other:?}"),
        }
    }

    #[tokio::test]
    async fn timeout_is_reported_as_network_error() {
        async fn handler() -> Json<Value> {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            Json(json!({"event_id": "$late:example.org", "origin_server_ts": 1}))
        }

        let app = Router::new().route("/v1/send", post(handler));
        let base_url = spawn_mock(app).await;
        let mut cfg = test_config(base_url);
        cfg.request_timeout_secs = 1;
        let client = BridgeClient::from_config(&cfg).unwrap();

        let error = client
            .send_event(&bot(), &room(), "m.room.message", &json!({}), None)
            .await
            .unwrap_err();
        match error {
            BridgeError::Network(message) => assert!(message.contains("超时"), "{message}"),
            other => panic!("期望超时 Network 错误，实际为 {other:?}"),
        }
    }

    #[test]
    fn callback_request_deserializes_flattened_event() {
        let request: BridgeCallbackRequest = serde_json::from_value(json!({
            "bot_user_id": "@bot_123:example.org",
            "room_id": "!room:example.org",
            "event_id": "$event:example.org",
            "sender": "@alice:example.org",
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "hi"},
            "origin_server_ts": 1234,
            "unsigned": {}
        }))
        .unwrap();
        assert_eq!(request.bot_user_id.as_str(), "@bot_123:example.org");
        assert_eq!(request.event.event_id.as_str(), "$event:example.org");
        assert_eq!(request.event.event_type, "m.room.message");
        assert_eq!(request.event.content["body"], "hi");
        assert_eq!(request.event.origin_server_ts, 1234);
        assert_eq!(request.event.unsigned, json!({}));

        // 缺少 unsigned 时默认为空对象；缺少必需字段应失败
        let request: BridgeCallbackRequest = serde_json::from_value(json!({
            "bot_user_id": "@bot_123:example.org",
            "room_id": "!room:example.org",
            "event_id": "$event:example.org",
            "sender": "@alice:example.org",
            "type": "m.room.message",
            "content": null
        }))
        .unwrap();
        assert_eq!(request.event.unsigned, json!({}));
        assert_eq!(request.event.origin_server_ts, 0);

        assert!(serde_json::from_value::<BridgeCallbackRequest>(json!({
            "room_id": "!room:example.org",
            "event_id": "$event:example.org",
            "sender": "@alice:example.org",
            "type": "m.room.message",
            "content": {}
        }))
        .is_err());
    }

    #[test]
    fn bounded_dedup_evicts_oldest_entries() {
        let mut dedup = BoundedEventDedup::new(2);
        let first = EventId::parse("$e1:example.org").unwrap().to_owned();
        let second = EventId::parse("$e2:example.org").unwrap().to_owned();
        let third = EventId::parse("$e3:example.org").unwrap().to_owned();

        assert!(!dedup.contains(&first));
        dedup.insert(first.clone());
        dedup.insert(second.clone());
        assert_eq!(dedup.len(), 2);
        dedup.insert(third.clone());
        assert_eq!(dedup.len(), 2);
        assert!(!dedup.contains(&first));
        assert!(dedup.contains(&second));
        assert!(dedup.contains(&third));

        // 重复插入不增加长度，也不刷新淘汰顺序（e2 仍是最旧，会被 e4 淘汰）
        dedup.insert(second.clone());
        let fourth = EventId::parse("$e4:example.org").unwrap().to_owned();
        dedup.insert(fourth.clone());
        assert!(!dedup.contains(&second));
        assert!(dedup.contains(&third));
        assert!(dedup.contains(&fourth));

        // 容量为 0 时不做记录
        let mut zero = BoundedEventDedup::new(0);
        zero.insert(first.clone());
        assert_eq!(zero.len(), 0);
        assert!(!zero.contains(&first));
    }
}
