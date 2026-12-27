//! E2EE 桥接服务回调端点：`POST /_neboer/e2ee-bridge/event`。
//!
//! 安全边界：
//! - 使用共享密钥 `X-E2EE-Bridge-Secret` 常量时间校验（与用户 token 无关）；
//! - 仅当 `[global.e2ee_bridge]` 已启用且配置有效时可用；
//! - 请求体上限 1 MiB；
//! - 必须按 `event_id` 查到原始 `m.room.encrypted` PDU，且 room_id/sender 一致；
//! - v1 事件类型白名单仅 `m.room.message`；明文房间/明文原始事件返回 200 ignored；
//! - 日志不输出明文 content、密钥或令牌。

use axum::{
    body::{Body, Bytes},
    extract::{Request, rejection::BytesRejection},
    middleware::Next,
    response::Response,
};
use conduit_config::E2eeBridgeConfig;
use http::{HeaderMap, StatusCode, header};
use ruma::{EventId, RoomId, UserId, events::TimelineEventType};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tracing::{info, warn};

use crate::{
    service::{
        e2ee_bridge::{
            BridgeCallbackRequest, DecryptedEvent, PushOutcome, QueueFull,
            TargetedDecryptedEvent,
        },
        onebot::classify,
    },
    services,
};

/// 回调请求体上限：1 MiB。
pub const E2EE_BRIDGE_BODY_LIMIT: usize = 1024 * 1024;

/// 回调共享密钥请求头名称（小写，按 HTTP 头不区分大小写查找）。
pub const E2EE_BRIDGE_SECRET_HEADER: &str = "x-e2ee-bridge-secret";

/// 回调端点使用的 v1 事件类型白名单。
const ALLOWED_EVENT_TYPE: &str = "m.room.message";

// ---------- 统一 HTTP 错误 ----------

#[derive(Debug, Clone, PartialEq, Eq)]
struct BridgeHttpError {
    status: StatusCode,
    message: &'static str,
}

impl BridgeHttpError {
    fn not_found() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: "Not Found",
        }
    }

    fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: "Unauthorized",
        }
    }

    fn bad_request(message: &'static str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message,
        }
    }

    fn too_large() -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            message: "Request body is too large",
        }
    }

    fn queue_full() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "Event queue is full",
        }
    }

    fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Internal server error",
        }
    }

    fn into_response(self) -> Response {
        #[derive(Serialize)]
        struct ErrorBody {
            error: &'static str,
        }
        let body = serde_json::to_vec(&ErrorBody {
            error: self.message,
        })
        .expect("JSON 响应序列化不应失败");
        Response::builder()
            .status(self.status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("响应头均为静态合法值")
    }
}

#[derive(Serialize)]
struct StatusResponse {
    status: &'static str,
}

/// 构造 200 `{"status":"..."}` 响应。
fn status_response(status: &'static str) -> Response {
    let body = serde_json::to_vec(&StatusResponse { status })
        .expect("JSON 响应序列化不应失败");
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .expect("响应头均为静态合法值")
}

// ---------- 鉴权与请求体 ----------

/// 常量时间比较两个字节串（先做 SHA-256，避免长度差异影响比较时间）。
fn constant_time_eq(expected: &[u8], provided: &[u8]) -> bool {
    let expected_hash = Sha256::digest(expected);
    let provided_hash = Sha256::digest(provided);
    bool::from(expected_hash.as_slice().ct_eq(provided_hash.as_slice()))
}

/// 校验回调共享密钥；配置未启用/无效返回 404，缺失或不匹配返回 401。
fn verify_callback_secret(
    cfg: &E2eeBridgeConfig,
    headers: &HeaderMap,
) -> Result<(), BridgeHttpError> {
    if !cfg.enabled || cfg.config_error().is_some() {
        return Err(BridgeHttpError::not_found());
    }

    let Some(header_value) = headers.get(E2EE_BRIDGE_SECRET_HEADER) else {
        return Err(BridgeHttpError::unauthorized());
    };
    let Ok(provided) = header_value.to_str() else {
        return Err(BridgeHttpError::unauthorized());
    };

    if provided.is_empty() || !constant_time_eq(cfg.inbound_secret.as_bytes(), provided.as_bytes())
    {
        return Err(BridgeHttpError::unauthorized());
    }

    Ok(())
}

/// 回调鉴权中间件：请求体解析前执行。
pub async fn e2ee_bridge_guard(req: Request, next: Next) -> Response {
    let result = verify_callback_secret(&services().globals.config.e2ee_bridge, req.headers());
    match result {
        Ok(()) => next.run(req).await,
        Err(error) => error.into_response(),
    }
}

/// 读取请求体并强制 1 MiB 上限。
fn read_callback_body(body: Result<Bytes, BytesRejection>) -> Result<Bytes, BridgeHttpError> {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(rejection) => {
            return Err(if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                BridgeHttpError::too_large()
            } else {
                BridgeHttpError::bad_request("Failed to read request body")
            });
        }
    };
    // 兜底检查：即使集成阶段没有挂 DefaultBodyLimit，也强制 1 MiB 上限
    if bytes.len() > E2EE_BRIDGE_BODY_LIMIT {
        return Err(BridgeHttpError::too_large());
    }
    Ok(bytes)
}

/// 解析回调 JSON；格式错误或缺少必需字段统一返回 400。
fn parse_callback_body(bytes: &[u8]) -> Result<BridgeCallbackRequest, BridgeHttpError> {
    serde_json::from_slice::<BridgeCallbackRequest>(bytes)
        .map_err(|_| BridgeHttpError::bad_request("Invalid JSON body"))
}

// ---------- 事件真实性校验 ----------

/// 原始 PDU 与回调事件的比对结果（纯函数，便于单测）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceCheck {
    /// 原始 PDU 是加密事件且 room/sender 一致，可继续处理。
    Process,
    /// 原始事件是明文事件，按双保险策略忽略。
    IgnorePlaintext,
    /// 原始 PDU 与回调字段不一致。
    Mismatch,
}

/// 校验回调事件与按 event_id 查到的原始 PDU 是否匹配。
#[allow(clippy::too_many_arguments)]
fn verify_event_against_pdu(
    event_id: &EventId,
    room_id: &RoomId,
    sender: &UserId,
    pdu_event_id: &EventId,
    pdu_kind: &TimelineEventType,
    pdu_room_id: Option<&RoomId>,
    pdu_sender: &UserId,
) -> SourceCheck {
    if pdu_event_id != event_id {
        return SourceCheck::Mismatch;
    }
    if pdu_kind != &TimelineEventType::RoomEncrypted {
        // 原始事件是明文（例如普通 m.room.message）或其它非加密事件：忽略
        return SourceCheck::IgnorePlaintext;
    }
    if pdu_room_id != Some(room_id) || pdu_sender != sender {
        return SourceCheck::Mismatch;
    }
    SourceCheck::Process
}

// ---------- 端点 handler ----------

/// `POST /_neboer/e2ee-bridge/event`
///
/// 路由层必须先经过 [`e2ee_bridge_guard`] 与 `DefaultBodyLimit::max(E2EE_BRIDGE_BODY_LIMIT)`。
pub async fn e2ee_bridge_event_route(body: Result<Bytes, BytesRejection>) -> Response {
    let bytes = match read_callback_body(body) {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let request = match parse_callback_body(&bytes) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };

    match process_callback(request).await {
        Ok(status) => status_response(status),
        Err(error) => error.into_response(),
    }
}

/// 校验回调事件字段（纯函数）：v1 仅允许 `m.room.message` 且 `content` 必须是 JSON 对象。
fn validate_callback_event(event: &DecryptedEvent) -> Result<(), BridgeHttpError> {
    if event.event_type != ALLOWED_EVENT_TYPE {
        return Err(BridgeHttpError::bad_request("Unsupported event type"));
    }
    if !event.content.is_object() {
        return Err(BridgeHttpError::bad_request("Invalid event content"));
    }
    Ok(())
}

/// 根据 OneBot/Todo 的投递结果计算回调响应 status。
fn resolve_callback_status(onebot: PushOutcome, todo: PushOutcome) -> &'static str {
    if matches!(onebot, PushOutcome::Accepted) || matches!(todo, PushOutcome::Accepted) {
        "accepted"
    } else if matches!(onebot, PushOutcome::Duplicate) || matches!(todo, PushOutcome::Duplicate) {
        "duplicate"
    } else {
        "ignored"
    }
}

/// 处理一条已解析的回调事件；返回 200 响应的 status 文案。
async fn process_callback(
    request: BridgeCallbackRequest,
) -> Result<&'static str, BridgeHttpError> {
    let BridgeCallbackRequest { bot_user_id, event } = request;

    // v1 事件类型白名单与 content 形状校验
    validate_callback_event(&event)?;

    // bot 必须存在、启用且已加入房间
    let bot = match services().bots.get_bot_by_user(&bot_user_id) {
        Ok(Some(bot)) if bot.enabled => bot,
        Ok(_) => return Err(BridgeHttpError::bad_request("Unknown or disabled bot")),
        Err(error) => {
            let error_kind = std::mem::discriminant(&error);
            warn!(?error_kind, "E2EE bridge callback failed to load bot record");
            return Err(BridgeHttpError::internal());
        }
    };
    if !classify::is_joined(&bot.user_id, &event.room_id).unwrap_or(false) {
        return Err(BridgeHttpError::bad_request("Bot is not joined to the room"));
    }

    // 明文房间事件双保险：直接忽略
    if !classify::is_encrypted_room(&event.room_id) {
        return Ok("ignored");
    }

    // 按 event_id 查原始 PDU：必须存在且为 m.room.encrypted，room/sender 一致
    let pdu = match services().rooms.timeline.get_pdu(&event.event_id) {
        Ok(Some(pdu)) => pdu,
        Ok(None) => return Err(BridgeHttpError::bad_request("Unknown event")),
        Err(error) => {
            let error_kind = std::mem::discriminant(&error);
            warn!(
                app_id = %bot.app_id,
                ?error_kind,
                "E2EE bridge callback failed to load source PDU"
            );
            return Err(BridgeHttpError::internal());
        }
    };
    match verify_event_against_pdu(
        &event.event_id,
        &event.room_id,
        &event.sender,
        &pdu.event_id,
        &pdu.kind,
        pdu.room_id.as_deref(),
        &pdu.sender,
    ) {
        SourceCheck::Process => {}
        SourceCheck::IgnorePlaintext => return Ok("ignored"),
        SourceCheck::Mismatch => {
            return Err(BridgeHttpError::bad_request("Event does not match source PDU"));
        }
    }

    // unsigned 为 null 时规范化为空对象
    let mut decrypted: DecryptedEvent = event;
    if decrypted.unsigned.is_null() {
        decrypted.unsigned = json!({});
    }
    let event_id = decrypted.event_id.to_string();
    let room_id = decrypted.room_id.to_string();

    // 携带目标 bot_user_id 分别投递 OneBot 与 Todo：
    // - OneBot 只投递给匹配该 bot 的连接/环形缓冲，去重键为 event_id + bot_user_id；
    // - Todo 仅接受配置 Todo bot 的回调，其他 bot 返回 Ignored 且不进入去重表；
    // - 队列满返回 503 让 bridge 重试。
    let targeted = TargetedDecryptedEvent {
        bot_user_id,
        event: decrypted,
    };
    let onebot_outcome = match services().onebot.try_push_decrypted(targeted.clone()) {
        Ok(outcome) => outcome,
        Err(QueueFull) => {
            warn!(
                app_id = %bot.app_id,
                event_id = %event_id,
                room_id = %room_id,
                "E2EE bridge callback: OneBot queue full"
            );
            return Err(BridgeHttpError::queue_full());
        }
    };
    let todo_outcome = match services().todo.try_push_decrypted(targeted) {
        Ok(outcome) => outcome,
        Err(QueueFull) => {
            warn!(
                app_id = %bot.app_id,
                event_id = %event_id,
                room_id = %room_id,
                "E2EE bridge callback: Todo queue full"
            );
            return Err(BridgeHttpError::queue_full());
        }
    };

    let status = resolve_callback_status(onebot_outcome, todo_outcome);

    // 日志只记录 app_id / event_id / room_id / 结果，不含明文内容或共享密钥
    info!(
        app_id = %bot.app_id,
        event_id = %event_id,
        room_id = %room_id,
        status,
        "E2EE bridge callback processed"
    );

    Ok(status)
}

#[cfg(test)]
mod tests {
    use axum::{
        Router,
        extract::State,
        middleware::{self, Next},
        routing::post,
    };
    use ruma::UserId;
    use serde_json::{Value, json};

    use super::*;

    fn valid_config() -> E2eeBridgeConfig {
        E2eeBridgeConfig {
            enabled: true,
            base_url: "http://127.0.0.1:29318".to_owned(),
            outbound_token: "outbound-secret-token-123".to_owned(),
            inbound_secret: "inbound-secret-token-456".to_owned(),
            request_timeout_secs: 10,
        }
    }

    async fn read_json(response: Response) -> (StatusCode, Value) {
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("响应体应当可读取");
        let value = serde_json::from_slice(&body).expect("响应体应当是 JSON");
        (status, value)
    }

    #[test]
    fn constants_match_contract() {
        assert_eq!(E2EE_BRIDGE_BODY_LIMIT, 1024 * 1024);
        assert_eq!(E2EE_BRIDGE_SECRET_HEADER, "x-e2ee-bridge-secret");
    }

    #[test]
    fn secret_verification_handles_disabled_missing_and_wrong_values() {
        let disabled = E2eeBridgeConfig::default();
        assert_eq!(
            verify_callback_secret(&disabled, &HeaderMap::new())
                .unwrap_err()
                .status,
            StatusCode::NOT_FOUND
        );

        let mut misconfigured = valid_config();
        misconfigured.inbound_secret = String::new();
        assert_eq!(
            verify_callback_secret(&misconfigured, &HeaderMap::new())
                .unwrap_err()
                .status,
            StatusCode::NOT_FOUND
        );

        let cfg = valid_config();
        let mut headers = HeaderMap::new();
        assert_eq!(
            verify_callback_secret(&cfg, &headers).unwrap_err().status,
            StatusCode::UNAUTHORIZED
        );

        for wrong in [
            "",
            "wrong",
            "inbound-secret-token-45",
            "inbound-secret-token-4567",
            "INBOUND-SECRET-TOKEN-456",
        ] {
            headers.insert(
                E2EE_BRIDGE_SECRET_HEADER,
                wrong.parse().expect("头值应当合法"),
            );
            assert_eq!(
                verify_callback_secret(&cfg, &headers).unwrap_err().status,
                StatusCode::UNAUTHORIZED,
                "wrong={wrong:?}"
            );
        }

        headers.insert(
            E2EE_BRIDGE_SECRET_HEADER,
            "inbound-secret-token-456".parse().unwrap(),
        );
        assert!(verify_callback_secret(&cfg, &headers).is_ok());
    }

    #[tokio::test]
    async fn guard_route_returns_401_and_200_with_expected_body() {
        async fn guarded(
            State(cfg): State<E2eeBridgeConfig>,
            req: Request,
            next: Next,
        ) -> Response {
            match verify_callback_secret(&cfg, req.headers()) {
                Ok(()) => next.run(req).await,
                Err(error) => error.into_response(),
            }
        }

        async fn ok_handler() -> Response {
            status_response("accepted")
        }

        let app = Router::new()
            .route("/cb", post(ok_handler))
            .route_layer(middleware::from_fn_with_state(valid_config(), guarded));

        let response = tower::ServiceExt::oneshot(
            app.clone(),
            Request::builder()
                .method("POST")
                .uri("/cb")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        let (status, body) = read_json(response).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, json!({"error": "Unauthorized"}));

        let response = tower::ServiceExt::oneshot(
            app,
            Request::builder()
                .method("POST")
                .uri("/cb")
                .header(E2EE_BRIDGE_SECRET_HEADER, "inbound-secret-token-456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        let (status, body) = read_json(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"status": "accepted"}));
    }

    #[tokio::test]
    async fn body_limit_accepts_exact_limit_and_rejects_oversize() {
        async fn body_probe(body: Result<Bytes, BytesRejection>) -> Response {
            match read_callback_body(body) {
                Ok(bytes) => {
                    let body = serde_json::to_vec(&json!({"len": bytes.len()})).unwrap();
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body))
                        .unwrap()
                }
                Err(error) => error.into_response(),
            }
        }

        let app = Router::new()
            .route("/cb", post(body_probe))
            .layer(axum::extract::DefaultBodyLimit::max(E2EE_BRIDGE_BODY_LIMIT));

        let response = tower::ServiceExt::oneshot(
            app.clone(),
            Request::builder()
                .method("POST")
                .uri("/cb")
                .body(Body::from(vec![b'a'; E2EE_BRIDGE_BODY_LIMIT]))
                .unwrap(),
        )
        .await
        .unwrap();
        let (status, body) = read_json(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["len"], E2EE_BRIDGE_BODY_LIMIT);

        let response = tower::ServiceExt::oneshot(
            app,
            Request::builder()
                .method("POST")
                .uri("/cb")
                .body(Body::from(vec![b'a'; E2EE_BRIDGE_BODY_LIMIT + 1]))
                .unwrap(),
        )
        .await
        .unwrap();
        let (status, body) = read_json(response).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body, json!({"error": "Request body is too large"}));
    }

    #[test]
    fn parse_callback_body_validates_required_fields() {
        let valid = json!({
            "bot_user_id": "@bot_123:example.org",
            "room_id": "!room:example.org",
            "event_id": "$event:example.org",
            "sender": "@alice:example.org",
            "type": "m.room.message",
            "content": {"msgtype": "m.text", "body": "hello"},
            "origin_server_ts": 123456,
            "unsigned": {}
        });
        let parsed = parse_callback_body(&serde_json::to_vec(&valid).unwrap()).unwrap();
        assert_eq!(parsed.bot_user_id.as_str(), "@bot_123:example.org");
        assert_eq!(parsed.event.room_id.as_str(), "!room:example.org");
        assert_eq!(parsed.event.event_id.as_str(), "$event:example.org");
        assert_eq!(parsed.event.sender.as_str(), "@alice:example.org");
        assert_eq!(parsed.event.event_type, "m.room.message");

        for bad in [
            b"not json".as_slice(),
            b"[]",
            br#"{"bot_user_id":"@bot_123:example.org"}"#,
            br#"{"bot_user_id":"@bot_123:example.org","room_id":"!r:example.org","event_id":"$e:example.org","sender":"@a:example.org","type":"m.room.message"}"#,
        ] {
            let error = parse_callback_body(bad).unwrap_err();
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert_eq!(error.message, "Invalid JSON body");
        }
    }

    #[test]
    fn validate_callback_event_enforces_type_whitelist_and_object_content() {
        let make = |kind: &str, content: Value| DecryptedEvent {
            room_id: RoomId::parse("!room:example.org").unwrap().to_owned(),
            event_id: EventId::parse("$event:example.org").unwrap().to_owned(),
            sender: UserId::parse("@alice:example.org").unwrap().to_owned(),
            event_type: kind.to_owned(),
            content,
            origin_server_ts: 1,
            unsigned: json!({}),
        };

        assert!(validate_callback_event(&make(
            "m.room.message",
            json!({"msgtype": "m.text", "body": "hi"})
        ))
        .is_ok());

        for (kind, content) in [
            ("m.room.encrypted", json!({"algorithm": "m.megolm.v1.aes-sha2"})),
            ("m.room.member", json!({"membership": "join"})),
            ("m.room.message", json!("not an object")),
            ("m.room.message", json!([1, 2, 3])),
            ("m.room.message", Value::Null),
        ] {
            let error = validate_callback_event(&make(kind, content)).unwrap_err();
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
        }
    }

    #[test]
    fn source_check_accepts_encrypted_match_and_ignores_plaintext() {
        let event_id = EventId::parse("$event:example.org").unwrap().to_owned();
        let room_id = RoomId::parse("!room:example.org").unwrap().to_owned();
        let sender = UserId::parse("@alice:example.org").unwrap().to_owned();

        assert_eq!(
            verify_event_against_pdu(
                &event_id,
                &room_id,
                &sender,
                &event_id,
                &TimelineEventType::RoomEncrypted,
                Some(&room_id),
                &sender,
            ),
            SourceCheck::Process
        );

        // 原始明文事件：忽略
        assert_eq!(
            verify_event_against_pdu(
                &event_id,
                &room_id,
                &sender,
                &event_id,
                &TimelineEventType::RoomMessage,
                Some(&room_id),
                &sender,
            ),
            SourceCheck::IgnorePlaintext
        );

        // room 不一致
        let other_room = RoomId::parse("!other:example.org").unwrap().to_owned();
        assert_eq!(
            verify_event_against_pdu(
                &event_id,
                &room_id,
                &sender,
                &event_id,
                &TimelineEventType::RoomEncrypted,
                Some(&other_room),
                &sender,
            ),
            SourceCheck::Mismatch
        );

        // sender 不一致
        let other_sender = UserId::parse("@bob:example.org").unwrap().to_owned();
        assert_eq!(
            verify_event_against_pdu(
                &event_id,
                &room_id,
                &sender,
                &event_id,
                &TimelineEventType::RoomEncrypted,
                Some(&room_id),
                &other_sender,
            ),
            SourceCheck::Mismatch
        );

        // 缺少 room_id
        assert_eq!(
            verify_event_against_pdu(
                &event_id,
                &room_id,
                &sender,
                &event_id,
                &TimelineEventType::RoomEncrypted,
                None,
                &sender,
            ),
            SourceCheck::Mismatch
        );
    }

    #[tokio::test]
    async fn status_and_error_response_shapes() {
        for status in ["accepted", "duplicate", "ignored"] {
            let response = status_response(status);
            let (code, body) = read_json(response).await;
            assert_eq!(code, StatusCode::OK);
            assert_eq!(body, json!({"status": status}));
        }

        let (code, body) = read_json(BridgeHttpError::queue_full().into_response()).await;
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, json!({"error": "Event queue is full"}));

        let (code, body) = read_json(BridgeHttpError::not_found().into_response()).await;
        assert_eq!(code, StatusCode::NOT_FOUND);
        assert_eq!(body, json!({"error": "Not Found"}));
    }

    #[test]
    fn callback_status_distinguishes_accepted_duplicate_and_ignored() {
        use PushOutcome::{Accepted, Duplicate, Ignored, Inactive};

        assert_eq!(resolve_callback_status(Accepted, Inactive), "accepted");
        assert_eq!(resolve_callback_status(Ignored, Accepted), "accepted");
        assert_eq!(resolve_callback_status(Duplicate, Ignored), "duplicate");
        assert_eq!(resolve_callback_status(Duplicate, Duplicate), "duplicate");
        assert_eq!(resolve_callback_status(Ignored, Inactive), "ignored");
        assert_eq!(resolve_callback_status(Inactive, Inactive), "ignored");
    }
}
