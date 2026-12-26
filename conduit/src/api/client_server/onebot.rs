//! OneBot V12 HTTP/WebSocket 接入层：WS 握手鉴权、会话循环与签名文件下载。
//!
//! 路由注册由 `main.rs` 统一完成；本模块只提供 handler、纯辅助函数与单元测试。
//! 安全约定：日志仅记录 app_id、peer IP 与连接结果，绝不记录 api_key、
//! Authorization、原始查询串、消息正文或下载令牌原文。

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    body::Body,
    extract::{
        ConnectInfo, Path, RawQuery,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, HeaderValue, StatusCode, header};
use ruma::http_headers::{ContentDisposition, ContentDispositionType};
use serde_json::Value;
use tokio::sync::{Semaphore, mpsc, watch};
use tracing::{debug, error, info, warn};

use crate::{
    service::{
        bots::{BotRecord, verify_bot_credentials},
        onebot::{
            actions::{ActionContext, handle_action},
            connection::{self, ConnectionRegistry, MAX_CONNECTIONS_PER_BOT},
            files, handshake,
            protocol::{self, OneBotError},
        },
    },
    services,
};

/// WebSocket 入站单条消息最大字节数：8 MiB（覆盖分片上传请求）。
const MAX_WS_MESSAGE_SIZE: usize = 8 * 1024 * 1024;
/// WebSocket 单帧最大字节数：8 MiB。
const MAX_WS_FRAME_SIZE: usize = 8 * 1024 * 1024;
/// WebSocket 写缓冲大小：64 KiB。
const WS_WRITE_BUFFER_SIZE: usize = 64 * 1024;
/// 心跳间隔。
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// 心跳事件 `interval` 字段（到下次心跳的毫秒数）。
const HEARTBEAT_INTERVAL_MS: i64 = 30_000;
/// 单次动作执行超时。
const ACTION_TIMEOUT: Duration = Duration::from_secs(60);
/// 单条出站消息写超时；超时视为慢客户端并断开。
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// 退出时发送关闭帧的超时。
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
/// 单连接最大并发动作数。
const MAX_CONCURRENT_ACTIONS: usize = 16;

/// 默认媒体类型（媒体元数据缺失或非法时使用）。
const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";

// ---------- 通用 HTTP 错误响应 ----------

/// 构造固定文案的通用 JSON 错误响应，不包含任何内部原因。
fn json_error_response(status: StatusCode, message: &'static str) -> Response {
    let body = format!("{{\"error\":\"{message}\"}}");
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| status.into_response())
}

/// 401 Unauthorized 通用响应。
fn unauthorized_response() -> Response {
    json_error_response(StatusCode::UNAUTHORIZED, "Unauthorized")
}

/// 429 Too Many Requests 通用响应。
fn too_many_requests_response() -> Response {
    json_error_response(StatusCode::TOO_MANY_REQUESTS, "Too Many Requests")
}

/// 404 Not Found 通用响应。
fn not_found_response() -> Response {
    json_error_response(StatusCode::NOT_FOUND, "Not Found")
}

/// 403 Forbidden 通用响应。
fn forbidden_response() -> Response {
    json_error_response(StatusCode::FORBIDDEN, "Forbidden")
}

// ---------- 纯辅助函数 ----------

/// 构造握手成功后立即入队的两个事件（`meta.connect` 必须排在第一位）。
fn opening_events(bot_user_id: &str) -> Option<(String, String)> {
    let connect = protocol::meta_connect_event(protocol::get_version_payload());
    let status = protocol::meta_status_update_event(protocol::get_status_payload(bot_user_id, true));
    Some((
        serde_json::to_string(&connect).ok()?,
        serde_json::to_string(&status).ok()?,
    ))
}

/// 构造 `Content-Disposition: attachment` 头值。
///
/// 使用 ruma 的序列化逻辑：ASCII 文件名会去除控制字符并转义引号/反斜杠，
/// 非 ASCII 文件名使用 RFC 8187 编码，避免响应头注入。
fn content_disposition_value(filename: &str) -> HeaderValue {
    let name = if filename.is_empty() {
        "file"
    } else {
        filename
    };
    let value = ContentDisposition::new(ContentDispositionType::Attachment)
        .with_filename(Some(name.to_owned()))
        .to_string();
    HeaderValue::from_str(&value).unwrap_or_else(|_| {
        // 理论上不会失败：上面的序列化结果保证为合法可见 ASCII
        HeaderValue::from_static("attachment; filename=\"file\"")
    })
}

/// 构造文件下载成功响应（不含任何依赖全局状态的分支）。
fn build_file_download_response(
    bytes: Vec<u8>,
    content_type: Option<&str>,
    filename: &str,
) -> Response {
    let content_type = content_type
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .and_then(|value| HeaderValue::from_str(value).ok())
        .unwrap_or_else(|| HeaderValue::from_static(DEFAULT_CONTENT_TYPE));

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_DISPOSITION, content_disposition_value(filename))
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// 序列化 OneBot 响应并尝试非阻塞入队；入队失败时请求会话关闭慢连接。
fn enqueue_response(tx: &mpsc::Sender<String>, close_tx: &watch::Sender<bool>, response: &Value) {
    let Ok(text) = serde_json::to_string(response) else {
        return;
    };
    if tx.try_send(text).is_err() {
        // 队列已满或接收端关闭：通知会话循环退出，由慢客户端断开流程清理
        let _ = close_tx.send(true);
    }
}

// ---------- 连接注销守卫 ----------

/// 连接注销守卫：会话退出（含提前返回或 panic 展开）时自动从注册表移除连接。
struct ConnectionGuard {
    registry: Arc<ConnectionRegistry>,
    app_id: String,
    id: u64,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.registry.unregister(&self.app_id, self.id);
    }
}

// ---------- WebSocket 握手鉴权 ----------

/// OneBot V12 正向 WebSocket 路由 handler。
///
/// 在升级为 WebSocket 之前完成限流、凭据提取、bot 凭据校验和连接数检查；
/// 升级后由 [`run_session`] 运行会话循环。
pub async fn onebot_ws_route(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
) -> Response {
    let peer_ip = peer.ip().to_string();

    // 1. 握手失败限流检查
    if services()
        .onebot
        .state
        .auth_limiter
        .is_limited(&peer_ip, Instant::now())
    {
        warn!(peer_ip = %peer_ip, "OneBot WebSocket handshake rejected: rate limited");
        return too_many_requests_response();
    }

    // 2. 提取凭据（不记录原始查询串与 Authorization）
    let query = handshake::parse_query(raw_query.as_deref());
    let credentials = match handshake::extract_credentials(&headers, &query) {
        Ok(credentials) => credentials,
        Err(_) => {
            services()
                .onebot
                .state
                .auth_limiter
                .record_failure(&peer_ip, Instant::now());
            warn!(
                peer_ip = %peer_ip,
                "OneBot WebSocket handshake rejected: missing or invalid credentials"
            );
            return unauthorized_response();
        }
    };

    // 3. 校验 bot 凭据；仅 Ok(Some(bot)) 且 enabled 才通过
    let app_id = credentials.app_id.clone();
    let bot = match verify_bot_credentials(&credentials.app_id, &credentials.api_key) {
        Ok(Some(bot)) if bot.enabled => bot,
        Ok(Some(_)) => {
            services()
                .onebot
                .state
                .auth_limiter
                .record_failure(&peer_ip, Instant::now());
            warn!(
                app_id = %app_id,
                peer_ip = %peer_ip,
                "OneBot WebSocket handshake rejected: bot disabled"
            );
            return unauthorized_response();
        }
        Ok(None) => {
            services()
                .onebot
                .state
                .auth_limiter
                .record_failure(&peer_ip, Instant::now());
            warn!(
                app_id = %app_id,
                peer_ip = %peer_ip,
                "OneBot WebSocket handshake rejected: authentication failed"
            );
            return unauthorized_response();
        }
        Err(error) => {
            services()
                .onebot
                .state
                .auth_limiter
                .record_failure(&peer_ip, Instant::now());
            // 内部错误仅按判别式记录，不泄露错误消息或凭据
            let error_kind = std::mem::discriminant(&error);
            error!(
                app_id = %app_id,
                peer_ip = %peer_ip,
                ?error_kind,
                "OneBot WebSocket handshake failed: internal error"
            );
            return unauthorized_response();
        }
    };

    let app_id = bot.app_id.clone();
    services()
        .onebot
        .state
        .auth_limiter
        .record_success(&peer_ip);

    // 4. 升级前检查每 bot 连接数上限
    if services()
        .onebot
        .registry
        .connection_count(&app_id)
        >= MAX_CONNECTIONS_PER_BOT
    {
        warn!(
            app_id = %app_id,
            peer_ip = %peer_ip,
            "OneBot WebSocket connection rejected: too many connections"
        );
        return too_many_requests_response();
    }

    // 5. 构造公开基础 URL（供上传/下载链接使用）
    let base_url = handshake::build_public_base_url(
        &headers,
        services().globals.config.tls.is_some(),
        services().globals.server_name().as_str(),
        services().globals.config.port,
    );

    info!(
        app_id = %app_id,
        peer_ip = %peer_ip,
        "OneBot WebSocket connection accepted"
    );

    ws.max_message_size(MAX_WS_MESSAGE_SIZE)
        .max_frame_size(MAX_WS_FRAME_SIZE)
        .write_buffer_size(WS_WRITE_BUFFER_SIZE)
        .on_upgrade(move |socket| async move {
            run_session(socket, bot, app_id, base_url).await;
        })
        .into_response()
}

// ---------- WebSocket 会话循环 ----------

/// 运行单条 OneBot WebSocket 会话，直到客户端关闭、写失败或收到断开信号。
async fn run_session(socket: WebSocket, bot: BotRecord, app_id: String, base_url: String) {
    let (tx, mut outbound_rx) = mpsc::channel::<String>(connection::OUTBOUND_QUEUE_CAPACITY);
    let (close_tx, mut close_rx) = watch::channel(false);

    // 必须在注册连接之前入队，保证 meta.connect 是本连接收到的第一个事件
    let Some((connect_text, status_text)) = opening_events(bot.user_id.as_str()) else {
        error!(app_id = %app_id, "OneBot WebSocket session aborted: opening event serialization failed");
        return;
    };
    if tx.try_send(connect_text).is_err() || tx.try_send(status_text).is_err() {
        error!(app_id = %app_id, "OneBot WebSocket session aborted: outbound queue unavailable");
        return;
    }

    let connection_id = match services()
        .onebot
        .registry
        .register(&app_id, tx.clone(), close_tx.clone())
    {
        Ok(id) => id,
        Err(connection::RegisterError::TooManyConnections) => {
            warn!(
                app_id = %app_id,
                "OneBot WebSocket connection rejected: too many connections"
            );
            // 握手检查与注册之间存在竞态，尽量发送关闭帧后返回
            let mut socket = socket;
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, socket.send(Message::Close(None))).await;
            return;
        }
    };

    // 连接注销守卫：任何退出路径都会从注册表移除该连接
    let _guard = ConnectionGuard {
        registry: Arc::clone(&services().onebot.registry),
        app_id: app_id.clone(),
        id: connection_id,
    };

    let (mut sink, mut stream) = socket.split();

    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + HEARTBEAT_INTERVAL,
        HEARTBEAT_INTERVAL,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let action_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_ACTIONS));

    debug!(app_id = %app_id, connection_id, "OneBot WebSocket session started");

    loop {
        tokio::select! {
            biased;
            _ = close_rx.changed() => {
                // 收到注册表断开信号（或发送端销毁）即退出
                break;
            }
            outbound = outbound_rx.recv() => {
                match outbound {
                    Some(text) => {
                        match tokio::time::timeout(
                            WRITE_TIMEOUT,
                            sink.send(Message::Text(text.into())),
                        )
                        .await
                        {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) => {
                                debug!(app_id = %app_id, "OneBot WebSocket write failed");
                                break;
                            }
                            Err(_) => {
                                debug!(app_id = %app_id, "OneBot WebSocket write timed out");
                                break;
                            }
                        }
                    }
                    None => break,
                }
            }
            _ = heartbeat.tick() => {
                let Some(text) = serde_json::to_string(
                    &protocol::meta_heartbeat_event(HEARTBEAT_INTERVAL_MS)
                )
                .ok()
                else {
                    break;
                };
                if tx.try_send(text).is_err() {
                    debug!(
                        app_id = %app_id,
                        "OneBot WebSocket heartbeat enqueue failed; closing slow connection"
                    );
                    break;
                }
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        match protocol::parse_action_request(text.as_str()) {
                            Ok(request) => {
                                let echo = request.echo.clone();
                                let action_tx = tx.clone();
                                let action_close_tx = close_tx.clone();
                                let context = ActionContext {
                                    app_id: app_id.clone(),
                                    bot: bot.clone(),
                                    base_url: base_url.clone(),
                                };
                                let semaphore = Arc::clone(&action_semaphore);
                                tokio::spawn(async move {
                                    run_action(
                                        context,
                                        request,
                                        echo,
                                        action_tx,
                                        action_close_tx,
                                        semaphore,
                                    )
                                    .await;
                                });
                            }
                            Err(err) => {
                                // 解析失败返回 10001，不回带 echo
                                let response = protocol::error_response(&err, None);
                                enqueue_response(&tx, &close_tx, &response);
                            }
                        }
                    }
                    Some(Ok(Message::Binary(_))) => {
                        // 不支持 MessagePack 二进制帧：返回 10001 并继续服务
                        let err = OneBotError::bad_request("不支持 MessagePack 编码");
                        let response = protocol::error_response(&err, None);
                        enqueue_response(&tx, &close_tx, &response);
                    }
                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {
                        // axum 自动响应 Ping，无需额外处理
                    }
                    Some(Ok(Message::Close(_))) => break,
                    Some(Err(_)) => {
                        // 读取错误可能包含协议细节；只记录 app_id，不记录载荷
                        debug!(app_id = %app_id, "OneBot WebSocket read error");
                        break;
                    }
                    None => break,
                }
            }
        }
    }

    // 退出时尽力在限定时间内发送关闭帧，不 panic
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, sink.send(Message::Close(None))).await;
    debug!(app_id = %app_id, connection_id, "OneBot WebSocket session ended");
}

/// 执行单个动作请求：信号量限制并发、60 秒超时，结果非阻塞回送入出站队列。
async fn run_action(
    context: ActionContext,
    request: protocol::ParsedActionRequest,
    echo: Option<String>,
    tx: mpsc::Sender<String>,
    close_tx: watch::Sender<bool>,
    semaphore: Arc<Semaphore>,
) {
    let Ok(_permit) = semaphore.acquire_owned().await else {
        return;
    };

    let response = match tokio::time::timeout(ACTION_TIMEOUT, handle_action(&context, request)).await
    {
        Ok(value) => value,
        Err(_) => protocol::error_response(
            &OneBotError::internal("动作执行超时"),
            echo.as_deref(),
        ),
    };

    enqueue_response(&tx, &close_tx, &response);
}

// ---------- 签名文件下载端点 ----------

/// OneBot V12 签名文件下载路由 handler。
///
/// 令牌必须未过期、对应 bot 仍存在且启用、当前仍有文件访问权限；
/// 任意失败均返回固定通用错误，不泄露文件是否存在或失败细节。
pub async fn onebot_file_download_route(Path(token): Path<String>) -> Response {
    let Some(grant) = services().onebot.state.download_tokens.lookup(&token) else {
        return not_found_response();
    };

    // bot 被删除或禁用后，已签发令牌立即失效
    match services().bots.get_bot(&grant.app_id) {
        Ok(Some(bot)) if bot.enabled => {}
        Ok(_) => return not_found_response(),
        Err(error) => {
            let error_kind = std::mem::discriminant(&error);
            error!(
                app_id = %grant.app_id,
                ?error_kind,
                "OneBot file download failed to load bot"
            );
            return not_found_response();
        }
    }

    if files::authorize_file_access(&grant.app_id, &grant.bot_user_id, &grant.file_id)
        .await
        .is_err()
    {
        warn!(app_id = %grant.app_id, "OneBot file download denied");
        return forbidden_response();
    }

    let media = match files::fetch_media_for_bot(&grant.bot_user_id, &grant.file_id).await {
        Ok(media) => media,
        Err(_) => {
            warn!(app_id = %grant.app_id, "OneBot file download failed to fetch media");
            return not_found_response();
        }
    };

    debug!(app_id = %grant.app_id, "OneBot file download served");

    build_file_download_response(
        media.bytes,
        media.content_type.as_deref(),
        media.filename.as_deref().unwrap_or("file"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    /// 读取响应体（测试用，限制 4 KiB）。
    async fn response_body(response: Response) -> String {
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn error_helpers_return_fixed_status_and_body() {
        let cases: [(fn() -> Response, StatusCode, &str); 4] = [
            (
                unauthorized_response,
                StatusCode::UNAUTHORIZED,
                r#"{"error":"Unauthorized"}"#,
            ),
            (
                too_many_requests_response,
                StatusCode::TOO_MANY_REQUESTS,
                r#"{"error":"Too Many Requests"}"#,
            ),
            (
                not_found_response,
                StatusCode::NOT_FOUND,
                r#"{"error":"Not Found"}"#,
            ),
            (
                forbidden_response,
                StatusCode::FORBIDDEN,
                r#"{"error":"Forbidden"}"#,
            ),
        ];

        for (build, expected_status, expected_body) in cases {
            let response = build();
            assert_eq!(response.status(), expected_status);
            assert_eq!(
                response
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .map(HeaderValue::as_bytes),
                Some(b"application/json".as_slice())
            );
            assert_eq!(response_body(response).await, expected_body);
        }
    }

    #[tokio::test]
    async fn file_download_response_sets_safe_headers_and_body() {
        let response = build_file_download_response(vec![1, 2, 3], None, "a\"b.txt");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap(),
            "application/octet-stream"
        );
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .unwrap()
                .to_str()
                .unwrap(),
            "no-store"
        );
        let disposition = response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(disposition.starts_with("attachment"));
        assert!(
            disposition.contains(r#"filename="a\"b.txt""#),
            "disposition={disposition}"
        );
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        assert_eq!(body.as_ref(), &[1u8, 2, 3]);
    }

    #[tokio::test]
    async fn file_download_sanitizes_filename_and_content_type() {
        // 非 ASCII + 控制字符：使用 RFC 8187 编码，不产生换行/头注入
        let response = build_file_download_response(
            Vec::new(),
            Some("text/plain\r\nX-Injected: 1"),
            "报告\r\nX-Evil: 1.txt",
        );
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap(),
            "application/octet-stream"
        );
        let disposition = response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(disposition.starts_with("attachment"));
        assert!(disposition.contains("filename*="), "disposition={disposition}");
        assert!(!disposition.contains('\r'));
        assert!(!disposition.contains('\n'));
        assert!(response.headers().get("x-evil").is_none());
        assert!(response.headers().get("x-injected").is_none());

        // 纯 ASCII 控制字符：控制字符被剥离，整体作为带引号文件名
        let response = build_file_download_response(
            Vec::new(),
            Some("text/plain"),
            "evil\r\nX-Evil: 1.txt",
        );
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap(),
            "text/plain"
        );
        let disposition = response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(!disposition.contains('\r'));
        assert!(!disposition.contains('\n'));
        assert!(response.headers().get("x-evil").is_none());

        // 空文件名回退为 "file"
        let response = build_file_download_response(Vec::new(), Some("  "), "");
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap(),
            "application/octet-stream"
        );
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_DISPOSITION)
                .unwrap()
                .to_str()
                .unwrap(),
            "attachment; filename=file"
        );
    }

    #[test]
    fn opening_events_start_with_meta_connect() {
        let (connect_text, status_text) = opening_events("@bot_123:example.com").unwrap();

        let connect: Value = serde_json::from_str(&connect_text).unwrap();
        assert_eq!(connect["type"], "meta");
        assert_eq!(connect["detail_type"], "connect");
        assert_eq!(connect["sub_type"], "");
        assert!(connect.get("self").is_none());
        assert_eq!(connect["version"]["impl"], protocol::IMPL_NAME);
        assert_eq!(connect["version"]["onebot_version"], protocol::ONEBOT_VERSION);
        assert!(
            connect["id"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
        );
        assert!(connect["time"].as_f64().is_some());

        let status: Value = serde_json::from_str(&status_text).unwrap();
        assert_eq!(status["type"], "meta");
        assert_eq!(status["detail_type"], "status_update");
        assert_eq!(status["sub_type"], "");
        assert_eq!(
            status["status"]["bots"][0]["self"]["user_id"],
            "@bot_123:example.com"
        );
        assert_eq!(status["status"]["bots"][0]["online"], true);
    }

    #[test]
    fn parse_failure_response_has_bad_request_without_echo() {
        // 缺少 params 字段 → 解析失败（10001）
        let err = protocol::parse_action_request(r#"{"action":"get_status"}"#).unwrap_err();
        let response = protocol::error_response(&err, None);
        assert_eq!(response["status"], "failed");
        assert_eq!(response["retcode"], 10001);
        assert_eq!(response["data"], Value::Null);
        assert!(response.get("echo").is_none());

        // 非 JSON 文本同样返回 10001 且无 echo
        let err = protocol::parse_action_request("not json").unwrap_err();
        let response = protocol::error_response(&err, None);
        assert_eq!(response["retcode"], 10001);
        assert!(response.get("echo").is_none());
    }
}
