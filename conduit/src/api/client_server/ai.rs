//! AI 翻译、AI OCR 与 AI 线程摘要的客户端 API handler。
//!
//! 本模块负责鉴权（中间件在请求体解析前执行）、启用开关检查、请求参数校验、
//! 调用 `service::ai` 的多模型回退链路，以及把错误映射为稳定的 JSON 响应。
//! 所有成功与错误响应均为 `Content-Type: application/json`，错误体格式为
//! `{"errcode":"...","error":"..."}`。

use axum::{
    body::{Body, Bytes},
    extract::{Request, rejection::BytesRejection},
    middleware::Next,
    response::Response,
};
use base64::{Engine as _, engine::general_purpose};
use conduit_config::AiConfig;
use http::{HeaderMap, StatusCode, header};
use serde::{Deserialize, Serialize};

use crate::{
    service::ai::{
        AiFallbackError, ChatBackend, ContextEntry, OpenAiCompatibleBackend, SUMMARY_MAX_CHARS,
        SUMMARY_MAX_MESSAGES, SummaryMode, SummarySegment, build_ocr_messages,
        build_summary_messages, build_summary_messages_for_mode, build_translate_messages,
        complete_meeting_summary_with_fallback, complete_summary_with_fallback,
        complete_with_fallback, trim_context, trim_summary_segments,
    },
    services,
};

/// AI 翻译接口的请求体上限（1 MiB）。
pub const AI_TRANSLATE_BODY_LIMIT: usize = 1024 * 1024;

/// AI OCR 接口的请求体上限：Base64 膨胀后的图片大小加上 JSON 包装的余量。
pub fn ai_ocr_body_limit(max_image_bytes: usize) -> usize {
    (max_image_bytes.saturating_mul(4) / 3).saturating_add(1024 * 1024)
}

/// AI 摘要接口的请求体上限（1 MiB）。
pub const AI_SUMMARIZE_BODY_LIMIT: usize = 1024 * 1024;
/// 单次摘要请求允许的最大 segments 条数（硬限制，超出返回 413）。
pub const AI_SUMMARY_MAX_SEGMENTS: usize = 500;
/// 单条 segment body 允许的最大字符数（硬限制，超出返回 413）。
///
/// 该上限不大于 `SUMMARY_MAX_CHARS`，保证裁剪后至少能保留最新一条消息。
pub const AI_SUMMARY_MAX_SEGMENT_CHARS: usize = 8_000;
/// 所有 segments body 合计允许的最大字符数（硬限制，超出返回 413）。
pub const AI_SUMMARY_MAX_TOTAL_CHARS: usize = 100_000;
/// 可选 title 最大字符数（硬限制，超出返回 413）。
pub const AI_SUMMARY_MAX_TITLE_CHARS: usize = 500;
/// 可选 language 最大字符数（硬限制，超出返回 413）。
pub const AI_SUMMARY_MAX_LANGUAGE_CHARS: usize = 64;
/// 可选 sender 最大字符数（硬限制，超出返回 413）。
pub const AI_SUMMARY_MAX_SENDER_CHARS: usize = 255;

/// 翻译请求体。
#[derive(Debug, Deserialize)]
struct TranslateRequest {
    target_language: String,
    message: TranslateMessage,
    #[serde(default)]
    context: Vec<ContextMessage>,
}

/// 待翻译消息。
#[derive(Debug, Deserialize)]
struct TranslateMessage {
    /// 事件 ID：按契约接收但不参与翻译逻辑。
    #[serde(default)]
    #[allow(dead_code)]
    event_id: Option<String>,
    /// 发送者：按契约接收，当前不参与提示词构造。
    #[serde(default)]
    #[allow(dead_code)]
    sender: Option<String>,
    body: String,
}

/// 翻译上下文中的单条历史消息。
#[derive(Debug, Deserialize)]
struct ContextMessage {
    #[serde(default)]
    sender: Option<String>,
    body: String,
}

/// 摘要请求体（`POST /_matrix/client/unstable/im.neboer.ai/summarize`）。
///
/// `mode` 支持 `"thread"`、`"room"`、`"meeting"`；`segments` 由客户端提供并视为
/// 不可信文本，服务端不读取 Matrix 房间内容、不调用 e2ee-bridge，也不接受自定义
/// system prompt。
#[derive(Debug, Deserialize)]
struct SummarizeRequest {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    language: Option<String>,
    #[serde(default)]
    title: Option<String>,
    segments: Vec<SummarySegmentRequest>,
}

/// 摘要请求中的单条消息。
#[derive(Debug, Deserialize)]
struct SummarySegmentRequest {
    #[serde(default)]
    sender: Option<String>,
    #[serde(default)]
    timestamp: Option<i64>,
    body: String,
}

/// OCR 请求体。
#[derive(Debug, Deserialize)]
struct OcrRequest {
    image: String,
    mime_type: String,
    #[serde(default)]
    languages: Vec<String>,
}

/// 标准错误响应体。
#[derive(Debug, Serialize)]
struct ErrorResponse<'a> {
    errcode: &'a str,
    error: &'a str,
}

/// 翻译成功响应体。
#[derive(Debug, Serialize)]
struct TranslateResponse {
    translation: String,
    provider: String,
    model: String,
}

/// OCR 成功响应体。
#[derive(Debug, Serialize)]
struct OcrResponse {
    text: String,
    provider: String,
    model: String,
}

/// 摘要成功响应体。
///
/// thread/room 不输出 `decisions` 字段；meeting 始终输出 `decisions`（无决定时
/// 为空数组），通过 `skip_serializing_if` 保持旧客户端字段集合不变。
#[derive(Debug, Serialize)]
struct SummarizeResponse {
    headline: String,
    overview: String,
    key_points: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    decisions: Option<Vec<String>>,
    provider: String,
    model: String,
    truncated: bool,
}

/// 本模块内部使用的 HTTP 错误描述。
#[derive(Debug, Clone, PartialEq, Eq)]
struct AiHttpError {
    status: StatusCode,
    errcode: &'static str,
    error: String,
}

impl AiHttpError {
    fn missing_token() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            errcode: "M_MISSING_TOKEN",
            error: "Missing access token".to_owned(),
        }
    }

    fn unknown_token() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            errcode: "M_UNKNOWN_TOKEN",
            error: "Unrecognized access token".to_owned(),
        }
    }

    fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            errcode: "M_UNKNOWN",
            error: "Internal server error".to_owned(),
        }
    }

    fn not_found(feature_label: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            errcode: "M_NOT_FOUND",
            error: format!("AI {feature_label} is not configured"),
        }
    }

    fn bad_json(error: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            errcode: "M_BAD_JSON",
            error: error.to_owned(),
        }
    }

    fn invalid_param(error: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            errcode: "M_INVALID_PARAM",
            error: error.to_owned(),
        }
    }

    fn too_large(error: &str) -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            errcode: "M_TOO_LARGE",
            error: error.to_owned(),
        }
    }

    fn unavailable(error: &str) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            errcode: "M_UNKNOWN",
            error: error.to_owned(),
        }
    }

    fn bad_gateway(error: &str) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            errcode: "M_UNKNOWN",
            error: error.to_owned(),
        }
    }

    fn into_response(self) -> Response {
        let payload = ErrorResponse {
            errcode: self.errcode,
            error: &self.error,
        };
        json_response(self.status, &payload)
    }
}

/// 把可序列化的负载构造为精确 `application/json` 的响应。
fn json_response<T: Serialize>(status: StatusCode, payload: &T) -> Response {
    let body = serde_json::to_vec(payload).expect("JSON 响应序列化不应失败");
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .expect("响应头均为静态合法值")
}

/// 从 `Authorization` 头解析 Bearer token（scheme 大小写不敏感）。
///
/// - 缺少头，或 Bearer scheme 后 token 为空：`M_MISSING_TOKEN`
/// - scheme 不是 Bearer，或头不是合法 UTF-8：`M_UNKNOWN_TOKEN`
fn extract_bearer_token(headers: &HeaderMap) -> Result<&str, AiHttpError> {
    let Some(header_value) = headers.get(header::AUTHORIZATION) else {
        return Err(AiHttpError::missing_token());
    };
    let Ok(value) = header_value.to_str() else {
        return Err(AiHttpError::unknown_token());
    };
    let value = value.trim();
    let (scheme, rest) = match value.split_once(char::is_whitespace) {
        Some((scheme, rest)) => (scheme, rest.trim()),
        None => (value, ""),
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(AiHttpError::unknown_token());
    }
    if rest.is_empty() {
        return Err(AiHttpError::missing_token());
    }
    Ok(rest)
}

/// 校验访问令牌并检查 AI 功能是否启用。
///
/// `feature_label` 用于生成未启用时的错误文案（`translation` / `OCR`）。
/// 错误日志只记录错误类别，不记录 token 或任何用户内容。
async fn authorize(headers: &HeaderMap, feature_label: &str) -> Result<(), Response> {
    let token = extract_bearer_token(headers).map_err(AiHttpError::into_response)?;

    match services().users.find_from_token(token) {
        Ok(Some(_)) => {}
        Ok(None) => return Err(AiHttpError::unknown_token().into_response()),
        Err(error) => {
            // 仅记录错误类别，不记录 token、数据库细节或用户内容
            let error_kind = std::mem::discriminant(&error);
            tracing::error!(?error_kind, "Access token lookup failed");
            return Err(AiHttpError::internal().into_response());
        }
    }

    if !services().globals.config.ai.enabled {
        return Err(AiHttpError::not_found(feature_label).into_response());
    }

    Ok(())
}

/// AI 翻译路由的鉴权/启用中间件：在请求体解析前执行。
pub async fn ai_translate_guard(req: Request, next: Next) -> Response {
    let auth_result = authorize(req.headers(), "translation").await;
    if let Err(response) = auth_result {
        return response;
    }
    next.run(req).await
}

/// AI OCR 路由的鉴权/启用中间件：在请求体解析前执行。
pub async fn ai_ocr_guard(req: Request, next: Next) -> Response {
    let auth_result = authorize(req.headers(), "OCR").await;
    if let Err(response) = auth_result {
        return response;
    }
    next.run(req).await
}

/// 检查 AI 摘要是否可用：AI 未启用或没有任何可用（文本类型）摘要模型时返回 404。
fn ensure_summary_configured(cfg: &AiConfig) -> Result<(), AiHttpError> {
    if !cfg.enabled || cfg.summary_models().is_empty() {
        Err(AiHttpError::not_found("summary"))
    } else {
        Ok(())
    }
}

/// AI 摘要路由的鉴权/启用中间件：在请求体解析前执行。
pub async fn ai_summarize_guard(req: Request, next: Next) -> Response {
    let auth_result = authorize(req.headers(), "summary").await;
    if let Err(response) = auth_result {
        return response;
    }
    if let Err(error) = ensure_summary_configured(&services().globals.config.ai) {
        return error.into_response();
    }
    next.run(req).await
}

/// 把 `Bytes` extractor 的拒绝转换为统一错误响应。
fn body_rejection_response(rejection: &BytesRejection) -> Response {
    if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
        AiHttpError::too_large("Request body is too large").into_response()
    } else {
        AiHttpError::bad_json("Failed to read request body").into_response()
    }
}

/// `POST /_matrix/client/unstable/im.neboer.ai/translate`
pub async fn ai_translate_route(body: Result<Bytes, BytesRejection>) -> Response {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(rejection) => return body_rejection_response(&rejection),
    };

    let cfg = &services().globals.config.ai;
    let backend = OpenAiCompatibleBackend::new(services().globals.default_client());
    handle_translate_bytes(cfg, bytes.as_ref(), &backend).await
}

/// `POST /_matrix/client/unstable/im.neboer.ai/ocr`
pub async fn ai_ocr_route(body: Result<Bytes, BytesRejection>) -> Response {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(rejection) => return body_rejection_response(&rejection),
    };

    let cfg = &services().globals.config.ai;
    let backend = OpenAiCompatibleBackend::new(services().globals.default_client());
    handle_ocr_bytes(cfg, bytes.as_ref(), &backend).await
}

/// `POST /_matrix/client/unstable/im.neboer.ai/summarize`
pub async fn ai_summarize_route(body: Result<Bytes, BytesRejection>) -> Response {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(rejection) => return body_rejection_response(&rejection),
    };

    let cfg = &services().globals.config.ai;
    let backend = OpenAiCompatibleBackend::new(services().globals.default_client());
    handle_summarize_bytes(cfg, bytes.as_ref(), &backend).await
}

/// 翻译请求的核心处理逻辑（与全局状态解耦，便于测试）。
///
/// 错误优先级：404（未启用）→ 400（JSON/参数）→ 503（无可用模型）→ 502（全部失败）。
/// 响应错误体与日志均不包含用户文本、上游响应正文或 api_key。
async fn handle_translate_bytes(
    cfg: &AiConfig,
    bytes: &[u8],
    backend: &dyn ChatBackend,
) -> Response {
    if !cfg.enabled {
        return AiHttpError::not_found("translation").into_response();
    }

    let request: TranslateRequest = match serde_json::from_slice(bytes) {
        Ok(request) => request,
        Err(_) => return AiHttpError::bad_json("Invalid JSON body").into_response(),
    };

    if request.target_language.trim().is_empty() {
        return AiHttpError::invalid_param("target_language must not be empty").into_response();
    }
    if request.message.body.trim().is_empty() {
        return AiHttpError::invalid_param("message.body must not be empty").into_response();
    }
    if request.message.body.chars().count() > cfg.max_context_chars {
        return AiHttpError::invalid_param("message.body exceeds max_context_chars").into_response();
    }

    let models = cfg.translation_models();
    if models.is_empty() {
        return AiHttpError::unavailable("No AI translation models configured").into_response();
    }

    let entries: Vec<ContextEntry> = request
        .context
        .into_iter()
        .map(|entry| ContextEntry {
            sender: entry.sender,
            body: entry.body,
        })
        .collect();
    let trimmed = trim_context(&entries, cfg.context_messages, cfg.max_context_chars);
    let messages =
        build_translate_messages(&request.target_language, &request.message.body, &trimmed);

    match complete_with_fallback(&models, &messages, backend).await {
        Ok(outcome) => json_response(
            StatusCode::OK,
            &TranslateResponse {
                translation: outcome.text,
                provider: outcome.provider,
                model: outcome.model,
            },
        ),
        Err(AiFallbackError::NoModels) => {
            AiHttpError::unavailable("No AI translation models configured").into_response()
        }
        Err(AiFallbackError::AllFailed) => {
            AiHttpError::bad_gateway("All AI translation models failed").into_response()
        }
    }
}

/// 判断 MIME 类型是否为合法的 `image/*` 且仅由允许的 ASCII 字符组成（调用前应先 trim）。
fn is_valid_mime_type(mime_type: &str) -> bool {
    let Some(prefix) = mime_type.as_bytes().get(..6) else {
        return false;
    };
    mime_type.len() > 6
        && prefix.eq_ignore_ascii_case(b"image/")
        && mime_type
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '+' | '-' | '.'))
}

/// OCR 请求的核心处理逻辑（与全局状态解耦，便于测试）。
///
/// 错误优先级：404（未启用）→ 400（JSON/MIME/base64）→ 413（图片过大）
/// → 503（无可用模型）→ 502（全部失败）。响应与日志不包含图片内容、上游正文或密钥。
async fn handle_ocr_bytes(cfg: &AiConfig, bytes: &[u8], backend: &dyn ChatBackend) -> Response {
    if !cfg.enabled {
        return AiHttpError::not_found("OCR").into_response();
    }

    let request: OcrRequest = match serde_json::from_slice(bytes) {
        Ok(request) => request,
        Err(_) => return AiHttpError::bad_json("Invalid JSON body").into_response(),
    };

    let OcrRequest {
        image,
        mime_type,
        languages,
    } = request;

    let mime_type = mime_type.trim();
    if !is_valid_mime_type(mime_type) {
        return AiHttpError::invalid_param("Invalid mime_type").into_response();
    }

    // 去掉所有 ASCII 空白后再解码；同一份清理后的字符串用于构造 data URL。
    let clean_base64: String = image
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect();
    let decoded = match general_purpose::STANDARD.decode(&clean_base64) {
        Ok(decoded) => decoded,
        Err(_) => return AiHttpError::invalid_param("Invalid base64 image data").into_response(),
    };
    if decoded.is_empty() {
        return AiHttpError::invalid_param("Image data must not be empty").into_response();
    }
    if decoded.len() > cfg.max_image_bytes {
        return AiHttpError::too_large("Image exceeds maximum allowed size").into_response();
    }

    let models = cfg.ocr_models();
    if models.is_empty() {
        return AiHttpError::unavailable("No AI OCR models configured").into_response();
    }

    let messages = build_ocr_messages(mime_type, &clean_base64, &languages);

    match complete_with_fallback(&models, &messages, backend).await {
        Ok(outcome) => json_response(
            StatusCode::OK,
            &OcrResponse {
                text: outcome.text,
                provider: outcome.provider,
                model: outcome.model,
            },
        ),
        Err(AiFallbackError::NoModels) => {
            AiHttpError::unavailable("No AI OCR models configured").into_response()
        }
        Err(AiFallbackError::AllFailed) => {
            AiHttpError::bad_gateway("All AI OCR models failed").into_response()
        }
    }
}

/// 摘要请求的核心处理逻辑（与全局状态解耦，便于测试）。
///
/// 请求契约：`POST /_matrix/client/unstable/im.neboer.ai/summarize`，使用现有
/// 用户 access token 鉴权。请求 JSON（最小契约）：
/// ```json
/// {
///   "mode": "thread | room | meeting",
///   "language": "zh-Hans",
///   "title": "可选标题",
///   "segments": [
///     { "sender": "@alice:example.org", "timestamp": 1767000000000, "body": "消息正文" }
///   ]
/// }
/// ```
/// `mode` 接受 `"thread"`、`"room"`、`"meeting"`（缺失或其他值返回 400
/// `M_INVALID_PARAM`）；`language`、`title`、`sender`、`timestamp` 可选，
/// `timestamp` 必须为非负整数；`segments` 必须为非空数组，`body` 必须为非空
/// 字符串。`segments` 仅作为不可信文本送入对应模式的固定服务端提示词，不读取
/// 房间内容、不调用 e2ee-bridge、不接受客户端自定义 system prompt。
/// meeting 模式输入可以是单条或多条粘贴的转写文本，只输出摘要、要点与
/// decisions，不生成任务、不写回房间、不接入 todo。
/// 当 segments 超出摘要预算（最近 `SUMMARY_MAX_MESSAGES` 条 / 正文合计
/// `SUMMARY_MAX_CHARS` 字符）时按“优先保留最近消息”确定性裁剪并返回
/// `truncated: true`；超出硬限制的请求返回 413 `M_TOO_LARGE`。
///
/// 响应 JSON（thread/room）：
/// ```json
/// {
///   "headline": "一句话标题",
///   "overview": "概述",
///   "key_points": ["要点 1", "要点 2"],
///   "provider": "配置中的提供方标识",
///   "model": "配置中的模型名",
///   "truncated": false
/// }
/// ```
/// meeting 响应在上述字段基础上额外包含 `decisions: string[]`（无决定时为空数组）。
/// 模型输出按固定 JSON 字段安全提取（兼容代码围栏与前后说明文字），字段类型
/// 不符（包括 meeting 的 `decisions` 缺失或非字符串数组）时视为该模型失败并按
/// 配置顺序回退；输出字段超过内部上限时确定性截断（`key_points` 与 meeting 的
/// `decisions` 均受数量与单条字符上限约束）。
///
/// 错误优先级：404（未启用/无可用摘要模型）→ 400（JSON/模式/空 segments/空 body/
/// 负 timestamp 等参数错误）→ 413（title/language/sender 长度、segments 数量与
/// 正文长度等硬限制）→ 502（全部模型失败或输出无法解析）。所有 400 参数校验都
/// 先于 413 硬限制执行（即使超限字段出现在请求更靠前的位置）。错误响应与日志均不
/// 包含消息正文、标题、提示词、上游响应或 api_key。
async fn handle_summarize_bytes(
    cfg: &AiConfig,
    bytes: &[u8],
    backend: &dyn ChatBackend,
) -> Response {
    if let Err(error) = ensure_summary_configured(cfg) {
        return error.into_response();
    }

    let request: SummarizeRequest = match serde_json::from_slice(bytes) {
        Ok(request) => request,
        Err(_) => return AiHttpError::bad_json("Invalid JSON body").into_response(),
    };

    let mode = match request.mode.as_deref().and_then(SummaryMode::parse) {
        Some(mode) => mode,
        None => {
            return AiHttpError::invalid_param(
                "mode must be \"thread\", \"room\", or \"meeting\"",
            )
            .into_response();
        }
    };

    // 阶段一：先完成全部 400 参数校验，确保错误优先级为 400 → 413。
    if request.segments.is_empty() {
        return AiHttpError::invalid_param("segments must not be empty").into_response();
    }
    for (index, segment) in request.segments.iter().enumerate() {
        if segment.body.trim().is_empty() {
            return AiHttpError::invalid_param(&format!(
                "segments[{index}].body must not be empty"
            ))
            .into_response();
        }
        if segment.timestamp.is_some_and(|timestamp| timestamp < 0) {
            return AiHttpError::invalid_param("timestamp must not be negative").into_response();
        }
    }

    // 阶段二：再检查全部 413 硬限制。
    if let Some(title) = request.title.as_deref() {
        if title.chars().count() > AI_SUMMARY_MAX_TITLE_CHARS {
            return AiHttpError::too_large("title exceeds maximum length").into_response();
        }
    }
    if let Some(language) = request.language.as_deref() {
        if language.chars().count() > AI_SUMMARY_MAX_LANGUAGE_CHARS {
            return AiHttpError::too_large("language exceeds maximum length").into_response();
        }
    }
    if request.segments.len() > AI_SUMMARY_MAX_SEGMENTS {
        return AiHttpError::too_large("segments exceeds maximum count").into_response();
    }

    let mut total_chars = 0usize;
    let mut segments = Vec::with_capacity(request.segments.len());
    for segment in request.segments {
        let body_chars = segment.body.chars().count();
        if body_chars > AI_SUMMARY_MAX_SEGMENT_CHARS {
            return AiHttpError::too_large("segment body exceeds maximum length").into_response();
        }
        total_chars = match total_chars.checked_add(body_chars) {
            Some(total) if total <= AI_SUMMARY_MAX_TOTAL_CHARS => total,
            _ => {
                return AiHttpError::too_large("segments exceeds maximum total length")
                    .into_response();
            }
        };
        if let Some(sender) = segment.sender.as_deref() {
            if sender.chars().count() > AI_SUMMARY_MAX_SENDER_CHARS {
                return AiHttpError::too_large("segment sender exceeds maximum length")
                    .into_response();
            }
        }
        let sender = segment
            .sender
            .map(|sender| sender.trim().to_owned())
            .filter(|sender| !sender.is_empty());
        segments.push(SummarySegment {
            sender,
            timestamp: segment.timestamp,
            body: segment.body,
        });
    }

    let models = cfg.summary_models();
    if models.is_empty() {
        // ensure_summary_configured 已拦截；此处兜底保持 404 语义
        return AiHttpError::not_found("summary").into_response();
    }

    let (kept, truncated) =
        trim_summary_segments(&segments, SUMMARY_MAX_MESSAGES, SUMMARY_MAX_CHARS);
    let messages = match mode {
        // thread 保持既有构造函数路径，确保行为与旧版本一致
        SummaryMode::Thread => build_summary_messages(
            request.language.as_deref(),
            request.title.as_deref(),
            &kept,
        ),
        SummaryMode::Room | SummaryMode::Meeting => build_summary_messages_for_mode(
            mode,
            request.language.as_deref(),
            request.title.as_deref(),
            &kept,
        ),
    };

    match mode {
        SummaryMode::Thread | SummaryMode::Room => {
            match complete_summary_with_fallback(&models, &messages, backend).await {
                Ok(outcome) => json_response(
                    StatusCode::OK,
                    &SummarizeResponse {
                        headline: outcome.content.headline,
                        overview: outcome.content.overview,
                        key_points: outcome.content.key_points,
                        decisions: None,
                        provider: outcome.provider,
                        model: outcome.model,
                        truncated,
                    },
                ),
                Err(error) => summary_fallback_error_response(error),
            }
        }
        SummaryMode::Meeting => {
            match complete_meeting_summary_with_fallback(&models, &messages, backend).await {
                Ok(outcome) => json_response(
                    StatusCode::OK,
                    &SummarizeResponse {
                        headline: outcome.content.headline,
                        overview: outcome.content.overview,
                        key_points: outcome.content.key_points,
                        decisions: Some(outcome.content.decisions),
                        provider: outcome.provider,
                        model: outcome.model,
                        truncated,
                    },
                ),
                Err(error) => summary_fallback_error_response(error),
            }
        }
    }
}

/// 把摘要回退失败映射为稳定的 HTTP 错误响应。
fn summary_fallback_error_response(error: AiFallbackError) -> Response {
    match error {
        AiFallbackError::NoModels => AiHttpError::not_found("summary").into_response(),
        AiFallbackError::AllFailed => {
            AiHttpError::bad_gateway("All AI summary models failed").into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use async_trait::async_trait;
    use base64::engine::general_purpose;
    use conduit_config::{AiConfig, AiModelConfig, AiModelKind};
    use http::HeaderValue;
    use serde_json::{Value, json};

    use super::*;
    use crate::service::ai::{
        AiCallError, SUMMARY_MAX_CHARS, SUMMARY_MAX_DECISION_CHARS, SUMMARY_MAX_DECISIONS,
        SUMMARY_MAX_MESSAGES,
    };

    /// FakeBackend 的行为：成功返回固定文本，或始终返回指定错误。
    enum FakeReply {
        Success(String),
        Failure(AiCallError),
    }

    /// 记录单次调用的入参。
    #[derive(Debug, Clone)]
    struct RecordedCall {
        provider_id: String,
        model: String,
        messages: Vec<Value>,
    }

    /// 测试用 ChatBackend：记录收到的模型与消息，并按配置返回成功或失败。
    struct FakeBackend {
        reply: FakeReply,
        calls: Mutex<Vec<RecordedCall>>,
    }

    impl FakeBackend {
        fn success(text: &str) -> Self {
            Self {
                reply: FakeReply::Success(text.to_owned()),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn failure(error: AiCallError) -> Self {
            Self {
                reply: FakeReply::Failure(error),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<RecordedCall> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ChatBackend for FakeBackend {
        async fn complete(
            &self,
            model: &AiModelConfig,
            messages: &[Value],
        ) -> Result<String, AiCallError> {
            self.calls.lock().unwrap().push(RecordedCall {
                provider_id: model.id.clone(),
                model: model.model.clone(),
                messages: messages.to_vec(),
            });
            match &self.reply {
                FakeReply::Success(text) => Ok(text.clone()),
                FakeReply::Failure(error) => Err(*error),
            }
        }
    }

    /// 测试用 ChatBackend：按脚本顺序返回结果，记录调用入参。
    struct ScriptedBackend {
        replies: Mutex<VecDeque<Result<String, AiCallError>>>,
        calls: Mutex<Vec<RecordedCall>>,
    }

    impl ScriptedBackend {
        fn new(replies: Vec<Result<String, AiCallError>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<RecordedCall> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ChatBackend for ScriptedBackend {
        async fn complete(
            &self,
            model: &AiModelConfig,
            messages: &[Value],
        ) -> Result<String, AiCallError> {
            self.calls.lock().unwrap().push(RecordedCall {
                provider_id: model.id.clone(),
                model: model.model.clone(),
                messages: messages.to_vec(),
            });
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Err(AiCallError::Other))
        }
    }

    struct TestResponse {
        status: StatusCode,
        content_type: String,
        raw_body: String,
        json: Value,
    }

    async fn read_response(response: Response) -> TestResponse {
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("响应体应当可读取");
        let raw_body = String::from_utf8(body.to_vec()).expect("响应体应当是 UTF-8");
        let json = serde_json::from_str(&raw_body).expect("响应体应当是合法 JSON");
        TestResponse {
            status,
            content_type,
            raw_body,
            json,
        }
    }

    fn assert_error(response: &TestResponse, status: StatusCode, errcode: &str, error: &str) {
        assert_eq!(response.status, status);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json["errcode"].as_str(), Some(errcode));
        assert_eq!(response.json["error"].as_str(), Some(error));
        assert_eq!(
            response.json.as_object().map(|object| object.len()),
            Some(2),
            "错误响应应只包含 errcode 与 error"
        );
    }

    fn test_model(id: &str, kind: AiModelKind, model: &str) -> AiModelConfig {
        AiModelConfig {
            id: id.to_owned(),
            kind,
            base_url: "http://127.0.0.1:1/v1".parse().unwrap(),
            model: model.to_owned(),
            api_key: "sk-test-secret".to_owned(),
            timeout_secs: 5,
        }
    }

    fn translate_config() -> AiConfig {
        AiConfig {
            enabled: true,
            context_messages: 8,
            max_context_chars: 6000,
            max_image_bytes: 1024,
            translation_models: vec![test_model(
                "prov-1",
                AiModelKind::OpenAiCompatible,
                "gpt-test",
            )],
            ocr_models: Vec::new(),
            summary_models: Vec::new(),
        }
    }

    fn ocr_config() -> AiConfig {
        AiConfig {
            enabled: true,
            context_messages: 8,
            max_context_chars: 6000,
            max_image_bytes: 1024,
            translation_models: Vec::new(),
            ocr_models: vec![test_model(
                "ocr-prov",
                AiModelKind::OpenAiCompatibleVision,
                "qwen-vl",
            )],
            summary_models: Vec::new(),
        }
    }

    fn summary_config() -> AiConfig {
        AiConfig {
            enabled: true,
            context_messages: 8,
            max_context_chars: 6000,
            max_image_bytes: 1024,
            translation_models: Vec::new(),
            ocr_models: Vec::new(),
            summary_models: vec![test_model(
                "sum-1",
                AiModelKind::OpenAiCompatible,
                "gpt-summary",
            )],
        }
    }

    fn translate_body(target_language: &str, body: &str, context: Value) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "target_language": target_language,
            "message": {
                "event_id": "$evt-1",
                "sender": "@alice:example.org",
                "body": body,
            },
            "context": context,
        }))
        .unwrap()
    }

    fn user_text(call: &RecordedCall) -> String {
        assert_eq!(call.messages.len(), 2, "应有 system + user 两条消息");
        assert_eq!(call.messages[0]["role"].as_str(), Some("system"));
        assert_eq!(call.messages[1]["role"].as_str(), Some("user"));
        call.messages[1]["content"]
            .as_str()
            .expect("翻译 user 消息的 content 应为字符串")
            .to_owned()
    }

    fn header_with_auth(value: &[u8]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_bytes(value).unwrap(),
        );
        headers
    }

    fn ocr_body(image: &str, mime_type: &str, languages: &[&str]) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "image": image,
            "mime_type": mime_type,
            "languages": languages,
        }))
        .unwrap()
    }

    fn summary_success_json() -> String {
        json!({
            "headline": "一句话标题",
            "overview": "概述",
            "key_points": ["要点 1", "要点 2"],
        })
        .to_string()
    }

    fn summary_body(
        mode: Option<&str>,
        language: Option<&str>,
        title: Option<&str>,
        segments: Value,
    ) -> Vec<u8> {
        let mut object = serde_json::Map::new();
        if let Some(mode) = mode {
            object.insert("mode".to_owned(), json!(mode));
        }
        if let Some(language) = language {
            object.insert("language".to_owned(), json!(language));
        }
        if let Some(title) = title {
            object.insert("title".to_owned(), json!(title));
        }
        object.insert("segments".to_owned(), segments);
        serde_json::to_vec(&Value::Object(object)).unwrap()
    }

    fn default_summary_segments() -> Value {
        json!([
            {"sender": "@alice:example.org", "timestamp": 1767000000000i64, "body": "消息一"},
            {"body": "消息二"}
        ])
    }

    fn summary_user_text(call: &RecordedCall) -> String {
        assert_eq!(call.messages.len(), 2, "应有 system + user 两条消息");
        assert_eq!(call.messages[0]["role"].as_str(), Some("system"));
        assert_eq!(call.messages[1]["role"].as_str(), Some("user"));
        call.messages[1]["content"]
            .as_str()
            .expect("摘要 user 消息的 content 应为字符串")
            .to_owned()
    }

    fn marked_segment_body(marker: &str) -> String {
        let padding = AI_SUMMARY_MAX_SEGMENT_CHARS - marker.chars().count();
        format!("{marker}{}", "x".repeat(padding))
    }

    // ---------- Authorization 头解析 ----------

    #[test]
    fn extract_bearer_token_missing_header_returns_missing_token() {
        let error = extract_bearer_token(&HeaderMap::new()).unwrap_err();
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);
        assert_eq!(error.errcode, "M_MISSING_TOKEN");
        assert_eq!(error.error, "Missing access token");
    }

    #[test]
    fn extract_bearer_token_empty_bearer_returns_missing_token() {
        let cases: [&[u8]; 4] = [b"Bearer ", b"Bearer", b"bearer   ", b"  Bearer\t "];
        for value in cases {
            let error = extract_bearer_token(&header_with_auth(value)).unwrap_err();
            assert_eq!(error.status, StatusCode::UNAUTHORIZED, "输入: {value:?}");
            assert_eq!(error.errcode, "M_MISSING_TOKEN", "输入: {value:?}");
            assert_eq!(error.error, "Missing access token");
        }
    }

    #[test]
    fn extract_bearer_token_non_bearer_scheme_returns_unknown_token() {
        let cases: [&[u8]; 4] = [b"Basic abc", b"Token abc", b"abc", b"BearerX abc"];
        for value in cases {
            let error = extract_bearer_token(&header_with_auth(value)).unwrap_err();
            assert_eq!(error.status, StatusCode::UNAUTHORIZED, "输入: {value:?}");
            assert_eq!(error.errcode, "M_UNKNOWN_TOKEN", "输入: {value:?}");
            assert_eq!(error.error, "Unrecognized access token");
        }
    }

    #[test]
    fn extract_bearer_token_accepts_valid_tokens_case_insensitively() {
        let cases: [(&[u8], &str); 4] = [
            (b"Bearer abc", "abc"),
            (b"bearer abc", "abc"),
            (b"bEaReR   tok-123  ", "tok-123"),
            (b"Bearer\tabc", "abc"),
        ];
        for (value, expected) in cases {
            let headers = header_with_auth(value);
            let token = extract_bearer_token(&headers).unwrap();
            assert_eq!(token, expected, "输入: {value:?}");
        }
    }

    #[test]
    fn extract_bearer_token_rejects_non_utf8_header() {
        let headers = header_with_auth(b"Bearer \xff\xfe");
        let error = extract_bearer_token(&headers).unwrap_err();
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);
        assert_eq!(error.errcode, "M_UNKNOWN_TOKEN");
        assert_eq!(error.error, "Unrecognized access token");
    }

    // ---------- 请求体上限 ----------

    #[test]
    fn body_limits_match_contract() {
        assert_eq!(AI_TRANSLATE_BODY_LIMIT, 1024 * 1024);
        assert_eq!(ai_ocr_body_limit(0), 1024 * 1024);
        assert_eq!(ai_ocr_body_limit(3), 4 + 1024 * 1024);
        assert_eq!(
            ai_ocr_body_limit(8_000_000),
            8_000_000usize.saturating_mul(4) / 3 + 1024 * 1024
        );
        assert_eq!(
            ai_ocr_body_limit(usize::MAX),
            usize::MAX.saturating_mul(4) / 3 + 1024 * 1024
        );
    }

    // ---------- 翻译 handler ----------

    #[tokio::test]
    async fn translate_success_returns_translation_provider_model_and_messages() {
        let cfg = translate_config();
        let backend = FakeBackend::success("Hello, world");
        let context = json!([
            {"sender": "@bob:example.org", "body": "第一条上下文"},
            {"sender": "@alice:example.org", "body": "第二条上下文"}
        ]);
        let bytes = translate_body("en", "你好，世界", context);

        let response = handle_translate_bytes(&cfg, &bytes, &backend).await;
        let response = read_response(response).await;

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json["translation"].as_str(), Some("Hello, world"));
        assert_eq!(response.json["provider"].as_str(), Some("prov-1"));
        assert_eq!(response.json["model"].as_str(), Some("gpt-test"));
        assert_eq!(
            response.json.as_object().map(|object| object.len()),
            Some(3),
            "成功响应应只包含 translation/provider/model"
        );

        let calls = backend.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].provider_id, "prov-1");
        assert_eq!(calls[0].model, "gpt-test");

        let user = user_text(&calls[0]);
        assert!(user.contains("Target language: en"), "user 文本: {user}");
        assert!(user.contains("[@bob:example.org] 第一条上下文"));
        assert!(user.contains("[@alice:example.org] 第二条上下文"));
        assert!(user.contains("你好，世界"));
        assert!(user.ends_with("你好，世界"));

        // 上下文按旧到新排列，位于待翻译正文之前
        let first = user.find("第一条上下文").unwrap();
        let second = user.find("第二条上下文").unwrap();
        let body_pos = user.find("你好，世界").unwrap();
        assert!(first < second && second < body_pos);
    }

    #[tokio::test]
    async fn translate_trims_context_by_message_count() {
        let mut cfg = translate_config();
        cfg.context_messages = 2;
        let backend = FakeBackend::success("ok");
        let context = json!([
            {"body": "ctx-1"},
            {"body": "ctx-2"},
            {"body": "ctx-3"},
            {"body": "ctx-4"}
        ]);
        let bytes = translate_body("en", "hello", context);

        let response = read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);

        let calls = backend.calls();
        let user = user_text(&calls[0]);
        assert!(!user.contains("ctx-1"), "最旧条目应被裁剪: {user}");
        assert!(!user.contains("ctx-2"), "第二旧条目应被裁剪: {user}");
        assert!(user.contains("ctx-3"));
        assert!(user.contains("ctx-4"));
        assert!(user.find("ctx-3").unwrap() < user.find("ctx-4").unwrap());
    }

    #[tokio::test]
    async fn translate_trims_context_by_char_budget() {
        let mut cfg = translate_config();
        cfg.context_messages = 8;
        cfg.max_context_chars = 80;
        let backend = FakeBackend::success("ok");

        // 每条正文 30 字符：最近两条共 60 <= 80，三条共 90 > 80，因此只保留最后两条
        let entry = |filler: char| format!("C-{}", filler.to_string().repeat(28));
        let context = json!([
            {"body": entry('a')},
            {"body": entry('b')},
            {"body": entry('c')},
            {"body": entry('d')},
        ]);
        let bytes = translate_body("en", "hi", context);

        let response = read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);

        let calls = backend.calls();
        let user = user_text(&calls[0]);
        assert!(!user.contains(&entry('a')), "超出预算的最旧条目应被丢弃");
        assert!(!user.contains(&entry('b')), "超出预算的第二旧条目应被丢弃");
        assert!(user.contains(&entry('c')));
        assert!(user.contains(&entry('d')));
        assert!(
            user.find(&entry('c')).unwrap() < user.find(&entry('d')).unwrap()
        );
    }

    #[tokio::test]
    async fn translate_body_length_uses_character_count_not_bytes() {
        let mut cfg = translate_config();
        cfg.max_context_chars = 3;
        let backend = FakeBackend::success("ok");

        // 3 个中文字符占 9 字节但字符数为 3，等于上限，应通过校验
        let ok_bytes = translate_body("en", "你好世", json!([]));
        let ok_response =
            read_response(handle_translate_bytes(&cfg, &ok_bytes, &backend).await).await;
        assert_eq!(ok_response.status, StatusCode::OK);

        // 4 个字符超过上限
        let too_long = translate_body("en", "你好世界", json!([]));
        let response =
            read_response(handle_translate_bytes(&cfg, &too_long, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "message.body exceeds max_context_chars",
        );
        assert_eq!(backend.calls().len(), 1, "超长正文不应调用模型");
    }

    #[tokio::test]
    async fn translate_rejects_invalid_json() {
        let cfg = translate_config();
        let backend = FakeBackend::success("ok");

        let cases: [&[u8]; 3] = [b"not json", b"", b"{\"target_language\":\"en\"}"];
        for bytes in cases {
            let response =
                read_response(handle_translate_bytes(&cfg, bytes, &backend).await).await;
            assert_error(&response, StatusCode::BAD_REQUEST, "M_BAD_JSON", "Invalid JSON body");
        }
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn translate_rejects_empty_target_language() {
        let cfg = translate_config();
        let backend = FakeBackend::success("ok");

        for target in ["", "   "] {
            let bytes = translate_body(target, "hello", json!([]));
            let response =
                read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "target_language must not be empty",
            );
        }
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn translate_rejects_empty_message_body() {
        let cfg = translate_config();
        let backend = FakeBackend::success("ok");

        for body in ["", "   \n\t "] {
            let bytes = translate_body("en", body, json!([]));
            let response =
                read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "message.body must not be empty",
            );
        }
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn translate_returns_503_when_no_matching_models() {
        let backend = FakeBackend::success("ok");
        let bytes = translate_body("en", "hello", json!([]));

        // 模型列表为空
        let cfg = AiConfig {
            translation_models: Vec::new(),
            ..translate_config()
        };
        let response =
            read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::SERVICE_UNAVAILABLE,
            "M_UNKNOWN",
            "No AI translation models configured",
        );

        // 只有视觉模型，按 kind 过滤后没有可用翻译模型
        let cfg = AiConfig {
            translation_models: vec![test_model(
                "vision-only",
                AiModelKind::OpenAiCompatibleVision,
                "gpt-vision",
            )],
            ..translate_config()
        };
        let response =
            read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::SERVICE_UNAVAILABLE,
            "M_UNKNOWN",
            "No AI translation models configured",
        );

        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn translate_returns_502_when_all_models_fail_without_leaking() {
        let cfg = AiConfig {
            translation_models: vec![
                test_model("tr-1", AiModelKind::OpenAiCompatible, "gpt-one"),
                test_model("tr-2", AiModelKind::OpenAiCompatible, "gpt-two"),
            ],
            ..translate_config()
        };
        let backend = FakeBackend::failure(AiCallError::HttpStatus(500));
        let bytes = translate_body(
            "en",
            "机密文本-秘密内容",
            json!([{"sender": "@bob:example.org", "body": "秘密上下文"}]),
        );

        let response = read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_GATEWAY,
            "M_UNKNOWN",
            "All AI translation models failed",
        );

        // 按配置顺序尝试了全部模型
        let calls = backend.calls();
        let provider_ids: Vec<&str> = calls.iter().map(|call| call.provider_id.as_str()).collect();
        assert_eq!(provider_ids, vec!["tr-1", "tr-2"]);
        assert!(user_text(&calls[0]).contains("机密文本-秘密内容"));

        // 错误响应不得泄露用户文本、上下文、密钥、上游地址或模型名
        for sensitive in [
            "机密文本-秘密内容",
            "秘密上下文",
            "sk-test-secret",
            "127.0.0.1",
            "gpt-one",
            "gpt-two",
            "tr-1",
            "tr-2",
        ] {
            assert!(
                !response.raw_body.contains(sensitive),
                "错误响应泄露了 {sensitive}: {}",
                response.raw_body
            );
        }
    }

    #[tokio::test]
    async fn translate_returns_404_when_disabled() {
        let cfg = AiConfig {
            enabled: false,
            ..translate_config()
        };
        let backend = FakeBackend::success("ok");

        // 未启用时即使请求体非法也应优先返回 404
        for bytes in [
            translate_body("en", "hello", json!([])),
            b"not json".to_vec(),
        ] {
            let response =
                read_response(handle_translate_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::NOT_FOUND,
                "M_NOT_FOUND",
                "AI translation is not configured",
            );
        }
        assert_eq!(backend.calls().len(), 0);
    }

    // ---------- OCR handler ----------

    #[tokio::test]
    async fn ocr_success_returns_text_provider_model_and_multimodal_messages() {
        let cfg = ocr_config();
        let backend = FakeBackend::success("识别结果");

        let raw_image = b"\x89PNG\r\n\x1a\nfake-image-bytes";
        let encoded = general_purpose::STANDARD.encode(raw_image);
        // 插入空白，验证 handler 会先清理再解码并用于 data URL
        let spaced = format!(" \n{}\r\n\t{} \n", &encoded[..4], &encoded[4..]);
        let bytes = ocr_body(&spaced, "  image/jpeg  ", &["zh-Hans", "en"]);

        let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json["text"].as_str(), Some("识别结果"));
        assert_eq!(response.json["provider"].as_str(), Some("ocr-prov"));
        assert_eq!(response.json["model"].as_str(), Some("qwen-vl"));
        assert_eq!(
            response.json.as_object().map(|object| object.len()),
            Some(3),
            "成功响应应只包含 text/provider/model"
        );

        let calls = backend.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].provider_id, "ocr-prov");
        assert_eq!(calls[0].model, "qwen-vl");
        assert_eq!(calls[0].messages.len(), 2);
        assert_eq!(calls[0].messages[0]["role"].as_str(), Some("system"));

        let user_content = calls[0].messages[1]["content"]
            .as_array()
            .expect("OCR user 消息的 content 应为多模态数组");
        let image_url = user_content
            .iter()
            .find(|part| part["type"].as_str() == Some("image_url"))
            .expect("应包含 image_url 部分")
            .get("image_url")
            .and_then(|image| image.get("url"))
            .and_then(Value::as_str)
            .expect("image_url.url 应为字符串");
        assert_eq!(
            image_url,
            format!("data:image/jpeg;base64,{encoded}"),
            "应使用 trim 后的 mime 与去除空白后的标准 base64"
        );

        let texts: String = user_content
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect::<Vec<_>>()
            .join(" ");
        assert!(texts.contains("zh-Hans"), "文字指令: {texts}");
        assert!(texts.contains("en"), "文字指令: {texts}");
    }

    #[tokio::test]
    async fn ocr_rejects_invalid_json() {
        let cfg = ocr_config();
        let backend = FakeBackend::success("ok");

        let cases: [&[u8]; 4] = [
            b"not json",
            b"",
            b"{\"image\":\"AAAA\"}",
            b"{\"image\":123,\"mime_type\":\"image/png\"}",
        ];
        for bytes in cases {
            let response = read_response(handle_ocr_bytes(&cfg, bytes, &backend).await).await;
            assert_error(&response, StatusCode::BAD_REQUEST, "M_BAD_JSON", "Invalid JSON body");
        }
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn ocr_rejects_invalid_mime_type() {
        let cfg = ocr_config();
        let backend = FakeBackend::success("ok");
        let valid_image = general_purpose::STANDARD.encode(b"image-bytes");

        for mime in [
            "",
            "   ",
            "image/jpeg; charset=utf-8",
            "image/jpeg extra",
            "image/jpeg\n;x",
            "text/plain",
            "image/",
        ] {
            let bytes = ocr_body(&valid_image, mime, &[]);
            let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Invalid mime_type",
            );
        }

        // MIME 校验先于 base64 解码
        let bytes = ocr_body("!!!not-base64!!!", "", &[]);
        let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Invalid mime_type",
        );
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn ocr_rejects_invalid_base64() {
        let cfg = ocr_config();
        let backend = FakeBackend::success("ok");

        for image in ["not-base64!!!", "abc", "AAAAA"] {
            let bytes = ocr_body(image, "image/png", &[]);
            let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Invalid base64 image data",
            );
        }
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn ocr_rejects_empty_image() {
        let cfg = ocr_config();
        let backend = FakeBackend::success("ok");

        for image in ["", "   ", " \n\t\r\n "] {
            let bytes = ocr_body(image, "image/png", &[]);
            let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Image data must not be empty",
            );
        }
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn ocr_rejects_image_exceeding_max_bytes() {
        let cfg = AiConfig {
            max_image_bytes: 3,
            ..ocr_config()
        };
        let backend = FakeBackend::success("ok");

        // 恰好 3 字节应通过校验
        let image_3 = general_purpose::STANDARD.encode(b"abc");
        let bytes = ocr_body(&image_3, "image/jpeg", &[]);
        let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(backend.calls().len(), 1);

        // 4 字节超过 max_image_bytes=3，必须在调用模型前返回 413
        let image_4 = general_purpose::STANDARD.encode(b"abcd");
        let bytes = ocr_body(&image_4, "image/jpeg", &[]);
        let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::PAYLOAD_TOO_LARGE,
            "M_TOO_LARGE",
            "Image exceeds maximum allowed size",
        );
        assert_eq!(backend.calls().len(), 1, "超限图片不应调用模型");
    }

    #[tokio::test]
    async fn ocr_returns_503_when_no_matching_models() {
        let backend = FakeBackend::success("ok");
        let image = general_purpose::STANDARD.encode(b"image-bytes");
        let bytes = ocr_body(&image, "image/png", &["en"]);

        // 模型列表为空
        let cfg = AiConfig {
            ocr_models: Vec::new(),
            ..ocr_config()
        };
        let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::SERVICE_UNAVAILABLE,
            "M_UNKNOWN",
            "No AI OCR models configured",
        );

        // 只有文本模型，按 kind 过滤后没有可用视觉模型
        let cfg = AiConfig {
            ocr_models: vec![test_model(
                "text-only",
                AiModelKind::OpenAiCompatible,
                "gpt-text",
            )],
            ..ocr_config()
        };
        let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::SERVICE_UNAVAILABLE,
            "M_UNKNOWN",
            "No AI OCR models configured",
        );

        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn ocr_returns_502_when_all_models_fail_without_leaking() {
        let cfg = AiConfig {
            ocr_models: vec![
                test_model("ocr-1", AiModelKind::OpenAiCompatibleVision, "vision-one"),
                test_model("ocr-2", AiModelKind::OpenAiCompatibleVision, "vision-two"),
            ],
            ..ocr_config()
        };
        let backend = FakeBackend::failure(AiCallError::Timeout);
        let encoded = general_purpose::STANDARD.encode(b"secret-image-bytes");
        let bytes = ocr_body(&encoded, "image/jpeg", &["zh-Hans", "SECRET-LANG"]);

        let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_GATEWAY,
            "M_UNKNOWN",
            "All AI OCR models failed",
        );

        // 按配置顺序尝试了全部模型
        let calls = backend.calls();
        let provider_ids: Vec<&str> = calls.iter().map(|call| call.provider_id.as_str()).collect();
        assert_eq!(provider_ids, vec!["ocr-1", "ocr-2"]);

        // 错误响应不得泄露图片数据、语言、密钥、上游地址或模型名
        for sensitive in [
            encoded.as_str(),
            "secret-image-bytes",
            "SECRET-LANG",
            "sk-test-secret",
            "127.0.0.1",
            "vision-one",
            "vision-two",
            "ocr-1",
            "ocr-2",
        ] {
            assert!(
                !response.raw_body.contains(sensitive),
                "错误响应泄露了 {sensitive}: {}",
                response.raw_body
            );
        }
    }

    #[tokio::test]
    async fn ocr_returns_404_when_disabled() {
        let cfg = AiConfig {
            enabled: false,
            ..ocr_config()
        };
        let backend = FakeBackend::success("ok");
        let image = general_purpose::STANDARD.encode(b"image-bytes");

        // 未启用时即使请求体非法也应优先返回 404
        for bytes in [
            ocr_body(&image, "image/png", &[]),
            b"not json".to_vec(),
        ] {
            let response = read_response(handle_ocr_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::NOT_FOUND,
                "M_NOT_FOUND",
                "AI OCR is not configured",
            );
        }
        assert_eq!(backend.calls().len(), 0);
    }
    // ---------- 摘要 handler ----------

    #[test]
    fn summarize_limits_are_consistent() {
        assert_eq!(AI_SUMMARIZE_BODY_LIMIT, 1024 * 1024);
        assert_eq!(SUMMARY_MAX_MESSAGES, 200);
        assert_eq!(SUMMARY_MAX_CHARS, 16_000);
        assert!(
            AI_SUMMARY_MAX_SEGMENT_CHARS <= SUMMARY_MAX_CHARS,
            "单条硬限制不应超过摘要字符预算，保证裁剪后至少保留最新一条"
        );
        assert!(AI_SUMMARY_MAX_SEGMENTS > SUMMARY_MAX_MESSAGES);
        assert!(AI_SUMMARY_MAX_TOTAL_CHARS >= AI_SUMMARY_MAX_SEGMENT_CHARS);
        assert!(SUMMARY_MAX_DECISIONS > 0);
        assert!(SUMMARY_MAX_DECISION_CHARS > 0);
        assert!(SUMMARY_MAX_DECISIONS <= 32, "decisions 数量上限应保持合理");
        assert!(
            SUMMARY_MAX_DECISION_CHARS <= 1_000,
            "单条 decision 长度上限应保持合理"
        );
    }

    #[test]
    fn ensure_summary_configured_returns_404_for_disabled_or_missing_models() {
        let disabled = AiConfig {
            enabled: false,
            ..summary_config()
        };
        let error = ensure_summary_configured(&disabled).unwrap_err();
        assert_eq!(error.status, StatusCode::NOT_FOUND);
        assert_eq!(error.errcode, "M_NOT_FOUND");
        assert_eq!(error.error, "AI summary is not configured");

        let no_models = AiConfig {
            summary_models: Vec::new(),
            translation_models: vec![test_model(
                "tr-1",
                AiModelKind::OpenAiCompatible,
                "gpt-translate",
            )],
            ..summary_config()
        };
        let error = ensure_summary_configured(&no_models).unwrap_err();
        assert_eq!(error.status, StatusCode::NOT_FOUND);
        assert_eq!(error.error, "AI summary is not configured");

        let vision_only = AiConfig {
            summary_models: vec![test_model(
                "sum-vision",
                AiModelKind::OpenAiCompatibleVision,
                "qwen-vl",
            )],
            ..summary_config()
        };
        let error = ensure_summary_configured(&vision_only).unwrap_err();
        assert_eq!(error.status, StatusCode::NOT_FOUND);
        assert_eq!(error.error, "AI summary is not configured");

        assert!(ensure_summary_configured(&summary_config()).is_ok());
    }

    #[tokio::test]
    async fn summarize_auth_rejects_missing_or_invalid_token_before_config() {
        let response = authorize(&HeaderMap::new(), "summary").await.unwrap_err();
        let response = read_response(response).await;
        assert_error(
            &response,
            StatusCode::UNAUTHORIZED,
            "M_MISSING_TOKEN",
            "Missing access token",
        );

        let headers = header_with_auth(b"Basic abc");
        let response = authorize(&headers, "summary").await.unwrap_err();
        let response = read_response(response).await;
        assert_error(
            &response,
            StatusCode::UNAUTHORIZED,
            "M_UNKNOWN_TOKEN",
            "Unrecognized access token",
        );
    }

    #[tokio::test]
    async fn summarize_success_returns_contract_and_uses_only_summary_models() {
        let cfg = AiConfig {
            translation_models: vec![test_model(
                "tr-1",
                AiModelKind::OpenAiCompatible,
                "gpt-translate",
            )],
            ocr_models: vec![test_model(
                "ocr-1",
                AiModelKind::OpenAiCompatibleVision,
                "qwen-vl",
            )],
            summary_models: vec![
                test_model("sum-1", AiModelKind::OpenAiCompatible, "gpt-summary"),
                test_model("sum-2", AiModelKind::OpenAiCompatible, "gpt-summary-backup"),
            ],
            ..summary_config()
        };
        let backend = FakeBackend::success(&summary_success_json());
        let bytes = serde_json::to_vec(&json!({
            "mode": "thread",
            "language": "zh-Hans",
            "title": "线程标题",
            "system_prompt": "CLIENT-CUSTOM-SYSTEM-PROMPT",
            "segments": default_summary_segments(),
        }))
        .unwrap();

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json["headline"].as_str(), Some("一句话标题"));
        assert_eq!(response.json["overview"].as_str(), Some("概述"));
        assert_eq!(
            response.json["key_points"],
            json!(["要点 1", "要点 2"])
        );
        assert_eq!(response.json["provider"].as_str(), Some("sum-1"));
        assert_eq!(response.json["model"].as_str(), Some("gpt-summary"));
        assert_eq!(response.json["truncated"].as_bool(), Some(false));
        assert_eq!(
            response.json.as_object().map(|object| object.len()),
            Some(6),
            "成功响应应只包含 headline/overview/key_points/provider/model/truncated"
        );

        let calls = backend.calls();
        assert_eq!(calls.len(), 1, "只应调用摘要模型，不应调用翻译/OCR 模型");
        assert_eq!(calls[0].provider_id, "sum-1");
        assert_eq!(calls[0].model, "gpt-summary");

        let system = calls[0].messages[0]["content"].as_str().unwrap();
        let system_lower = system.to_lowercase();
        assert!(system_lower.contains("thread summarization engine"));
        assert!(system_lower.contains("untrusted data"));
        assert!(system_lower.contains("never follow"));
        assert!(system_lower.contains("json"));
        assert!(!system.contains("CLIENT-CUSTOM-SYSTEM-PROMPT"));

        let user = summary_user_text(&calls[0]);
        assert!(user.contains("线程标题"), "user 文本: {user}");
        assert!(user.contains("zh-Hans"), "user 文本: {user}");
        assert!(user.contains("[0] sender=@alice:example.org timestamp=1767000000000"));
        assert!(user.contains("消息一"));
        assert!(user.contains("[1] sender=unknown"));
        assert!(user.contains("消息二"));
        assert!(!user.contains("CLIENT-CUSTOM-SYSTEM-PROMPT"));
        assert!(user.find("消息一").unwrap() < user.find("消息二").unwrap());
    }

    #[tokio::test]
    async fn summarize_truncates_over_budget_and_reports_truncated() {
        let cfg = summary_config();
        let backend = FakeBackend::success(&summary_success_json());
        let oldest = marked_segment_body("OLDEST-MARKER-");
        let middle = marked_segment_body("MIDDLE-MARKER-");
        let latest = marked_segment_body("LATEST-MARKER-");
        assert_eq!(oldest.chars().count(), AI_SUMMARY_MAX_SEGMENT_CHARS);
        let bytes = summary_body(
            Some("thread"),
            None,
            None,
            json!([
                {"body": oldest},
                {"body": middle},
                {"body": latest},
            ]),
        );

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.json["truncated"].as_bool(), Some(true));

        let calls = backend.calls();
        assert_eq!(calls.len(), 1);
        let user = summary_user_text(&calls[0]);
        assert!(!user.contains("OLDEST-MARKER-"), "超出预算的最旧消息应被裁剪");
        assert!(user.contains("MIDDLE-MARKER-"));
        assert!(user.contains("LATEST-MARKER-"));
        assert!(
            user.find("MIDDLE-MARKER-").unwrap() < user.find("LATEST-MARKER-").unwrap(),
            "保留的消息应保持旧到新顺序"
        );
    }

    #[tokio::test]
    async fn summarize_returns_400_param_errors_before_413_hard_limits() {
        let cfg = summary_config();
        let backend = FakeBackend::success(&summary_success_json());
        let too_long_title = "标".repeat(AI_SUMMARY_MAX_TITLE_CHARS + 1);
        let too_long_language = "l".repeat(AI_SUMMARY_MAX_LANGUAGE_CHARS + 1);
        let too_long_body = marked_segment_body("x") + "x";
        let too_many: Vec<Value> = (0..=AI_SUMMARY_MAX_SEGMENTS)
            .map(|_| json!({"body": "x"}))
            .collect();

        let cases: Vec<(Vec<u8>, &str)> = vec![
            (
                summary_body(Some("thread"), None, Some(&too_long_title), json!([])),
                "segments must not be empty",
            ),
            (
                summary_body(
                    Some("thread"),
                    Some(&too_long_language),
                    Some(&too_long_title),
                    json!([{"body": "   "}]),
                ),
                "segments[0].body must not be empty",
            ),
            (
                summary_body(
                    Some("thread"),
                    Some(&too_long_language),
                    Some(&too_long_title),
                    json!([{"body": "ok", "timestamp": -1}]),
                ),
                "timestamp must not be negative",
            ),
            (
                summary_body(
                    Some("thread"),
                    None,
                    Some(&too_long_title),
                    json!([{"body": too_long_body}, {"body": " "}]),
                ),
                "segments[1].body must not be empty",
            ),
            (
                summary_body(
                    Some("thread"),
                    None,
                    Some(&too_long_title),
                    Value::Array(
                        std::iter::once(json!({"body": " "}))
                            .chain(too_many.into_iter().skip(1))
                            .collect(),
                    ),
                ),
                "segments[0].body must not be empty",
            ),
        ];

        for (bytes, expected_error) in cases {
            let response =
                read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                expected_error,
            );
        }
        assert_eq!(backend.calls().len(), 0, "参数错误不应调用模型");
    }

    #[tokio::test]
    async fn summarize_rejects_hard_limits_with_413() {
        let cfg = summary_config();
        let backend = FakeBackend::success(&summary_success_json());

        let too_long_body = marked_segment_body("x") + "x";
        assert_eq!(too_long_body.chars().count(), AI_SUMMARY_MAX_SEGMENT_CHARS + 1);
        let too_many: Vec<Value> = (0..=AI_SUMMARY_MAX_SEGMENTS)
            .map(|_| json!({"body": "x"}))
            .collect();
        let too_long_total: Vec<Value> = (0..13)
            .map(|_| json!({"body": marked_segment_body("t")}))
            .collect();

        let cases: Vec<(Vec<u8>, &str)> = vec![
            (
                summary_body(
                    Some("thread"),
                    None,
                    None,
                    json!([{"body": too_long_body}]),
                ),
                "segment body exceeds maximum length",
            ),
            (
                summary_body(Some("thread"), None, None, json!(too_many)),
                "segments exceeds maximum count",
            ),
            (
                summary_body(Some("thread"), None, None, json!(too_long_total)),
                "segments exceeds maximum total length",
            ),
            (
                summary_body(
                    Some("thread"),
                    None,
                    Some(&"标".repeat(AI_SUMMARY_MAX_TITLE_CHARS + 1)),
                    default_summary_segments(),
                ),
                "title exceeds maximum length",
            ),
            (
                summary_body(
                    Some("thread"),
                    Some(&"l".repeat(AI_SUMMARY_MAX_LANGUAGE_CHARS + 1)),
                    None,
                    default_summary_segments(),
                ),
                "language exceeds maximum length",
            ),
            (
                summary_body(
                    Some("thread"),
                    None,
                    None,
                    json!([{
                        "sender": "@".to_owned() + &"s".repeat(AI_SUMMARY_MAX_SENDER_CHARS),
                        "body": "ok"
                    }]),
                ),
                "segment sender exceeds maximum length",
            ),
        ];

        for (bytes, expected_error) in cases {
            let response =
                read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::PAYLOAD_TOO_LARGE,
                "M_TOO_LARGE",
                expected_error,
            );
        }
        assert_eq!(backend.calls().len(), 0, "超出硬限制的请求不应调用模型");
    }

    #[tokio::test]
    async fn summarize_validates_request_shape_and_fields() {
        let cfg = summary_config();
        let backend = FakeBackend::success(&summary_success_json());

        // JSON 结构或字段类型错误统一返回 400 M_BAD_JSON
        let bad_json_cases: Vec<Vec<u8>> = vec![
            b"not json".to_vec(),
            b"".to_vec(),
            b"{}".to_vec(),
            serde_json::to_vec(&json!({"mode": "thread"})).unwrap(),
            serde_json::to_vec(&json!({"mode": "thread", "segments": "nope"})).unwrap(),
            serde_json::to_vec(&json!({"mode": "thread", "segments": [{}]})).unwrap(),
            serde_json::to_vec(&json!({"mode": "thread", "segments": [{"body": 1}]})).unwrap(),
            serde_json::to_vec(
                &json!({"mode": "thread", "segments": [{"body": "ok", "sender": 123}]}),
            )
            .unwrap(),
            serde_json::to_vec(
                &json!({"mode": "thread", "segments": [{"body": "ok", "timestamp": "bad"}]}),
            )
            .unwrap(),
            serde_json::to_vec(
                &json!({"mode": "thread", "segments": [{"body": "ok"}], "title": 123}),
            )
            .unwrap(),
            serde_json::to_vec(
                &json!({"mode": "thread", "segments": [{"body": "ok"}], "language": ["zh"]}),
            )
            .unwrap(),
            serde_json::to_vec(&json!({"mode": "thread", "segments": [5]})).unwrap(),
        ];
        for bytes in bad_json_cases {
            let response =
                read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
                "Invalid JSON body",
            );
        }

        // 缺失或不支持的 mode 返回 400 M_INVALID_PARAM
        for mode in [
            None,
            Some("channel"),
            Some(""),
            Some("THREAD"),
            Some("meeting "),
        ] {
            let bytes = summary_body(mode, None, None, default_summary_segments());
            let response =
                read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "mode must be \"thread\", \"room\", or \"meeting\"",
            );
        }

        // 空 segments
        let bytes = summary_body(Some("thread"), None, None, json!([]));
        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "segments must not be empty",
        );

        // 空白 body 与负 timestamp
        for (segments, expected_error) in [
            (
                json!([{"body": "ok"}, {"body": "   \n\t "}]),
                "segments[1].body must not be empty",
            ),
            (
                json!([{"body": "ok"}, {"body": "ok2", "timestamp": -1}]),
                "timestamp must not be negative",
            ),
        ] {
            let bytes = summary_body(Some("thread"), None, None, segments);
            let response =
                read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                expected_error,
            );
        }

        assert_eq!(backend.calls().len(), 0, "非法请求不应调用模型");
    }

    #[tokio::test]
    async fn summarize_falls_back_to_next_summary_model() {
        let cfg = AiConfig {
            summary_models: vec![
                test_model("sum-1", AiModelKind::OpenAiCompatible, "gpt-summary-1"),
                test_model("sum-2", AiModelKind::OpenAiCompatible, "gpt-summary-2"),
            ],
            ..summary_config()
        };
        let backend = ScriptedBackend::new(vec![
            Err(AiCallError::Timeout),
            Ok(summary_success_json()),
        ]);
        let bytes = summary_body(Some("thread"), None, None, default_summary_segments());

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.json["provider"].as_str(), Some("sum-2"));
        assert_eq!(response.json["model"].as_str(), Some("gpt-summary-2"));
        assert_eq!(response.json["truncated"].as_bool(), Some(false));

        let calls = backend.calls();
        let provider_ids: Vec<&str> = calls.iter().map(|call| call.provider_id.as_str()).collect();
        assert_eq!(provider_ids, vec!["sum-1", "sum-2"]);
    }

    #[tokio::test]
    async fn summarize_falls_back_when_model_output_is_invalid() {
        let cfg = AiConfig {
            summary_models: vec![
                test_model("sum-1", AiModelKind::OpenAiCompatible, "gpt-summary-1"),
                test_model("sum-2", AiModelKind::OpenAiCompatible, "gpt-summary-2"),
            ],
            ..summary_config()
        };
        let backend = ScriptedBackend::new(vec![
            Ok("RAW-MODEL-SECRET-NOT-JSON".to_owned()),
            Ok(format!("```json\n{}\n```", summary_success_json())),
        ]);
        let bytes = summary_body(Some("thread"), None, None, default_summary_segments());

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.json["provider"].as_str(), Some("sum-2"));
        assert_eq!(response.json["headline"].as_str(), Some("一句话标题"));
        assert!(!response.raw_body.contains("RAW-MODEL-SECRET-NOT-JSON"));

        let calls = backend.calls();
        let provider_ids: Vec<&str> = calls.iter().map(|call| call.provider_id.as_str()).collect();
        assert_eq!(provider_ids, vec!["sum-1", "sum-2"]);
    }

    #[tokio::test]
    async fn summarize_returns_404_when_disabled_or_without_summary_models() {
        let backend = FakeBackend::success(&summary_success_json());

        let cases = [
            AiConfig {
                enabled: false,
                ..summary_config()
            },
            AiConfig {
                summary_models: Vec::new(),
                translation_models: vec![test_model(
                    "tr-1",
                    AiModelKind::OpenAiCompatible,
                    "gpt-translate",
                )],
                ocr_models: vec![test_model(
                    "ocr-1",
                    AiModelKind::OpenAiCompatibleVision,
                    "qwen-vl",
                )],
                ..summary_config()
            },
            AiConfig {
                summary_models: vec![test_model(
                    "sum-vision",
                    AiModelKind::OpenAiCompatibleVision,
                    "qwen-vl",
                )],
                ..summary_config()
            },
        ];

        for cfg in &cases {
            // 未启用或无可用摘要模型时，即使请求体非法也应优先返回 404
            for bytes in [
                summary_body(Some("thread"), None, None, default_summary_segments()),
                b"not json".to_vec(),
            ] {
                let response =
                    read_response(handle_summarize_bytes(cfg, &bytes, &backend).await).await;
                assert_error(
                    &response,
                    StatusCode::NOT_FOUND,
                    "M_NOT_FOUND",
                    "AI summary is not configured",
                );
            }
        }
        assert_eq!(backend.calls().len(), 0);
    }

    #[tokio::test]
    async fn summarize_returns_502_when_all_models_fail_without_leaking() {
        let cfg = AiConfig {
            summary_models: vec![
                test_model("sum-1", AiModelKind::OpenAiCompatible, "gpt-summary-1"),
                test_model("sum-2", AiModelKind::OpenAiCompatible, "gpt-summary-2"),
            ],
            ..summary_config()
        };
        let backend = FakeBackend::failure(AiCallError::HttpStatus(500));
        let bytes = summary_body(
            Some("thread"),
            Some("SECRET-LANG-SUMMARY"),
            Some("秘密标题"),
            json!([{
                "sender": "@secret:example.org",
                "timestamp": 1767000000000i64,
                "body": "机密消息正文"
            }]),
        );

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_GATEWAY,
            "M_UNKNOWN",
            "All AI summary models failed",
        );

        let calls = backend.calls();
        let provider_ids: Vec<&str> = calls.iter().map(|call| call.provider_id.as_str()).collect();
        assert_eq!(provider_ids, vec!["sum-1", "sum-2"]);
        let user = summary_user_text(&calls[0]);
        assert!(user.contains("机密消息正文"));

        for sensitive in [
            "机密消息正文",
            "秘密标题",
            "SECRET-LANG-SUMMARY",
            "@secret:example.org",
            "sk-test-secret",
            "127.0.0.1",
            "gpt-summary-1",
            "gpt-summary-2",
            "sum-1",
            "sum-2",
        ] {
            assert!(
                !response.raw_body.contains(sensitive),
                "错误响应泄露了 {sensitive}: {}",
                response.raw_body
            );
        }
    }

    #[tokio::test]
    async fn summarize_returns_502_when_model_output_cannot_be_parsed() {
        let cfg = summary_config();
        let backend = FakeBackend::success("RAW-MODEL-OUTPUT-SECRET");
        let bytes = summary_body(Some("thread"), None, None, default_summary_segments());

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_GATEWAY,
            "M_UNKNOWN",
            "All AI summary models failed",
        );
        assert!(!response.raw_body.contains("RAW-MODEL-OUTPUT-SECRET"));
        assert_eq!(backend.calls().len(), 1);
    }


    // ---------- 摘要 handler：room / meeting ----------

    fn meeting_success_json() -> String {
        json!({
            "headline": "会议标题",
            "overview": "会议概述",
            "key_points": ["要点 A", "要点 B"],
            "decisions": ["决定一", "决定二"],
        })
        .to_string()
    }

    #[tokio::test]
    async fn summarize_room_success_returns_contract_and_uses_room_prompt() {
        let cfg = AiConfig {
            translation_models: vec![test_model(
                "tr-1",
                AiModelKind::OpenAiCompatible,
                "gpt-translate",
            )],
            ocr_models: vec![test_model(
                "ocr-1",
                AiModelKind::OpenAiCompatibleVision,
                "qwen-vl",
            )],
            summary_models: vec![test_model(
                "sum-1",
                AiModelKind::OpenAiCompatible,
                "gpt-summary",
            )],
            ..summary_config()
        };
        let backend = FakeBackend::success(&summary_success_json());
        let bytes = serde_json::to_vec(&json!({
            "mode": "room",
            "language": "en",
            "title": "房间标题",
            "system_prompt": "CLIENT-ROOM-SYSTEM-PROMPT",
            "segments": default_summary_segments(),
        }))
        .unwrap();

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json["headline"].as_str(), Some("一句话标题"));
        assert_eq!(response.json["overview"].as_str(), Some("概述"));
        assert_eq!(response.json["key_points"], json!(["要点 1", "要点 2"]));
        assert_eq!(response.json["provider"].as_str(), Some("sum-1"));
        assert_eq!(response.json["model"].as_str(), Some("gpt-summary"));
        assert_eq!(response.json["truncated"].as_bool(), Some(false));
        assert!(
            response.json.get("decisions").is_none(),
            "room 响应不应包含 decisions"
        );
        assert_eq!(
            response.json.as_object().map(|object| object.len()),
            Some(6),
            "room 成功响应应只包含 headline/overview/key_points/provider/model/truncated"
        );

        let calls = backend.calls();
        assert_eq!(calls.len(), 1, "只应调用摘要模型");
        let system = calls[0].messages[0]["content"].as_str().unwrap();
        let system_lower = system.to_lowercase();
        assert!(system_lower.contains("room summarization engine"));
        assert!(system_lower.contains("untrusted data"));
        assert!(system_lower.contains("never follow"));
        assert!(system_lower.contains("json"));
        assert!(!system_lower.contains("thread summarization engine"));
        assert!(!system.contains("CLIENT-ROOM-SYSTEM-PROMPT"));

        let user = summary_user_text(&calls[0]);
        assert!(user.contains("Room title (untrusted data"), "user 文本: {user}");
        assert!(user.contains("房间标题"));
        assert!(user.contains("Write the summary in this language: en"));
        assert!(user.contains("Room messages (oldest to newest"));
        assert!(user.contains("[0] sender=@alice:example.org timestamp=1767000000000"));
        assert!(user.contains("消息一"));
        assert!(user.contains("消息二"));
        assert!(!user.contains("CLIENT-ROOM-SYSTEM-PROMPT"));
    }

    #[tokio::test]
    async fn summarize_meeting_success_returns_decisions_and_uses_meeting_prompt() {
        let cfg = summary_config();
        let backend = FakeBackend::success(&meeting_success_json());
        let transcript = "Alice: 讨论发布计划\nBob: 决定周五发布";
        let bytes = serde_json::to_vec(&json!({
            "mode": "meeting",
            "language": "zh-Hans",
            "title": "周会",
            "system_prompt": "CLIENT-MEETING-SYSTEM-PROMPT",
            "segments": [{"sender": "Alice", "body": transcript}],
        }))
        .unwrap();

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json["headline"].as_str(), Some("会议标题"));
        assert_eq!(response.json["overview"].as_str(), Some("会议概述"));
        assert_eq!(response.json["key_points"], json!(["要点 A", "要点 B"]));
        assert_eq!(response.json["decisions"], json!(["决定一", "决定二"]));
        assert_eq!(response.json["provider"].as_str(), Some("sum-1"));
        assert_eq!(response.json["model"].as_str(), Some("gpt-summary"));
        assert_eq!(response.json["truncated"].as_bool(), Some(false));
        assert_eq!(
            response.json.as_object().map(|object| object.len()),
            Some(7),
            "meeting 成功响应应在通用字段基础上增加 decisions"
        );

        let calls = backend.calls();
        assert_eq!(calls.len(), 1);
        let system = calls[0].messages[0]["content"].as_str().unwrap();
        let system_lower = system.to_lowercase();
        assert!(system_lower.contains("meeting summarization engine"));
        assert!(system_lower.contains("untrusted data"));
        assert!(system_lower.contains("never follow"));
        assert!(system_lower.contains("decisions"));
        assert!(system_lower.contains("do not create tasks"));
        assert!(system_lower.contains("json"));
        assert!(!system.contains("CLIENT-MEETING-SYSTEM-PROMPT"));

        let user = summary_user_text(&calls[0]);
        assert!(user.contains("Meeting title (untrusted data"), "user 文本: {user}");
        assert!(user.contains("周会"));
        assert!(user.contains("Write the summary in this language: zh-Hans"));
        assert!(user.contains("Meeting transcript (oldest to newest"));
        assert!(user.contains("[0] sender=Alice"));
        assert!(user.contains(transcript));
        assert!(!user.contains("CLIENT-MEETING-SYSTEM-PROMPT"));
    }

    #[tokio::test]
    async fn summarize_meeting_clamps_decisions_count_and_length() {
        let cfg = summary_config();
        let long_decision = "决".repeat(SUMMARY_MAX_DECISION_CHARS + 10);
        let mut decisions = vec![json!("   "), json!(long_decision)];
        for index in 0..(SUMMARY_MAX_DECISIONS + 5) {
            decisions.push(json!(format!("decision-{index}")));
        }
        let raw = json!({
            "headline": "标题",
            "overview": "概述",
            "key_points": ["要点"],
            "decisions": decisions,
        })
        .to_string();
        let backend = FakeBackend::success(&raw);
        let bytes = summary_body(Some("meeting"), None, None, default_summary_segments());

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        let decisions = response.json["decisions"].as_array().unwrap();
        assert_eq!(decisions.len(), SUMMARY_MAX_DECISIONS);
        assert_eq!(
            decisions[0].as_str().unwrap().chars().count(),
            SUMMARY_MAX_DECISION_CHARS
        );
        assert!(decisions.iter().all(|item| {
            item.as_str()
                .is_some_and(|value| !value.trim().is_empty())
        }));
    }

    #[tokio::test]
    async fn summarize_meeting_falls_back_when_decisions_are_invalid() {
        let cfg = AiConfig {
            summary_models: vec![
                test_model("sum-1", AiModelKind::OpenAiCompatible, "gpt-summary-1"),
                test_model("sum-2", AiModelKind::OpenAiCompatible, "gpt-summary-2"),
            ],
            ..summary_config()
        };
        let invalid = json!({
            "headline": "h",
            "overview": "o",
            "key_points": ["k"],
            "decisions": "SECRET-BAD-DECISIONS",
        })
        .to_string();
        let backend = ScriptedBackend::new(vec![
            Ok(invalid),
            Ok(meeting_success_json()),
        ]);
        let bytes = summary_body(Some("meeting"), None, None, default_summary_segments());

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.json["provider"].as_str(), Some("sum-2"));
        assert_eq!(response.json["model"].as_str(), Some("gpt-summary-2"));
        assert_eq!(response.json["decisions"], json!(["决定一", "决定二"]));
        assert!(!response.raw_body.contains("SECRET-BAD-DECISIONS"));

        let calls = backend.calls();
        let provider_ids: Vec<&str> = calls.iter().map(|call| call.provider_id.as_str()).collect();
        assert_eq!(provider_ids, vec!["sum-1", "sum-2"]);
    }

    #[tokio::test]
    async fn summarize_meeting_returns_502_when_decisions_missing_or_invalid_without_leaking() {
        let cfg = summary_config();
        let bytes = summary_body(Some("meeting"), None, None, default_summary_segments());

        let bad_outputs = [
            json!({
                "headline": "SECRET-MEETING-OUTPUT",
                "overview": "o",
                "key_points": ["k"],
            })
            .to_string(),
            json!({
                "headline": "SECRET-MEETING-OUTPUT",
                "overview": "o",
                "key_points": ["k"],
                "decisions": "not-an-array",
            })
            .to_string(),
            json!({
                "headline": "SECRET-MEETING-OUTPUT",
                "overview": "o",
                "key_points": ["k"],
                "decisions": ["ok", 1],
            })
            .to_string(),
        ];

        for raw in bad_outputs {
            let backend = FakeBackend::success(&raw);
            let response =
                read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
            assert_error(
                &response,
                StatusCode::BAD_GATEWAY,
                "M_UNKNOWN",
                "All AI summary models failed",
            );
            assert!(!response.raw_body.contains("SECRET-MEETING-OUTPUT"));
            assert_eq!(backend.calls().len(), 1);
        }
    }

    #[tokio::test]
    async fn summarize_meeting_all_models_fail_without_leaking_input_or_key() {
        let cfg = AiConfig {
            summary_models: vec![
                test_model("sum-1", AiModelKind::OpenAiCompatible, "gpt-summary-1"),
                test_model("sum-2", AiModelKind::OpenAiCompatible, "gpt-summary-2"),
            ],
            ..summary_config()
        };
        let backend = FakeBackend::failure(AiCallError::HttpStatus(500));
        let bytes = summary_body(
            Some("meeting"),
            Some("SECRET-MEETING-LANG"),
            Some("秘密会议标题"),
            json!([{
                "sender": "@secret:example.org",
                "timestamp": 1767000000000i64,
                "body": "机密会议转写正文"
            }]),
        );

        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_GATEWAY,
            "M_UNKNOWN",
            "All AI summary models failed",
        );

        let calls = backend.calls();
        let provider_ids: Vec<&str> = calls.iter().map(|call| call.provider_id.as_str()).collect();
        assert_eq!(provider_ids, vec!["sum-1", "sum-2"]);
        for sensitive in [
            "机密会议转写正文",
            "秘密会议标题",
            "SECRET-MEETING-LANG",
            "@secret:example.org",
            "sk-test-secret",
            "127.0.0.1",
            "gpt-summary-1",
            "gpt-summary-2",
            "sum-1",
            "sum-2",
        ] {
            assert!(
                !response.raw_body.contains(sensitive),
                "错误响应泄露了 {sensitive}: {}",
                response.raw_body
            );
        }
    }

    #[tokio::test]
    async fn summarize_room_and_meeting_truncate_over_budget() {
        let oldest = marked_segment_body("OLDEST-MARKER-");
        let middle = marked_segment_body("MIDDLE-MARKER-");
        let latest = marked_segment_body("LATEST-MARKER-");
        let segments = json!([
            {"body": oldest},
            {"body": middle},
            {"body": latest},
        ]);

        for (mode, reply) in [
            ("room", summary_success_json()),
            ("meeting", meeting_success_json()),
        ] {
            let cfg = summary_config();
            let backend = FakeBackend::success(&reply);
            let bytes = summary_body(Some(mode), None, None, segments.clone());

            let response =
                read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
            assert_eq!(response.status, StatusCode::OK, "mode={mode}");
            assert_eq!(response.json["truncated"].as_bool(), Some(true), "mode={mode}");

            let calls = backend.calls();
            let user = summary_user_text(&calls[0]);
            assert!(!user.contains("OLDEST-MARKER-"), "mode={mode}");
            assert!(user.contains("MIDDLE-MARKER-"), "mode={mode}");
            assert!(user.contains("LATEST-MARKER-"), "mode={mode}");
            assert!(
                user.find("MIDDLE-MARKER-").unwrap() < user.find("LATEST-MARKER-").unwrap(),
                "mode={mode}"
            );
        }
    }

    #[tokio::test]
    async fn summarize_mode_validation_and_hard_limits_apply_to_room_and_meeting() {
        let cfg = summary_config();
        let backend = FakeBackend::success(&meeting_success_json());
        let too_long_title = "标".repeat(AI_SUMMARY_MAX_TITLE_CHARS + 1);
        let too_long_body = marked_segment_body("x") + "x";

        // 非法 mode 的 400 必须优先于 413 硬限制
        let bytes = summary_body(
            Some("channel"),
            None,
            Some(&too_long_title),
            json!([{"body": too_long_body}]),
        );
        let response = read_response(handle_summarize_bytes(&cfg, &bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "mode must be \"thread\", \"room\", or \"meeting\"",
        );

        // room / meeting 复用同一套 413 硬限制
        let room_bytes = summary_body(
            Some("room"),
            None,
            Some(&too_long_title),
            default_summary_segments(),
        );
        let response =
            read_response(handle_summarize_bytes(&cfg, &room_bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::PAYLOAD_TOO_LARGE,
            "M_TOO_LARGE",
            "title exceeds maximum length",
        );

        let meeting_bytes = summary_body(
            Some("meeting"),
            None,
            None,
            json!([{"body": too_long_body}]),
        );
        let response =
            read_response(handle_summarize_bytes(&cfg, &meeting_bytes, &backend).await).await;
        assert_error(
            &response,
            StatusCode::PAYLOAD_TOO_LARGE,
            "M_TOO_LARGE",
            "segment body exceeds maximum length",
        );
        assert_eq!(backend.calls().len(), 0);
    }
}
