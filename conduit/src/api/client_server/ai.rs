//! AI 翻译与 AI OCR 的客户端 API handler。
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
        AiFallbackError, ChatBackend, ContextEntry, OpenAiCompatibleBackend,
        build_ocr_messages, build_translate_messages, complete_with_fallback, trim_context,
    },
    services,
};

/// AI 翻译接口的请求体上限（1 MiB）。
pub const AI_TRANSLATE_BODY_LIMIT: usize = 1024 * 1024;

/// AI OCR 接口的请求体上限：Base64 膨胀后的图片大小加上 JSON 包装的余量。
pub fn ai_ocr_body_limit(max_image_bytes: usize) -> usize {
    (max_image_bytes.saturating_mul(4) / 3).saturating_add(1024 * 1024)
}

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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use base64::engine::general_purpose;
    use conduit_config::{AiConfig, AiModelConfig, AiModelKind};
    use http::HeaderValue;
    use serde_json::{Value, json};

    use super::*;
    use crate::service::ai::AiCallError;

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
}
