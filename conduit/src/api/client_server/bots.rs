//! Bot 管理 HTTP API handler（仅服务器管理员可用）。
//!
//! 路由前缀：`/_matrix/client/unstable/im.neboer.bot/admin/bots`。
//!
//! 本模块提供管理员鉴权中间件 [`bot_admin_guard`]、各端点 handler、把
//! [`crate::Error`] 映射为稳定 Matrix JSON 错误的辅助函数，以及不依赖全局
//! `services()` 的纯函数单元测试。所有成功与错误响应均为
//! `Content-Type: application/json`，错误体格式为
//! `{"errcode":"...","error":"..."}`。
//!
//! 路由注册、`DefaultBodyLimit` 以及 CSRF/CORS 由 `main.rs` 集成阶段统一处理，
//! 本模块不直接操作 Router。

use axum::{
    body::{Body, Bytes},
    extract::{
        Extension, Path, Request,
        rejection::{BytesRejection, PathRejection},
    },
    middleware::Next,
    response::Response,
};
use http::{HeaderMap, StatusCode, header};
use ruma::{
    OwnedDeviceId, OwnedRoomId, OwnedUserId, RoomId,
    api::error::ErrorKind,
    profile::ProfileFieldValue,
};
use serde::{Deserialize, Serialize};

use crate::{
    Error,
    service::bots::{BotDeviceCredentials, BotRecord, CreatedBot, validate_bot_name},
    services,
};

/// Bot 管理接口请求体上限：64 KiB。
pub const BOT_ADMIN_BODY_LIMIT: usize = 64 * 1024;

/// 已通过管理员校验的调用者信息。
///
/// 由 [`bot_admin_guard`] 写入请求扩展，供各 handler 通过
/// `Extension<BotAdminUser>` 提取。
#[derive(Clone, Debug)]
pub struct BotAdminUser(pub OwnedUserId);

// ---------- 响应体 ----------

/// 标准 Matrix 错误响应体。
#[derive(Debug, Serialize)]
struct ErrorResponse<'a> {
    errcode: &'a str,
    error: &'a str,
}

/// 空 JSON 对象 `{}` 响应体（删除、接受/拒绝邀请等端点使用）。
#[derive(Debug, Serialize)]
struct EmptyResponse {}

/// 创建 Bot 成功响应（唯一一次返回明文 `api_key`）。
#[derive(Debug, Serialize)]
struct CreateBotResponse {
    app_id: String,
    api_key: String,
    name: String,
    user_id: OwnedUserId,
    auto_accept_invites: bool,
    created_by: OwnedUserId,
    created_at: u64,
}

impl From<CreatedBot> for CreateBotResponse {
    fn from(created: CreatedBot) -> Self {
        let CreatedBot { bot, api_key } = created;
        let BotRecord {
            app_id,
            name,
            user_id,
            created_by,
            created_at,
            auto_accept_invites,
            ..
        } = bot;
        Self {
            app_id,
            api_key,
            name,
            user_id,
            auto_accept_invites,
            created_by,
            created_at,
        }
    }
}

/// Bot 详情响应体（不包含 `api_key` 与 `api_key_hash`）。
#[derive(Debug, Serialize)]
struct BotDetailResponse {
    app_id: String,
    name: String,
    user_id: OwnedUserId,
    auto_accept_invites: bool,
    created_by: OwnedUserId,
    created_at: u64,
    api_key_prefix: String,
    enabled: bool,
}

impl From<BotRecord> for BotDetailResponse {
    fn from(bot: BotRecord) -> Self {
        let BotRecord {
            app_id,
            name,
            user_id,
            auto_accept_invites,
            created_by,
            created_at,
            api_key_prefix,
            enabled,
            ..
        } = bot;
        Self {
            app_id,
            name,
            user_id,
            auto_accept_invites,
            created_by,
            created_at,
            api_key_prefix,
            enabled,
        }
    }
}

/// Bot 列表响应体。
#[derive(Debug, Serialize)]
struct BotListResponse {
    bots: Vec<BotDetailResponse>,
}

/// 轮换 API key 响应体。
#[derive(Debug, Serialize)]
struct RotateKeyResponse {
    app_id: String,
    api_key: String,
}

/// 创建/轮换 bot device 响应体（`access_token` 只在此时返回）。
///
/// 手写 `Debug` 对 `access_token` 脱敏，避免调试输出泄露明文。
#[derive(Serialize)]
struct BotDeviceResponse {
    user_id: OwnedUserId,
    device_id: OwnedDeviceId,
    access_token: String,
}

impl std::fmt::Debug for BotDeviceResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BotDeviceResponse")
            .field("user_id", &self.user_id)
            .field("device_id", &self.device_id)
            .field(
                "access_token",
                &if self.access_token.is_empty() {
                    "not set"
                } else {
                    "set (redacted)"
                },
            )
            .finish()
    }
}

impl From<BotDeviceCredentials> for BotDeviceResponse {
    fn from(credentials: BotDeviceCredentials) -> Self {
        let BotDeviceCredentials {
            user_id,
            device_id,
            access_token,
        } = credentials;
        Self {
            user_id,
            device_id,
            access_token,
        }
    }
}

/// 待处理邀请列表响应体。
#[derive(Debug, Serialize)]
struct InviteListResponse {
    room_ids: Vec<String>,
}

// ---------- 统一 HTTP 错误 ----------

/// 本模块内部使用的 HTTP 错误描述。
#[derive(Debug, Clone, PartialEq, Eq)]
struct BotHttpError {
    status: StatusCode,
    errcode: &'static str,
    error: String,
}

impl BotHttpError {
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

    fn forbidden() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            errcode: "M_FORBIDDEN",
            error: "Admin access required".to_owned(),
        }
    }

    fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            errcode: "M_UNKNOWN",
            error: "Internal server error".to_owned(),
        }
    }

    fn not_found(error: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            errcode: "M_NOT_FOUND",
            error: error.to_owned(),
        }
    }

    fn bad_state(error: &str) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            errcode: "M_BAD_STATE",
            error: error.to_owned(),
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

    /// 把 `crate::Error` 映射为稳定的 HTTP 错误。
    ///
    /// - `BadRequest(NotFound, msg)` → 404 `M_NOT_FOUND`
    /// - `BadRequest(BadState, msg)` / `Conflict(msg)` → 409 `M_BAD_STATE`
    /// - `BadRequest(InvalidParam | InvalidUsername, msg)` → 400 `M_INVALID_PARAM`
    /// - `BadRequest(BadJson, msg)` → 400 `M_BAD_JSON`
    /// - `BadRequest(Forbidden, msg)` → 403 `M_FORBIDDEN`
    /// - `BadRequest(Unknown, msg)` → 500 `M_UNKNOWN`（服务层受控消息）
    /// - 其余未识别 `BadRequest` 与数据库/内部错误 → 500 `M_UNKNOWN`（静态文案）
    ///
    /// 仅记录错误类别，不记录消息、令牌或任何用户内容。
    fn from_error(error: Error) -> Self {
        match error {
            Error::BadRequest(kind, message) => match kind {
                ErrorKind::NotFound => Self::not_found(message),
                ErrorKind::BadState => Self::bad_state(message),
                ErrorKind::InvalidParam | ErrorKind::InvalidUsername => {
                    Self::invalid_param(message)
                }
                ErrorKind::BadJson => Self::bad_json(message),
                ErrorKind::Forbidden => Self {
                    status: StatusCode::FORBIDDEN,
                    errcode: "M_FORBIDDEN",
                    error: message.to_owned(),
                },
                ErrorKind::Unknown => Self {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    errcode: "M_UNKNOWN",
                    error: message.to_owned(),
                },
                _ => Self::internal(),
            },
            Error::Conflict(message) => Self::bad_state(message),
            other => {
                let error_kind = std::mem::discriminant(&other);
                tracing::error!(?error_kind, "Bot admin service call failed");
                Self::internal()
            }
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

/// 构造带 `Cache-Control: no-store` 的 JSON 响应（含明文凭据的端点使用）。
fn json_response_no_store<T: Serialize>(status: StatusCode, payload: &T) -> Response {
    let body = serde_json::to_vec(payload).expect("JSON 响应序列化不应失败");
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(body))
        .expect("响应头均为静态合法值")
}

/// 把 `Error` 直接转换为响应。
fn error_response(error: Error) -> Response {
    BotHttpError::from_error(error).into_response()
}

// ---------- 鉴权 ----------

/// 从 `Authorization` 头解析 Bearer token（scheme 大小写不敏感）。
///
/// - 缺少头，或 Bearer scheme 后 token 为空：`M_MISSING_TOKEN`
/// - scheme 不是 Bearer，或头不是合法 UTF-8：`M_UNKNOWN_TOKEN`
fn extract_bearer_token(headers: &HeaderMap) -> Result<&str, BotHttpError> {
    let Some(header_value) = headers.get(header::AUTHORIZATION) else {
        return Err(BotHttpError::missing_token());
    };
    let Ok(value) = header_value.to_str() else {
        return Err(BotHttpError::unknown_token());
    };
    let value = value.trim();
    let (scheme, rest) = match value.split_once(char::is_whitespace) {
        Some((scheme, rest)) => (scheme, rest.trim()),
        None => (value, ""),
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(BotHttpError::unknown_token());
    }
    if rest.is_empty() {
        return Err(BotHttpError::missing_token());
    }
    Ok(rest)
}

/// 校验访问令牌并确认调用者当前是服务器管理员。
///
/// 错误日志只记录错误类别，不记录 token 或数据库细节。
async fn authorize_bot_admin(headers: &HeaderMap) -> Result<OwnedUserId, BotHttpError> {
    let token = extract_bearer_token(headers)?;

    let user_id = match services().users.find_from_token(token) {
        Ok(Some((user_id, _device_id))) => user_id,
        Ok(None) => return Err(BotHttpError::unknown_token()),
        Err(error) => {
            let error_kind = std::mem::discriminant(&error);
            tracing::error!(?error_kind, "Bot admin access token lookup failed");
            return Err(BotHttpError::internal());
        }
    };

    match services().users.is_admin(&user_id) {
        Ok(true) => Ok(user_id),
        Ok(false) => Err(BotHttpError::forbidden()),
        Err(error) => {
            let error_kind = std::mem::discriminant(&error);
            tracing::error!(?error_kind, "Bot admin privilege check failed");
            Err(BotHttpError::internal())
        }
    }
}

/// Bot 管理路由的鉴权中间件：在请求体解析前执行。
///
/// 成功后把 [`BotAdminUser`] 写入请求扩展。
pub async fn bot_admin_guard(req: Request, next: Next) -> Response {
    match authorize_bot_admin(req.headers()).await {
        Ok(user_id) => {
            let mut req = req;
            req.extensions_mut().insert(BotAdminUser(user_id));
            next.run(req).await
        }
        Err(error) => error.into_response(),
    }
}

// ---------- 请求体解析 ----------

/// 读取请求体并检查大小上限。
fn read_body(body: Result<Bytes, BytesRejection>) -> Result<Bytes, BotHttpError> {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(rejection) => {
            return Err(if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                BotHttpError::too_large("Request body is too large")
            } else {
                BotHttpError::bad_json("Failed to read request body")
            });
        }
    };
    // 兜底检查：即使集成阶段没有挂 DefaultBodyLimit，也强制 64 KiB 上限
    if bytes.len() > BOT_ADMIN_BODY_LIMIT {
        return Err(BotHttpError::too_large("Request body is too large"));
    }
    Ok(bytes)
}

/// 把字节解析为 JSON 对象，失败统一为 400 `M_BAD_JSON`。
///
/// 先解析为 `Value` 并显式要求顶层是对象，避免 serde 把 JSON 数组按位置
/// 反序列化为结构体而绕过字段校验。
fn parse_json_body<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, BotHttpError> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|_| BotHttpError::bad_json("Invalid JSON body"))?;
    if !value.is_object() {
        return Err(BotHttpError::bad_json("Invalid JSON body"));
    }
    serde_json::from_value(value).map_err(|_| BotHttpError::bad_json("Invalid JSON body"))
}

/// `POST /bots` 请求体原始结构。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCreateBotRequest {
    /// 缺少 name 时按空名称处理，返回 `M_INVALID_PARAM` 而非 JSON 解析错误。
    #[serde(default)]
    name: Option<String>,
    #[serde(default = "default_auto_accept_invites")]
    auto_accept_invites: bool,
}

fn default_auto_accept_invites() -> bool {
    true
}

/// 校验后的创建请求。
#[derive(Debug, PartialEq, Eq)]
struct CreateBotRequest {
    name: String,
    auto_accept_invites: bool,
}

/// 解析并校验创建 Bot 请求体。
fn parse_create_request(bytes: &[u8]) -> Result<CreateBotRequest, BotHttpError> {
    let raw: RawCreateBotRequest = parse_json_body(bytes)?;
    let name = validate_bot_name(raw.name.as_deref().unwrap_or_default())
        .map_err(BotHttpError::from_error)?;
    Ok(CreateBotRequest {
        name,
        auto_accept_invites: raw.auto_accept_invites,
    })
}

/// `PATCH /bots/{app_id}` 请求体原始结构。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawUpdateBotRequest {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    auto_accept_invites: Option<bool>,
}

/// 校验后的更新请求。
#[derive(Debug, PartialEq, Eq)]
struct UpdateBotRequest {
    name: Option<String>,
    auto_accept_invites: Option<bool>,
}

/// 解析并校验更新 Bot 请求体；至少需要提供一个可更新字段。
fn parse_update_request(bytes: &[u8]) -> Result<UpdateBotRequest, BotHttpError> {
    let RawUpdateBotRequest {
        name,
        auto_accept_invites,
    } = parse_json_body(bytes)?;
    let name = match name {
        Some(name) => Some(validate_bot_name(&name).map_err(BotHttpError::from_error)?),
        None => None,
    };
    if name.is_none() && auto_accept_invites.is_none() {
        return Err(BotHttpError::invalid_param("No bot fields to update"));
    }
    Ok(UpdateBotRequest {
        name,
        auto_accept_invites,
    })
}

/// 校验路径参数中的 room_id（axum 的 `Path` 已做 URL 解码）。
fn parse_room_id(raw: &str) -> Result<OwnedRoomId, BotHttpError> {
    RoomId::parse(raw).map_err(|_| BotHttpError::invalid_param("Invalid room_id"))
}

/// 校验路径参数中的 device_id。
///
/// Matrix device_id 是不透明字符串，但这里拒绝空值、超过 255 字节与控制字符，
/// 避免把明显的畸形路径参数转发到设备存储层。
fn parse_device_id(raw: &str) -> Result<OwnedDeviceId, BotHttpError> {
    if raw.is_empty() || raw.len() > 255 || raw.chars().any(char::is_control) {
        return Err(BotHttpError::invalid_param("Invalid device_id"));
    }
    Ok(OwnedDeviceId::from(raw))
}

/// `POST /bots/{app_id}/device` 请求体原始结构（整个 body 可选）。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCreateDeviceRequest {
    #[serde(default)]
    display_name: Option<String>,
}

/// 解析可选 body；空 body 视为 `display_name = None`。
fn parse_create_device_request(bytes: &[u8]) -> Result<Option<String>, BotHttpError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let raw: RawCreateDeviceRequest = parse_json_body(bytes)?;
    Ok(raw.display_name)
}

/// 把 axum 的 `PathRejection`（例如非法 UTF-8 percent-encoding）统一映射为 JSON 错误。
fn parse_path<T>(result: Result<Path<T>, PathRejection>) -> Result<T, BotHttpError> {
    result
        .map(|Path(value)| value)
        .map_err(|_| BotHttpError::invalid_param("Invalid path parameter"))
}

// ---------- 端点 handler ----------

/// `POST /_matrix/client/unstable/im.neboer.bot/admin/bots`
pub async fn bot_admin_create_route(
    Extension(admin): Extension<BotAdminUser>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let bytes = match read_body(body) {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let request = match parse_create_request(&bytes) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };

    match services()
        .bots
        .create_bot(&request.name, &admin.0, request.auto_accept_invites)
    {
        Ok(created) => json_response(StatusCode::CREATED, &CreateBotResponse::from(created)),
        Err(error) => error_response(error),
    }
}

/// `GET /_matrix/client/unstable/im.neboer.bot/admin/bots`
pub async fn bot_admin_list_route(Extension(_admin): Extension<BotAdminUser>) -> Response {
    match services().bots.list_bots() {
        Ok(bots) => json_response(
            StatusCode::OK,
            &BotListResponse {
                bots: bots.into_iter().map(BotDetailResponse::from).collect(),
            },
        ),
        Err(error) => error_response(error),
    }
}

/// `GET /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}`
pub async fn bot_admin_get_route(
    Extension(_admin): Extension<BotAdminUser>,
    app_id: Result<Path<String>, PathRejection>,
) -> Response {
    let app_id = match parse_path(app_id) {
        Ok(app_id) => app_id,
        Err(error) => return error.into_response(),
    };
    match services().bots.get_bot(&app_id) {
        Ok(Some(bot)) => json_response(StatusCode::OK, &BotDetailResponse::from(bot)),
        Ok(None) => BotHttpError::not_found("Bot not found").into_response(),
        Err(error) => error_response(error),
    }
}

/// `PATCH /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}`
pub async fn bot_admin_patch_route(
    Extension(_admin): Extension<BotAdminUser>,
    app_id: Result<Path<String>, PathRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let app_id = match parse_path(app_id) {
        Ok(app_id) => app_id,
        Err(error) => return error.into_response(),
    };
    let bytes = match read_body(body) {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let request = match parse_update_request(&bytes) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };

    match services().bots.update_bot(
        &app_id,
        request.name.as_deref(),
        request.auto_accept_invites,
        None,
    ) {
        Ok(bot) => {
            // bot 改名时同步更新虚拟 Matrix 用户的 DisplayName profile
            if request.name.is_some()
                && let Err(error) = services().users.set_profile_field(
                    &bot.user_id,
                    &ProfileFieldValue::DisplayName(bot.name.clone()),
                )
            {
                return error_response(error);
            }
            json_response(StatusCode::OK, &BotDetailResponse::from(bot))
        }
        Err(error) => error_response(error),
    }
}

/// `DELETE /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}`
pub async fn bot_admin_delete_route(
    Extension(_admin): Extension<BotAdminUser>,
    app_id: Result<Path<String>, PathRejection>,
) -> Response {
    let app_id = match parse_path(app_id) {
        Ok(app_id) => app_id,
        Err(error) => return error.into_response(),
    };
    match services().bots.delete_bot(&app_id) {
        Ok(()) => json_response(StatusCode::OK, &EmptyResponse {}),
        Err(error) => error_response(error),
    }
}

/// `POST /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}/rotate-key`
pub async fn bot_admin_rotate_key_route(
    Extension(_admin): Extension<BotAdminUser>,
    app_id: Result<Path<String>, PathRejection>,
) -> Response {
    let app_id = match parse_path(app_id) {
        Ok(app_id) => app_id,
        Err(error) => return error.into_response(),
    };
    match services().bots.rotate_api_key(&app_id) {
        Ok((bot, api_key)) => json_response(
            StatusCode::OK,
            &RotateKeyResponse {
                app_id: bot.app_id,
                api_key,
            },
        ),
        Err(error) => error_response(error),
    }
}

/// `POST /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}/device`
///
/// 可选请求体 `{"display_name":"..."}`；成功返回 201 与一次性 `access_token`。
pub async fn bot_admin_create_device_route(
    Extension(_admin): Extension<BotAdminUser>,
    app_id: Result<Path<String>, PathRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let app_id = match parse_path(app_id) {
        Ok(app_id) => app_id,
        Err(error) => return error.into_response(),
    };
    let bytes = match read_body(body) {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let display_name = match parse_create_device_request(&bytes) {
        Ok(display_name) => display_name,
        Err(error) => return error.into_response(),
    };
    match services()
        .bots
        .create_bot_device(&app_id, display_name)
    {
        Ok(credentials) => json_response_no_store(
            StatusCode::CREATED,
            &BotDeviceResponse::from(credentials),
        ),
        Err(error) => error_response(error),
    }
}

/// `DELETE /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}/device/{device_id}`
pub async fn bot_admin_delete_device_route(
    Extension(_admin): Extension<BotAdminUser>,
    params: Result<Path<(String, String)>, PathRejection>,
) -> Response {
    let (app_id, raw_device_id) = match parse_path(params) {
        Ok(params) => params,
        Err(error) => return error.into_response(),
    };
    let device_id = match parse_device_id(&raw_device_id) {
        Ok(device_id) => device_id,
        Err(error) => return error.into_response(),
    };
    match services().bots.delete_bot_device(&app_id, &device_id) {
        Ok(()) => json_response(StatusCode::OK, &EmptyResponse {}),
        Err(error) => error_response(error),
    }
}

/// `POST /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}/device/{device_id}/rotate-token`
pub async fn bot_admin_rotate_device_token_route(
    Extension(_admin): Extension<BotAdminUser>,
    params: Result<Path<(String, String)>, PathRejection>,
) -> Response {
    let (app_id, raw_device_id) = match parse_path(params) {
        Ok(params) => params,
        Err(error) => return error.into_response(),
    };
    let device_id = match parse_device_id(&raw_device_id) {
        Ok(device_id) => device_id,
        Err(error) => return error.into_response(),
    };
    match services()
        .bots
        .rotate_bot_device_token(&app_id, &device_id)
    {
        Ok(credentials) => json_response_no_store(
            StatusCode::OK,
            &BotDeviceResponse::from(credentials),
        ),
        Err(error) => error_response(error),
    }
}

/// `GET /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}/invites`
pub async fn bot_admin_list_invites_route(
    Extension(_admin): Extension<BotAdminUser>,
    app_id: Result<Path<String>, PathRejection>,
) -> Response {
    let app_id = match parse_path(app_id) {
        Ok(app_id) => app_id,
        Err(error) => return error.into_response(),
    };
    match services().bots.pending_invites(&app_id).await {
        Ok(room_ids) => json_response(
            StatusCode::OK,
            &InviteListResponse {
                room_ids: room_ids.into_iter().map(|id| id.to_string()).collect(),
            },
        ),
        Err(error) => error_response(error),
    }
}

/// `POST /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}/invites/{room_id}/accept`
pub async fn bot_admin_accept_invite_route(
    Extension(_admin): Extension<BotAdminUser>,
    params: Result<Path<(String, String)>, PathRejection>,
) -> Response {
    let (app_id, raw_room_id) = match parse_path(params) {
        Ok(params) => params,
        Err(error) => return error.into_response(),
    };
    let room_id = match parse_room_id(&raw_room_id) {
        Ok(room_id) => room_id,
        Err(error) => return error.into_response(),
    };
    match services().bots.accept_invite(&app_id, &room_id).await {
        Ok(()) => json_response(StatusCode::OK, &EmptyResponse {}),
        Err(error) => error_response(error),
    }
}

/// `POST /_matrix/client/unstable/im.neboer.bot/admin/bots/{app_id}/invites/{room_id}/reject`
pub async fn bot_admin_reject_invite_route(
    Extension(_admin): Extension<BotAdminUser>,
    params: Result<Path<(String, String)>, PathRejection>,
) -> Response {
    let (app_id, raw_room_id) = match parse_path(params) {
        Ok(params) => params,
        Err(error) => return error.into_response(),
    };
    let room_id = match parse_room_id(&raw_room_id) {
        Ok(room_id) => room_id,
        Err(error) => return error.into_response(),
    };
    match services().bots.reject_invite(&app_id, &room_id).await {
        Ok(()) => json_response(StatusCode::OK, &EmptyResponse {}),
        Err(error) => error_response(error),
    }
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;
    use ruma::UserId;
    use serde_json::{Value, json};

    use super::*;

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

    fn assert_bot_error(
        error: &BotHttpError,
        status: StatusCode,
        errcode: &str,
        message: &str,
    ) {
        assert_eq!(error.status, status);
        assert_eq!(error.errcode, errcode);
        assert_eq!(error.error, message);
    }

    fn header_with_auth(value: &[u8]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_bytes(value).unwrap(),
        );
        headers
    }

    fn sample_bot() -> BotRecord {
        BotRecord {
            app_id: "012345678901".to_owned(),
            name: "mybot".to_owned(),
            user_id: UserId::parse("@bot_012345678901:example.org").unwrap(),
            api_key_hash: "deadbeefcafebabe".to_owned(),
            api_key_prefix: "abc123".to_owned(),
            created_by: UserId::parse("@admin:example.org").unwrap(),
            created_at: 1_700_000_000,
            auto_accept_invites: true,
            enabled: true,
        }
    }

    // ---------- Authorization 头解析 ----------

    #[test]
    fn extract_bearer_token_missing_header_returns_missing_token() {
        let error = extract_bearer_token(&HeaderMap::new()).unwrap_err();
        assert_bot_error(
            &error,
            StatusCode::UNAUTHORIZED,
            "M_MISSING_TOKEN",
            "Missing access token",
        );
    }

    #[test]
    fn extract_bearer_token_empty_bearer_returns_missing_token() {
        let cases: [&[u8]; 4] = [b"Bearer ", b"Bearer", b"bearer   ", b"  Bearer\t "];
        for value in cases {
            let error = extract_bearer_token(&header_with_auth(value)).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::UNAUTHORIZED,
                "M_MISSING_TOKEN",
                "Missing access token",
            );
        }
    }

    #[test]
    fn extract_bearer_token_non_bearer_scheme_returns_unknown_token() {
        let cases: [&[u8]; 4] = [b"Basic abc", b"Token abc", b"abc", b"BearerX abc"];
        for value in cases {
            let error = extract_bearer_token(&header_with_auth(value)).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::UNAUTHORIZED,
                "M_UNKNOWN_TOKEN",
                "Unrecognized access token",
            );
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
        assert_bot_error(
            &error,
            StatusCode::UNAUTHORIZED,
            "M_UNKNOWN_TOKEN",
            "Unrecognized access token",
        );
    }

    #[test]
    fn auth_error_constructors_match_contract() {
        assert_bot_error(
            &BotHttpError::missing_token(),
            StatusCode::UNAUTHORIZED,
            "M_MISSING_TOKEN",
            "Missing access token",
        );
        assert_bot_error(
            &BotHttpError::unknown_token(),
            StatusCode::UNAUTHORIZED,
            "M_UNKNOWN_TOKEN",
            "Unrecognized access token",
        );
        assert_bot_error(
            &BotHttpError::forbidden(),
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "Admin access required",
        );
        assert_bot_error(
            &BotHttpError::internal(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN",
            "Internal server error",
        );
    }

    // ---------- 请求体上限 ----------

    #[test]
    fn body_limit_matches_contract_and_is_enforced() {
        assert_eq!(BOT_ADMIN_BODY_LIMIT, 64 * 1024);

        let ok = Bytes::from(vec![b'a'; BOT_ADMIN_BODY_LIMIT]);
        assert!(read_body(Ok(ok)).is_ok());

        let too_big = Bytes::from(vec![b'a'; BOT_ADMIN_BODY_LIMIT + 1]);
        let error = read_body(Ok(too_big)).unwrap_err();
        assert_bot_error(
            &error,
            StatusCode::PAYLOAD_TOO_LARGE,
            "M_TOO_LARGE",
            "Request body is too large",
        );
    }

    // ---------- 创建请求解析与校验 ----------

    #[test]
    fn parse_create_request_defaults_auto_accept_and_trims_name() {
        let request = parse_create_request(br#"{"name":"mybot"}"#).unwrap();
        assert_eq!(request.name, "mybot");
        assert!(request.auto_accept_invites);

        let request =
            parse_create_request(br#"{"name":"  my bot  ","auto_accept_invites":false}"#).unwrap();
        assert_eq!(request.name, "my bot");
        assert!(!request.auto_accept_invites);

        let request =
            parse_create_request(br#"{"name":"mybot","auto_accept_invites":true}"#).unwrap();
        assert_eq!(request.name, "mybot");
        assert!(request.auto_accept_invites);
    }

    #[test]
    fn parse_create_request_rejects_missing_or_empty_name() {
        let cases: [&[u8]; 4] = [
            b"{}",
            br#"{"name":""}"#,
            br#"{"name":"   "}"#,
            b"{\"name\":null}",
        ];
        for bytes in cases {
            let error = parse_create_request(bytes).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Bot name must not be empty",
            );
        }
    }

    #[test]
    fn parse_create_request_enforces_name_length_by_characters() {
        let max_ascii = "a".repeat(64);
        let request =
            parse_create_request(&serde_json::to_vec(&json!({"name": max_ascii})).unwrap())
                .unwrap();
        assert_eq!(request.name.chars().count(), 64);

        let max_cjk = "字".repeat(64);
        let request =
            parse_create_request(&serde_json::to_vec(&json!({"name": max_cjk})).unwrap()).unwrap();
        assert_eq!(request.name.chars().count(), 64);

        let too_long = "a".repeat(65);
        let error = parse_create_request(&serde_json::to_vec(&json!({"name": too_long})).unwrap())
            .unwrap_err();
        assert_bot_error(
            &error,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Bot name must be at most 64 characters",
        );

        let too_long_cjk = "字".repeat(65);
        let error =
            parse_create_request(&serde_json::to_vec(&json!({"name": too_long_cjk})).unwrap())
                .unwrap_err();
        assert_bot_error(
            &error,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Bot name must be at most 64 characters",
        );
    }

    #[test]
    fn parse_create_request_rejects_control_characters_in_name() {
        for name in ["bo\u{0000}ot", "bo\nbot", "bo\tbot", "bo\u{007f}ot"] {
            let bytes = serde_json::to_vec(&json!({ "name": name })).unwrap();
            let error = parse_create_request(&bytes).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Bot name contains invalid characters",
            );
        }
    }

    #[test]
    fn parse_create_request_rejects_invalid_json_and_unknown_fields() {
        let cases: [&[u8]; 7] = [
            b"",
            b"not json",
            b"[]",
            br#"{"name":123}"#,
            br#"{"name":"mybot","extra":true}"#,
            br#"{"name":"mybot","auto_accept_invites":"true"}"#,
            br#"{"name":"mybot","auto_accept_invites":null}"#,
        ];
        for bytes in cases {
            let error = parse_create_request(bytes).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
                "Invalid JSON body",
            );
        }
    }

    // ---------- 更新请求解析与校验 ----------

    #[test]
    fn parse_update_request_accepts_partial_updates() {
        let request = parse_update_request(br#"{"name":"  new name  "}"#).unwrap();
        assert_eq!(request.name.as_deref(), Some("new name"));
        assert_eq!(request.auto_accept_invites, None);

        let request = parse_update_request(br#"{"auto_accept_invites":false}"#).unwrap();
        assert_eq!(request.name, None);
        assert_eq!(request.auto_accept_invites, Some(false));

        let request =
            parse_update_request(br#"{"name":"new","auto_accept_invites":true}"#).unwrap();
        assert_eq!(request.name.as_deref(), Some("new"));
        assert_eq!(request.auto_accept_invites, Some(true));

        // name 存在但 auto_accept_invites 为 null 时，按未提供处理
        let request =
            parse_update_request(br#"{"name":"new","auto_accept_invites":null}"#).unwrap();
        assert_eq!(request.name.as_deref(), Some("new"));
        assert_eq!(request.auto_accept_invites, None);
    }

    #[test]
    fn parse_update_request_rejects_empty_update() {
        for bytes in [&b"{}"[..], br#"{"name":null}"#, br#"{"auto_accept_invites":null}"#] {
            let error = parse_update_request(bytes).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "No bot fields to update",
            );
        }
    }

    #[test]
    fn parse_update_request_validates_name() {
        let error = parse_update_request(br#"{"name":"   "}"#).unwrap_err();
        assert_bot_error(
            &error,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Bot name must not be empty",
        );

        let too_long = "a".repeat(65);
        let bytes = serde_json::to_vec(&json!({ "name": too_long })).unwrap();
        let error = parse_update_request(&bytes).unwrap_err();
        assert_bot_error(
            &error,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Bot name must be at most 64 characters",
        );

        let bytes = serde_json::to_vec(&json!({ "name": "bo\nbot" })).unwrap();
        let error = parse_update_request(&bytes).unwrap_err();
        assert_bot_error(
            &error,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Bot name contains invalid characters",
        );
    }

    #[test]
    fn parse_update_request_rejects_unknown_fields_and_invalid_json() {
        let cases: [&[u8]; 5] = [
            b"",
            b"not json",
            br#"{"enabled":false}"#,
            br#"{"name":"new","enabled":false}"#,
            br#"{"name":"new","extra":1}"#,
        ];
        for bytes in cases {
            let error = parse_update_request(bytes).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
                "Invalid JSON body",
            );
        }
    }

    // ---------- room_id 路径参数 ----------

    #[test]
    fn parse_room_id_accepts_valid_room_ids() {
        for raw in ["!abcdef:example.org", "!roomid123:example.com", "!no-colon"] {
            let room_id = parse_room_id(raw).unwrap();
            assert_eq!(room_id.as_str(), raw);
        }
    }

    #[test]
    fn parse_room_id_rejects_invalid_values() {
        let too_long = format!("!{}", "a".repeat(300));
        let cases = [
            String::new(),
            "abc".to_owned(),
            "@alice:example.org".to_owned(),
            "#alias:example.org".to_owned(),
            "!bad\0id".to_owned(),
            too_long,
        ];
        for raw in cases {
            let error = parse_room_id(&raw).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Invalid room_id",
            );
        }
    }

    #[tokio::test]
    async fn room_id_path_segment_is_url_decoded_before_validation() {
        async fn probe(
            Path((app_id, room_id)): Path<(String, String)>,
        ) -> String {
            match parse_room_id(&room_id) {
                Ok(parsed) => format!("{app_id}|{parsed}"),
                Err(_) => "invalid".to_owned(),
            }
        }

        let app = axum::Router::new().route(
            "/bots/{app_id}/invites/{room_id}/accept",
            axum::routing::post(probe),
        );
        let request = http::Request::builder()
            .method("POST")
            .uri("/bots/123/invites/%21abcdef%3Aexample.org/accept")
            .body(Body::empty())
            .unwrap();

        let response = tower::ServiceExt::oneshot(app, request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(body.to_vec()).unwrap(),
            "123|!abcdef:example.org"
        );
    }

    #[tokio::test]
    async fn invalid_utf8_path_parameter_returns_json_error() {
        async fn probe(params: Result<Path<String>, PathRejection>) -> Response {
            match parse_path(params) {
                Ok(value) => json_response(StatusCode::OK, &value),
                Err(error) => error.into_response(),
            }
        }

        let app = axum::Router::new().route("/bots/{app_id}", axum::routing::get(probe));
        let request = http::Request::builder()
            .method("GET")
            .uri("/bots/%FF")
            .body(Body::empty())
            .unwrap();

        let response = tower::ServiceExt::oneshot(app, request).await.unwrap();
        let response = read_response(response).await;
        assert_error(
            &response,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "Invalid path parameter",
        );
    }

    // ---------- 错误映射与 JSON 响应结构 ----------

    #[test]
    fn map_service_error_maps_expected_kinds() {
        let cases: [(Error, StatusCode, &str, &str); 8] = [
            (
                Error::BadRequest(ErrorKind::NotFound, "Bot not found"),
                StatusCode::NOT_FOUND,
                "M_NOT_FOUND",
                "Bot not found",
            ),
            (
                Error::BadRequest(ErrorKind::BadState, "Bot is already joined to this room"),
                StatusCode::CONFLICT,
                "M_BAD_STATE",
                "Bot is already joined to this room",
            ),
            (
                Error::BadRequest(ErrorKind::InvalidParam, "Bot name must not be empty"),
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Bot name must not be empty",
            ),
            (
                Error::BadRequest(ErrorKind::InvalidUsername, "Bad username"),
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Bad username",
            ),
            (
                Error::BadRequest(ErrorKind::Forbidden, "Forbidden"),
                StatusCode::FORBIDDEN,
                "M_FORBIDDEN",
                "Forbidden",
            ),
            (
                Error::BadRequest(ErrorKind::BadJson, "Bad JSON"),
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
                "Bad JSON",
            ),
            (
                Error::BadRequest(
                    ErrorKind::Unknown,
                    "Failed to generate a unique bot app ID",
                ),
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                "Failed to generate a unique bot app ID",
            ),
            (
                Error::Conflict("Room alias already exists"),
                StatusCode::CONFLICT,
                "M_BAD_STATE",
                "Room alias already exists",
            ),
        ];
        for (error, status, errcode, message) in cases {
            let mapped = BotHttpError::from_error(error);
            assert_bot_error(&mapped, status, errcode, message);
        }
    }

    #[tokio::test]
    async fn internal_errors_are_sanitized() {
        for error in [
            Error::BadDatabase("secret sqlite path /secret/db.sqlite"),
            Error::Initialization("secret init detail"),
            Error::BadServerResponse("secret upstream detail"),
        ] {
            let mapped = BotHttpError::from_error(error);
            assert_bot_error(
                &mapped,
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                "Internal server error",
            );

            let response = read_response(mapped.into_response()).await;
            assert_error(
                &response,
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                "Internal server error",
            );
            for sensitive in ["secret", "sqlite", "/secret/db.sqlite", "upstream"] {
                assert!(
                    !response.raw_body.contains(sensitive),
                    "错误响应泄露了 {sensitive}: {}",
                    response.raw_body
                );
            }
        }
    }

    #[tokio::test]
    async fn error_responses_have_matrix_json_shape() {
        for (error, status, errcode, message) in [
            (
                BotHttpError::bad_json("Invalid JSON body"),
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
                "Invalid JSON body",
            ),
            (
                BotHttpError::too_large("Request body is too large"),
                StatusCode::PAYLOAD_TOO_LARGE,
                "M_TOO_LARGE",
                "Request body is too large",
            ),
            (
                BotHttpError::not_found("Bot not found"),
                StatusCode::NOT_FOUND,
                "M_NOT_FOUND",
                "Bot not found",
            ),
            (
                BotHttpError::bad_state("Bot is already joined to this room"),
                StatusCode::CONFLICT,
                "M_BAD_STATE",
                "Bot is already joined to this room",
            ),
            (
                BotHttpError::forbidden(),
                StatusCode::FORBIDDEN,
                "M_FORBIDDEN",
                "Admin access required",
            ),
        ] {
            let response = read_response(error.into_response()).await;
            assert_error(&response, status, errcode, message);
        }
    }

    // ---------- 成功响应结构 ----------

    #[tokio::test]
    async fn create_response_includes_api_key_once_without_hash() {
        let created = CreatedBot {
            bot: sample_bot(),
            api_key: "secret-api-key".to_owned(),
        };
        let response =
            read_response(json_response(StatusCode::CREATED, &CreateBotResponse::from(created)))
                .await;

        assert_eq!(response.status, StatusCode::CREATED);
        assert_eq!(response.content_type, "application/json");

        let mut keys: Vec<&str> = response
            .json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "api_key",
                "app_id",
                "auto_accept_invites",
                "created_at",
                "created_by",
                "name",
                "user_id",
            ]
        );
        assert_eq!(response.json["api_key"].as_str(), Some("secret-api-key"));
        assert_eq!(response.json["app_id"].as_str(), Some("012345678901"));
        assert_eq!(response.json["name"].as_str(), Some("mybot"));
        assert_eq!(
            response.json["user_id"].as_str(),
            Some("@bot_012345678901:example.org")
        );
        assert_eq!(
            response.json["auto_accept_invites"].as_bool(),
            Some(true)
        );
        assert_eq!(
            response.json["created_by"].as_str(),
            Some("@admin:example.org")
        );
        assert_eq!(
            response.json["created_at"].as_u64(),
            Some(1_700_000_000)
        );
        assert!(!response.raw_body.contains("deadbeef"));
        assert!(response.json.get("api_key_hash").is_none());
        assert!(response.json.get("api_key_prefix").is_none());
        assert!(response.json.get("enabled").is_none());
    }

    #[tokio::test]
    async fn detail_response_has_expected_fields_and_hides_secrets() {
        let response =
            read_response(json_response(StatusCode::OK, &BotDetailResponse::from(sample_bot())))
                .await;

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json.as_object().map(|object| object.len()), Some(8));
        assert_eq!(response.json["app_id"].as_str(), Some("012345678901"));
        assert_eq!(response.json["name"].as_str(), Some("mybot"));
        assert_eq!(
            response.json["user_id"].as_str(),
            Some("@bot_012345678901:example.org")
        );
        assert_eq!(
            response.json["auto_accept_invites"].as_bool(),
            Some(true)
        );
        assert_eq!(
            response.json["created_by"].as_str(),
            Some("@admin:example.org")
        );
        assert_eq!(
            response.json["created_at"].as_u64(),
            Some(1_700_000_000)
        );
        assert_eq!(response.json["api_key_prefix"].as_str(), Some("abc123"));
        assert_eq!(response.json["enabled"].as_bool(), Some(true));
        assert!(!response.raw_body.contains("deadbeef"));
        assert!(response.json.get("api_key").is_none());
        assert!(response.json.get("api_key_hash").is_none());
    }

    #[tokio::test]
    async fn list_response_wraps_bot_details() {
        let response = read_response(json_response(
            StatusCode::OK,
            &BotListResponse {
                bots: vec![BotDetailResponse::from(sample_bot())],
            },
        ))
        .await;

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json.as_object().map(|object| object.len()), Some(1));
        let bots = response.json["bots"].as_array().unwrap();
        assert_eq!(bots.len(), 1);
        assert_eq!(bots[0]["app_id"].as_str(), Some("012345678901"));
        assert!(bots[0].get("api_key").is_none());
        assert!(bots[0].get("api_key_hash").is_none());
        assert!(!response.raw_body.contains("deadbeef"));
    }

    #[tokio::test]
    async fn rotate_and_invite_and_empty_responses_match_contract() {
        let response = read_response(json_response(
            StatusCode::OK,
            &RotateKeyResponse {
                app_id: "012345678901".to_owned(),
                api_key: "new-api-key".to_owned(),
            },
        ))
        .await;
        assert_eq!(response.json.as_object().map(|object| object.len()), Some(2));
        assert_eq!(response.json["app_id"].as_str(), Some("012345678901"));
        assert_eq!(response.json["api_key"].as_str(), Some("new-api-key"));

        let response = read_response(json_response(
            StatusCode::OK,
            &InviteListResponse {
                room_ids: vec!["!a:example.org".to_owned(), "!b:example.org".to_owned()],
            },
        ))
        .await;
        assert_eq!(response.json.as_object().map(|object| object.len()), Some(1));
        assert_eq!(
            response.json["room_ids"],
            json!(["!a:example.org", "!b:example.org"])
        );

        let response =
            read_response(json_response(StatusCode::OK, &EmptyResponse {})).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json, json!({}));
    }

    #[test]
    fn parse_create_device_request_accepts_optional_body() {
        assert_eq!(parse_create_device_request(b"").unwrap(), None);
        assert_eq!(parse_create_device_request(b"   \n").unwrap(), None);
        assert_eq!(
            parse_create_device_request(br#"{}"#).unwrap(),
            None
        );
        assert_eq!(
            parse_create_device_request(br#"{"display_name":null}"#).unwrap(),
            None
        );
        assert_eq!(
            parse_create_device_request(br#"{"display_name":"  Phone  "}"#).unwrap(),
            Some("  Phone  ".to_owned())
        );

        for bad in [
            b"not json".as_slice(),
            b"[]",
            b"\"text\"",
            br#"{"unknown":true}"#,
            br#"{"display_name":123}"#,
        ] {
            let error = parse_create_device_request(bad).unwrap_err();
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert_eq!(error.errcode, "M_BAD_JSON");
        }
    }

    #[test]
    fn parse_device_id_accepts_valid_and_rejects_invalid() {
        assert_eq!(parse_device_id("DEVICE1234").unwrap().as_str(), "DEVICE1234");
        let too_long = "d".repeat(256);
        for bad in ["", "bad\0device", too_long.as_str()] {
            let error = parse_device_id(bad).unwrap_err();
            assert_bot_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "Invalid device_id",
            );
        }
    }

    #[test]
    fn bot_device_response_debug_redacts_access_token() {
        let response = BotDeviceResponse {
            user_id: UserId::parse("@bot_123456789012:example.org").unwrap().to_owned(),
            device_id: OwnedDeviceId::from("DEVICE1234"),
            access_token: "secret-access-token-value-123456".to_owned(),
        };
        let debug = format!("{response:?}");
        assert!(!debug.contains("secret-access-token-value-123456"));
        assert!(debug.contains("redacted"));
        assert!(debug.contains("DEVICE1234"));
    }

    #[tokio::test]
    async fn device_credentials_response_is_json_with_no_store() {
        let credentials = BotDeviceCredentials {
            user_id: UserId::parse("@bot_123456789012:example.org").unwrap(),
            device_id: OwnedDeviceId::from("DEVICE1234"),
            access_token: "secret-access-token-value-123456".to_owned(),
        };
        let response = json_response_no_store(
            StatusCode::CREATED,
            &BotDeviceResponse::from(credentials),
        );
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        let response = read_response(response).await;
        assert_eq!(response.content_type, "application/json");
        assert_eq!(response.json["user_id"], "@bot_123456789012:example.org");
        assert_eq!(response.json["device_id"], "DEVICE1234");
        assert_eq!(response.json["access_token"], "secret-access-token-value-123456");
    }

    #[test]
    fn device_response_conversion_contains_only_expected_fields() {
        let credentials = BotDeviceCredentials {
            user_id: UserId::parse("@bot_123456789012:example.org").unwrap(),
            device_id: OwnedDeviceId::from("DEVICE1234"),
            access_token: "token".to_owned(),
        };
        let value = serde_json::to_value(BotDeviceResponse::from(credentials)).unwrap();
        let object = value.as_object().unwrap();
        assert_eq!(object.len(), 3);
        assert!(object.contains_key("user_id"));
        assert!(object.contains_key("device_id"));
        assert!(object.contains_key("access_token"));
    }
}
