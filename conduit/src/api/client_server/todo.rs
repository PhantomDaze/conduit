//! Todo 集成客户端 API handler。
//!
//! 路由前缀：`/_matrix/client/unstable/im.neboer.todo/...`
//! - `GET  context`：返回当前 Matrix 用户绑定的 todo 账号上下文；
//! - `POST assign`：为当前用户创建任务（可分配给自己或上下文中其他目标）。
//!
//! 鉴权仅接受 Matrix 用户的 Bearer access token，不接受 bot API key，也不接受
//! 集成使用的 `X-Integration-Key`。所有成功与错误响应均为
//! `Content-Type: application/json`，错误体格式为
//! `{"errcode":"...","error":"..."}`。
//!
//! 路由注册、`DefaultBodyLimit` 与中间件编排由 `main.rs` 集成阶段统一处理，
//! 本模块不直接操作 Router，也不依赖全局 `services()` 的纯函数均可单元测试。

use axum::{
    body::{Body, Bytes},
    extract::{Extension, Request, rejection::BytesRejection},
    middleware::Next,
    response::Response,
};
use http::{HeaderMap, StatusCode, header};
use ruma::OwnedUserId;
use serde::{Deserialize, Serialize};

use crate::{
    service::todo::client::{
        ContextUser, CreateTodoRequest, TodoApiError, TodoContext, TodoGroup, TodoContextTarget,
        TodoSnapshot,
    },
    services,
};

/// Todo 客户端 API 请求体上限：64 KiB。
pub const TODO_API_BODY_LIMIT: usize = 64 * 1024;

/// 已通过 Matrix access token 校验的调用者信息。
///
/// 由 [`todo_api_guard`] 写入请求扩展，供各 handler 通过
/// `Extension<TodoApiUser>` 提取。
#[derive(Clone, Debug)]
pub struct TodoApiUser(pub OwnedUserId);

// ---------- 响应体 ----------

/// 标准 Matrix 错误响应体。
#[derive(Debug, Serialize)]
struct ErrorResponse<'a> {
    errcode: &'a str,
    error: &'a str,
}

/// `GET context` 响应体（字段均为 snake_case）。
#[derive(Debug, Serialize, PartialEq, Eq)]
struct ContextResponse {
    linked: bool,
    username: Option<String>,
    groups: Vec<ContextGroupResponse>,
    targets: Vec<ContextTargetResponse>,
}

/// 上下文中的单个分组。
#[derive(Debug, Serialize, PartialEq, Eq)]
struct ContextGroupResponse {
    id: String,
    name: String,
    role: String,
}

/// 上下文中的单个可分配目标。
#[derive(Debug, Serialize, PartialEq, Eq)]
struct ContextTargetResponse {
    group_id: String,
    user_id: String,
    username: String,
    matrix_user_id: String,
}

impl From<TodoContext> for ContextResponse {
    fn from(context: TodoContext) -> Self {
        let TodoContext {
            linked,
            user,
            groups,
            targets,
            ..
        } = context;
        Self {
            linked,
            username: user.map(|ContextUser { username, .. }| username),
            groups: groups
                .into_iter()
                .map(|TodoGroup { id, name, role, .. }| ContextGroupResponse { id, name, role })
                .collect(),
            targets: targets
                .into_iter()
                .map(
                    |TodoContextTarget {
                         group_id,
                         user_id,
                         username,
                         matrix_user_id,
                         ..
                     }| ContextTargetResponse {
                        group_id,
                        user_id,
                        username,
                        matrix_user_id,
                    },
                )
                .collect(),
        }
    }
}

/// `POST assign` 成功响应体。
#[derive(Debug, Serialize, PartialEq, Eq)]
struct AssignResponse {
    ok: bool,
    todo: AssignTodoResponse,
}

/// `POST assign` 成功响应中的任务摘要。
#[derive(Debug, Serialize, PartialEq, Eq)]
struct AssignTodoResponse {
    id: String,
    title: String,
    username: String,
    due_at: Option<String>,
    completed: bool,
}

impl From<TodoSnapshot> for AssignResponse {
    fn from(todo: TodoSnapshot) -> Self {
        let TodoSnapshot {
            id,
            title,
            owner_username,
            due_at,
            completed,
            ..
        } = todo;
        Self {
            ok: true,
            todo: AssignTodoResponse {
                id,
                title,
                username: owner_username,
                due_at,
                completed,
            },
        }
    }
}

// ---------- 统一 HTTP 错误 ----------

/// 本模块内部使用的 HTTP 错误描述。
#[derive(Debug, Clone, PartialEq, Eq)]
struct TodoHttpError {
    status: StatusCode,
    errcode: &'static str,
    error: String,
}

impl TodoHttpError {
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

    fn disabled() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            errcode: "M_NOT_FOUND",
            error: "Todo 集成未启用".to_owned(),
        }
    }

    fn misconfigured(message: String) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            errcode: "M_UNKNOWN",
            error: message,
        }
    }

    fn not_linked() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            errcode: "M_FORBIDDEN",
            error: "Matrix 用户尚未绑定 todo 账号".to_owned(),
        }
    }

    fn bad_json(error: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            errcode: "M_BAD_JSON",
            error: error.to_owned(),
        }
    }

    fn invalid_param(error: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            errcode: "M_INVALID_PARAM",
            error: error.into(),
        }
    }

    fn too_large() -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            errcode: "M_TOO_LARGE",
            error: "Request body is too large".to_owned(),
        }
    }

    fn bad_gateway(error: String) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            errcode: "M_UNKNOWN",
            error,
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

/// 截断字符串到指定字符数，避免上游错误消息过长或泄露大量内容。
fn truncate_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        value.to_owned()
    } else {
        value.chars().take(max_chars).collect()
    }
}

/// 上游返回空错误消息时的中文兜底文案。
fn default_upstream_message(status: u16) -> &'static str {
    match status {
        400 => "Todo 请求参数无效",
        403 => "Todo 服务拒绝访问",
        404 => "Todo 资源不存在",
        409 => "Todo 状态冲突",
        429 => "Todo 请求过于频繁，请稍后重试",
        _ => "Todo 服务返回错误",
    }
}

/// 把 service 层 [`TodoApiError`] 映射为客户端 API 的 HTTP 错误。
///
/// - `Disabled` → 404 `M_NOT_FOUND`
/// - `Misconfigured` → 503 `M_UNKNOWN`（保留中文配置错误说明）
/// - `Upstream` 4xx → 原状态码，400/403/404/409/429 映射为对应 Matrix errcode，
///   其它 4xx 使用 `M_UNKNOWN`
/// - `Upstream` 5xx / `Network` / `InvalidResponse` → 502 `M_UNKNOWN`，使用
///   service 层提供的中文可读消息（不含 api_key）
fn map_todo_error(error: TodoApiError) -> TodoHttpError {
    match error {
        TodoApiError::Disabled => TodoHttpError::disabled(),
        TodoApiError::Misconfigured(message) => TodoHttpError::misconfigured(message),
        TodoApiError::Upstream {
            status, message, ..
        } if (400..500).contains(&status) => {
            let status_code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST);
            let errcode = match status {
                400 => "M_INVALID_PARAM",
                403 => "M_FORBIDDEN",
                404 => "M_NOT_FOUND",
                409 => "M_BAD_STATE",
                429 => "M_LIMIT_EXCEEDED",
                _ => "M_UNKNOWN",
            };
            let message = message.trim();
            let error = if message.is_empty() {
                default_upstream_message(status).to_owned()
            } else {
                truncate_chars(message, 500)
            };
            TodoHttpError {
                status: status_code,
                errcode,
                error,
            }
        }
        other => TodoHttpError::bad_gateway(other.user_message()),
    }
}

/// 中间件中 `check_ready()` 的错误映射：配置不可用时明确提示，其余内部错误统一 500。
fn map_ready_error(error: TodoApiError) -> TodoHttpError {
    match error {
        TodoApiError::Disabled => TodoHttpError::disabled(),
        TodoApiError::Misconfigured(message) => TodoHttpError::misconfigured(message),
        other => {
            // 仅记录错误类别，不记录任何配置或用户内容
            let error_kind = std::mem::discriminant(&other);
            tracing::error!(?error_kind, "Todo service readiness check failed");
            TodoHttpError::internal()
        }
    }
}

// ---------- 鉴权 ----------

/// 从 `Authorization` 头解析 Bearer token（scheme 大小写不敏感）。
///
/// - 缺少头，或 Bearer scheme 后 token 为空：`M_MISSING_TOKEN`
/// - scheme 不是 Bearer，或头不是合法 UTF-8：`M_UNKNOWN_TOKEN`
fn extract_bearer_token(headers: &HeaderMap) -> Result<&str, TodoHttpError> {
    let Some(header_value) = headers.get(header::AUTHORIZATION) else {
        return Err(TodoHttpError::missing_token());
    };
    let Ok(value) = header_value.to_str() else {
        return Err(TodoHttpError::unknown_token());
    };
    let value = value.trim();
    let (scheme, rest) = match value.split_once(char::is_whitespace) {
        Some((scheme, rest)) => (scheme, rest.trim()),
        None => (value, ""),
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(TodoHttpError::unknown_token());
    }
    if rest.is_empty() {
        return Err(TodoHttpError::missing_token());
    }
    Ok(rest)
}

/// 校验 Matrix access token 并返回用户 ID。
///
/// 只调用 `users.find_from_token`，不会接受 bot API key 或集成 API key。
async fn authorize_todo_user(headers: &HeaderMap) -> Result<OwnedUserId, TodoHttpError> {
    let token = extract_bearer_token(headers)?;

    match services().users.find_from_token(token) {
        Ok(Some((user_id, _device_id))) => Ok(user_id),
        Ok(None) => Err(TodoHttpError::unknown_token()),
        Err(error) => {
            // 仅记录错误类别，不记录 token、数据库细节或用户内容
            let error_kind = std::mem::discriminant(&error);
            tracing::error!(?error_kind, "Todo API access token lookup failed");
            Err(TodoHttpError::internal())
        }
    }
}

/// Todo 客户端 API 的鉴权/启用检查中间件：在请求体解析前执行。
///
/// 成功后把 [`TodoApiUser`] 写入请求扩展。
pub async fn todo_api_guard(req: Request, next: Next) -> Response {
    let user_id = match authorize_todo_user(req.headers()).await {
        Ok(user_id) => user_id,
        Err(error) => return error.into_response(),
    };

    if let Err(error) = services().todo.check_ready() {
        return map_ready_error(error).into_response();
    }

    let mut req = req;
    req.extensions_mut().insert(TodoApiUser(user_id));
    next.run(req).await
}

// ---------- 请求体解析与校验 ----------

/// 读取请求体并检查 64 KiB 上限。
fn read_body(body: Result<Bytes, BytesRejection>) -> Result<Bytes, TodoHttpError> {
    let bytes = match body {
        Ok(bytes) => bytes,
        Err(rejection) => {
            return Err(if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                TodoHttpError::too_large()
            } else {
                TodoHttpError::bad_json("Failed to read request body")
            });
        }
    };
    // 兜底检查：即使集成阶段没有挂 DefaultBodyLimit，也强制 64 KiB 上限
    if bytes.len() > TODO_API_BODY_LIMIT {
        return Err(TodoHttpError::too_large());
    }
    Ok(bytes)
}

/// 把字节解析为 JSON 对象，失败统一为 400 `M_BAD_JSON`。
///
/// 先解析为 `Value` 并显式要求顶层是对象，避免 serde 把 JSON 数组按位置
/// 反序列化为结构体而绕过字段校验。
fn parse_json_body<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, TodoHttpError> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|_| TodoHttpError::bad_json("Invalid JSON body"))?;
    if !value.is_object() {
        return Err(TodoHttpError::bad_json("Invalid JSON body"));
    }
    serde_json::from_value(value).map_err(|_| TodoHttpError::bad_json("Invalid JSON body"))
}

/// `POST assign` 请求体原始结构（拒绝未知字段）。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAssignRequest {
    /// 缺少 title 时按空字符串处理，返回 `M_INVALID_PARAM` 而非 JSON 解析错误。
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    group_id: Option<String>,
    #[serde(default)]
    assigned_to: Option<String>,
    #[serde(default)]
    due_at: Option<String>,
}

/// 校验并规范化后的 assign 请求。
#[derive(Debug, Clone, PartialEq, Eq)]
struct AssignRequest {
    title: String,
    content: Option<String>,
    group_id: Option<String>,
    assigned_to: Option<String>,
    due_at: Option<String>,
}

/// 去掉首尾空白，空字符串视为未提供。
fn normalize_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// 校验是否为带时区的 RFC3339 时间。
fn is_valid_due_at(value: &str) -> bool {
    chrono::DateTime::parse_from_rfc3339(value.trim()).is_ok()
}

/// 解析并校验 assign 请求体。
///
/// - `title` 去除首尾空白后必须非空；
/// - `content` 原样透传（null/缺省视为未提供）；
/// - `group_id` / `assigned_to` 为空字符串或纯空白时视为未提供；
/// - `due_at` 为空字符串或纯空白时视为未提供，非空时必须是带时区的 RFC3339。
fn parse_assign_request(bytes: &[u8]) -> Result<AssignRequest, TodoHttpError> {
    let raw: RawAssignRequest = parse_json_body(bytes)?;

    let title = raw.title.unwrap_or_default().trim().to_owned();
    if title.is_empty() {
        return Err(TodoHttpError::invalid_param("title 不能为空"));
    }

    let group_id = normalize_optional_string(raw.group_id);
    let assigned_to = normalize_optional_string(raw.assigned_to);
    let due_at = normalize_optional_string(raw.due_at);
    if let Some(value) = &due_at
        && !is_valid_due_at(value)
    {
        return Err(TodoHttpError::invalid_param(
            "due_at 必须是带时区的 RFC3339 时间",
        ));
    }

    Ok(AssignRequest {
        title,
        content: raw.content,
        group_id,
        assigned_to,
        due_at,
    })
}

/// 解析 `assigned_to`：未提供则创建自己的任务；否则在已解析分组的上下文中匹配目标或自己。
///
/// 匹配顺序：`context.targets` 中 `group_id` 等于 `group_id` 的目标的
/// `username` / `matrix_user_id` / `user_id`，然后是调用者自己的 matrix 用户 ID /
/// todo 用户名 / todo 用户 ID（映射到自己的 todo username）。找不到时返回 400
/// `M_INVALID_PARAM`，并在存在该分组目标时列出该分组下的可用目标。
fn resolve_assignee(
    assigned_to: Option<&str>,
    group_id: &str,
    context: &TodoContext,
    self_matrix_user_id: &str,
) -> Result<Option<String>, TodoHttpError> {
    let Some(value) = assigned_to.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };

    // 只在已解析的分组内匹配目标，避免跨分组匹配到同名或同标识用户
    if let Some(target) = context
        .targets
        .iter()
        .filter(|target| target.group_id == group_id)
        .find(|target| {
            !target.username.trim().is_empty()
                && (target.username == value
                    || target.matrix_user_id == value
                    || target.user_id == value)
        })
    {
        return Ok(Some(target.username.clone()));
    }

    if let Some(user) = &context.user {
        let username = user.username.trim();
        if !username.is_empty()
            && (value == self_matrix_user_id.trim()
                || value == user.username
                || value == user.user_id)
        {
            return Ok(Some(user.username.clone()));
        }
    }

    // 可用目标列表同样只包含已解析分组下的目标
    let available: Vec<String> = context
        .targets
        .iter()
        .filter(|target| target.group_id == group_id && !target.username.trim().is_empty())
        .map(|target| format!("{} ({})", target.username, target.matrix_user_id))
        .collect();
    let message = if available.is_empty() {
        format!("找不到任务目标「{value}」")
    } else {
        format!(
            "找不到任务目标「{value}」，可用目标：{}",
            available.join("、")
        )
    };
    Err(TodoHttpError::invalid_param(message))
}

/// 解析 `group_id`：显式提供优先；否则唯一分组；否则 `default` 分组；
/// 多分组且无默认值、或没有任何分组时返回 400 `M_INVALID_PARAM`。
fn resolve_group_id(
    group_id: Option<&str>,
    context: &TodoContext,
) -> Result<String, TodoHttpError> {
    if let Some(value) = group_id.map(str::trim).filter(|value| !value.is_empty()) {
        return Ok(value.to_owned());
    }

    if context.groups.len() == 1 {
        return Ok(context.groups[0].id.clone());
    }

    if let Some(default_group) = context.groups.iter().find(|group| group.id == "default") {
        return Ok(default_group.id.clone());
    }

    if context.groups.is_empty() {
        return Err(TodoHttpError::invalid_param(
            "没有可用的 todo 分组，请先在 todo 系统中加入分组",
        ));
    }

    let available: Vec<String> = context
        .groups
        .iter()
        .map(|group| {
            if group.name.trim().is_empty() {
                group.id.clone()
            } else {
                format!("{} ({})", group.id, group.name)
            }
        })
        .collect();
    Err(TodoHttpError::invalid_param(format!(
        "存在多个 todo 分组，请提供 group_id，可用分组：{}",
        available.join("、")
    )))
}

/// 将已校验的请求与上下文合成为 [`CreateTodoRequest`]。
///
/// 未绑定时返回 403 `M_FORBIDDEN`；分组或分配目标无法解析时返回 400。
fn prepare_create_request(
    matrix_user_id: &str,
    request: AssignRequest,
    context: &TodoContext,
) -> Result<CreateTodoRequest, TodoHttpError> {
    if !context.linked {
        return Err(TodoHttpError::not_linked());
    }

    // 先解析分组，再在选定的分组范围内解析分配目标
    let group_id = resolve_group_id(request.group_id.as_deref(), context)?;
    let assigned_to =
        resolve_assignee(request.assigned_to.as_deref(), &group_id, context, matrix_user_id)?;

    Ok(CreateTodoRequest {
        matrix_user_id: matrix_user_id.to_owned(),
        group_id,
        title: request.title,
        content: request.content,
        assigned_to,
        due_at: request.due_at,
        ..Default::default()
    })
}

// ---------- 端点 handler ----------

/// `GET /_matrix/client/unstable/im.neboer.todo/context`
pub async fn todo_context_route(Extension(user): Extension<TodoApiUser>) -> Response {
    let client = match services().todo.client() {
        Ok(client) => client,
        Err(error) => return map_todo_error(error).into_response(),
    };

    match client.context(user.0.as_str()).await {
        Ok(context) => json_response(StatusCode::OK, &ContextResponse::from(context)),
        Err(error) => map_todo_error(error).into_response(),
    }
}

/// `POST /_matrix/client/unstable/im.neboer.todo/assign`
pub async fn todo_assign_route(
    Extension(user): Extension<TodoApiUser>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let bytes = match read_body(body) {
        Ok(bytes) => bytes,
        Err(error) => return error.into_response(),
    };
    let request = match parse_assign_request(&bytes) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };

    let client = match services().todo.client() {
        Ok(client) => client,
        Err(error) => return map_todo_error(error).into_response(),
    };

    let context = match client.context(user.0.as_str()).await {
        Ok(context) => context,
        Err(error) => return map_todo_error(error).into_response(),
    };

    let create_request = match prepare_create_request(user.0.as_str(), request, &context) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };

    match client.create_todo(&create_request).await {
        Ok(todo) => json_response(StatusCode::OK, &AssignResponse::from(todo)),
        Err(error) => map_todo_error(error).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;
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

    fn assert_todo_error(
        error: &TodoHttpError,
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

    fn sample_context() -> TodoContext {
        TodoContext {
            linked: true,
            user: Some(ContextUser {
                user_id: "user-alice".to_owned(),
                username: "alice".to_owned(),
            }),
            groups: vec![
                TodoGroup {
                    id: "default".to_owned(),
                    name: "默认分组".to_owned(),
                    role: "admin".to_owned(),
                },
                TodoGroup {
                    id: "team".to_owned(),
                    name: "团队".to_owned(),
                    role: "member".to_owned(),
                },
            ],
            targets: vec![TodoContextTarget {
                group_id: "default".to_owned(),
                user_id: "user-bob".to_owned(),
                username: "bob".to_owned(),
                matrix_user_id: "@bob:example.org".to_owned(),
            }],
        }
    }

    fn sample_snapshot() -> TodoSnapshot {
        TodoSnapshot {
            id: "todo-1".to_owned(),
            group_id: "default".to_owned(),
            title: "写周报".to_owned(),
            content: "内容".to_owned(),
            completed: false,
            created_at: "2026-12-27T01:00:00Z".to_owned(),
            updated_at: "2026-12-27T01:00:00Z".to_owned(),
            archived: false,
            archived_at: None,
            folder_id: None,
            due_at: Some("2026-12-31T10:00:00+08:00".to_owned()),
            owner_user_id: "user-alice".to_owned(),
            owner_username: "alice".to_owned(),
            owner_matrix_user_id: "@alice:example.org".to_owned(),
            assigned: None,
            assigned_by: None,
        }
    }

    // ---------- Authorization 头解析 ----------

    #[test]
    fn extract_bearer_token_missing_header_returns_missing_token() {
        let error = extract_bearer_token(&HeaderMap::new()).unwrap_err();
        assert_todo_error(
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
            assert_todo_error(
                &error,
                StatusCode::UNAUTHORIZED,
                "M_MISSING_TOKEN",
                "Missing access token",
            );
        }
    }

    #[test]
    fn extract_bearer_token_non_bearer_scheme_returns_unknown_token() {
        let cases: [&[u8]; 5] = [
            b"Basic abc",
            b"Token abc",
            b"abc",
            b"BearerX abc",
            b"X-Integration-Key abc",
        ];
        for value in cases {
            let error = extract_bearer_token(&header_with_auth(value)).unwrap_err();
            assert_todo_error(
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
        assert_todo_error(
            &error,
            StatusCode::UNAUTHORIZED,
            "M_UNKNOWN_TOKEN",
            "Unrecognized access token",
        );
    }

    // ---------- 请求体上限 ----------

    #[test]
    fn body_limit_matches_contract_and_is_enforced() {
        assert_eq!(TODO_API_BODY_LIMIT, 64 * 1024);

        let ok = Bytes::from(vec![b'a'; TODO_API_BODY_LIMIT]);
        assert!(read_body(Ok(ok)).is_ok());

        let too_big = Bytes::from(vec![b'a'; TODO_API_BODY_LIMIT + 1]);
        let error = read_body(Ok(too_big)).unwrap_err();
        assert_todo_error(
            &error,
            StatusCode::PAYLOAD_TOO_LARGE,
            "M_TOO_LARGE",
            "Request body is too large",
        );
    }

    // ---------- assign 请求体解析与校验 ----------

    #[test]
    fn parse_assign_request_accepts_minimal_body_with_defaults() {
        let request = parse_assign_request("{\"title\":\"写周报\"}".as_bytes()).unwrap();
        assert_eq!(
            request,
            AssignRequest {
                title: "写周报".to_owned(),
                content: None,
                group_id: None,
                assigned_to: None,
                due_at: None,
            }
        );
    }

    #[test]
    fn parse_assign_request_trims_title_and_optional_identifiers() {
        let bytes = serde_json::to_vec(&json!({
            "title": "  写周报  ",
            "content": " 保留原始内容 ",
            "group_id": "  team  ",
            "assigned_to": "  bob  ",
            "due_at": " 2026-12-31T10:00:00+08:00 ",
        }))
        .unwrap();
        let request = parse_assign_request(&bytes).unwrap();
        assert_eq!(request.title, "写周报");
        assert_eq!(request.content.as_deref(), Some(" 保留原始内容 "));
        assert_eq!(request.group_id.as_deref(), Some("team"));
        assert_eq!(request.assigned_to.as_deref(), Some("bob"));
        assert_eq!(request.due_at.as_deref(), Some("2026-12-31T10:00:00+08:00"));
    }

    #[test]
    fn parse_assign_request_treats_empty_optionals_as_absent() {
        let bytes = serde_json::to_vec(&json!({
            "title": "任务",
            "content": null,
            "group_id": "   ",
            "assigned_to": "",
            "due_at": " \t ",
        }))
        .unwrap();
        let request = parse_assign_request(&bytes).unwrap();
        assert_eq!(request.content, None);
        assert_eq!(request.group_id, None);
        assert_eq!(request.assigned_to, None);
        assert_eq!(request.due_at, None);
    }

    #[test]
    fn parse_assign_request_accepts_utc_and_offset_due_at() {
        for due_at in [
            "2026-12-31T10:00:00Z",
            "2026-12-31T10:00:00+08:00",
            "2026-12-31T10:00:00.123-05:30",
        ] {
            let bytes = serde_json::to_vec(&json!({"title": "任务", "due_at": due_at})).unwrap();
            let request = parse_assign_request(&bytes).unwrap();
            assert_eq!(request.due_at.as_deref(), Some(due_at), "due_at: {due_at}");
        }
    }

    #[test]
    fn parse_assign_request_rejects_missing_or_empty_title() {
        let cases: [&[u8]; 4] = [
            b"{}",
            br#"{"title":""}"#,
            br#"{"title":"   "}"#,
            br#"{"title":null}"#,
        ];
        for bytes in cases {
            let error = parse_assign_request(bytes).unwrap_err();
            assert_todo_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "title 不能为空",
            );
        }
    }

    #[test]
    fn parse_assign_request_rejects_invalid_due_at() {
        let cases = [
            "2026-12-31T10:00:00",
            "2026-12-31",
            "tomorrow",
            "2026-12-31 10:00:00",
        ];
        for due_at in cases {
            let bytes = serde_json::to_vec(&json!({"title": "任务", "due_at": due_at})).unwrap();
            let error = parse_assign_request(&bytes).unwrap_err();
            assert_todo_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_INVALID_PARAM",
                "due_at 必须是带时区的 RFC3339 时间",
            );
        }
    }

    #[test]
    fn parse_assign_request_rejects_invalid_json_and_unknown_fields() {
        let cases: [&[u8]; 8] = [
            b"",
            b"not json",
            b"[]",
            br#"{"title":123}"#,
            br#"{"title":["x"]}"#,
            "{\"title\":\"任务\",\"extra\":true}".as_bytes(),
            "{\"title\":\"任务\",\"group_id\":1}".as_bytes(),
            "{\"title\":\"任务\",\"assigned_to\":null,\"content\":123}".as_bytes(),
        ];
        for bytes in cases {
            let error = parse_assign_request(bytes).unwrap_err();
            assert_todo_error(
                &error,
                StatusCode::BAD_REQUEST,
                "M_BAD_JSON",
                "Invalid JSON body",
            );
        }
    }

    // ---------- 分配目标 / 分组解析 ----------

    #[test]
    fn resolve_assignee_returns_none_when_absent_or_blank() {
        let context = sample_context();
        for value in [None, Some(""), Some("   ")] {
            let resolved =
                resolve_assignee(value, "default", &context, "@alice:example.org").unwrap();
            assert_eq!(resolved, None, "输入: {value:?}");
        }
    }

    #[test]
    fn resolve_assignee_matches_target_identifiers() {
        let context = sample_context();
        for value in ["bob", "@bob:example.org", "user-bob", "  bob  "] {
            let resolved = resolve_assignee(Some(value), "default", &context, "@alice:example.org")
                .unwrap();
            assert_eq!(resolved.as_deref(), Some("bob"), "输入: {value}");
        }
    }

    #[test]
    fn resolve_assignee_matches_self_and_uses_own_username() {
        let context = sample_context();
        for value in ["@alice:example.org", "alice", "user-alice", "  @alice:example.org  "] {
            let resolved = resolve_assignee(Some(value), "default", &context, "@alice:example.org")
                .unwrap();
            assert_eq!(resolved.as_deref(), Some("alice"), "输入: {value}");
        }
    }

    #[test]
    fn resolve_assignee_rejects_unknown_target() {
        let context = sample_context();
        let error =
            resolve_assignee(Some("carol"), "default", &context, "@alice:example.org").unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(error.error.contains("carol"), "错误消息: {}", error.error);
        assert!(error.error.contains("bob"), "错误消息应列出可用目标: {}", error.error);
    }

    #[test]
    fn resolve_assignee_rejects_unknown_when_no_targets() {
        let mut context = sample_context();
        context.targets.clear();
        let error =
            resolve_assignee(Some("carol"), "default", &context, "@alice:example.org").unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(!error.error.contains("可用目标"));
    }

    #[test]
    fn resolve_assignee_matches_only_selected_group_for_shared_username() {
        let mut context = sample_context();
        // 两个分组中存在同名目标，但标识不同
        context.targets.push(TodoContextTarget {
            group_id: "team".to_owned(),
            user_id: "user-bob-team".to_owned(),
            username: "bob".to_owned(),
            matrix_user_id: "@bob-team:example.org".to_owned(),
        });

        for value in ["@bob-team:example.org", "user-bob-team"] {
            let resolved =
                resolve_assignee(Some(value), "team", &context, "@alice:example.org").unwrap();
            assert_eq!(resolved.as_deref(), Some("bob"), "输入: {value}");
        }

        // 在 default 分组内按 team 目标的标识应被拒绝，且可用目标仅列出 default 分组
        let error = resolve_assignee(
            Some("@bob-team:example.org"),
            "default",
            &context,
            "@alice:example.org",
        )
        .unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(error.error.contains("bob (@bob:example.org)"), "错误消息: {}", error.error);
        // 回显的请求值本身会包含该 ID，这里只校验「可用目标」列表不含其它分组的条目
        let available = error
            .error
            .split_once("可用目标：")
            .map(|(_, available)| available)
            .unwrap_or("");
        assert!(
            !available.contains("@bob-team:example.org"),
            "可用目标不应包含其它分组: {available}"
        );
    }

    #[test]
    fn resolve_assignee_scopes_identical_matrix_user_id_by_group() {
        let mut context = sample_context();
        // team 分组中的目标与 default 分组的 bob 使用相同的 matrix 用户 ID
        context.targets.push(TodoContextTarget {
            group_id: "team".to_owned(),
            user_id: "user-robert".to_owned(),
            username: "robert".to_owned(),
            matrix_user_id: "@bob:example.org".to_owned(),
        });

        assert_eq!(
            resolve_assignee(Some("@bob:example.org"), "default", &context, "@alice:example.org")
                .unwrap()
                .as_deref(),
            Some("bob")
        );
        assert_eq!(
            resolve_assignee(Some("@bob:example.org"), "team", &context, "@alice:example.org")
                .unwrap()
                .as_deref(),
            Some("robert")
        );
    }

    #[test]
    fn resolve_assignee_scopes_identical_user_id_by_group() {
        let mut context = sample_context();
        // team 分组中的目标与 default 分组的 bob 使用相同的 todo 用户 ID
        context.targets.push(TodoContextTarget {
            group_id: "team".to_owned(),
            user_id: "user-bob".to_owned(),
            username: "bobby".to_owned(),
            matrix_user_id: "@bobby:example.org".to_owned(),
        });

        assert_eq!(
            resolve_assignee(Some("user-bob"), "default", &context, "@alice:example.org")
                .unwrap()
                .as_deref(),
            Some("bob")
        );
        assert_eq!(
            resolve_assignee(Some("user-bob"), "team", &context, "@alice:example.org")
                .unwrap()
                .as_deref(),
            Some("bobby")
        );
    }

    #[test]
    fn resolve_assignee_rejects_cross_group_target_without_targets_in_group() {
        let mut context = sample_context();
        context.targets = vec![TodoContextTarget {
            group_id: "team".to_owned(),
            user_id: "user-carol".to_owned(),
            username: "carol".to_owned(),
            matrix_user_id: "@carol:example.org".to_owned(),
        }];

        // default 分组下没有目标，team 分组的目标不可跨组匹配，也不应出现在可用目标中
        let error =
            resolve_assignee(Some("carol"), "default", &context, "@alice:example.org").unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(error.error.contains("carol"), "错误消息: {}", error.error);
        assert!(!error.error.contains("可用目标"), "错误消息: {}", error.error);
    }

    #[test]
    fn resolve_assignee_self_fallback_still_works_in_selected_group() {
        let mut context = sample_context();
        // 仅有 team 分组存在一个指向自己的目标（用户名不同）
        context.targets = vec![TodoContextTarget {
            group_id: "team".to_owned(),
            user_id: "user-alice-team".to_owned(),
            username: "alice-team".to_owned(),
            matrix_user_id: "@alice:example.org".to_owned(),
        }];

        // 在 default 分组下不能命中 team 分组目标，但仍回退到自己的 todo 用户名
        for value in ["@alice:example.org", "alice", "user-alice"] {
            let resolved =
                resolve_assignee(Some(value), "default", &context, "@alice:example.org").unwrap();
            assert_eq!(resolved.as_deref(), Some("alice"), "输入: {value}");
        }
    }

    #[test]
    fn resolve_group_id_prefers_explicit_value() {
        let context = sample_context();
        assert_eq!(
            resolve_group_id(Some(" team "), &context).unwrap(),
            "team"
        );
        // 即使分组不存在也按显式值透传，由上游校验
        assert_eq!(
            resolve_group_id(Some("custom"), &context).unwrap(),
            "custom"
        );
    }

    #[test]
    fn resolve_group_id_uses_single_group() {
        let mut context = sample_context();
        context.groups = vec![TodoGroup {
            id: "only".to_owned(),
            name: "唯一分组".to_owned(),
            role: "member".to_owned(),
        }];
        assert_eq!(resolve_group_id(None, &context).unwrap(), "only");
        assert_eq!(resolve_group_id(Some("   "), &context).unwrap(), "only");
    }

    #[test]
    fn resolve_group_id_prefers_default_in_multiple_groups() {
        let context = sample_context();
        assert_eq!(resolve_group_id(None, &context).unwrap(), "default");
    }

    #[test]
    fn resolve_group_id_rejects_ambiguous_or_empty_groups() {
        let mut context = sample_context();
        context.groups = vec![
            TodoGroup {
                id: "team-a".to_owned(),
                name: "A 组".to_owned(),
                role: "member".to_owned(),
            },
            TodoGroup {
                id: "team-b".to_owned(),
                name: String::new(),
                role: "member".to_owned(),
            },
        ];
        let error = resolve_group_id(None, &context).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(error.error.contains("group_id"), "错误消息: {}", error.error);
        assert!(error.error.contains("team-a"));
        assert!(error.error.contains("team-b"));

        context.groups.clear();
        let error = resolve_group_id(None, &context).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(error.error.contains("分组"), "错误消息: {}", error.error);
    }

    // ---------- 创建请求组装 ----------

    #[test]
    fn prepare_create_request_rejects_unlinked_user() {
        let mut context = sample_context();
        context.linked = false;
        let request = AssignRequest {
            title: "任务".to_owned(),
            content: None,
            group_id: None,
            assigned_to: None,
            due_at: None,
        };
        let error =
            prepare_create_request("@alice:example.org", request, &context).unwrap_err();
        assert_todo_error(
            &error,
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "Matrix 用户尚未绑定 todo 账号",
        );
    }

    #[test]
    fn prepare_create_request_builds_create_todo_request() {
        let context = sample_context();
        let request = AssignRequest {
            title: "写周报".to_owned(),
            content: Some("内容".to_owned()),
            group_id: None,
            assigned_to: Some("bob".to_owned()),
            due_at: Some("2026-12-31T10:00:00+08:00".to_owned()),
        };
        let created = prepare_create_request("@alice:example.org", request, &context).unwrap();
        assert_eq!(created.matrix_user_id, "@alice:example.org");
        assert_eq!(created.group_id, "default");
        assert_eq!(created.title, "写周报");
        assert_eq!(created.content.as_deref(), Some("内容"));
        assert_eq!(created.assigned_to.as_deref(), Some("bob"));
        assert_eq!(
            created.due_at.as_deref(),
            Some("2026-12-31T10:00:00+08:00")
        );
        assert_eq!(created.folder_id, None);
        assert_eq!(created.client_id, None);
    }

    #[test]
    fn prepare_create_request_resolves_group_before_assignee() {
        // 存在多个分组且无默认分组时，应先返回分组歧义错误
        let mut context = sample_context();
        context.groups = vec![
            TodoGroup {
                id: "team-a".to_owned(),
                name: "A 组".to_owned(),
                role: "member".to_owned(),
            },
            TodoGroup {
                id: "team-b".to_owned(),
                name: "B 组".to_owned(),
                role: "member".to_owned(),
            },
        ];
        let request = AssignRequest {
            title: "任务".to_owned(),
            content: None,
            group_id: None,
            assigned_to: Some("不存在".to_owned()),
            due_at: None,
        };
        let error =
            prepare_create_request("@alice:example.org", request, &context).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(error.error.contains("多个 todo 分组"), "错误消息: {}", error.error);
        assert!(!error.error.contains("找不到任务目标"), "错误消息: {}", error.error);

        // 显式指定分组后，应只在该分组内解析目标
        let mut context = sample_context();
        context.targets.push(TodoContextTarget {
            group_id: "team".to_owned(),
            user_id: "user-dave".to_owned(),
            username: "dave".to_owned(),
            matrix_user_id: "@dave:example.org".to_owned(),
        });
        let request = AssignRequest {
            title: "任务".to_owned(),
            content: None,
            group_id: Some("team".to_owned()),
            assigned_to: Some("dave".to_owned()),
            due_at: None,
        };
        let created = prepare_create_request("@alice:example.org", request, &context).unwrap();
        assert_eq!(created.group_id, "team");
        assert_eq!(created.assigned_to.as_deref(), Some("dave"));

        // 在 default 分组下请求 team 分组的目标应被拒绝
        let request = AssignRequest {
            title: "任务".to_owned(),
            content: None,
            group_id: Some("default".to_owned()),
            assigned_to: Some("dave".to_owned()),
            due_at: None,
        };
        let error =
            prepare_create_request("@alice:example.org", request, &context).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert!(error.error.contains("dave"), "错误消息: {}", error.error);
        assert!(error.error.contains("bob (@bob:example.org)"), "错误消息: {}", error.error);
        assert!(!error.error.contains("dave (@dave:example.org)"), "错误消息: {}", error.error);
    }

    #[test]
    fn prepare_create_request_passes_through_unknown_explicit_group() {
        let context = sample_context();
        let request = AssignRequest {
            title: "任务".to_owned(),
            content: None,
            group_id: Some("custom".to_owned()),
            assigned_to: Some("@alice:example.org".to_owned()),
            due_at: None,
        };
        let created = prepare_create_request("@alice:example.org", request, &context).unwrap();
        // 未知显式分组保持透传，由上游校验；目标解析仍可回退到调用者自己
        assert_eq!(created.group_id, "custom");
        assert_eq!(created.assigned_to.as_deref(), Some("alice"));
    }

    #[test]
    fn prepare_create_request_without_assignee_leaves_assigned_to_none() {
        let context = sample_context();
        let request = AssignRequest {
            title: "自己的任务".to_owned(),
            content: None,
            group_id: Some("team".to_owned()),
            assigned_to: None,
            due_at: None,
        };
        let created = prepare_create_request("@alice:example.org", request, &context).unwrap();
        assert_eq!(created.group_id, "team");
        assert_eq!(created.assigned_to, None);
        assert_eq!(created.due_at, None);
    }

    // ---------- 响应序列化 ----------

    #[tokio::test]
    async fn context_response_uses_snake_case_fields() {
        let response = json_response(StatusCode::OK, &ContextResponse::from(sample_context()));
        let response = read_response(response).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(
            response.json,
            json!({
                "linked": true,
                "username": "alice",
                "groups": [
                    {"id": "default", "name": "默认分组", "role": "admin"},
                    {"id": "team", "name": "团队", "role": "member"}
                ],
                "targets": [{
                    "group_id": "default",
                    "user_id": "user-bob",
                    "username": "bob",
                    "matrix_user_id": "@bob:example.org"
                }]
            })
        );
        // 确认没有输出 camelCase 键
        assert!(response.json["targets"][0].get("matrixUserId").is_none());
        assert!(response.json["targets"][0].get("groupId").is_none());
    }

    #[tokio::test]
    async fn context_response_unlinked_has_null_username_and_empty_lists() {
        let mut context = sample_context();
        context.linked = false;
        context.user = None;
        context.groups.clear();
        context.targets.clear();

        let response = read_response(json_response(
            StatusCode::OK,
            &ContextResponse::from(context),
        ))
        .await;
        assert_eq!(
            response.json,
            json!({
                "linked": false,
                "username": null,
                "groups": [],
                "targets": []
            })
        );
    }

    #[tokio::test]
    async fn assign_response_matches_contract() {
        let response = read_response(json_response(
            StatusCode::OK,
            &AssignResponse::from(sample_snapshot()),
        ))
        .await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.content_type, "application/json");
        assert_eq!(
            response.json,
            json!({
                "ok": true,
                "todo": {
                    "id": "todo-1",
                    "title": "写周报",
                    "username": "alice",
                    "due_at": "2026-12-31T10:00:00+08:00",
                    "completed": false
                }
            })
        );
    }

    #[tokio::test]
    async fn assign_response_without_due_at_serializes_null() {
        let mut todo = sample_snapshot();
        todo.due_at = None;
        let response = read_response(json_response(
            StatusCode::OK,
            &AssignResponse::from(todo),
        ))
        .await;
        assert_eq!(response.json["todo"]["due_at"], Value::Null);
    }

    #[tokio::test]
    async fn error_response_uses_matrix_json_shape() {
        let response = read_response(
            TodoHttpError::invalid_param("title 不能为空").into_response(),
        )
        .await;
        assert_error(
            &response,
            StatusCode::BAD_REQUEST,
            "M_INVALID_PARAM",
            "title 不能为空",
        );
        assert!(response.raw_body.contains("\"errcode\":\"M_INVALID_PARAM\""));
    }

    // ---------- 错误映射 ----------

    fn upstream_error(status: u16, message: &str) -> TodoApiError {
        TodoApiError::Upstream {
            status,
            message: message.to_owned(),
            code: Some("SOME_CODE".to_owned()),
        }
    }

    #[test]
    fn map_todo_error_maps_disabled_and_misconfigured() {
        let error = map_todo_error(TodoApiError::Disabled);
        assert_todo_error(
            &error,
            StatusCode::NOT_FOUND,
            "M_NOT_FOUND",
            "Todo 集成未启用",
        );

        let error = map_todo_error(TodoApiError::Misconfigured(
            "Todo 集成配置无效：api_key 不能为空".to_owned(),
        ));
        assert_todo_error(
            &error,
            StatusCode::SERVICE_UNAVAILABLE,
            "M_UNKNOWN",
            "Todo 集成配置无效：api_key 不能为空",
        );
    }

    #[test]
    fn map_todo_error_preserves_upstream_4xx_status_and_errcode() {
        let cases = [
            (400u16, "M_INVALID_PARAM"),
            (401, "M_UNKNOWN"),
            (403, "M_FORBIDDEN"),
            (404, "M_NOT_FOUND"),
            (409, "M_BAD_STATE"),
            (418, "M_UNKNOWN"),
            (429, "M_LIMIT_EXCEEDED"),
        ];
        for (status, errcode) in cases {
            let error = map_todo_error(upstream_error(status, "上游错误说明"));
            assert_eq!(error.status.as_u16(), status, "status: {status}");
            assert_eq!(error.errcode, errcode, "status: {status}");
            assert_eq!(error.error, "上游错误说明");
        }
    }

    #[test]
    fn map_todo_error_falls_back_when_upstream_message_empty() {
        let error = map_todo_error(upstream_error(400, "   "));
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.errcode, "M_INVALID_PARAM");
        assert_eq!(error.error, "Todo 请求参数无效");

        let error = map_todo_error(upstream_error(429, ""));
        assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.errcode, "M_LIMIT_EXCEEDED");
        assert_eq!(error.error, "Todo 请求过于频繁，请稍后重试");
    }

    #[test]
    fn map_todo_error_truncates_long_upstream_message_by_chars() {
        let message = "错".repeat(600);
        let error = map_todo_error(upstream_error(400, &message));
        assert_eq!(error.error.chars().count(), 500);
    }

    #[test]
    fn map_todo_error_maps_server_and_transport_failures_to_502() {
        let cases = [
            upstream_error(500, "内部错误"),
            upstream_error(503, "服务不可用"),
            TodoApiError::Network("连接失败".to_owned()),
            TodoApiError::InvalidResponse("响应非法".to_owned()),
        ];
        for case in cases {
            let error = map_todo_error(case);
            assert_eq!(error.status, StatusCode::BAD_GATEWAY);
            assert_eq!(error.errcode, "M_UNKNOWN");
            assert!(!error.error.is_empty(), "应包含可读错误消息");
        }
    }

    #[test]
    fn map_ready_error_matches_guard_contract() {
        let error = map_ready_error(TodoApiError::Disabled);
        assert_todo_error(
            &error,
            StatusCode::NOT_FOUND,
            "M_NOT_FOUND",
            "Todo 集成未启用",
        );

        let error = map_ready_error(TodoApiError::Misconfigured("配置错误".to_owned()));
        assert_todo_error(
            &error,
            StatusCode::SERVICE_UNAVAILABLE,
            "M_UNKNOWN",
            "配置错误",
        );

        // check_ready 的其它错误按约定统一 500，不泄露内部详情
        for case in [
            TodoApiError::Network("连接失败".to_owned()),
            TodoApiError::InvalidResponse("响应非法".to_owned()),
            upstream_error(500, "内部错误"),
        ] {
            let error = map_ready_error(case);
            assert_todo_error(
                &error,
                StatusCode::INTERNAL_SERVER_ERROR,
                "M_UNKNOWN",
                "Internal server error",
            );
        }
    }

    #[test]
    fn auth_error_constructors_match_contract() {
        assert_todo_error(
            &TodoHttpError::missing_token(),
            StatusCode::UNAUTHORIZED,
            "M_MISSING_TOKEN",
            "Missing access token",
        );
        assert_todo_error(
            &TodoHttpError::unknown_token(),
            StatusCode::UNAUTHORIZED,
            "M_UNKNOWN_TOKEN",
            "Unrecognized access token",
        );
        assert_todo_error(
            &TodoHttpError::not_linked(),
            StatusCode::FORBIDDEN,
            "M_FORBIDDEN",
            "Matrix 用户尚未绑定 todo 账号",
        );
    }
}
