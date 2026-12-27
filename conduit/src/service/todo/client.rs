//! todo-system 集成 HTTP 客户端与契约数据类型。
//!
//! 本模块只负责与 todo-system 的 `/integration/matrix` 接口通信，不访问全局服务。
//! 所有请求都携带 `X-Integration-Key` 请求头；任何错误消息与 `Debug` 输出都不会
//! 包含 api_key 明文。

use std::{fmt, time::Duration};

use conduit_config::TodoConfig;
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::Value;

/// todo-system 集成接口的统一路径前缀。
pub const INTEGRATION_PREFIX: &str = "/integration/matrix";

/// 集成鉴权请求头名称。
const INTEGRATION_KEY_HEADER: &str = "X-Integration-Key";
/// 上游错误消息最多保留的字符数。
const MAX_ERROR_MESSAGE_CHARS: usize = 500;

/// todo API 调用错误。
#[derive(Debug, Clone)]
pub enum TodoApiError {
    /// 配置 `enabled = false`。
    Disabled,
    /// 已启用但配置不完整或非法，携带中文说明。
    Misconfigured(String),
    /// todo API 返回非 2xx 状态码。
    Upstream {
        /// HTTP 状态码。
        status: u16,
        /// 从错误体解析出的消息（最多 500 字符，不含敏感信息）。
        message: String,
        /// 从错误体解析出的错误码。
        code: Option<String>,
    },
    /// 连接、超时或发送失败（不包含 api_key 与敏感请求头）。
    Network(String),
    /// 响应不是合法 JSON 或缺少必需字段。
    InvalidResponse(String),
}

impl TodoApiError {
    /// 返回中文可读错误文案（绝不包含 api_key）。
    pub fn user_message(&self) -> String {
        match self {
            Self::Disabled => "Todo 集成未启用".to_owned(),
            Self::Misconfigured(message) => format!("Todo 集成配置错误：{message}"),
            Self::Upstream {
                status,
                message,
                code,
            } => {
                let detail = message.trim();
                let detail = if detail.is_empty() { "未知错误" } else { detail };
                match code.as_deref().map(str::trim).filter(|code| !code.is_empty()) {
                    Some(code) => {
                        format!("Todo 服务返回错误（HTTP {status}，错误码 {code}）：{detail}")
                    }
                    None => format!("Todo 服务返回错误（HTTP {status}）：{detail}"),
                }
            }
            Self::Network(message) => {
                let detail = message.trim();
                let detail = if detail.is_empty() {
                    "网络请求失败"
                } else {
                    detail
                };
                format!("无法访问 Todo 服务：{detail}")
            }
            Self::InvalidResponse(message) => {
                let detail = message.trim();
                let detail = if detail.is_empty() {
                    "响应格式无效"
                } else {
                    detail
                };
                format!("Todo 服务响应异常：{detail}")
            }
        }
    }
}

impl fmt::Display for TodoApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.user_message())
    }
}

impl std::error::Error for TodoApiError {}

// ---------- 反序列化辅助函数 ----------

/// 将显式 `null`（或缺失字段）转为类型默认值。
///
/// 用于契约中“可能为 null 的字符串”：`String` 得到空串，`Option<String>` 得到 `None`。
fn null_to_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// 接受字符串或数字的用户 ID，统一转换为字符串；`null` 转为空字符串。
fn string_or_number<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    match value {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(text)) => Ok(text),
        Some(Value::Number(number)) => Ok(number.to_string()),
        Some(other) => Err(serde::de::Error::custom(format!(
            "期望字符串或数字，实际为 {other}"
        ))),
    }
}

/// 可选的用户 ID：字符串或数字转为 `Some(String)`，`null`/缺失转为 `None`。
fn optional_string_or_number<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(Value::Number(number)) => Ok(Some(number.to_string())),
        Some(other) => Err(serde::de::Error::custom(format!(
            "期望字符串或数字，实际为 {other}"
        ))),
    }
}

// ---------- 契约数据类型 ----------

/// todo 快照。
///
/// 反序列化接受契约的 camelCase；序列化保持 snake_case（客户端 API 可直接复用）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoSnapshot {
    /// 任务 ID。
    pub id: String,
    /// 所属组 ID；服务端可能返回 `null`。
    #[serde(default, deserialize_with = "null_to_default")]
    pub group_id: String,
    /// 标题。
    pub title: String,
    /// 内容；服务端可能返回 `null`。
    #[serde(default, deserialize_with = "null_to_default")]
    pub content: String,
    /// 是否已完成。
    pub completed: bool,
    /// 创建时间。
    pub created_at: String,
    /// 更新时间。
    pub updated_at: String,
    /// 是否已归档。
    pub archived: bool,
    /// 归档时间；未归档为 `null`。
    #[serde(default, deserialize_with = "null_to_default")]
    pub archived_at: Option<String>,
    /// 文件夹 ID。
    #[serde(default, deserialize_with = "null_to_default")]
    pub folder_id: Option<String>,
    /// 截止时间（RFC3339）。
    #[serde(default, deserialize_with = "null_to_default")]
    pub due_at: Option<String>,
    /// 任务所有者 todo 用户 ID（契约类型为字符串，兼容数字输入）。
    #[serde(deserialize_with = "string_or_number")]
    pub owner_user_id: String,
    /// 任务所有者用户名。
    pub owner_username: String,
    /// 任务所有者绑定的 Matrix 用户 ID；未绑定为 `null` 或空串。
    #[serde(default, deserialize_with = "null_to_default")]
    pub owner_matrix_user_id: String,
    /// 是否由他人分派（契约未限定类型，透传 JSON 值）。
    #[serde(default)]
    pub assigned: Option<Value>,
    /// 分派者（契约未限定类型，透传 JSON 值）。
    #[serde(default)]
    pub assigned_by: Option<Value>,
}

/// 事件操作者。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct EventActor {
    /// todo 用户 ID（兼容数字输入）。
    #[serde(deserialize_with = "string_or_number")]
    pub user_id: String,
    /// 用户名。
    pub username: String,
}

/// todo 事件。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoEvent {
    /// 事件 ID（数字或字符串）。
    pub id: Value,
    /// 事件类型，例如 `todo.completed`。
    #[serde(rename = "type")]
    pub kind: String,
    /// 所属组 ID。
    #[serde(default, deserialize_with = "null_to_default")]
    pub group_id: Option<String>,
    /// 任务 ID。
    #[serde(default, deserialize_with = "null_to_default")]
    pub todo_id: Option<String>,
    /// 操作者。
    pub actor: EventActor,
    /// 分派目标用户 ID（兼容数字输入）。
    #[serde(default, deserialize_with = "optional_string_or_number")]
    pub target_user_id: Option<String>,
    /// 变更字段列表。
    #[serde(default)]
    pub changed_fields: Vec<String>,
    /// 事件携带的任务快照；删除等事件可能为 `null`。
    #[serde(default)]
    pub todo: Option<TodoSnapshot>,
    /// 事件发生时间。
    #[serde(default, deserialize_with = "null_to_default")]
    pub occurred_at: Option<String>,
}

/// 集成服务状态。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct IntegrationStatus {
    /// 服务是否正常。
    pub ok: bool,
    /// 最新事件 ID。
    #[serde(default)]
    pub latest_event_id: Option<Value>,
    /// 最旧事件 ID。
    #[serde(default)]
    pub oldest_event_id: Option<Value>,
    /// 已绑定用户数量。
    #[serde(default)]
    pub link_count: u64,
    /// 服务端当前时间。
    pub server_time: String,
}

/// 事件分页响应。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct EventsPage {
    /// 本页事件。
    pub events: Vec<TodoEvent>,
    /// 下一页游标。
    #[serde(default)]
    pub next_cursor: Option<Value>,
    /// 最新事件 ID。
    #[serde(default)]
    pub latest_event_id: Option<Value>,
    /// 最旧事件 ID。
    #[serde(default)]
    pub oldest_event_id: Option<Value>,
    /// 是否还有更多事件。
    pub has_more: bool,
}

/// Matrix 用户与 todo 用户的绑定关系。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoLink {
    /// Matrix 用户 ID。
    pub matrix_user_id: String,
    /// todo 用户 ID（兼容数字输入）。
    #[serde(deserialize_with = "string_or_number")]
    pub user_id: String,
    /// 用户名。
    pub username: String,
    /// 绑定创建时间。
    #[serde(default, deserialize_with = "null_to_default")]
    pub created_at: Option<String>,
    /// 创建者。
    #[serde(default, deserialize_with = "null_to_default")]
    pub created_by: Option<String>,
}

/// 上下文中当前绑定的 todo 用户。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct ContextUser {
    /// todo 用户 ID（兼容数字输入）。
    #[serde(deserialize_with = "string_or_number")]
    pub user_id: String,
    /// 用户名。
    pub username: String,
}

/// 用户所在组。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoGroup {
    /// 组 ID。
    pub id: String,
    /// 组名。
    pub name: String,
    /// 用户在组内的角色。
    pub role: String,
}

/// 可被分派的目标用户。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoContextTarget {
    /// 所属组 ID。
    pub group_id: String,
    /// todo 用户 ID（兼容数字输入）。
    #[serde(deserialize_with = "string_or_number")]
    pub user_id: String,
    /// 用户名。
    pub username: String,
    /// 绑定的 Matrix 用户 ID。
    pub matrix_user_id: String,
}

/// Matrix 用户的 todo 集成上下文。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoContext {
    /// 是否已绑定。
    pub linked: bool,
    /// 绑定的 todo 用户；未绑定时为 `null`。
    #[serde(default)]
    pub user: Option<ContextUser>,
    /// 所在组列表。
    #[serde(default)]
    pub groups: Vec<TodoGroup>,
    /// 可分派目标列表。
    #[serde(default)]
    pub targets: Vec<TodoContextTarget>,
}

/// 活跃任务响应。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct ActiveTodosResponse {
    /// 活跃任务列表。
    pub todos: Vec<TodoSnapshot>,
    /// 服务端当前时间。
    pub server_time: String,
}

/// 任务列表响应。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoListResponse {
    /// 任务列表。
    pub todos: Vec<TodoSnapshot>,
}

/// 单个任务响应。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct TodoResponse {
    /// 任务快照。
    pub todo: TodoSnapshot,
}

/// 删除绑定响应。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct DeleteLinkResponse {
    /// 是否实际删除。
    pub deleted: Value,
}

/// 绑定响应。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all(serialize = "snake_case", deserialize = "camelCase"))]
pub struct LinkResponse {
    /// 绑定关系。
    pub link: TodoLink,
}

/// GET `/links` 响应包装。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all(deserialize = "camelCase"))]
struct LinksResponse {
    /// 绑定列表。
    links: Vec<TodoLink>,
}

/// PUT `/links` 请求体。
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct PutLinkBody<'a> {
    matrix_user_id: &'a str,
    username: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    created_by: Option<&'a str>,
}

/// 创建任务请求体。
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTodoRequest {
    /// 操作者 Matrix 用户 ID。
    pub matrix_user_id: String,
    /// 目标组 ID。
    pub group_id: String,
    /// 标题。
    pub title: String,
    /// 内容。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// 分派目标的 todo 用户名。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assigned_to: Option<String>,
    /// 文件夹 ID。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub folder_id: Option<String>,
    /// 截止时间（RFC3339）。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub due_at: Option<String>,
    /// 幂等键。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
}

/// 更新任务请求体。
///
/// `folder_id` 与 `due_at` 使用 `Option<Option<String>>`：
/// - `None`：不修改该字段（序列化时省略）；
/// - `Some(None)`：清空该字段（序列化为 `null`）；
/// - `Some(Some(v))`：设置为 `v`。
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchTodoRequest {
    /// 操作者 Matrix 用户 ID。
    pub matrix_user_id: String,
    /// 新标题。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// 新内容。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// 完成状态。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed: Option<bool>,
    /// 归档状态。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
    /// 文件夹 ID（支持清空）。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub folder_id: Option<Option<String>>,
    /// 截止时间（支持清空）。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub due_at: Option<Option<String>>,
}

// ---------- HTTP 客户端 ----------

/// todo-system 集成客户端。
///
/// 手写 `Debug` 对 api_key 脱敏，避免误打印敏感值。
#[derive(Clone)]
pub struct TodoClient {
    /// 复用的 reqwest 客户端。
    http: reqwest::Client,
    /// 去掉尾部 `/` 的基础地址。
    base_url: String,
    /// 集成密钥。
    api_key: String,
    /// 单次请求超时。
    timeout: Duration,
}

impl fmt::Debug for TodoClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let api_key_state = if self.api_key.is_empty() {
            "not set"
        } else {
            "set (redacted)"
        };
        f.debug_struct("TodoClient")
            .field("base_url", &self.base_url)
            .field("api_key", &api_key_state)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl TodoClient {
    /// 基于配置和给定的 reqwest 客户端构造集成客户端。
    ///
    /// - `cfg.enabled == false` 返回 [`TodoApiError::Disabled`]；
    /// - 配置校验失败返回 [`TodoApiError::Misconfigured`]；
    /// - 超时时间使用 `cfg.request_timeout_secs.max(1)` 秒。
    pub fn new(cfg: &TodoConfig, http: reqwest::Client) -> Result<Self, TodoApiError> {
        if !cfg.enabled {
            return Err(TodoApiError::Disabled);
        }
        if let Some(message) = cfg.config_error() {
            return Err(TodoApiError::Misconfigured(message));
        }

        // base_url_trimmed 已去掉尾部 `/`，这里再做一次兜底并转成独立字符串
        let base_url = cfg.base_url_trimmed();
        let base_url = base_url.trim().trim_end_matches('/').to_owned();
        if base_url.is_empty() {
            return Err(TodoApiError::Misconfigured("base_url 不能为空".to_owned()));
        }

        Ok(Self {
            http,
            base_url,
            api_key: cfg.api_key.trim().to_owned(),
            timeout: Duration::from_secs(cfg.request_timeout_secs.max(1)),
        })
    }

    /// 拼接完整请求地址：`base_url + INTEGRATION_PREFIX + path`。
    fn endpoint_url(&self, path: &str) -> String {
        format!("{}{}{}", self.base_url, INTEGRATION_PREFIX, path)
    }

    /// 构造带统一请求头与超时的请求。
    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, self.endpoint_url(path))
            .header(INTEGRATION_KEY_HEADER, &self.api_key)
            .header(reqwest::header::ACCEPT, "application/json")
            .timeout(self.timeout)
    }

    /// 将 reqwest 错误映射为不含敏感信息的 [`TodoApiError::Network`]。
    fn map_network_error(&self, error: &reqwest::Error) -> TodoApiError {
        let message = if error.is_timeout() {
            format!("请求超时（{} 秒）", self.timeout.as_secs())
        } else if error.is_connect() {
            "无法连接到 todo 服务".to_owned()
        } else if error.is_builder() {
            "请求构造失败".to_owned()
        } else if error.is_body() || error.is_decode() {
            "读取响应失败".to_owned()
        } else {
            "请求发送失败".to_owned()
        };
        TodoApiError::Network(message)
    }

    /// 发送请求、处理非 2xx 错误体并反序列化成功响应。
    async fn send_json<T: DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<T, TodoApiError> {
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
        serde_json::from_slice::<T>(&body).map_err(|error| {
            TodoApiError::InvalidResponse(format!(
                "响应 JSON 解析失败：{}",
                truncate_chars(&error.to_string(), 200)
            ))
        })
    }

    /// 查询集成服务状态（`GET /status`）。
    pub async fn status(&self) -> Result<IntegrationStatus, TodoApiError> {
        let request = self.request(reqwest::Method::GET, "/status");
        self.send_json(request).await
    }

    /// 获取全部 Matrix 用户绑定（`GET /links`）。
    pub async fn links(&self) -> Result<Vec<TodoLink>, TodoApiError> {
        let request = self.request(reqwest::Method::GET, "/links");
        let response: LinksResponse = self.send_json(request).await?;
        Ok(response.links)
    }

    /// 新增或更新绑定（`PUT /links`）。
    pub async fn put_link(
        &self,
        matrix_user_id: &str,
        username: &str,
        created_by: Option<&str>,
    ) -> Result<TodoLink, TodoApiError> {
        let body = serialize_body(&PutLinkBody {
            matrix_user_id,
            username,
            created_by,
        })?;
        let request = self
            .request(reqwest::Method::PUT, "/links")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        let response: LinkResponse = self.send_json(request).await?;
        Ok(response.link)
    }

    /// 删除绑定（`DELETE /links?matrixUserId=...`）。
    pub async fn delete_link(
        &self,
        matrix_user_id: &str,
    ) -> Result<DeleteLinkResponse, TodoApiError> {
        let request = self
            .request(reqwest::Method::DELETE, "/links")
            .query(&[("matrixUserId", matrix_user_id)]);
        self.send_json(request).await
    }

    /// 拉取事件（`GET /events?after=&limit=`）。
    pub async fn events(&self, after: &str, limit: u32) -> Result<EventsPage, TodoApiError> {
        let limit = limit.to_string();
        let request = self
            .request(reqwest::Method::GET, "/events")
            .query(&[("after", after), ("limit", limit.as_str())]);
        self.send_json(request).await
    }

    /// 获取全部活跃任务（`GET /active-todos`）。
    pub async fn active_todos(&self) -> Result<ActiveTodosResponse, TodoApiError> {
        let request = self.request(reqwest::Method::GET, "/active-todos");
        self.send_json(request).await
    }

    /// 获取 Matrix 用户的集成上下文（`GET /context?matrixUserId=`）。
    pub async fn context(&self, matrix_user_id: &str) -> Result<TodoContext, TodoApiError> {
        let request = self
            .request(reqwest::Method::GET, "/context")
            .query(&[("matrixUserId", matrix_user_id)]);
        self.send_json(request).await
    }

    /// 创建任务（`POST /todos`）。
    pub async fn create_todo(
        &self,
        body: &CreateTodoRequest,
    ) -> Result<TodoSnapshot, TodoApiError> {
        let body = serialize_body(body)?;
        let request = self
            .request(reqwest::Method::POST, "/todos")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        let response: TodoResponse = self.send_json(request).await?;
        Ok(response.todo)
    }

    /// 列出当前用户的任务（`GET /todos?matrixUserId=&groupId=`）。
    ///
    /// `group_id` 为 `Some` 时才携带 `groupId` 查询参数。
    pub async fn list_todos(
        &self,
        matrix_user_id: &str,
        group_id: Option<&str>,
    ) -> Result<Vec<TodoSnapshot>, TodoApiError> {
        let mut query: Vec<(&str, &str)> = vec![("matrixUserId", matrix_user_id)];
        if let Some(group_id) = group_id {
            query.push(("groupId", group_id));
        }
        let request = self
            .request(reqwest::Method::GET, "/todos")
            .query(&query);
        let response: TodoListResponse = self.send_json(request).await?;
        Ok(response.todos)
    }

    /// 更新任务（`PATCH /todos/{id}`，`id` 按路径段编码）。
    pub async fn patch_todo(
        &self,
        id: &str,
        body: &PatchTodoRequest,
    ) -> Result<TodoSnapshot, TodoApiError> {
        let body = serialize_body(body)?;
        let path = format!("/todos/{}", encode_path_segment(id));
        let request = self
            .request(reqwest::Method::PATCH, &path)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        let response: TodoResponse = self.send_json(request).await?;
        Ok(response.todo)
    }
}

/// 使用 `serde_json::to_vec` 序列化请求体（不依赖 reqwest 的 json feature）。
fn serialize_body<T: Serialize>(body: &T) -> Result<Vec<u8>, TodoApiError> {
    serde_json::to_vec(body)
        .map_err(|error| TodoApiError::Network(format!("请求体序列化失败：{error}")))
}

/// 对 URL 路径段做 percent-encode，仅保留 RFC 3986 非保留字符。
fn encode_path_segment(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut output = String::with_capacity(input.len());
    for &byte in input.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                output.push(byte as char);
            }
            _ => {
                output.push('%');
                output.push(HEX[usize::from(byte >> 4)] as char);
                output.push(HEX[usize::from(byte & 0x0f)] as char);
            }
        }
    }
    output
}

/// 将非 2xx 响应体解析为 [`TodoApiError::Upstream`]。
///
/// 优先解析 `{"error":{"message","code"}}`，兼容 `{"error":"..."}`；
/// 无法解析或消息为空时使用“未知错误”。
fn parse_upstream_error(status: u16, body: &[u8]) -> TodoApiError {
    let (message, code) = extract_error_fields(body);
    TodoApiError::Upstream {
        status,
        message,
        code,
    }
}

/// 从错误体提取 `(message, code)`；message 经过 trim 并按字符截断到 500。
fn extract_error_fields(body: &[u8]) -> (String, Option<String>) {
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return ("未知错误".to_owned(), None);
    };
    let Some(error) = value.get("error") else {
        return ("未知错误".to_owned(), None);
    };

    let (message, code_value) = match error {
        Value::String(message) => (Some(message.as_str()), value.get("code")),
        Value::Object(object) => (
            object.get("message").and_then(Value::as_str),
            object.get("code").or_else(|| value.get("code")),
        ),
        _ => (None, None),
    };

    let message = message
        .map(str::trim)
        .filter(|message| !message.is_empty())
        .map(|message| truncate_chars(message, MAX_ERROR_MESSAGE_CHARS))
        .unwrap_or_else(|| "未知错误".to_owned());
    let code = code_value.and_then(error_code_to_string);
    (message, code)
}

/// 将错误码字段（字符串或数字）规范化为非空字符串。
fn error_code_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// 按 Unicode 字符数截断字符串。
fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        text.to_owned()
    } else {
        text.chars().take(max_chars).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    use axum::{
        Json, Router,
        extract::{Path, State},
        http::{HeaderMap, StatusCode, Uri},
        response::IntoResponse,
        routing::{get, patch, put},
    };
    use serde_json::json;

    use super::*;

    fn test_config(base_url: String) -> TodoConfig {
        let mut cfg = TodoConfig::default();
        cfg.enabled = true;
        cfg.base_url = base_url;
        cfg.api_key = "super-secret-test-key".to_owned();
        cfg.bot_app_id = "todo-bot".to_owned();
        cfg.notification_room_id = "!todo:example.org".to_owned();
        cfg.request_timeout_secs = 5;
        cfg
    }

    #[derive(Clone, Default)]
    struct Captured {
        header: Option<String>,
        query: HashMap<String, String>,
        path_id: Option<String>,
        body: Option<Value>,
    }

    /// 解析 URL 查询串（percent-decode 并将 `+` 视为空格），用于断言 reqwest 的编码结果。
    fn parse_raw_query(raw: Option<&str>) -> HashMap<String, String> {
        fn decode_component(input: &str) -> String {
            let bytes = input.as_bytes();
            let mut output = Vec::with_capacity(bytes.len());
            let mut index = 0;
            while index < bytes.len() {
                match bytes[index] {
                    b'+' => {
                        output.push(b' ');
                        index += 1;
                    }
                    b'%' if index + 2 < bytes.len() => {
                        let high = (bytes[index + 1] as char).to_digit(16);
                        let low = (bytes[index + 2] as char).to_digit(16);
                        if let (Some(high), Some(low)) = (high, low) {
                            output.push((high * 16 + low) as u8);
                            index += 3;
                        } else {
                            output.push(bytes[index]);
                            index += 1;
                        }
                    }
                    byte => {
                        output.push(byte);
                        index += 1;
                    }
                }
            }
            String::from_utf8(output).unwrap()
        }

        raw.unwrap_or("")
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                (decode_component(key), decode_component(value))
            })
            .collect()
    }

    async fn spawn_mock(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    fn snapshot_json() -> Value {
        json!({
            "id": "todo-1",
            "groupId": "default",
            "title": "任务",
            "content": null,
            "completed": false,
            "createdAt": "2026-12-27T00:00:00.000Z",
            "updatedAt": "2026-12-27T00:00:00.000Z",
            "archived": false,
            "archivedAt": null,
            "folderId": null,
            "dueAt": null,
            "ownerUserId": 42,
            "ownerUsername": "alice",
            "ownerMatrixUserId": "@alice:example.org",
            "assigned": false,
            "assignedBy": null
        })
    }

    // ---------- 契约解析 ----------

    #[test]
    fn snapshot_deserializes_camel_case_null_fields_and_numbers() {
        let mut value = snapshot_json();
        value["groupId"] = Value::Null;
        value["content"] = Value::Null;
        value["ownerMatrixUserId"] = Value::Null;
        value["dueAt"] = json!("2026-12-28T12:00:00.000Z");

        let snapshot: TodoSnapshot = serde_json::from_value(value).unwrap();
        assert_eq!(snapshot.group_id, "");
        assert_eq!(snapshot.content, "");
        assert_eq!(snapshot.owner_matrix_user_id, "");
        assert_eq!(snapshot.owner_user_id, "42");
        assert_eq!(snapshot.archived_at, None);
        assert_eq!(snapshot.folder_id, None);
        assert_eq!(
            snapshot.due_at.as_deref(),
            Some("2026-12-28T12:00:00.000Z")
        );
        assert_eq!(snapshot.assigned, Some(json!(false)));
        assert_eq!(snapshot.assigned_by, None);

        // 字符串形式 ownerUserId 也应接受
        let mut string_id = snapshot_json();
        string_id["ownerUserId"] = json!("42");
        let parsed: TodoSnapshot = serde_json::from_value(string_id).unwrap();
        assert_eq!(parsed.owner_user_id, "42");
    }

    #[test]
    fn snapshot_serializes_snake_case() {
        let snapshot: TodoSnapshot = serde_json::from_value(snapshot_json()).unwrap();
        let serialized = serde_json::to_value(&snapshot).unwrap();
        assert_eq!(serialized["group_id"], "default");
        assert_eq!(serialized["owner_user_id"], "42");
        assert_eq!(serialized["owner_matrix_user_id"], "@alice:example.org");
        assert!(serialized.get("groupId").is_none());
        assert!(serialized.get("ownerUserId").is_none());
    }

    #[test]
    fn snapshot_requires_required_fields() {
        let mut value = snapshot_json();
        value.as_object_mut().unwrap().remove("title");
        assert!(serde_json::from_value::<TodoSnapshot>(value).is_err());

        let mut value = snapshot_json();
        value.as_object_mut().unwrap().remove("id");
        assert!(serde_json::from_value::<TodoSnapshot>(value).is_err());
    }

    #[test]
    fn event_deserializes_actor_and_optional_fields() {
        let event: TodoEvent = serde_json::from_value(json!({
            "id": 12,
            "type": "todo.completed",
            "groupId": "default",
            "todoId": "todo-1",
            "actor": { "userId": 7, "username": "bob" },
            "targetUserId": 42,
            "changedFields": ["completed"],
            "todo": snapshot_json(),
            "occurredAt": "2026-12-27T01:00:00.000Z"
        }))
        .unwrap();
        assert_eq!(event.id, json!(12));
        assert_eq!(event.kind, "todo.completed");
        assert_eq!(event.group_id.as_deref(), Some("default"));
        assert_eq!(event.todo_id.as_deref(), Some("todo-1"));
        assert_eq!(event.actor.user_id, "7");
        assert_eq!(event.actor.username, "bob");
        assert_eq!(event.target_user_id.as_deref(), Some("42"));
        assert_eq!(event.changed_fields, vec!["completed".to_owned()]);
        assert_eq!(event.todo.as_ref().unwrap().owner_user_id, "42");
        assert_eq!(event.occurred_at.as_deref(), Some("2026-12-27T01:00:00.000Z"));

        // 字符串 userId、null 字段、缺失 changedFields/occurredAt 均应容忍
        let minimal: TodoEvent = serde_json::from_value(json!({
            "id": "evt-2",
            "type": "todo.deleted",
            "actor": { "userId": "7", "username": "bob" },
            "targetUserId": null,
            "todo": null
        }))
        .unwrap();
        assert_eq!(minimal.actor.user_id, "7");
        assert_eq!(minimal.target_user_id, None);
        assert!(minimal.changed_fields.is_empty());
        assert_eq!(minimal.todo, None);
        assert_eq!(minimal.occurred_at, None);
        assert_eq!(minimal.group_id, None);
        assert_eq!(minimal.todo_id, None);
    }

    #[test]
    fn events_page_and_status_parse_contract_fields() {
        let page: EventsPage = serde_json::from_value(json!({
            "events": [],
            "nextCursor": 12,
            "latestEventId": 12,
            "oldestEventId": null,
            "hasMore": false
        }))
        .unwrap();
        assert!(page.events.is_empty());
        assert_eq!(page.next_cursor, Some(json!(12)));
        assert_eq!(page.latest_event_id, Some(json!(12)));
        assert_eq!(page.oldest_event_id, None);
        assert!(!page.has_more);

        // 缺 events 或 hasMore 视为非法响应
        assert!(serde_json::from_value::<EventsPage>(json!({ "hasMore": false })).is_err());
        assert!(serde_json::from_value::<EventsPage>(json!({ "events": [] })).is_err());

        let status: IntegrationStatus = serde_json::from_value(json!({
            "ok": true,
            "latestEventId": 9,
            "oldestEventId": null,
            "serverTime": "2026-12-27T00:00:00.000Z"
        }))
        .unwrap();
        assert!(status.ok);
        assert_eq!(status.latest_event_id, Some(json!(9)));
        assert_eq!(status.oldest_event_id, None);
        // linkCount 缺失时默认 0
        assert_eq!(status.link_count, 0);
        assert_eq!(status.server_time, "2026-12-27T00:00:00.000Z");
    }

    #[test]
    fn link_and_context_types_parse_camel_case_and_numbers() {
        let link: TodoLink = serde_json::from_value(json!({
            "matrixUserId": "@alice:example.org",
            "userId": 42,
            "username": "alice",
            "createdAt": "2026-12-27T00:00:00.000Z",
            "createdBy": null
        }))
        .unwrap();
        assert_eq!(link.user_id, "42");
        assert_eq!(link.created_at.as_deref(), Some("2026-12-27T00:00:00.000Z"));
        assert_eq!(link.created_by, None);

        let unlinked: TodoContext = serde_json::from_value(json!({
            "linked": false,
            "user": null,
            "groups": [],
            "targets": []
        }))
        .unwrap();
        assert!(!unlinked.linked);
        assert!(unlinked.user.is_none());
        assert!(unlinked.groups.is_empty());
        assert!(unlinked.targets.is_empty());

        let linked: TodoContext = serde_json::from_value(json!({
            "linked": true,
            "user": { "userId": 42, "username": "alice" },
            "groups": [{ "id": "default", "name": "默认", "role": "admin" }],
            "targets": [{
                "groupId": "default",
                "userId": 7,
                "username": "bob",
                "matrixUserId": "@bob:example.org"
            }]
        }))
        .unwrap();
        assert!(linked.linked);
        assert_eq!(linked.user.as_ref().unwrap().user_id, "42");
        assert_eq!(linked.groups[0].name, "默认");
        assert_eq!(linked.targets[0].user_id, "7");
        assert_eq!(linked.targets[0].matrix_user_id, "@bob:example.org");

        let list: TodoListResponse =
            serde_json::from_value(json!({ "todos": [snapshot_json()] })).unwrap();
        assert_eq!(list.todos.len(), 1);
        let active: ActiveTodosResponse = serde_json::from_value(json!({
            "todos": [],
            "serverTime": "2026-12-27T00:00:00.000Z"
        }))
        .unwrap();
        assert!(active.todos.is_empty());
        let delete: DeleteLinkResponse =
            serde_json::from_value(json!({ "deleted": true })).unwrap();
        assert_eq!(delete.deleted, json!(true));
        let link_response: LinkResponse = serde_json::from_value(json!({
            "link": {
                "matrixUserId": "@alice:example.org",
                "userId": 42,
                "username": "alice",
                "createdAt": null,
                "createdBy": null
            }
        }))
        .unwrap();
        assert_eq!(link_response.link.username, "alice");
    }

    // ---------- 请求体序列化 ----------

    #[test]
    fn request_bodies_serialize_camel_case_and_skip_none() {
        let create = CreateTodoRequest {
            matrix_user_id: "@alice:example.org".to_owned(),
            group_id: "default".to_owned(),
            title: "写文档".to_owned(),
            due_at: Some("2026-12-28T12:00:00.000Z".to_owned()),
            ..Default::default()
        };
        let value = serde_json::to_value(&create).unwrap();
        assert_eq!(value["matrixUserId"], "@alice:example.org");
        assert_eq!(value["groupId"], "default");
        assert_eq!(value["dueAt"], "2026-12-28T12:00:00.000Z");
        assert!(value.get("content").is_none());
        assert!(value.get("assignedTo").is_none());
        assert!(value.get("folderId").is_none());
        assert!(value.get("clientId").is_none());

        let patch = PatchTodoRequest {
            matrix_user_id: "@alice:example.org".to_owned(),
            completed: Some(true),
            folder_id: Some(None),
            due_at: Some(Some("2026-12-29T00:00:00Z".to_owned())),
            ..Default::default()
        };
        let value = serde_json::to_value(&patch).unwrap();
        assert_eq!(value["matrixUserId"], "@alice:example.org");
        assert_eq!(value["completed"], true);
        assert!(value.get("folderId").unwrap().is_null());
        assert_eq!(value["dueAt"], "2026-12-29T00:00:00Z");
        assert!(value.get("title").is_none());
        assert!(value.get("content").is_none());
        assert!(value.get("archived").is_none());
    }

    // ---------- 错误体解析与文案 ----------

    #[test]
    fn error_body_parses_object_string_and_fallbacks() {
        let (message, code) = extract_error_fields(
            br#"{"error":{"message":"MXID or user is already linked","code":"M_LINK_CONFLICT","details":[],"traceId":"t"}}"#,
        );
        assert_eq!(message, "MXID or user is already linked");
        assert_eq!(code.as_deref(), Some("M_LINK_CONFLICT"));

        let (message, code) = extract_error_fields(br#"{"error":"Invalid JSON body"}"#);
        assert_eq!(message, "Invalid JSON body");
        assert_eq!(code, None);

        // 顶层 code 作为字符串错误体的补充
        let (message, code) =
            extract_error_fields(br#"{"error":"Forbidden","code":"M_FORBIDDEN"}"#);
        assert_eq!(message, "Forbidden");
        assert_eq!(code.as_deref(), Some("M_FORBIDDEN"));

        let (message, code) = extract_error_fields(br#"{"error":{"message":"  ","code":""}}"#);
        assert_eq!(message, "未知错误");
        assert_eq!(code, None);

        let (message, code) = extract_error_fields(br#"{"error":{"message":"x","code":429}}"#);
        assert_eq!(message, "x");
        assert_eq!(code.as_deref(), Some("429"));

        let (message, code) = extract_error_fields(b"not json");
        assert_eq!(message, "未知错误");
        assert_eq!(code, None);

        let (message, code) = extract_error_fields(br#"{"detail":"no error field"}"#);
        assert_eq!(message, "未知错误");
        assert_eq!(code, None);
    }

    #[test]
    fn error_message_truncates_to_500_chars() {
        let long = "错".repeat(600);
        let body = serde_json::to_vec(&json!({ "error": { "message": long } })).unwrap();
        let (message, code) = extract_error_fields(&body);
        assert_eq!(message.chars().count(), 500);
        assert_eq!(code, None);

        // 不足 500 字符保持原样（trim 后）
        let (message, _) =
            extract_error_fields(br#"{"error":{"message":"  short  "}}"#);
        assert_eq!(message, "short");
    }

    #[test]
    fn user_message_is_chinese_and_never_contains_api_key() {
        let secret = "super-secret-test-key";
        let errors = [
            TodoApiError::Disabled,
            TodoApiError::Misconfigured("base_url 不能为空".to_owned()),
            TodoApiError::Upstream {
                status: 409,
                message: "MXID or user is already linked".to_owned(),
                code: Some("M_LINK_CONFLICT".to_owned()),
            },
            TodoApiError::Upstream {
                status: 500,
                message: "内部错误".to_owned(),
                code: None,
            },
            TodoApiError::Network("请求超时（5 秒）".to_owned()),
            TodoApiError::InvalidResponse("缺少字段 events".to_owned()),
        ];
        for error in errors {
            let message = error.user_message();
            assert!(!message.trim().is_empty());
            assert!(!message.contains(secret));
            assert_eq!(error.to_string(), message);
        }

        let upstream = TodoApiError::Upstream {
            status: 409,
            message: "MXID or user is already linked".to_owned(),
            code: Some("M_LINK_CONFLICT".to_owned()),
        }
        .user_message();
        assert!(upstream.contains("HTTP 409"));
        assert!(upstream.contains("M_LINK_CONFLICT"));
        assert!(upstream.contains("MXID or user is already linked"));
        assert!(TodoApiError::Disabled.user_message().contains("未启用"));
    }

    // ---------- URL / 路径编码 / 构造 ----------

    #[test]
    fn endpoint_url_uses_prefix_and_trims_trailing_slash() {
        let cfg = test_config("http://127.0.0.1:9999/".to_owned());
        let client = TodoClient::new(&cfg, reqwest::Client::new()).unwrap();
        assert_eq!(
            client.endpoint_url("/status"),
            "http://127.0.0.1:9999/integration/matrix/status"
        );
        assert_eq!(
            client.endpoint_url("/todos/abc"),
            "http://127.0.0.1:9999/integration/matrix/todos/abc"
        );
    }

    #[test]
    fn encode_path_segment_percent_encodes_safely() {
        assert_eq!(encode_path_segment("abc-_.~123"), "abc-_.~123");
        assert_eq!(encode_path_segment("a/b c"), "a%2Fb%20c");
        assert_eq!(encode_path_segment("a?b#c"), "a%3Fb%23c");
        assert_eq!(encode_path_segment("任务"), "%E4%BB%BB%E5%8A%A1");
        assert_eq!(encode_path_segment(""), "");
    }

    #[test]
    fn new_checks_enabled_and_config_errors() {
        let mut cfg = TodoConfig::default();
        cfg.enabled = false;
        let error = TodoClient::new(&cfg, reqwest::Client::new()).unwrap_err();
        assert!(matches!(error, TodoApiError::Disabled));

        // 启用但缺少 api_key 等必需项
        let mut cfg = TodoConfig::default();
        cfg.enabled = true;
        cfg.api_key = String::new();
        let error = TodoClient::new(&cfg, reqwest::Client::new()).unwrap_err();
        assert!(matches!(error, TodoApiError::Misconfigured(_)));

        // 完整配置可以构造成功，且 Debug 输出脱敏
        let cfg = test_config("http://127.0.0.1:8787".to_owned());
        let client = TodoClient::new(&cfg, reqwest::Client::new()).unwrap();
        let debug = format!("{client:?}");
        assert!(!debug.contains("super-secret-test-key"));
        assert!(debug.contains("redacted"));
    }

    #[test]
    fn timeout_uses_at_least_one_second() {
        let mut cfg = test_config("http://127.0.0.1:8787".to_owned());
        cfg.request_timeout_secs = 0;
        let client = TodoClient::new(&cfg, reqwest::Client::new()).unwrap();
        assert_eq!(client.timeout, Duration::from_secs(1));

        cfg.request_timeout_secs = 12;
        let client = TodoClient::new(&cfg, reqwest::Client::new()).unwrap();
        assert_eq!(client.timeout, Duration::from_secs(12));
    }

    // ---------- 本地 axum mock HTTP ----------

    #[tokio::test]
    async fn status_sends_integration_key_and_parses_response() {
        let captured = Arc::new(Mutex::new(Captured::default()));

        async fn handler(
            State(captured): State<Arc<Mutex<Captured>>>,
            headers: HeaderMap,
        ) -> Json<Value> {
            captured.lock().unwrap().header = headers
                .get("x-integration-key")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            Json(json!({
                "ok": true,
                "latestEventId": 12,
                "oldestEventId": null,
                "linkCount": 3,
                "serverTime": "2026-12-27T00:00:00.000Z"
            }))
        }

        let app = Router::new()
            .route("/integration/matrix/status", get(handler))
            .with_state(Arc::clone(&captured));
        let base_url = spawn_mock(app).await;
        let client = TodoClient::new(&test_config(base_url), reqwest::Client::new()).unwrap();

        let status = client.status().await.unwrap();
        assert!(status.ok);
        assert_eq!(status.latest_event_id, Some(json!(12)));
        assert_eq!(status.oldest_event_id, None);
        assert_eq!(status.link_count, 3);
        assert_eq!(
            captured.lock().unwrap().header.as_deref(),
            Some("super-secret-test-key")
        );
    }

    #[tokio::test]
    async fn list_todos_encodes_query_and_omits_absent_group() {
        let captured = Arc::new(Mutex::new(Captured::default()));

        async fn handler(
            State(captured): State<Arc<Mutex<Captured>>>,
            uri: Uri,
        ) -> Json<Value> {
            captured.lock().unwrap().query = parse_raw_query(uri.query());
            Json(json!({ "todos": [] }))
        }

        let app = Router::new()
            .route("/integration/matrix/todos", get(handler))
            .with_state(Arc::clone(&captured));
        let base_url = spawn_mock(app).await;
        let client = TodoClient::new(&test_config(base_url), reqwest::Client::new()).unwrap();

        let todos = client
            .list_todos("@alice:example.org", Some("组 a&b"))
            .await
            .unwrap();
        assert!(todos.is_empty());
        {
            let captured = captured.lock().unwrap();
            assert_eq!(
                captured.query.get("matrixUserId").map(String::as_str),
                Some("@alice:example.org")
            );
            assert_eq!(
                captured.query.get("groupId").map(String::as_str),
                Some("组 a&b")
            );
        }

        client.list_todos("@alice:example.org", None).await.unwrap();
        let captured = captured.lock().unwrap();
        assert_eq!(captured.query.len(), 1);
        assert!(!captured.query.contains_key("groupId"));
    }

    #[tokio::test]
    async fn patch_todo_encodes_id_sends_header_and_camel_case_body() {
        let captured = Arc::new(Mutex::new(Captured::default()));

        async fn handler(
            State(captured): State<Arc<Mutex<Captured>>>,
            Path(id): Path<String>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            {
                let mut captured = captured.lock().unwrap();
                captured.path_id = Some(id);
                captured.body = Some(body);
                captured.header = headers
                    .get("x-integration-key")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
            }
            Json(json!({ "todo": snapshot_json() }))
        }

        let app = Router::new()
            .route("/integration/matrix/todos/{id}", patch(handler))
            .with_state(Arc::clone(&captured));
        let base_url = spawn_mock(app).await;
        let client = TodoClient::new(&test_config(base_url), reqwest::Client::new()).unwrap();

        let body = PatchTodoRequest {
            matrix_user_id: "@alice:example.org".to_owned(),
            completed: Some(true),
            due_at: Some(None),
            ..Default::default()
        };
        let todo = client.patch_todo("todo/1", &body).await.unwrap();
        assert_eq!(todo.id, "todo-1");
        assert_eq!(todo.owner_user_id, "42");

        let captured = captured.lock().unwrap();
        assert_eq!(captured.path_id.as_deref(), Some("todo/1"));
        assert_eq!(
            captured.header.as_deref(),
            Some("super-secret-test-key")
        );
        let sent = captured.body.as_ref().unwrap();
        assert_eq!(sent["matrixUserId"], "@alice:example.org");
        assert_eq!(sent["completed"], true);
        assert!(sent["dueAt"].is_null());
        assert!(sent.get("title").is_none());
    }

    #[tokio::test]
    async fn upstream_error_body_is_parsed_from_mock_response() {
        async fn handler() -> impl IntoResponse {
            (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": {
                        "message": "MXID or user is already linked",
                        "code": "M_LINK_CONFLICT"
                    }
                })),
            )
        }

        let app = Router::new().route("/integration/matrix/links", put(handler));
        let base_url = spawn_mock(app).await;
        let client = TodoClient::new(&test_config(base_url), reqwest::Client::new()).unwrap();

        let error = client
            .put_link("@alice:example.org", "alice", Some("admin"))
            .await
            .unwrap_err();
        match &error {
            TodoApiError::Upstream {
                status,
                message,
                code,
            } => {
                assert_eq!(*status, 409);
                assert_eq!(message, "MXID or user is already linked");
                assert_eq!(code.as_deref(), Some("M_LINK_CONFLICT"));
            }
            other => panic!("期望 Upstream 错误，实际为 {other:?}"),
        }
        let user_message = error.user_message();
        assert!(user_message.contains("HTTP 409"));
        assert!(user_message.contains("M_LINK_CONFLICT"));
        assert!(!user_message.contains("super-secret-test-key"));
    }

    #[tokio::test]
    async fn network_error_does_not_leak_api_key() {
        // 绑定后立即释放端口，连接会被拒绝（仅访问本机回环地址）
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let base_url = format!("http://{addr}");
        let client = TodoClient::new(&test_config(base_url), reqwest::Client::new()).unwrap();
        let error = client.status().await.unwrap_err();
        assert!(matches!(error, TodoApiError::Network(_)));
        let message = error.user_message();
        assert!(!message.contains("super-secret-test-key"));
    }
}
