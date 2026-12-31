use std::{
    collections::BTreeMap,
    error::Error as _,
    iter::FromIterator,
    net::{IpAddr, SocketAddr},
    ops::Deref,
    str::{self, FromStr},
};

use axum::{
    RequestPartsExt,
    body::Body,
    extract::{ConnectInfo, FromRequest, Path},
    response::{IntoResponse, Response},
};
use bytes::{BufMut, Bytes, BytesMut};
use conduit_config::IpAddrDetection;
use http::{Request, StatusCode, request::Parts};
use ruma::{
    CanonicalJsonValue, MilliSecondsSinceUnixEpoch, OwnedDeviceId, OwnedServerName, UserId,
    api::{
        IncomingRequestExt, OutgoingResponseExt,
        auth_scheme::{
            AccessToken, AccessTokenOptional, AppserviceToken, AppserviceTokenOptional, AuthScheme,
            NoAccessToken, NoAuthentication,
        },
        error::{DeserializationError, ErrorKind, FromHttpRequestError, UnknownTokenErrorData},
        federation::authentication::ServerSignatures,
    },
};
use serde::Deserialize;
use tracing::{debug, error, warn};

use super::{Ruma, RumaResponse};
use crate::{
    Error, Result,
    api::{OptionalAuthSenderInfo, UserOrAppserviceInfo},
    service::appservice::RegistrationInfo,
    services,
};

/// 构造用于调试日志的安全请求摘要。
///
/// 只包含方法、路径（不含查询参数，避免 `access_token` 等泄漏）、请求体长度以及
/// `content-type`；不包含请求体、搜索词/消息内容或任何可能携带凭据的 header
/// （如 Authorization、Cookie、X-Matrix）。路径与长度足以定位问题且不破坏其它路由诊断。
fn request_debug_summary(
    method: &http::Method,
    uri: &http::Uri,
    headers: &http::HeaderMap,
    body_len: usize,
) -> String {
    let content_type = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("-");
    format!(
        "{method} {} body_len={body_len} content_type={content_type}",
        uri.path()
    )
}

/// 生成安全的请求反序列化错误摘要。
///
/// 只记录错误类别、行号、列号或固定标签，不记录 `serde_json::Error` /
/// `serde` 的 `Display` 文本，因为其中可能包含请求体里的搜索词、消息内容
/// 或查询参数原始值。
fn safe_request_deserialization_summary(err: &FromHttpRequestError) -> String {
    match err {
        FromHttpRequestError::MethodMismatch { expected, received } => {
            format!("method_mismatch expected={expected} received={received}")
        }
        FromHttpRequestError::Deserialization(DeserializationError::Json(err)) => format!(
            "json category={:?} line={} column={}",
            err.classify(),
            err.line(),
            err.column()
        ),
        FromHttpRequestError::Deserialization(DeserializationError::Utf8(err)) => format!(
            "utf8 valid_up_to={} error_len={:?}",
            err.valid_up_to(),
            err.error_len()
        ),
        FromHttpRequestError::Deserialization(DeserializationError::Query(_)) => {
            "query_deserialization".to_owned()
        }
        FromHttpRequestError::Deserialization(DeserializationError::Ident(_)) => {
            "identifier_deserialization".to_owned()
        }
        FromHttpRequestError::Deserialization(DeserializationError::Header(_)) => {
            "header_deserialization".to_owned()
        }
        FromHttpRequestError::Deserialization(_) => "deserialization_other".to_owned(),
        _ => "request_error_other".to_owned(),
    }
}

async fn into_checked_parts(
    req: Request<Body>,
) -> Result<(Parts, Path<Vec<String>>, Bytes, Option<CanonicalJsonValue>)> {
    let (mut parts, body) = req.into_parts();
    let body = axum::body::to_bytes(
        body,
        services()
            .globals
            .max_request_size()
            .try_into()
            .unwrap_or(usize::MAX),
    )
    .await
    .map_err(|err| {
        if err
            .source()
            .is_some_and(|err| err.is::<http_body_util::LengthLimitError>())
        {
            Error::BadRequest(ErrorKind::TooLarge, "Reached maximum request size")
        } else {
            error!("An unknown error has occurred: {err}");
            Error::BadRequest(ErrorKind::Unknown, "An unknown error has occurred")
        }
    })?;

    let json_body = serde_json::from_slice::<CanonicalJsonValue>(&body).ok();

    let path_params = parts.extract().await?;
    Ok((parts, path_params, body, json_body))
}

async fn extract_ip_address(parts: &mut Parts) -> Result<Option<IpAddr>> {
    Ok(match &services().globals.config.ip_address_detection {
        IpAddrDetection::SocketAddress => {
            let addr: ConnectInfo<SocketAddr> = parts.extract().await?;
            Some(addr.ip())
        }
        IpAddrDetection::Header(name) => parts
            .headers
            .get(name)
            .and_then(|header| header.to_str().ok())
            .map(|header| header.split_once(',').map(|(ip, _)| ip).unwrap_or(header))
            .and_then(|ip| IpAddr::from_str(ip).ok()),
    })
}

pub trait SupportedAuthScheme: AuthScheme {
    type SenderInfo;

    /// Takes the extracted authentication from the auth scheme, and checks that it's valid.
    #[allow(clippy::type_complexity)]
    fn process_auth(
        req: Request<Body>,
        extracted_auth: <Self as AuthScheme>::Output,
    ) -> impl Future<
        Output = Result<(
            Parts,
            Path<Vec<String>>,
            Bytes,
            Option<CanonicalJsonValue>,
            Option<Self::SenderInfo>,
        )>,
    > + Send;
}

impl SupportedAuthScheme for ServerSignatures {
    type SenderInfo = OwnedServerName;

    async fn process_auth(
        req: Request<Body>,
        extracted_auth: <Self as AuthScheme>::Output,
    ) -> Result<(
        Parts,
        Path<Vec<String>>,
        Bytes,
        Option<CanonicalJsonValue>,
        Option<Self::SenderInfo>,
    )> {
        let (parts, path_params, body, json_body) = into_checked_parts(req).await?;

        let keys_result = services()
            .rooms
            .event_handler
            .fetch_signing_keys(
                &extracted_auth.origin,
                vec![extracted_auth.key.to_string()],
                false,
            )
            .await;

        let keys = match keys_result {
            Ok(b) => b,
            Err(e) => {
                warn!("Failed to fetch signing keys: {}", e);
                return Err(Error::BadRequest(
                    ErrorKind::Forbidden,
                    "Failed to fetch signing keys.",
                ));
            }
        };

        // Only verify_keys that are currently valid should be used for validating requests
        // as per MSC4029
        let pub_key_map = BTreeMap::from_iter([(
            extracted_auth.origin.as_str().to_owned(),
            if keys.valid_until_ts > MilliSecondsSinceUnixEpoch::now() {
                keys.verify_keys
                    .into_iter()
                    .map(|(id, key)| (id, key.key))
                    .collect()
            } else {
                BTreeMap::new()
            },
        )]);

        let mut req = Request::builder().uri(parts.uri).method(parts.method);
        *req.headers_mut().unwrap() = parts.headers;
        let req = req.body(body).unwrap();
        let request_summary =
            request_debug_summary(req.method(), req.uri(), req.headers(), req.body().len());
        debug!("Received federation HTTP request: {request_summary}");
        match extracted_auth.verify_http_request(
            &req,
            services().globals.server_name(),
            &pub_key_map,
        ) {
            Ok(()) => {
                let (parts, body) = req.into_parts();

                Ok((
                    parts,
                    path_params,
                    body,
                    json_body,
                    Some(extracted_auth.origin),
                ))
            }
            Err(e) => {
                warn!(
                    "Failed to verify json request from {}: {e}",
                    extracted_auth.origin
                );

                if req.uri().to_string().contains('@') {
                    warn!(
                        "Request uri contained '@' character. Make sure your \
                                         reverse proxy gives Conduit the raw uri (apache: use \
                                         nocanon)"
                    );
                }

                Err(Error::BadRequest(
                    ErrorKind::Forbidden,
                    "Failed to verify X-Matrix signatures.",
                ))
            }
        }
    }
}

async fn unknown_access_token(ip_addr: Option<IpAddr>) -> Error {
    if let Some(addr) = ip_addr {
        services()
            .rate_limiting
            .update_post_auth_failure(addr)
            .await;
    } else {
        error!(
            "Auth failure occurred, but IP address was not extracted. Please check your Conduit & reverse proxy configuration, as if nothing is done, an attacker can brute-force access tokens and login to user's accounts"
        );
    }

    Error::BadRequest(
        ErrorKind::UnknownToken(UnknownTokenErrorData { soft_logout: false }),
        "Unknown access token.",
    )
}

/// appservice（MSC3202）身份断言查询参数：`?user_id=...&device_id=...`
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParsedIdentityQuery {
    /// 已校验格式的用户 ID 字符串；未提供时为 `None`，由调用方回退到 sender_localpart。
    pub user_id: Option<String>,
    /// 已校验格式的设备 ID 字符串；未提供时为 `None`。
    pub device_id: Option<String>,
}

/// 校验 appservice 身份断言中的 `device_id` 格式。
///
/// Matrix 设备 ID 是不透明字符串；按文档与规范要求，这里允许非空、长度 ≤ 255 的
/// 任意 ASCII 可打印非空白字符（0x21..=0x7E），不额外限制为 unreserved 字符集。
fn is_valid_identity_device_id(device_id: &str) -> bool {
    !device_id.is_empty()
        && device_id.len() <= 255
        && device_id.bytes().all(|b| b.is_ascii_graphic())
}

/// 解析并校验 appservice 的身份断言查询参数（MSC3202）。
///
/// 该函数不依赖全局 `services()`，便于单元测试。
pub fn parse_appservice_identity_query(query: &str) -> Result<ParsedIdentityQuery, Error> {
    /// 区分“参数缺失”与“参数存在但为空字符串”：
    /// `serde_html_form` 对 `Option<T>` 会把空值反序列化为 `None`，这里改为仅在
    /// 键不存在时使用默认值 `None`，存在时总是反序列化为 `Some(String)`。
    fn deserialize_present_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Some)
    }

    #[derive(Deserialize)]
    struct QueryParams {
        #[serde(default, deserialize_with = "deserialize_present_string")]
        user_id: Option<String>,
        #[serde(default, deserialize_with = "deserialize_present_string")]
        device_id: Option<String>,
    }

    let query_params: QueryParams = serde_html_form::from_str(query).map_err(|_| {
        // 不记录原始查询串或 serde 错误文本，避免 access_token / device_id 等
        // 原始值进入日志；只记录长度与固定类别。
        error!(
            query_len = query.len(),
            "Failed to deserialize query parameters (query_deserialization)"
        );
        Error::BadRequest(ErrorKind::Unknown, "Failed to read query parameters")
    })?;

    let user_id = match query_params.user_id {
        Some(user_id) => {
            UserId::parse(&user_id).map_err(|_| {
                Error::BadRequest(ErrorKind::InvalidUsername, "Username is invalid.")
            })?;
            Some(user_id)
        }
        None => None,
    };

    let device_id = match query_params.device_id {
        Some(device_id) if device_id.is_empty() => {
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "device_id must not be empty",
            ));
        }
        Some(device_id) if !is_valid_identity_device_id(&device_id) => {
            return Err(Error::BadRequest(
                ErrorKind::InvalidParam,
                "device_id is invalid",
            ));
        }
        Some(device_id) => Some(device_id),
        None => None,
    };

    Ok(ParsedIdentityQuery { user_id, device_id })
}

impl SupportedAuthScheme for AccessToken {
    type SenderInfo = UserOrAppserviceInfo;

    async fn process_auth(
        req: Request<Body>,
        extracted_auth: <Self as AuthScheme>::Output,
    ) -> Result<(
        Parts,
        Path<Vec<String>>,
        Bytes,
        Option<CanonicalJsonValue>,
        Option<Self::SenderInfo>,
    )> {
        let (mut parts, path_params, mut body, mut json_body) = into_checked_parts(req).await?;

        let ip_addr = extract_ip_address(&mut parts).await?;

        if let Some(ip_addr) = ip_addr {
            services().rate_limiting.pre_auth_check(ip_addr).await?;
        }

        if let Some(info) = services().appservice.find_from_token(&extracted_auth).await {
            let query = parts.uri.query().unwrap_or_default();
            let ParsedIdentityQuery {
                user_id,
                device_id,
            } = parse_appservice_identity_query(query)?;

            let user_id = user_id
                .map_or_else(
                    || {
                        UserId::parse_with_server_name(
                            info.registration.sender_localpart.as_str(),
                            services().globals.server_name(),
                        )
                    },
                    UserId::parse,
                )
                .map_err(|_| {
                    Error::BadRequest(ErrorKind::InvalidUsername, "Username is invalid.")
                })?;

            if !info.is_user_match(&user_id) {
                return Err(Error::BadRequest(
                    ErrorKind::Exclusive,
                    "User is not in namespace.",
                ));
            }

            // 被伪装用户必须是本服务器上已存在的本地用户；数据库中可能有远程用户的
            // 占位记录，因此仅调用 users.exists 不足以排除远程 user_id。
            if user_id.server_name() != services().globals.server_name()
                || !services().users.exists(&user_id)?
            {
                return Err(Error::BadRequest(
                    ErrorKind::Forbidden,
                    "User does not exist.",
                ));
            };

            // MSC3202：校验被断言的设备确实属于该用户，不自动创建设备
            let device_id = if let Some(device_id) = device_id {
                let device_id: OwnedDeviceId = device_id.into();
                if services()
                    .users
                    .get_device_metadata(&user_id, &device_id)?
                    .is_none()
                {
                    return Err(Error::CustomMatrix {
                        status: StatusCode::BAD_REQUEST,
                        errcode: "M_UNKNOWN_DEVICE",
                        message: "Unknown device",
                    });
                }
                Some(device_id)
            } else {
                None
            };

            Ok((
                parts,
                path_params,
                body,
                json_body,
                Some(Self::SenderInfo {
                    user_id,
                    device_id,
                    appservice_info: Some(info),
                }),
            ))
        } else if let Some((user_id, device_id)) =
            services().users.find_from_token(&extracted_auth)?
        {
            if let Some(CanonicalJsonValue::Object(json_body)) = &mut json_body {
                let uiaa_request = json_body
                    .get("auth")
                    .and_then(|auth| auth.as_object())
                    .and_then(|auth| auth.get("session"))
                    .and_then(|session| session.as_str())
                    .and_then(|session| {
                        services()
                            .uiaa
                            .get_uiaa_request(&user_id, &device_id, session)
                    });

                if let Some(CanonicalJsonValue::Object(initial_request)) = uiaa_request {
                    for (key, value) in initial_request {
                        json_body.entry(key).or_insert(value);
                    }
                }

                let mut buf = BytesMut::new().writer();
                serde_json::to_writer(&mut buf, json_body).expect("value serialization can't fail");
                body = buf.into_inner().freeze();
            }

            Ok((
                parts,
                path_params,
                body,
                json_body,
                Some(Self::SenderInfo {
                    user_id,
                    device_id: Some(device_id),
                    appservice_info: None,
                }),
            ))
        } else {
            Err(unknown_access_token(ip_addr).await)
        }
    }
}

impl SupportedAuthScheme for AccessTokenOptional {
    type SenderInfo = OptionalAuthSenderInfo<UserOrAppserviceInfo>;

    async fn process_auth(
        req: Request<Body>,
        extracted_auth: <Self as AuthScheme>::Output,
    ) -> Result<(
        Parts,
        Path<Vec<String>>,
        Bytes,
        Option<CanonicalJsonValue>,
        Option<Self::SenderInfo>,
    )> {
        if let Some(token) = extracted_auth {
            AccessToken::process_auth(req, token).await.map(
                |(req, path_params, body, json_body, out)| {
                    (
                        req,
                        path_params,
                        body,
                        json_body,
                        out.map(OptionalAuthSenderInfo::Some),
                    )
                },
            )
        } else {
            let (mut parts, path_params, body, json_body) = into_checked_parts(req).await?;
            let ip_addr = extract_ip_address(&mut parts).await?;
            Ok((
                parts,
                path_params,
                body,
                json_body,
                ip_addr.map(OptionalAuthSenderInfo::None),
            ))
        }
    }
}

impl SupportedAuthScheme for AppserviceToken {
    type SenderInfo = RegistrationInfo;

    async fn process_auth(
        req: Request<Body>,
        extracted_auth: <Self as AuthScheme>::Output,
    ) -> Result<(
        Parts,
        Path<Vec<String>>,
        Bytes,
        Option<CanonicalJsonValue>,
        Option<Self::SenderInfo>,
    )> {
        let (mut parts, path_params, body, json_body) = into_checked_parts(req).await?;
        let ip_addr = extract_ip_address(&mut parts).await?;

        if let Some(ip_addr) = ip_addr {
            services().rate_limiting.pre_auth_check(ip_addr).await?;
        }

        if let Some(info) = services().appservice.find_from_token(&extracted_auth).await {
            Ok((parts, path_params, body, json_body, Some(info)))
        } else {
            Err(unknown_access_token(ip_addr).await)
        }
    }
}

impl SupportedAuthScheme for AppserviceTokenOptional {
    type SenderInfo = OptionalAuthSenderInfo<RegistrationInfo>;

    async fn process_auth(
        req: Request<Body>,
        extracted_auth: <Self as AuthScheme>::Output,
    ) -> Result<(
        Parts,
        Path<Vec<String>>,
        Bytes,
        Option<CanonicalJsonValue>,
        Option<Self::SenderInfo>,
    )> {
        if let Some(token) = extracted_auth {
            AppserviceToken::process_auth(req, token).await.map(
                |(req, path_params, body, json_body, out)| {
                    (
                        req,
                        path_params,
                        body,
                        json_body,
                        out.map(OptionalAuthSenderInfo::Some),
                    )
                },
            )
        } else {
            let (mut parts, path_params, body, json_body) = into_checked_parts(req).await?;
            let ip_addr = extract_ip_address(&mut parts).await?;
            Ok((
                parts,
                path_params,
                body,
                json_body,
                ip_addr.map(OptionalAuthSenderInfo::None),
            ))
        }
    }
}

impl SupportedAuthScheme for NoAccessToken {
    type SenderInfo = IpAddr;

    async fn process_auth(
        req: Request<Body>,
        _extracted_auth: <Self as AuthScheme>::Output,
    ) -> Result<(
        Parts,
        Path<Vec<String>>,
        Bytes,
        Option<CanonicalJsonValue>,
        Option<Self::SenderInfo>,
    )> {
        let (mut parts, path_params, body, json_body) = into_checked_parts(req).await?;
        let ip_addr = extract_ip_address(&mut parts).await?;
        Ok((parts, path_params, body, json_body, ip_addr))
    }
}

impl SupportedAuthScheme for NoAuthentication {
    type SenderInfo = IpAddr;

    async fn process_auth(
        req: Request<Body>,
        _extracted_auth: <Self as AuthScheme>::Output,
    ) -> Result<(
        Parts,
        Path<Vec<String>>,
        Bytes,
        Option<CanonicalJsonValue>,
        Option<Self::SenderInfo>,
    )> {
        let (mut parts, path_params, body, json_body) = into_checked_parts(req).await?;
        let ip_addr = extract_ip_address(&mut parts).await?;
        Ok((parts, path_params, body, json_body, ip_addr))
    }
}

impl<T, S> FromRequest<S> for Ruma<T>
where
    T: IncomingRequestExt,
    T::Authentication: SupportedAuthScheme,
    <T::Authentication as SupportedAuthScheme>::SenderInfo: Send,
    S: Sync,
{
    type Rejection = Error;

    async fn from_request(req: Request<Body>, _state: &S) -> Result<Self, Self::Rejection> {
        let Ok(authentication) = T::Authentication::extract_authentication(&req) else {
            return Err(Error::BadRequest(
                ErrorKind::Unauthorized,
                "Failed to authenticate request",
            ));
        };
        let (parts, path_params, mut body, json_body, sender) =
            <T::Authentication as SupportedAuthScheme>::process_auth(req, authentication).await?;
        let Some(sender) = sender else {
            error!(
                "No sender info from request, make sure IP address extraction is configured correctly.
                See https://docs.conduit.rs/configuration.html#ip-address-detection on how to do that."
            );
            return Err(Error::BadServerResponse(
                "No sender info was extracted from request",
            ));
        };

        // 搜索端点的 filter 含扩展字段；在通用反序列化前先做严格校验，
        // 使非法过滤器统一返回 400 M_INVALID_PARAM 而不是 M_BAD_JSON。
        if matches!(
            parts.uri.path(),
            "/_matrix/client/v3/search" | "/_matrix/client/r0/search"
        ) {
            if let Ok(mut body_json) = serde_json::from_slice::<serde_json::Value>(&body) {
                crate::api::client_server::validate_search_filter_request_json(&body_json)?;

                // canonical JSON 解析失败（例如请求体含浮点数）时，handler 会回退到
                // typed filter，扩展字段会被静默忽略。若请求携带过滤器，明确拒绝而
                // 不是返回一个过滤条件不完整的 200 响应。
                if json_body.is_none()
                    && crate::api::client_server::search_request_has_filter(&body_json)
                {
                    return Err(Error::BadRequest(
                        ErrorKind::InvalidParam,
                        "Search request body must be canonical JSON when a filter is provided.",
                    ));
                }

                // Ruma typed 反序列化不接受过滤器中 `Vec` 字段的显式 null；
                // 按“null 视为未提供”的策略在反序列化前移除这些 null 字段。
                if crate::api::client_server::normalize_search_request_json_for_deserialization(
                    &mut body_json,
                ) {
                    body = Bytes::from(serde_json::to_vec(&body_json).map_err(|_| {
                        Error::BadRequest(
                            ErrorKind::InvalidParam,
                            "Failed to normalize search filter JSON.",
                        )
                    })?);
                }
            }
        }

        let request_summary =
            request_debug_summary(&parts.method, &parts.uri, &parts.headers, body.len());

        let mut http_request = Request::builder().uri(parts.uri).method(parts.method);
        *http_request.headers_mut().unwrap() = parts.headers;

        let http_request = http_request.body(body.as_ref()).unwrap();

        debug!("Received HTTP request: {request_summary}");

        let body = T::try_from_http_request(
            http_request,
            &path_params
                .deref()
                .iter()
                .map(|x| x.as_str())
                .collect::<Vec<_>>(),
        )
        .map_err(|e| {
            // 只记录安全摘要与请求摘要，不记录 JSON body / Authorization /
            // serde 错误原文，避免搜索词、消息体或凭据进入日志。
            let error_summary = safe_request_deserialization_summary(&e);
            warn!("try_from_http_request failed: {error_summary} ({request_summary})");
            Error::BadRequest(ErrorKind::BadJson, "Failed to deserialize request.")
        })?;

        Ok(Ruma {
            body,
            sender,
            json_body,
        })
    }
}

impl<T: OutgoingResponseExt> IntoResponse for RumaResponse<T> {
    fn into_response(self) -> Response {
        match self.0.try_into_http_response::<BytesMut>() {
            Ok(res) => res.map(BytesMut::freeze).map(Body::from).into_response(),
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_query_defaults_to_none() {
        let parsed = parse_appservice_identity_query("").unwrap();
        assert_eq!(parsed.user_id, None);
        assert_eq!(parsed.device_id, None);

        let parsed = parse_appservice_identity_query("foo=bar&access_token=secret").unwrap();
        assert_eq!(parsed.user_id, None);
        assert_eq!(parsed.device_id, None);
    }

    #[test]
    fn identity_query_parses_user_id_and_device_id() {
        let parsed =
            parse_appservice_identity_query("user_id=@alice:example.org&device_id=DEVICE").unwrap();
        assert_eq!(parsed.user_id.as_deref(), Some("@alice:example.org"));
        assert_eq!(parsed.device_id.as_deref(), Some("DEVICE"));

        let parsed = parse_appservice_identity_query("device_id=web-1").unwrap();
        assert_eq!(parsed.user_id, None);
        assert_eq!(parsed.device_id.as_deref(), Some("web-1"));
    }

    #[test]
    fn identity_query_decodes_percent_encoding() {
        let parsed = parse_appservice_identity_query(
            "access_token=secret&user_id=%40alice%3Aexample.org&device_id=DEV%2D1",
        )
        .unwrap();
        assert_eq!(parsed.user_id.as_deref(), Some("@alice:example.org"));
        assert_eq!(parsed.device_id.as_deref(), Some("DEV-1"));
    }

    #[test]
    fn identity_query_rejects_empty_device_id() {
        let err = parse_appservice_identity_query("device_id=").unwrap_err();
        assert!(
            matches!(
                err,
                Error::BadRequest(ErrorKind::InvalidParam, "device_id must not be empty")
            ),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn identity_query_accepts_ascii_graphic_device_ids() {
        for (query, expected) in [
            ("device_id=phone%3A1", "phone:1"),
            ("device_id=A%2BB%2FC%3D", "A+B/C="),
            ("device_id=dev!1", "dev!1"),
            ("device_id=~web-1.2_3", "~web-1.2_3"),
        ] {
            let parsed = parse_appservice_identity_query(query).unwrap();
            assert_eq!(parsed.device_id.as_deref(), Some(expected), "query: {query}");
        }
    }

    #[test]
    fn identity_query_rejects_invalid_device_id_format() {
        for query in [
            "device_id=bad%20id",
            "device_id=bad%00id",
            "device_id=bad%09id",
            "device_id=bad%7Fid",
            "device_id=%C3%A9",
        ] {
            let err = parse_appservice_identity_query(query).unwrap_err();
            assert!(
                matches!(
                    err,
                    Error::BadRequest(ErrorKind::InvalidParam, "device_id is invalid")
                ),
                "unexpected error for {query}: {err:?}"
            );
        }

        let too_long = format!("device_id={}", "a".repeat(256));
        let err = parse_appservice_identity_query(&too_long).unwrap_err();
        assert!(
            matches!(
                err,
                Error::BadRequest(ErrorKind::InvalidParam, "device_id is invalid")
            ),
            "unexpected error for overlong device_id: {err:?}"
        );
    }

    #[test]
    fn identity_query_rejects_invalid_user_id() {
        for query in ["user_id=alice", "user_id="] {
            let err = parse_appservice_identity_query(query).unwrap_err();
            assert!(
                matches!(
                    err,
                    Error::BadRequest(ErrorKind::InvalidUsername, "Username is invalid.")
                ),
                "unexpected error for {query}: {err:?}"
            );
        }
    }

    #[test]
    fn safe_request_deserialization_summary_omits_raw_values() {
        use ruma::api::client::search::search_events;

        let sentinel = "safe-log-sentinel-secret";
        let body = format!(
            r#"{{"search_categories":{{"room_events":{{"search_term":"needle","include_state":"{sentinel}"}}}}}}"#
        );
        let http_request = Request::builder()
            .method(http::Method::POST)
            .uri("/_matrix/client/v3/search")
            .body(body.as_bytes())
            .unwrap();
        let err = search_events::v3::Request::try_from_http_request(http_request, &[])
            .expect_err("malformed request should fail");
        assert!(
            err.to_string().contains(sentinel),
            "测试前提：FromHttpRequestError Display 应包含原始值: {err}"
        );
        let summary = safe_request_deserialization_summary(&err);
        assert!(
            !summary.contains(sentinel),
            "安全摘要不应包含原始值: {summary}"
        );
        assert!(
            summary.contains("category="),
            "安全摘要应包含错误类别: {summary}"
        );
        assert!(summary.contains("line=") && summary.contains("column="));
    }
}


#[cfg(all(test, feature = "sqlite"))]
mod request_log_redaction_tests {
    use std::sync::{Arc, Mutex};

    use ruma::{api::client::search::search_events, device_id, user_id};
    use tower::ServiceExt;

    use super::*;

    #[derive(Clone)]
    struct BufferWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for BufferWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufferWriter {
        type Writer = BufferWriter;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[tokio::test]
    async fn search_route_logs_do_not_expose_search_term_body_or_authorization() {
        crate::test_utils::ensure_test_services().await;

        let user = user_id!("@axum-log-redaction-user:example.org");
        if !services().users.exists(user).unwrap() {
            services().users.create(user, None).unwrap();
        }
        let device = device_id!("AXUMLOGREDACT");
        let access_token = "axum-log-secret-access-token";
        services()
            .users
            .create_device(user, device, access_token, None)
            .unwrap();

        let search_term = "route-log-secret-search-term";
        let request_body = serde_json::json!({
            "search_categories": {
                "room_events": {
                    "search_term": format!("{search_term} route-log-secret-body-marker"),
                    "filter": {
                        "rooms": ["!axum-log-room:example.org"],
                        "limit": 5
                    }
                }
            }
        })
        .to_string();

        let req = Request::builder()
            .method(http::Method::POST)
            .uri("/_matrix/client/v3/search?access_token=query-log-secret-token")
            .header(
                http::header::AUTHORIZATION,
                format!("Bearer {access_token}"),
            )
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(request_body))
            .unwrap();

        let buffer = BufferWriter(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let app = axum::Router::new().route(
            "/_matrix/client/v3/search",
            axum::routing::post(
                |request: Ruma<search_events::v3::Request>| async move {
                    let _ = request;
                    StatusCode::OK
                },
            ),
        );
        let response = app.oneshot(req).await.expect("路由请求应完成");
        assert_eq!(response.status(), StatusCode::OK);

        let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("/_matrix/client/v3/search"),
            "调试日志应保留可诊断的请求路径: {output}"
        );
        assert!(
            !output.contains(search_term),
            "日志不应包含搜索词: {output}"
        );
        assert!(
            !output.contains("route-log-secret-body-marker"),
            "日志不应包含请求体内容: {output}"
        );
        assert!(
            !output.contains(access_token),
            "日志不应包含 Authorization 中的 access token: {output}"
        );
        assert!(
            !output.contains("query-log-secret-token"),
            "日志不应包含查询串中的 access token: {output}"
        );
        assert!(
            !output.to_ascii_lowercase().contains("authorization"),
            "日志不应打印 Authorization 头: {output}"
        );
    }

    #[tokio::test]
    async fn search_route_rejects_invalid_filter_with_invalid_param() {
        crate::test_utils::ensure_test_services().await;

        let user = user_id!("@axum-filter-invalid-user:example.org");
        if !services().users.exists(user).unwrap() {
            services().users.create(user, None).unwrap();
        }
        let device = device_id!("AXUMFILTERINVALID");
        let access_token = "axum-filter-invalid-access-token";
        services()
            .users
            .create_device(user, device, access_token, None)
            .unwrap();

        let request_body = serde_json::json!({
            "search_categories": {
                "room_events": {
                    "search_term": "needle",
                    "filter": {
                        "types": "m.room.message"
                    }
                }
            }
        })
        .to_string();

        let req = Request::builder()
            .method(http::Method::POST)
            .uri("/_matrix/client/v3/search")
            .header(
                http::header::AUTHORIZATION,
                format!("Bearer {access_token}"),
            )
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(request_body))
            .unwrap();

        let app = axum::Router::new().route(
            "/_matrix/client/v3/search",
            axum::routing::post(
                |request: Ruma<search_events::v3::Request>| async move {
                    let _ = request;
                    StatusCode::OK
                },
            ),
        );
        let response = app.oneshot(req).await.expect("路由请求应完成");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["errcode"], "M_INVALID_PARAM");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|message| message.contains("types")),
            "错误文案应指出非法过滤器字段: {body}"
        );
    }

    #[tokio::test]
    async fn search_route_logs_do_not_expose_malformed_body_values() {
        crate::test_utils::ensure_test_services().await;

        let user = user_id!("@axum-malformed-log-user:example.org");
        if !services().users.exists(user).unwrap() {
            services().users.create(user, None).unwrap();
        }
        let device = device_id!("AXUMMALFORMED");
        let access_token = "axum-malformed-log-access-token";
        services()
            .users
            .create_device(user, device, access_token, None)
            .unwrap();

        let sentinel = "malformed-body-sentinel-secret";
        let request_body = format!(
            r#"{{"search_categories":{{"room_events":{{"search_term":"needle","include_state":"{sentinel}"}}}}}}"#
        );

        let req = Request::builder()
            .method(http::Method::POST)
            .uri("/_matrix/client/v3/search")
            .header(
                http::header::AUTHORIZATION,
                format!("Bearer {access_token}"),
            )
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(request_body))
            .unwrap();

        let buffer = BufferWriter(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let app = axum::Router::new().route(
            "/_matrix/client/v3/search",
            axum::routing::post(
                |request: Ruma<search_events::v3::Request>| async move {
                    let _ = request;
                    StatusCode::OK
                },
            ),
        );
        let response = app.oneshot(req).await.expect("路由请求应完成");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("try_from_http_request failed"),
            "应捕获反序列化失败日志: {output}"
        );
        assert!(
            output.contains("json category="),
            "日志应包含安全错误类别摘要: {output}"
        );
        assert!(
            !output.contains(sentinel),
            "日志不应包含畸形请求体中的原始字符串: {output}"
        );
    }

    #[test]
    fn identity_query_deserialization_log_does_not_expose_raw_values() {
        let sentinel = "identity-query-sentinel-secret";
        let query = format!("user_id=first&user_id={sentinel}");

        let buffer = BufferWriter(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let result = parse_appservice_identity_query(&query);
        assert!(result.is_err(), "重复 user_id 查询参数应触发反序列化失败");

        let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("query_deserialization"),
            "日志应包含固定错误类别: {output}"
        );
        assert!(
            !output.contains(sentinel),
            "日志不应包含畸形查询参数中的原始字符串: {output}"
        );
    }
}
