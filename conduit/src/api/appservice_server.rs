use super::SupportedPathBuilder;

use crate::{Error, Result, service::appservice::validate_appservice_url, services};
use bytes::{Bytes, BytesMut};
use ruma::api::{
    IncomingResponseExt, OutgoingRequest, OutgoingRequestExt,
    appservice::{HomeserverToken, Registration},
};
use std::{mem, time::Duration};
use tracing::warn;

/// 把 Matrix appservice API 的 v1 路径重写为旧版 legacy 路径。
///
/// 例如 `/_matrix/app/v1/users/@foo:bar` -> `/_matrix/app/users/@foo:bar`；
/// 注册 URL 带 base path 时保留 base path（`/base/_matrix/app/v1/...` ->
/// `/base/_matrix/app/...`）；thirdparty 端点按规范映射到
/// `/_matrix/app/unstable/thirdparty/...`。无法识别 `/_matrix/app/v1` 段时返回 `None`。
pub fn legacy_appservice_path(path: &str) -> Option<String> {
    const MARKER: &str = "/_matrix/app/v1";

    let (path_part, query) = match path.split_once('?') {
        Some((path_part, query)) => (path_part, Some(query)),
        None => (path, None),
    };

    let marker_index = path_part.rfind(MARKER)?;
    let after = &path_part[marker_index + MARKER.len()..];
    if !(after.is_empty() || after.starts_with('/')) {
        return None;
    }

    let prefix = &path_part[..marker_index];
    let legacy_after = if after == "/thirdparty" || after.starts_with("/thirdparty/") {
        format!("/unstable{after}")
    } else {
        after.to_owned()
    };

    let mut legacy_path = format!("{prefix}/_matrix/app{legacy_after}");
    if let Some(query) = query {
        legacy_path.push('?');
        legacy_path.push_str(query);
    }

    Some(legacy_path)
}

/// 基于原始请求 URI（保留 scheme/authority/query）构造 legacy URI。
fn rewrite_legacy_uri(uri: &http::Uri, legacy_path: &str) -> Option<http::Uri> {
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(legacy_path.parse().ok()?);
    http::Uri::from_parts(parts).ok()
}

/// 实际发送一个已经构建好的 HTTP 请求，统一设置 30s 超时并记录网络错误。
async fn execute_appservice_request(
    registration: &Registration,
    http_request: http::Request<Bytes>,
    destination: &str,
) -> Result<(reqwest::Response, reqwest::Url)> {
    let mut reqwest_request = reqwest::Request::try_from(http_request).map_err(|error| {
        warn!(
            "Could not build appservice HTTP request {:?} for {}: {}",
            registration.id, destination, error
        );
        Error::BadServerResponse("Could not build appservice request.")
    })?;

    *reqwest_request.timeout_mut() = Some(Duration::from_secs(30));
    let url = reqwest_request.url().clone();

    match services()
        .globals
        .default_client()
        .execute(reqwest_request)
        .await
    {
        Ok(response) => Ok((response, url)),
        Err(error) => {
            warn!(
                "Could not send request to appservice {:?} at {}: {}",
                registration.id, destination, error
            );
            Err(error.into())
        }
    }
}

/// Sends a request to an appservice
///
/// Only returns None if there is no url specified in the appservice registration file
#[tracing::instrument(skip(request, registration), fields(appservice_id = %registration.id))]
pub(crate) async fn send_request<T>(
    registration: Registration,
    request: T,
) -> Result<Option<T::IncomingResponse>>
where
    T: OutgoingRequest<Authentication = HomeserverToken>,
    T::PathBuilder: SupportedPathBuilder,
{
    let destination = match registration.url.as_deref() {
        Some(url) => match validate_appservice_url(url) {
            Ok(url) => url,
            Err(message) => {
                warn!(
                    id = %registration.id,
                    url,
                    "Appservice has an invalid url configured"
                );
                return Err(Error::BadServerResponse(message));
            }
        },
        None => return Ok(None),
    };

    let hs_token = registration.hs_token.as_str();

    // ruma 会按规范把 hs_token 写入 Authorization: Bearer <hs_token> 请求头，
    // 不再手动拼接已废弃的 access_token 查询参数。
    let http_request = request
        .try_into_http_request::<BytesMut>(
            destination,
            hs_token,
            <T::PathBuilder as SupportedPathBuilder>::input(),
        )
        .map_err(|error| {
            warn!(
                id = %registration.id,
                "Could not create appservice HTTP request to {}: {}",
                destination,
                error
            );
            Error::BadServerResponse("Could not build appservice request.")
        })?
        .map(|body| body.freeze());

    // 提前准备 legacy 回退请求：仅当 v1 路径返回 404/405/501 时才使用
    let path_and_query = http_request
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_owned());
    let legacy_http_request = match path_and_query.as_deref() {
        Some(path) => match legacy_appservice_path(path) {
            Some(legacy_path) => match rewrite_legacy_uri(http_request.uri(), &legacy_path) {
                Some(uri) => {
                    let mut legacy_request = http_request.clone();
                    *legacy_request.uri_mut() = uri;
                    Some(legacy_request)
                }
                None => {
                    warn!(
                        id = %registration.id,
                        path,
                        "Could not build legacy appservice request URI"
                    );
                    None
                }
            },
            None => None,
        },
        None => {
            warn!(
                id = %registration.id,
                "Appservice request URI has no path; legacy fallback disabled"
            );
            None
        }
    };

    let (mut response, mut url) =
        execute_appservice_request(&registration, http_request, destination).await?;

    if matches!(response.status().as_u16(), 404 | 405 | 501) {
        if let Some(legacy_request) = legacy_http_request {
            match execute_appservice_request(&registration, legacy_request, destination).await {
                Ok((legacy_response, legacy_url)) if legacy_response.status().is_success() => {
                    response = legacy_response;
                    url = legacy_url;
                }
                Ok((legacy_response, legacy_url)) => {
                    warn!(
                        id = %registration.id,
                        destination,
                        status = %legacy_response.status(),
                        %legacy_url,
                        "Legacy appservice path fallback returned non-success status"
                    );
                }
                Err(error) => {
                    warn!(
                        id = %registration.id,
                        destination,
                        "Legacy appservice path fallback failed: {error}"
                    );
                }
            }
        }
    }

    // reqwest::Response -> http::Response conversion
    let status = response.status();
    let version = response.version();
    let headers = mem::take(response.headers_mut());

    let body = match response.bytes().await {
        Ok(body) => body,
        Err(error) => {
            warn!("server error: {}", error);
            if status.is_success() {
                // 2xx 但响应体读取失败（断连/超时）不能伪造为空成功响应
                return Err(error.into());
            }
            return Err(Error::AppserviceBadStatus {
                status: status.as_u16(),
                body: String::new(),
            });
        }
    };

    // 非 2xx 一律返回错误（保持原有语义），包括 legacy 回退也失败的情况
    if !status.is_success() {
        let body_text = String::from_utf8_lossy(&body).into_owned();
        warn!(
            "Appservice returned bad response {} {}\n{}\n{}",
            destination, status, url, body_text
        );
        return Err(Error::AppserviceBadStatus {
            status: status.as_u16(),
            body: body_text,
        });
    }

    let mut http_response = http::Response::builder()
        .status(status)
        .version(version)
        .body(body.as_ref())
        .map_err(|error| {
            warn!("Could not build appservice HTTP response: {error}");
            Error::BadServerResponse("Server returned bad response.")
        })?;
    *http_response.headers_mut() = headers;

    let response = T::IncomingResponse::try_from_http_response(http_response);

    response.map(Some).map_err(|error| {
        warn!(
            id = %registration.id,
            "Appservice returned invalid response bytes {} ({}) : {error}",
            destination, url
        );
        Error::BadServerResponse("Server returned bad response.")
    })
}

#[cfg(test)]
mod tests {
    use super::legacy_appservice_path;

    #[test]
    fn legacy_appservice_path_rewrites_v1_paths() {
        assert_eq!(
            legacy_appservice_path("/_matrix/app/v1/users/@foo:example.org").as_deref(),
            Some("/_matrix/app/users/@foo:example.org")
        );
        assert_eq!(
            legacy_appservice_path("/_matrix/app/v1/rooms/%23foo:example.org").as_deref(),
            Some("/_matrix/app/rooms/%23foo:example.org")
        );
        assert_eq!(
            legacy_appservice_path("/_matrix/app/v1/thirdparty/location?alias=%23foo:example.org")
                .as_deref(),
            Some("/_matrix/app/unstable/thirdparty/location?alias=%23foo:example.org")
        );
        assert_eq!(
            legacy_appservice_path("/_matrix/app/v1/thirdparty/protocol/irc").as_deref(),
            Some("/_matrix/app/unstable/thirdparty/protocol/irc")
        );
        // 注册 URL 带 base path 时保留 base path
        assert_eq!(
            legacy_appservice_path("/base/_matrix/app/v1/users/@foo:example.org").as_deref(),
            Some("/base/_matrix/app/users/@foo:example.org")
        );
        assert_eq!(
            legacy_appservice_path("/base/_matrix/app/v1/thirdparty/user?userid=@a:b").as_deref(),
            Some("/base/_matrix/app/unstable/thirdparty/user?userid=@a:b")
        );
        assert_eq!(
            legacy_appservice_path("/base/_matrix/app/v1").as_deref(),
            Some("/base/_matrix/app")
        );
        assert_eq!(
            legacy_appservice_path("/_matrix/app/v1?foo=bar").as_deref(),
            Some("/_matrix/app?foo=bar")
        );
        assert_eq!(
            legacy_appservice_path("/_matrix/app/v1").as_deref(),
            Some("/_matrix/app")
        );
    }

    #[test]
    fn legacy_appservice_path_ignores_non_v1_paths() {
        assert_eq!(legacy_appservice_path("/_matrix/app/users/@foo:example.org"), None);
        assert_eq!(
            legacy_appservice_path("/_matrix/app/v10/users/@foo:example.org"),
            None
        );
        assert_eq!(
            legacy_appservice_path("/base/_matrix/app/v1extra/users/@foo:example.org"),
            None
        );
        assert_eq!(legacy_appservice_path("/_matrix/client/v3/sync"), None);
        assert_eq!(legacy_appservice_path(""), None);
    }
}
