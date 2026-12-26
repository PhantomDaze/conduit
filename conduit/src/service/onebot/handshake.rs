//! OneBot WebSocket 握手纯逻辑：凭据提取与公开基础 URL 构造。
//!
//! 本模块不访问 `services()`，所有函数均可独立单测。

use std::{
    collections::HashMap,
    fmt,
};

use http::{HeaderMap, header};

/// 通过请求头传递的 bot app_id。
const HEADER_APP_ID: &str = "x-bot-app-id";
/// 通过请求头传递的 bot api_key。
const HEADER_API_KEY: &str = "x-bot-api-key";
/// app_id 最大长度（字节）。
const MAX_APP_ID_LEN: usize = 64;
/// api_key 最大长度（字节）。
const MAX_API_KEY_LEN: usize = 256;

/// 从握手请求中提取出的 bot 凭据。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BotCredentials {
    pub app_id: String,
    pub api_key: String,
}

/// 凭据提取错误。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CredentialError {
    /// 完全没有提供任何凭据来源。
    Missing,
    /// 提供了某一凭据来源但缺少其中一半，或值不完整。
    Incomplete,
    /// 凭据格式非法（空值、超长、控制字符、错误 Bearer 等）。
    Invalid,
}

impl fmt::Display for CredentialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => write!(f, "缺少 OneBot 凭据"),
            Self::Incomplete => write!(f, "OneBot 凭据不完整"),
            Self::Invalid => write!(f, "OneBot 凭据格式非法"),
        }
    }
}

impl std::error::Error for CredentialError {}

/// 解析 URL 查询串为键值 map。
///
/// 使用 `serde_html_form` 做百分号与 `+` 解码；空输入、重复键处理或解码失败时
/// 返回空 map 或已成功解析的项，绝不 panic。重复键采用首次出现的值。
pub fn parse_query(raw: Option<&str>) -> HashMap<String, String> {
    let Some(raw) = raw else {
        return HashMap::new();
    };
    let pairs: Vec<(String, String)> = match serde_html_form::from_str(raw) {
        Ok(pairs) => pairs,
        Err(_) => return HashMap::new(),
    };
    let mut map = HashMap::with_capacity(pairs.len());
    for (key, value) in pairs {
        // 重复参数保留首次出现的值，避免后续参数覆盖
        map.entry(key).or_insert(value);
    }
    map
}

/// 读取请求头字符串；非可见 ASCII（`to_str` 失败）视为非法。
fn header_str(headers: &HeaderMap, name: &str) -> Result<String, CredentialError> {
    headers
        .get(name)
        .ok_or(CredentialError::Incomplete)?
        .to_str()
        .map(str::to_owned)
        .map_err(|_| CredentialError::Invalid)
}

/// 校验并构造凭据；原样保留两端空白，但拒绝纯空白、空值、超长与控制字符。
fn validate_credentials(app_id: String, api_key: String) -> Result<BotCredentials, CredentialError> {
    if app_id.trim().is_empty() || api_key.trim().is_empty() {
        return Err(CredentialError::Invalid);
    }
    if app_id.len() > MAX_APP_ID_LEN || api_key.len() > MAX_API_KEY_LEN {
        return Err(CredentialError::Invalid);
    }
    if app_id.chars().any(char::is_control) || api_key.chars().any(char::is_control) {
        return Err(CredentialError::Invalid);
    }
    Ok(BotCredentials { app_id, api_key })
}

/// 按优先级从请求中提取 bot 凭据。
///
/// 优先级：
/// 1. `X-Bot-App-Id` / `X-Bot-Api-Key` 任一出现时，两者必须同时存在且非空；
/// 2. 否则 `app_id` / `api_key` 查询参数任一出现时，两者必须同时存在且非空；
/// 3. 否则 `Authorization: Bearer <app_id>:<api_key>`；
/// 4. 都没有则返回 [`CredentialError::Missing`]。
pub fn extract_credentials(
    headers: &HeaderMap,
    query: &HashMap<String, String>,
) -> Result<BotCredentials, CredentialError> {
    // 1. 自定义请求头
    let has_app_header = headers.contains_key(HEADER_APP_ID);
    let has_key_header = headers.contains_key(HEADER_API_KEY);
    if has_app_header || has_key_header {
        if !(has_app_header && has_key_header) {
            return Err(CredentialError::Incomplete);
        }
        let app_id = header_str(headers, HEADER_APP_ID)?;
        let api_key = header_str(headers, HEADER_API_KEY)?;
        return validate_credentials(app_id, api_key);
    }

    // 2. 查询参数
    let has_app_query = query.contains_key("app_id");
    let has_key_query = query.contains_key("api_key");
    if has_app_query || has_key_query {
        if !(has_app_query && has_key_query) {
            return Err(CredentialError::Incomplete);
        }
        let app_id = query
            .get("app_id")
            .cloned()
            .ok_or(CredentialError::Incomplete)?;
        let api_key = query
            .get("api_key")
            .cloned()
            .ok_or(CredentialError::Incomplete)?;
        return validate_credentials(app_id, api_key);
    }

    // 3. Authorization: Bearer <app_id>:<api_key>
    let Some(auth) = headers.get(header::AUTHORIZATION) else {
        return Err(CredentialError::Missing);
    };
    let auth = auth.to_str().map_err(|_| CredentialError::Invalid)?;
    let (scheme, credentials) = auth.split_once(' ').ok_or(CredentialError::Invalid)?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(CredentialError::Invalid);
    }
    let (app_id, api_key) = credentials.split_once(':').ok_or(CredentialError::Invalid)?;
    // 恰好一个冒号：出现第二个冒号即非法
    if api_key.contains(':') {
        return Err(CredentialError::Invalid);
    }
    validate_credentials(app_id.to_owned(), api_key.to_owned())
}

/// 判断 Host 头值是否可作为公开 URL 的主机部分。
fn is_valid_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 255
        && !host
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/')
}

/// 构造对外公开的基础 URL（`scheme://host`，不带尾斜杠）。
///
/// - scheme：`X-Forwarded-Proto` 为 `http` / `https` 时采用（多值取第一个），
///   否则按 `tls_enabled` 决定；
/// - host：`Host` 头合法时直接使用，否则退回 `server_name:port`。
pub fn build_public_base_url(
    headers: &HeaderMap,
    tls_enabled: bool,
    server_name: &str,
    port: u16,
) -> String {
    let forwarded_scheme = headers
        .get("x-forwarded-proto")
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(',')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
        })
        .and_then(|proto| match proto.as_str() {
            "http" => Some("http"),
            "https" => Some("https"),
            _ => None,
        });
    let scheme = forwarded_scheme.unwrap_or(if tls_enabled { "https" } else { "http" });

    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .filter(|host| is_valid_host(host))
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{server_name}:{port}"));

    format!("{scheme}://{host}")
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    fn headers_with(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.insert(*name, HeaderValue::from_str(value).unwrap());
        }
        headers
    }

    fn query_with(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn extracts_credentials_from_headers() {
        let headers = headers_with(&[
            ("x-bot-app-id", "123456789012"),
            ("x-bot-api-key", "secret-key"),
        ]);
        let creds = extract_credentials(&headers, &HashMap::new()).unwrap();
        assert_eq!(creds.app_id, "123456789012");
        assert_eq!(creds.api_key, "secret-key");
    }

    #[test]
    fn header_takes_priority_over_query_and_bearer() {
        let headers = headers_with(&[
            ("x-bot-app-id", "hdr-app"),
            ("x-bot-api-key", "hdr-key"),
            ("authorization", "Bearer bearer-app:bearer-key"),
        ]);
        let query = query_with(&[("app_id", "q-app"), ("api_key", "q-key")]);
        let creds = extract_credentials(&headers, &query).unwrap();
        assert_eq!(creds.app_id, "hdr-app");
        assert_eq!(creds.api_key, "hdr-key");
    }

    #[test]
    fn query_takes_priority_over_bearer() {
        let headers = headers_with(&[("authorization", "Bearer bearer-app:bearer-key")]);
        let query = query_with(&[("app_id", "q-app"), ("api_key", "q-key")]);
        let creds = extract_credentials(&headers, &query).unwrap();
        assert_eq!(creds.app_id, "q-app");
        assert_eq!(creds.api_key, "q-key");
    }

    #[test]
    fn extracts_credentials_from_bearer() {
        let headers = headers_with(&[("authorization", "Bearer app123:key456")]);
        let creds = extract_credentials(&headers, &HashMap::new()).unwrap();
        assert_eq!(creds.app_id, "app123");
        assert_eq!(creds.api_key, "key456");

        // scheme 大小写不敏感
        let headers = headers_with(&[("authorization", "bEaReR app123:key456")]);
        let creds = extract_credentials(&headers, &HashMap::new()).unwrap();
        assert_eq!(creds.app_id, "app123");
    }

    #[test]
    fn missing_credentials_reports_missing() {
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &HashMap::new()),
            Err(CredentialError::Missing)
        );
        // 查询参数中无关键不视为凭据来源
        let query = query_with(&[("foo", "bar")]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Missing)
        );
    }

    #[test]
    fn partial_header_or_query_is_incomplete() {
        let headers = headers_with(&[("x-bot-app-id", "app")]);
        assert_eq!(
            extract_credentials(&headers, &HashMap::new()),
            Err(CredentialError::Incomplete)
        );
        let headers = headers_with(&[("x-bot-api-key", "key")]);
        assert_eq!(
            extract_credentials(&headers, &HashMap::new()),
            Err(CredentialError::Incomplete)
        );

        let query = query_with(&[("app_id", "app")]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Incomplete)
        );
        let query = query_with(&[("api_key", "key")]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Incomplete)
        );

        // 只给了一半 header 时也不会回退到完整的 query
        let headers = headers_with(&[("x-bot-app-id", "app")]);
        let query = query_with(&[("app_id", "q-app"), ("api_key", "q-key")]);
        assert_eq!(
            extract_credentials(&headers, &query),
            Err(CredentialError::Incomplete)
        );
    }

    #[test]
    fn empty_values_are_invalid() {
        let headers = headers_with(&[("x-bot-app-id", ""), ("x-bot-api-key", "key")]);
        assert_eq!(
            extract_credentials(&headers, &HashMap::new()),
            Err(CredentialError::Invalid)
        );
        let headers = headers_with(&[("x-bot-app-id", "  "), ("x-bot-api-key", "key")]);
        assert_eq!(
            extract_credentials(&headers, &HashMap::new()),
            Err(CredentialError::Invalid)
        );
        let query = query_with(&[("app_id", ""), ("api_key", "key")]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Invalid)
        );
    }

    #[test]
    fn rejects_bad_bearer_formats() {
        let cases = [
            // 普通 Matrix token（没有冒号）
            "Bearer syt_abc123_token",
            // 错误 scheme
            "Basic app:key",
            // 缺少 scheme 分隔
            "Bearer",
            "Bearerapp:key",
            // 空段
            "Bearer :key",
            "Bearer app:",
            "Bearer :",
            // 多个冒号
            "Bearer app:key:extra",
            // 空头值
            "",
        ];
        for value in cases {
            let headers = headers_with(&[("authorization", value)]);
            assert_eq!(
                extract_credentials(&headers, &HashMap::new()),
                Err(CredentialError::Invalid),
                "value={value:?}"
            );
        }
    }

    #[test]
    fn rejects_control_characters_and_overlong_values() {
        let app_64 = "a".repeat(64);
        let app_65 = "a".repeat(65);
        let key_256 = "k".repeat(256);
        let key_257 = "k".repeat(257);

        let ok_headers = headers_with(&[("x-bot-app-id", &app_64), ("x-bot-api-key", &key_256)]);
        assert!(extract_credentials(&ok_headers, &HashMap::new()).is_ok());

        let query = query_with(&[("app_id", &app_65), ("api_key", "key")]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Invalid)
        );
        let query = query_with(&[("app_id", "app"), ("api_key", &key_257)]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Invalid)
        );

        // 控制字符（查询参数与 Bearer 都能直接携带）
        let query = query_with(&[("app_id", "app\nid"), ("api_key", "key")]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Invalid)
        );
        let query = query_with(&[("app_id", "app"), ("api_key", "key\x00")]);
        assert_eq!(
            extract_credentials(&HeaderMap::new(), &query),
            Err(CredentialError::Invalid)
        );
    }

    #[test]
    fn invalid_header_utf8_is_rejected() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-bot-app-id",
            HeaderValue::from_bytes(b"\xff\xfe").unwrap(),
        );
        headers.insert("x-bot-api-key", HeaderValue::from_static("key"));
        assert_eq!(
            extract_credentials(&headers, &HashMap::new()),
            Err(CredentialError::Invalid)
        );
    }

    #[test]
    fn preserves_surrounding_whitespace_in_values() {
        let headers = headers_with(&[
            ("x-bot-app-id", " app "),
            ("x-bot-api-key", " key "),
        ]);
        let creds = extract_credentials(&headers, &HashMap::new()).unwrap();
        assert_eq!(creds.app_id, " app ");
        assert_eq!(creds.api_key, " key ");
    }

    #[test]
    fn parse_query_handles_encoding_and_failures() {
        assert!(parse_query(None).is_empty());
        assert!(parse_query(Some("")).is_empty());

        let map = parse_query(Some("app_id=123&api_key=a%20b%2Fc&x=1+2"));
        assert_eq!(map.get("app_id").map(String::as_str), Some("123"));
        assert_eq!(map.get("api_key").map(String::as_str), Some("a b/c"));
        assert_eq!(map.get("x").map(String::as_str), Some("1 2"));

        // 重复键保留首次值
        let map = parse_query(Some("app_id=first&app_id=second&api_key=k"));
        assert_eq!(map.get("app_id").map(String::as_str), Some("first"));

        // 非法百分号编码不 panic（按字面保留）
        let map = parse_query(Some("app_id=%ZZ"));
        assert!(map.contains_key("app_id"));
    }

    #[test]
    fn base_url_uses_valid_host_header() {
        let headers = headers_with(&[("host", "example.com:8448")]);
        assert_eq!(
            build_public_base_url(&headers, false, "matrix.example.com", 6167),
            "http://example.com:8448"
        );
        assert_eq!(
            build_public_base_url(&headers, true, "matrix.example.com", 6167),
            "https://example.com:8448"
        );
    }

    #[test]
    fn base_url_keeps_ipv6_host_header() {
        let headers = headers_with(&[("host", "[::1]:8448")]);
        assert_eq!(
            build_public_base_url(&headers, false, "localhost", 6167),
            "http://[::1]:8448"
        );
    }

    #[test]
    fn base_url_falls_back_when_host_invalid_or_missing() {
        // 缺 Host 头
        let base = build_public_base_url(&HeaderMap::new(), false, "matrix.example.com", 6167);
        assert_eq!(base, "http://matrix.example.com:6167");

        // 包含斜杠
        let headers = headers_with(&[("host", "evil.com/path")]);
        assert_eq!(
            build_public_base_url(&headers, false, "matrix.example.com", 6167),
            "http://matrix.example.com:6167"
        );

        // 包含空白
        let headers = headers_with(&[("host", "bad host")]);
        assert_eq!(
            build_public_base_url(&headers, true, "matrix.example.com", 8448),
            "https://matrix.example.com:8448"
        );

        // 空值
        let headers = headers_with(&[("host", "")]);
        assert_eq!(
            build_public_base_url(&headers, false, "matrix.example.com", 6167),
            "http://matrix.example.com:6167"
        );

        // 超过 255 字节
        let long_host = "a".repeat(256);
        let headers = headers_with(&[("host", &long_host)]);
        assert_eq!(
            build_public_base_url(&headers, false, "matrix.example.com", 6167),
            "http://matrix.example.com:6167"
        );
    }

    #[test]
    fn base_url_respects_forwarded_proto() {
        let headers = headers_with(&[
            ("host", "public.example.com"),
            ("x-forwarded-proto", "https"),
        ]);
        assert_eq!(
            build_public_base_url(&headers, false, "internal", 6167),
            "https://public.example.com"
        );

        let headers = headers_with(&[
            ("host", "public.example.com"),
            ("x-forwarded-proto", "HTTP"),
        ]);
        assert_eq!(
            build_public_base_url(&headers, true, "internal", 6167),
            "http://public.example.com"
        );

        // 多级代理取第一个
        let headers = headers_with(&[
            ("host", "public.example.com"),
            ("x-forwarded-proto", "https, http"),
        ]);
        assert_eq!(
            build_public_base_url(&headers, false, "internal", 6167),
            "https://public.example.com"
        );

        // 无法识别的值回退到 tls_enabled
        let headers = headers_with(&[
            ("host", "public.example.com"),
            ("x-forwarded-proto", "ftp"),
        ]);
        assert_eq!(
            build_public_base_url(&headers, true, "internal", 6167),
            "https://public.example.com"
        );
    }
}
