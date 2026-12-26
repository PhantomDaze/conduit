//! OneBot V12 文件/媒体辅助。
//!
//! 提供媒体获取、上传、基于 `file_id` 的访问授权、远程 URL 安全校验
//! （防 SSRF）以及受限本地文件读取。所有纯逻辑函数均不访问全局状态，
//! 可在单元测试中独立验证。

use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    path::{Component, Path, PathBuf},
    time::Duration,
};

use ruma::UserId;
use sha2::{Digest, Sha256};

use crate::{
    Error,
    api::client_server::media::get_content,
    service::{
        onebot::protocol::{OneBotError, decode_file_id, encode_file_id},
        rate_limiting::Target,
    },
    services, utils,
};

/// 单次上传（含分片合并后）允许的最大字节数：25 MiB。
pub const MAX_UPLOAD_BYTES: usize = 25 * 1024 * 1024;
/// 单个上传/下载分片允许的最大字节数：4 MiB。
pub const MAX_FRAGMENT_BYTES: usize = 4 * 1024 * 1024;
/// 单次媒体数据内联传输允许的最大字节数：4 MiB。
pub const MAX_MEDIA_DATA_BYTES: usize = 4 * 1024 * 1024;
/// 本地路径上传时允许访问的目录名（位于数据库目录下）。
pub const UPLOAD_DIR_NAME: &str = "onebot-files";

/// 重定向最大跟随次数。
const MAX_REDIRECTS: usize = 3;
/// 下载远程文件的固定超时时间。
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(20);

/// 已经过授权并读取完成的媒体内容。
#[derive(Debug, Clone)]
pub struct FetchedMedia {
    /// 文件内容。
    pub bytes: Vec<u8>,
    /// 媒体类型（来自 Matrix 媒体元数据）。
    pub content_type: Option<String>,
    /// 原始文件名（若存在）。
    pub filename: Option<String>,
    /// 内容的 SHA-256 小写十六进制摘要。
    pub sha256: String,
    /// 内容长度（字节）。
    pub size: u64,
}

/// 以 bot 身份获取 `file_id` 对应的媒体内容。
///
/// 注意：本函数只负责获取，不做访问授权；调用方必须先通过
/// [`authorize_file_access`]（或等价的授权流程）确认该 bot 有权访问。
pub async fn fetch_media_for_bot(
    bot_user: &UserId,
    file_id: &str,
) -> Result<FetchedMedia, OneBotError> {
    let (server, media_id) = decode_file_id(file_id)?;
    let response = get_content(&server, media_id, Target::User(bot_user.to_owned()))
        .await
        .map_err(map_fetch_media_error)?;

    let bytes = response.file;
    let size = bytes.len() as u64;
    let sha256 = sha256_hex(&bytes);
    let filename = response
        .content_disposition
        .and_then(|disposition| disposition.filename)
        .filter(|name| !name.is_empty());

    Ok(FetchedMedia {
        bytes,
        content_type: response.content_type,
        filename,
        sha256,
        size,
    })
}

/// 将 `get_content` 的错误映射为 OneBot 错误：网络/联邦失败 33001，其余业务失败 35001。
fn map_fetch_media_error(error: Error) -> OneBotError {
    match error {
        Error::BadRequest(_, _) => OneBotError::logic("无法获取媒体文件"),
        _ => OneBotError::network("获取媒体文件失败"),
    }
}

/// 以 bot 身份上传字节内容到 Matrix 媒体服务，返回 `ob12:` file_id。
pub async fn upload_bytes_for_bot(
    bot_user: &UserId,
    name: &str,
    content_type: Option<&str>,
    bytes: &[u8],
) -> Result<String, OneBotError> {
    validate_upload_name(name)?;
    validate_upload_size(bytes.len())?;

    let server_name = services().globals.server_name().to_owned();

    // 媒体上传限流（签名：check_media_upload(Target, size)）。
    services()
        .rate_limiting
        .check_media_upload(Target::User(bot_user.to_owned()), bytes.len() as u64)
        .await
        .map_err(|_| OneBotError::platform("媒体上传被限流或拒绝"))?;

    let media_id = utils::random_string(32);
    services()
        .media
        .create(
            &server_name,
            &media_id,
            Some(name),
            content_type,
            bytes,
            Some(bot_user),
        )
        .await
        .map_err(map_upload_media_error)?;

    let mxc_uri = format!("mxc://{}/{}", server_name.as_str(), media_id);
    encode_file_id(&mxc_uri)
}

/// 将媒体服务写入失败映射为 OneBot 错误。
fn map_upload_media_error(error: Error) -> OneBotError {
    match error {
        Error::BadRequest(ruma::api::error::ErrorKind::NotFound, _) => {
            OneBotError::logic("媒体文件被拒绝保存")
        }
        Error::BadRequest(_, _) => OneBotError::bad_param("媒体上传参数无效"),
        Error::ReqwestError { .. } => OneBotError::network("媒体上传网络失败"),
        _ => OneBotError::filesystem("保存媒体文件失败"),
    }
}

/// 校验上传文件名：非空、非纯空白、不超过 255 字节且不含控制字符。
pub fn validate_upload_name(name: &str) -> Result<(), OneBotError> {
    if name.is_empty() || name.trim().is_empty() {
        return Err(OneBotError::bad_param("文件名不能为空"));
    }
    if name.len() > 255 {
        return Err(OneBotError::bad_param("文件名长度不能超过 255 字节"));
    }
    if name.chars().any(char::is_control) {
        return Err(OneBotError::bad_param("文件名不能包含控制字符"));
    }
    Ok(())
}

/// 校验上传内容大小不超过 [`MAX_UPLOAD_BYTES`]。
pub fn validate_upload_size(size: usize) -> Result<(), OneBotError> {
    if size > MAX_UPLOAD_BYTES {
        return Err(OneBotError::unsupported_param("文件大小超过 25 MiB 限制"));
    }
    Ok(())
}

/// 校验单次媒体数据大小不超过 [`MAX_MEDIA_DATA_BYTES`]。
pub fn validate_media_data_size(size: usize) -> Result<(), OneBotError> {
    if size > MAX_MEDIA_DATA_BYTES {
        return Err(OneBotError::unsupported_param("媒体数据超过 4 MiB 限制"));
    }
    Ok(())
}

/// 授权校验：确认 `bot_user` 是否有权访问 `file_id`。
///
/// 允许条件（满足其一）：
/// 1. 媒体位于本地服务器，且上传者 localpart 等于 bot 的 localpart；
/// 2. `media_access` 缓存记录了 `file_id -> room_id`，且 bot 当前仍在该房间中。
///
/// 不存在与无权访问统一返回 34002（FORBIDDEN），避免泄漏资源是否存在。
pub async fn authorize_file_access(
    app_id: &str,
    bot_user: &UserId,
    file_id: &str,
) -> Result<(ruma::OwnedServerName, String), OneBotError> {
    let (server, media_id) = decode_file_id(file_id)?;
    let local_server = services().globals.server_name();

    // 本地服务器：检查上传者是否为该 bot（纯同步数据库查询，不跨 await）。
    if server.as_str() == local_server.as_str() && bot_user.server_name().as_str() == server.as_str()
    {
        let is_uploader = services()
            .media
            .query(&server, &media_id)
            .ok()
            .and_then(|query| query.source_file)
            .and_then(|file| file.uploader_localpart)
            .is_some_and(|uploader| uploader.as_str() == bot_user.localpart());

        if is_uploader {
            return Ok((server, media_id));
        }
    }

    // 事件访问缓存：记录该 file_id 出现过的房间；要求 bot 仍在房间内。
    let Some(room_id) = services().onebot.state.media_access.room_for(app_id, file_id) else {
        return Err(OneBotError::forbidden("无权访问该文件"));
    };

    let joined = services()
        .rooms
        .state_cache
        .is_joined(bot_user, &room_id)
        .map_err(|_| OneBotError::database("查询房间成员关系失败"))?;

    if joined {
        Ok((server, media_id))
    } else {
        Err(OneBotError::forbidden("无权访问该文件"))
    }
}

/// 纯同步校验远程 URL，拒绝非 http/https、本地主机名、内网/保留 IP 与 userinfo。
/// 当前生产路径走异步 [`validate_remote_url`]（含 DNS 解析），此函数保留给单测。
#[cfg(test)]
pub fn validate_remote_url_sync(url: &str) -> Result<(), OneBotError> {
    parse_and_validate_remote_url(url).map(|_| ())
}

/// 解析并同步校验远程 URL，成功时返回解析结果。
fn parse_and_validate_remote_url(url: &str) -> Result<reqwest::Url, OneBotError> {
    if url.is_empty() {
        return Err(OneBotError::unsupported_param("URL 不能为空"));
    }
    // 拒绝空白与控制字符，避免请求走私或解析歧义。
    if url.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(OneBotError::unsupported_param("URL 不能包含空白或控制字符"));
    }

    let parsed =
        reqwest::Url::parse(url).map_err(|_| OneBotError::unsupported_param("URL 格式无效"))?;

    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(OneBotError::unsupported_param("仅支持 http/https URL"));
    }

    if parsed.port() == Some(0) {
        return Err(OneBotError::unsupported_param("URL 端口无效"));
    }

    if url_has_userinfo(&parsed, url) {
        return Err(OneBotError::unsupported_param("URL 不允许包含用户名或密码"));
    }

    let Some(host) = normalized_host(&parsed) else {
        return Err(OneBotError::unsupported_param("URL 缺少主机名"));
    };

    if host == "localhost"
        || host.ends_with(".localhost")
        || host == "localhost.localdomain"
        || host.ends_with(".local")
    {
        return Err(OneBotError::unsupported_param("URL 指向本地保留主机名"));
    }

    // url crate 会把十进制/十六进制/简写 IPv4 归一化，因此这里能覆盖各种 IP 字面量写法。
    if let Ok(ip) = host.parse::<IpAddr>()
        && is_forbidden_ip(ip)
    {
        return Err(OneBotError::unsupported_param("URL 指向内网或保留地址"));
    }

    Ok(parsed)
}

/// 异步校验远程 URL：先做同步校验，再解析 DNS 并拒绝任何内网/保留地址。
pub async fn validate_remote_url(url: &str) -> Result<reqwest::Url, OneBotError> {
    let parsed = parse_and_validate_remote_url(url)?;
    let host = normalized_host(&parsed).ok_or_else(|| OneBotError::unsupported_param("URL 缺少主机名"))?;
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| OneBotError::unsupported_param("URL 端口无效"))?;

    let addrs: Vec<_> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|_| OneBotError::network("域名解析失败"))?
        .collect();

    if addrs.is_empty() {
        return Err(OneBotError::network("域名解析失败"));
    }
    for addr in addrs {
        if is_forbidden_ip(addr.ip()) {
            return Err(OneBotError::unsupported_param("URL 解析到内网或保留地址"));
        }
    }
    Ok(parsed)
}

/// 提取归一化后的主机名（去除 IPv6 方括号与末尾点，转小写）。
fn normalized_host(url: &reqwest::Url) -> Option<String> {
    let raw = url.host_str()?;
    let unbracketed = raw.trim_start_matches('[').trim_end_matches(']');
    let host = unbracketed.trim_end_matches('.').to_ascii_lowercase();
    if host.is_empty() { None } else { Some(host) }
}

/// 判断 URL 是否携带 userinfo（用户名或密码）。同时检查原始 authority 中的 `@`。
fn url_has_userinfo(url: &reqwest::Url, raw: &str) -> bool {
    if !url.username().is_empty() || url.password().is_some() {
        return true;
    }
    let after_scheme = raw.split_once("://").map_or(raw, |(_, rest)| rest);
    let authority = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    authority.contains('@')
}

/// 判断 IP 是否属于禁止访问的保留/内网地址段。
fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        IpAddr::V6(v6) => is_forbidden_ipv6(v6),
    }
}

fn is_forbidden_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_broadcast()
        || ip.is_documentation()
        // 0.0.0.0/8 当前网络
        || octets[0] == 0
        // 100.64.0.0/10 运营商级 NAT
        || (octets[0] == 100 && (octets[1] & 0xc0) == 64)
}

fn is_forbidden_ipv6(ip: Ipv6Addr) -> bool {
    if ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_unique_local()
        || ip.is_unicast_link_local()
    {
        return true;
    }
    // IPv4-mapped（::ffff:a.b.c.d）
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_forbidden_ipv4(v4);
    }
    // IPv4-compatible（::a.b.c.d，已排除 :: 与 ::1）
    let segments = ip.segments();
    if segments[..6].iter().all(|segment| *segment == 0) {
        let v4 = Ipv4Addr::from(
            (u32::from(segments[6]) << 16) | u32::from(segments[7]),
        );
        return is_forbidden_ipv4(v4);
    }
    false
}

/// 校验并转换调用方传入的 HTTP 请求头。
///
/// 非法 header 名称返回 10003；非法 header 值返回 10004。
pub fn validate_http_headers(
    headers: &HashMap<String, String>,
) -> Result<Vec<(http::HeaderName, http::HeaderValue)>, OneBotError> {
    let mut parsed = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        let header_name = http::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| OneBotError::bad_param("请求头名称无效"))?;
        let header_value = http::HeaderValue::from_str(value)
            .map_err(|_| OneBotError::unsupported_param("请求头值无效"))?;
        parsed.push((header_name, header_value));
    }
    Ok(parsed)
}

/// 下载远程 URL 内容。
///
/// - 禁用自动重定向，手动最多跟随 3 次，每次跳转都重新做 URL 安全校验；
/// - 超时 20 秒；
/// - 先检查 Content-Length，再流式读取并在超出 `max_bytes` 时立即中止；
/// - 跨源重定向时不携带敏感请求头（Authorization/Cookie/Proxy-Authorization）。
pub async fn download_url_bytes(
    url: &str,
    headers: &HashMap<String, String>,
    max_bytes: usize,
) -> Result<(Vec<u8>, Option<String>), OneBotError> {
    let parsed_headers = validate_http_headers(headers)?;

    let client = reqwest::Client::builder()
        .timeout(DOWNLOAD_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| OneBotError::network("无法初始化 HTTP 客户端"))?;

    let mut current = validate_remote_url(url).await?;
    let initial_origin = origin_key(&current);
    let mut redirect_count = 0usize;

    let mut response = loop {
        let same_origin = origin_key(&current) == initial_origin;
        let mut request = client.get(current.clone());
        for (name, value) in &parsed_headers {
            if !same_origin && is_sensitive_header(name) {
                continue;
            }
            request = request.header(name.clone(), value.clone());
        }

        let response = request
            .send()
            .await
            .map_err(|_| OneBotError::network("下载远程文件失败"))?;

        if response.status().is_redirection() {
            if redirect_count >= MAX_REDIRECTS {
                return Err(OneBotError::platform("远程文件重定向次数过多"));
            }
            let location = response
                .headers()
                .get(http::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| OneBotError::platform("远程文件重定向缺少 Location"))?;
            let next = current
                .join(location)
                .map_err(|_| OneBotError::platform("远程文件重定向地址无效"))?;
            current = validate_remote_url(next.as_str()).await?;
            redirect_count += 1;
            continue;
        }

        if !response.status().is_success() {
            return Err(OneBotError::platform("远程文件返回非成功状态"));
        }
        break response;
    };

    if let Some(content_length) = response.content_length()
        && content_length > max_bytes as u64
    {
        return Err(OneBotError::platform("远程文件超过大小限制"));
    }

    let content_type = response
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned);

    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| OneBotError::network("读取远程文件响应失败"))?
    {
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(OneBotError::platform("远程文件超过大小限制"));
        }
        bytes.extend_from_slice(&chunk);
    }

    Ok((bytes, content_type))
}

/// 重定向源标识（scheme、归一化 host、有效端口）。
fn origin_key(url: &reqwest::Url) -> (String, Option<String>, Option<u16>) {
    (
        url.scheme().to_ascii_lowercase(),
        normalized_host(url),
        url.port_or_known_default(),
    )
}

/// 是否属于不应跨源重定向携带的敏感请求头。
fn is_sensitive_header(name: &http::HeaderName) -> bool {
    matches!(
        name.as_str(),
        "authorization" | "proxy-authorization" | "cookie"
    )
}

/// 纯函数：校验本地相对路径字符串。
///
/// 拒绝空路径、绝对路径、`..`/`.` 组件、NUL/控制字符以及反斜杠；
/// 只允许由普通（Normal）组件组成的相对路径。
pub fn validate_local_relative(raw: &str) -> Result<(), OneBotError> {
    if raw.is_empty() {
        return Err(OneBotError::unsupported_param("文件路径不能为空"));
    }
    if raw.chars().any(char::is_control) {
        return Err(OneBotError::unsupported_param("文件路径包含控制字符"));
    }
    if raw.contains('\\') {
        return Err(OneBotError::unsupported_param("文件路径不能包含反斜杠"));
    }

    // Path::components 会归一化中间的 `.`，因此需要先按原始字符串显式拒绝 `.`/`..` 段。
    if raw.split('/').any(|part| part == "." || part == "..") {
        return Err(OneBotError::unsupported_param("文件路径包含非法组件"));
    }

    let path = Path::new(raw);
    if path.is_absolute() {
        return Err(OneBotError::unsupported_param("不允许使用绝对路径"));
    }

    let mut normal_components = 0usize;
    for component in path.components() {
        match component {
            Component::Normal(part) => {
                if part.is_empty() {
                    return Err(OneBotError::unsupported_param("文件路径包含空组件"));
                }
                normal_components += 1;
            }
            Component::CurDir | Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(OneBotError::unsupported_param("文件路径包含非法组件"));
            }
        }
    }
    if normal_components == 0 {
        return Err(OneBotError::unsupported_param("文件路径无效"));
    }
    Ok(())
}

/// 将相对路径解析到 `<root>/onebot-files/<raw>`（纯词法校验，不访问文件系统）。
///
/// 调用 [`read_local_upload_file`] 时会在创建目录后再做 canonicalize 校验。
pub fn resolve_local_upload_path(root: &Path, raw: &str) -> Result<PathBuf, OneBotError> {
    validate_local_relative(raw)?;
    Ok(root.join(UPLOAD_DIR_NAME).join(raw))
}

/// 创建上传根目录 `<root>/onebot-files` 并返回其路径。
pub async fn ensure_upload_root(root: &Path) -> Result<PathBuf, OneBotError> {
    let upload_root = root.join(UPLOAD_DIR_NAME);
    tokio::fs::create_dir_all(&upload_root)
        .await
        .map_err(|_| OneBotError::filesystem("无法创建上传目录"))?;
    Ok(upload_root)
}

/// 读取 `<database_path>/onebot-files` 下的本地文件（用于上传 `type=path`）。
///
/// - 越出上传根目录（含符号链接逃逸）返回 10004；
/// - 文件不存在或读取失败返回 32001；
/// - 必须是普通文件且不超过 [`MAX_UPLOAD_BYTES`]。
/// 返回 `(内容, 文件名)`。
pub async fn read_local_upload_file(
    database_path: &Path,
    raw: &str,
) -> Result<(Vec<u8>, String), OneBotError> {
    validate_local_relative(raw)?;

    let upload_root = ensure_upload_root(database_path).await?;
    let canonical_root = tokio::fs::canonicalize(&upload_root)
        .await
        .map_err(|_| OneBotError::filesystem("无法解析上传目录"))?;

    let candidate = resolve_local_upload_path(database_path, raw)?;
    let canonical_candidate = tokio::fs::canonicalize(&candidate)
        .await
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => OneBotError::filesystem("本地文件不存在"),
            _ => OneBotError::filesystem("无法访问本地文件"),
        })?;

    if !canonical_candidate.starts_with(&canonical_root) || canonical_candidate == canonical_root {
        return Err(OneBotError::unsupported_param("文件路径超出允许的上传目录"));
    }

    let metadata = tokio::fs::metadata(&canonical_candidate)
        .await
        .map_err(|_| OneBotError::filesystem("无法读取本地文件信息"))?;
    if !metadata.is_file() {
        return Err(OneBotError::unsupported_param("仅支持读取普通文件"));
    }
    if metadata.len() > MAX_UPLOAD_BYTES as u64 {
        return Err(OneBotError::unsupported_param("本地文件超过 25 MiB 限制"));
    }

    let bytes = tokio::fs::read(&canonical_candidate)
        .await
        .map_err(|_| OneBotError::filesystem("读取本地文件失败"))?;
    if bytes.len() > MAX_UPLOAD_BYTES {
        return Err(OneBotError::unsupported_param("本地文件超过 25 MiB 限制"));
    }

    let filename = Path::new(raw)
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| OneBotError::unsupported_param("无法确定文件名"))?
        .to_owned();

    Ok((bytes, filename))
}

/// 根据文件名扩展名猜测 MIME 类型，未知时返回 `application/octet-stream`。
pub fn guess_content_type(name: &str) -> String {
    let extension = Path::new(name)
        .extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| ext.to_ascii_lowercase());

    let mime = match extension.as_deref() {
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("png") => "image/png",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("svg") => "image/svg+xml",
        Some("bmp") => "image/bmp",
        Some("mp3") => "audio/mpeg",
        Some("ogg") | Some("oga") => "audio/ogg",
        Some("wav") => "audio/wav",
        Some("m4a") => "audio/mp4",
        Some("mp4") => "video/mp4",
        Some("webm") => "video/webm",
        Some("mov") => "video/quicktime",
        Some("pdf") => "application/pdf",
        Some("txt") => "text/plain",
        Some("json") => "application/json",
        Some("zip") => "application/zip",
        Some("bin") => "application/octet-stream",
        _ => "application/octet-stream",
    };
    mime.to_owned()
}

/// 计算 SHA-256 小写十六进制摘要。
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    hex::encode(digest)
}

/// 校验字符串是否为 64 位小写十六进制 SHA-256 摘要，否则返回 10003。
pub fn validate_sha256_hex(s: &str) -> Result<(), OneBotError> {
    if s.len() != 64 || !s.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(OneBotError::bad_param(
            "sha256 必须为 64 位小写十六进制字符串",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constants_match_limits() {
        assert_eq!(MAX_UPLOAD_BYTES, 25 * 1024 * 1024);
        assert_eq!(MAX_FRAGMENT_BYTES, 4 * 1024 * 1024);
        assert_eq!(MAX_MEDIA_DATA_BYTES, 4 * 1024 * 1024);
        assert_eq!(UPLOAD_DIR_NAME, "onebot-files");
    }

    #[test]
    fn remote_url_sync_accepts_public_http_and_https() {
        for url in [
            "https://example.com/",
            "https://example.com/path?q=1#frag",
            "http://example.com:8080/file.bin",
            "https://8.8.8.8/file",
            "https://[2606:4700:4700::1111]/file",
        ] {
            assert!(validate_remote_url_sync(url).is_ok(), "应允许: {url}");
        }
    }

    #[test]
    fn remote_url_sync_rejects_bad_scheme_and_format() {
        for bad in [
            "",
            "ftp://example.com/file",
            "file:///etc/passwd",
            "//example.com/file",
            "not a url",
            " http://example.com/",
            "http://example.com:99999/",
            "http://example.com:0/",
        ] {
            let err = validate_remote_url_sync(bad).unwrap_err();
            assert_eq!(err.retcode, 10004, "应拒绝: {bad}");
        }
    }

    #[test]
    fn remote_url_sync_rejects_local_hostnames() {
        for bad in [
            "http://localhost/",
            "http://LOCALHOST/",
            "http://localhost./",
            "http://localhost.localdomain/",
            "http://printer.local/",
            "http://a.b.local/",
        ] {
            let err = validate_remote_url_sync(bad).unwrap_err();
            assert_eq!(err.retcode, 10004, "应拒绝: {bad}");
        }
    }

    #[test]
    fn remote_url_sync_rejects_forbidden_ip_literals() {
        for bad in [
            "http://127.0.0.1/",
            "http://127.1/",
            "http://2130706433/",
            "http://10.0.0.1/",
            "http://172.16.0.1/",
            "http://192.168.1.1/",
            "http://169.254.169.254/latest/meta-data",
            "http://0.0.0.0/",
            "http://224.0.0.1/",
            "http://255.255.255.255/",
            "http://[::1]/",
            "http://[::]/",
            "http://[fd00::1]/",
            "http://[fe80::1]/",
            "http://[ff02::1]/",
            "http://[::ffff:127.0.0.1]/",
            "http://[::ffff:10.0.0.1]/",
        ] {
            let err = validate_remote_url_sync(bad).unwrap_err();
            assert_eq!(err.retcode, 10004, "应拒绝: {bad}");
        }
    }

    #[test]
    fn remote_url_sync_rejects_userinfo() {
        for bad in [
            "http://user:pass@example.com/",
            "http://user@example.com/",
            "http://@example.com/",
        ] {
            let err = validate_remote_url_sync(bad).unwrap_err();
            assert_eq!(err.retcode, 10004, "应拒绝: {bad}");
        }
    }

    #[test]
    fn forbidden_ip_helper_covers_ranges() {
        assert!(is_forbidden_ip("127.0.0.1".parse().unwrap()));
        assert!(is_forbidden_ip("10.1.2.3".parse().unwrap()));
        assert!(is_forbidden_ip("172.31.255.255".parse().unwrap()));
        assert!(is_forbidden_ip("192.168.0.1".parse().unwrap()));
        assert!(is_forbidden_ip("169.254.0.1".parse().unwrap()));
        assert!(is_forbidden_ip("::1".parse().unwrap()));
        assert!(is_forbidden_ip("fc00::1".parse().unwrap()));
        assert!(is_forbidden_ip("fe80::1".parse().unwrap()));
        assert!(!is_forbidden_ip("8.8.8.8".parse().unwrap()));
        assert!(!is_forbidden_ip("2606:4700:4700::1111".parse().unwrap()));
        assert!(!is_forbidden_ip("172.32.0.1".parse().unwrap()));
    }

    #[test]
    fn local_relative_validation() {
        for ok in ["a.txt", "sub/dir/a.txt", "a..b", "file name.bin"] {
            assert!(validate_local_relative(ok).is_ok(), "应允许: {ok}");
        }
        for bad in [
            "",
            "/etc/passwd",
            "../secret",
            "a/../../secret",
            "a/..",
            ".",
            "./a.txt",
            "a/./b.txt",
            "a\0b",
            "a\nb",
            "a\\b",
        ] {
            let err = validate_local_relative(bad).unwrap_err();
            assert_eq!(err.retcode, 10004, "应拒绝: {bad:?}");
        }
    }

    #[test]
    fn resolve_local_upload_path_lexical() {
        let root = Path::new("/data/conduit");
        let resolved = resolve_local_upload_path(root, "sub/a.txt").unwrap();
        assert_eq!(resolved, PathBuf::from("/data/conduit/onebot-files/sub/a.txt"));

        let err = resolve_local_upload_path(root, "../a.txt").unwrap_err();
        assert_eq!(err.retcode, 10004);
    }

    #[test]
    fn content_type_guessing() {
        assert_eq!(guess_content_type("a.JPG"), "image/jpeg");
        assert_eq!(guess_content_type("a.jpeg"), "image/jpeg");
        assert_eq!(guess_content_type("a.png"), "image/png");
        assert_eq!(guess_content_type("a.gif"), "image/gif");
        assert_eq!(guess_content_type("a.webp"), "image/webp");
        assert_eq!(guess_content_type("a.svg"), "image/svg+xml");
        assert_eq!(guess_content_type("a.bmp"), "image/bmp");
        assert_eq!(guess_content_type("a.mp3"), "audio/mpeg");
        assert_eq!(guess_content_type("a.ogg"), "audio/ogg");
        assert_eq!(guess_content_type("a.wav"), "audio/wav");
        assert_eq!(guess_content_type("a.m4a"), "audio/mp4");
        assert_eq!(guess_content_type("a.mp4"), "video/mp4");
        assert_eq!(guess_content_type("a.webm"), "video/webm");
        assert_eq!(guess_content_type("a.mov"), "video/quicktime");
        assert_eq!(guess_content_type("a.pdf"), "application/pdf");
        assert_eq!(guess_content_type("a.txt"), "text/plain");
        assert_eq!(guess_content_type("a.json"), "application/json");
        assert_eq!(guess_content_type("a.zip"), "application/zip");
        assert_eq!(guess_content_type("a.bin"), "application/octet-stream");
        assert_eq!(guess_content_type("noext"), "application/octet-stream");
        assert_eq!(guess_content_type("a.unknown"), "application/octet-stream");
    }

    #[test]
    fn sha256_hex_matches_known_vectors() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(sha256_hex(b"abc").len(), 64);
    }

    #[test]
    fn sha256_validation() {
        let good = sha256_hex(b"abc");
        assert!(validate_sha256_hex(&good).is_ok());

        let short = "a".repeat(63);
        let long = "a".repeat(65);
        let upper = "A".repeat(64);
        let non_hex = good.replace('b', "g");
        for bad in [
            "",
            "abc",
            short.as_str(),
            long.as_str(),
            upper.as_str(),
            non_hex.as_str(),
        ] {
            let err = validate_sha256_hex(bad).unwrap_err();
            assert_eq!(err.retcode, 10003, "应拒绝: {bad}");
        }
    }

    #[test]
    fn upload_name_and_size_validation() {
        assert!(validate_upload_name("photo.jpg").is_ok());
        assert_eq!(validate_upload_name("").unwrap_err().retcode, 10003);
        assert_eq!(validate_upload_name("   ").unwrap_err().retcode, 10003);
        assert_eq!(validate_upload_name("a\nb").unwrap_err().retcode, 10003);
        assert_eq!(validate_upload_name("a\0b").unwrap_err().retcode, 10003);
        let long = "a".repeat(256);
        assert_eq!(validate_upload_name(&long).unwrap_err().retcode, 10003);
        let exact = "a".repeat(255);
        assert!(validate_upload_name(&exact).is_ok());

        assert!(validate_upload_size(0).is_ok());
        assert!(validate_upload_size(MAX_UPLOAD_BYTES).is_ok());
        assert_eq!(
            validate_upload_size(MAX_UPLOAD_BYTES + 1).unwrap_err().retcode,
            10004
        );
        assert!(validate_media_data_size(MAX_MEDIA_DATA_BYTES).is_ok());
        assert_eq!(
            validate_media_data_size(MAX_MEDIA_DATA_BYTES + 1)
                .unwrap_err()
                .retcode,
            10004
        );
    }

    #[test]
    fn http_header_validation() {
        let mut headers = HashMap::new();
        headers.insert("User-Agent".to_owned(), "OneBot/12".to_owned());
        headers.insert("X-Trace".to_owned(), "abc123".to_owned());
        let parsed = validate_http_headers(&headers).unwrap();
        assert_eq!(parsed.len(), 2);

        let mut bad_name = HashMap::new();
        bad_name.insert("Bad Header".to_owned(), "v".to_owned());
        assert_eq!(validate_http_headers(&bad_name).unwrap_err().retcode, 10003);

        let mut empty_name = HashMap::new();
        empty_name.insert(String::new(), "v".to_owned());
        assert_eq!(validate_http_headers(&empty_name).unwrap_err().retcode, 10003);

        let mut bad_value = HashMap::new();
        bad_value.insert("X-Test".to_owned(), "bad\nvalue".to_owned());
        assert!("bad\nvalue".parse::<http::HeaderValue>().is_err());
        assert_eq!(
            validate_http_headers(&bad_value).unwrap_err().retcode,
            10004
        );
    }
}
