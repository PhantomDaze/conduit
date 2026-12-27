use std::fmt;

use serde::Deserialize;
use url::Url;

/// 出站令牌/入站共享密钥的最小长度（仅统计可见 ASCII 字符）。
pub const MIN_SECRET_LENGTH: usize = 16;

/// 反序列化阶段的 E2EE 桥接配置
#[derive(Deserialize, Clone)]
pub struct IncompleteE2eeBridgeConfig {
    /// 是否启用 E2EE 桥接
    #[serde(default = "false_fn")]
    pub enabled: bool,
    /// 桥接服务的基础 URL
    #[serde(default = "default_bridge_base_url")]
    pub base_url: String,
    /// Conduit 调用桥接服务 `/v1/send` 使用的 Bearer 令牌
    #[serde(default)]
    pub outbound_token: String,
    /// 桥接服务回调 Conduit 时使用的共享密钥
    #[serde(default)]
    pub inbound_secret: String,
    /// 单次 HTTP 请求超时时间（秒）
    #[serde(default = "default_bridge_request_timeout_secs")]
    pub request_timeout_secs: u64,
}

impl Default for IncompleteE2eeBridgeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: default_bridge_base_url(),
            outbound_token: String::new(),
            inbound_secret: String::new(),
            request_timeout_secs: default_bridge_request_timeout_secs(),
        }
    }
}

impl fmt::Debug for IncompleteE2eeBridgeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 未完成配置也做脱敏，避免从日志/Debug 输出泄漏密钥
        f.debug_struct("IncompleteE2eeBridgeConfig")
            .field("enabled", &self.enabled)
            .field("base_url", &self.base_url)
            .field("outbound_token", &redacted_state(&self.outbound_token))
            .field("inbound_secret", &redacted_state(&self.inbound_secret))
            .field("request_timeout_secs", &self.request_timeout_secs)
            .finish()
    }
}

/// 校验完成后的 E2EE 桥接配置
#[derive(Clone, PartialEq, Eq)]
pub struct E2eeBridgeConfig {
    /// 是否启用 E2EE 桥接
    pub enabled: bool,
    /// 桥接服务的基础 URL
    pub base_url: String,
    /// Conduit 调用桥接服务 `/v1/send` 使用的 Bearer 令牌
    pub outbound_token: String,
    /// 桥接服务回调 Conduit 时使用的共享密钥
    pub inbound_secret: String,
    /// 单次 HTTP 请求超时时间（秒）
    pub request_timeout_secs: u64,
}

impl Default for E2eeBridgeConfig {
    fn default() -> Self {
        Self::from(IncompleteE2eeBridgeConfig::default())
    }
}

impl From<IncompleteE2eeBridgeConfig> for E2eeBridgeConfig {
    fn from(value: IncompleteE2eeBridgeConfig) -> Self {
        let IncompleteE2eeBridgeConfig {
            enabled,
            base_url,
            outbound_token,
            inbound_secret,
            request_timeout_secs,
        } = value;

        Self {
            enabled,
            base_url,
            outbound_token,
            inbound_secret,
            request_timeout_secs,
        }
    }
}

impl E2eeBridgeConfig {
    /// 检查配置是否有效；未启用时返回 `None`（无需校验）
    ///
    /// 启用时会合并列出所有缺失或非法的配置项；错误信息中绝不包含令牌/密钥的值。
    pub fn config_error(&self) -> Option<String> {
        if !self.enabled {
            return None;
        }

        let mut problems = Vec::new();

        // base_url 必须是非空的 http/https 地址
        let base_url = self.base_url.trim();
        if base_url.is_empty() {
            problems.push("base_url 不能为空".to_owned());
        } else {
            match Url::parse(base_url) {
                Ok(url)
                    if matches!(url.scheme(), "http" | "https") && url.host_str().is_some() => {}
                _ => problems.push("base_url 不是合法的 http/https 地址".to_owned()),
            }
        }

        // outbound_token / inbound_secret：非空、仅可见 ASCII、长度达到下限
        // 不再 trim：校验与运行时使用同一原值，避免首尾空白导致校验/运行不一致
        validate_secret("outbound_token", &self.outbound_token, &mut problems);
        validate_secret("inbound_secret", &self.inbound_secret, &mut problems);

        if problems.is_empty() {
            None
        } else {
            Some(format!("E2EE 桥接配置无效：{}", problems.join("；")))
        }
    }

    /// 返回去掉首尾空白与尾部 `/` 的 base_url，便于拼接 API 路径
    pub fn base_url_trimmed(&self) -> &str {
        self.base_url.trim().trim_end_matches('/')
    }

    /// 集成是否已启用且配置有效
    pub fn is_ready(&self) -> bool {
        self.enabled && self.config_error().is_none()
    }
}

impl fmt::Debug for E2eeBridgeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Debug 输出必须对令牌与密钥脱敏
        f.debug_struct("E2eeBridgeConfig")
            .field("enabled", &self.enabled)
            .field("base_url", &self.base_url)
            .field("outbound_token", &redacted_state(&self.outbound_token))
            .field("inbound_secret", &redacted_state(&self.inbound_secret))
            .field("request_timeout_secs", &self.request_timeout_secs)
            .finish()
    }
}

impl fmt::Display for E2eeBridgeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "enabled={}, base_url={}, outbound_token={}, inbound_secret={}, request_timeout_secs={}",
            self.enabled,
            self.base_url,
            redacted_state(&self.outbound_token),
            redacted_state(&self.inbound_secret),
            self.request_timeout_secs,
        )
    }
}

/// 校验令牌/共享密钥：非空、仅可见 ASCII（拒绝空白、控制字符、非 ASCII）、长度 ≥16。
///
/// 错误信息只包含字段名与原因，绝不包含密钥值。
fn validate_secret(name: &str, value: &str, problems: &mut Vec<String>) {
    if value.is_empty() {
        problems.push(format!("{name} 不能为空"));
    } else if !value.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        problems.push(format!(
            "{name} 只能包含可见 ASCII 字符（不能包含空白、控制字符或非 ASCII 字符）"
        ));
    } else if value.len() < MIN_SECRET_LENGTH {
        problems.push(format!("{name} 长度不能少于 {MIN_SECRET_LENGTH} 个字符"));
    }
}

/// 密钥展示状态：只显示是否已设置，绝不输出实际值。
fn redacted_state(value: &str) -> &'static str {
    if value.is_empty() {
        "not set"
    } else {
        "set (redacted)"
    }
}

fn false_fn() -> bool {
    false
}

fn default_bridge_base_url() -> String {
    "http://127.0.0.1:29318".to_owned()
}

fn default_bridge_request_timeout_secs() -> u64 {
    10
}

#[cfg(test)]
mod tests {
    use figment::{
        Figment,
        providers::{Format as _, Toml},
    };

    use super::*;

    /// 按 main.rs 的方式从 `[global.e2ee_bridge]` 解析配置
    fn parse_bridge(toml: &str) -> E2eeBridgeConfig {
        let incomplete = Figment::new()
            .merge(Toml::string(toml).nested())
            .extract_inner::<IncompleteE2eeBridgeConfig>("e2ee_bridge")
            .expect("E2EE 桥接配置应当可以解析");
        E2eeBridgeConfig::from(incomplete)
    }

    fn valid_config() -> E2eeBridgeConfig {
        E2eeBridgeConfig {
            enabled: true,
            base_url: "http://127.0.0.1:29318".to_owned(),
            outbound_token: "outbound-secret-token".to_owned(),
            inbound_secret: "inbound-secret-token".to_owned(),
            request_timeout_secs: 10,
        }
    }

    #[test]
    fn defaults_for_incomplete_and_complete_config() {
        let incomplete = IncompleteE2eeBridgeConfig::default();
        assert!(!incomplete.enabled);
        assert_eq!(incomplete.base_url, "http://127.0.0.1:29318");
        assert_eq!(incomplete.outbound_token, "");
        assert_eq!(incomplete.inbound_secret, "");
        assert_eq!(incomplete.request_timeout_secs, 10);

        let complete = E2eeBridgeConfig::default();
        assert!(!complete.enabled);
        assert_eq!(complete.base_url, "http://127.0.0.1:29318");
        assert_eq!(complete.outbound_token, "");
        assert_eq!(complete.inbound_secret, "");
        assert_eq!(complete.request_timeout_secs, 10);
        assert_eq!(E2eeBridgeConfig::from(IncompleteE2eeBridgeConfig::default()), complete);
    }

    #[test]
    fn parses_full_bridge_config() {
        let bridge = parse_bridge(
            r#"
[global.e2ee_bridge]
enabled = true
base_url = "https://bridge.example.com/base/"
outbound_token = "outbound-token-123456"
inbound_secret = "inbound-secret-abcdef"
request_timeout_secs = 25
"#,
        );

        assert!(bridge.enabled);
        assert_eq!(bridge.base_url, "https://bridge.example.com/base/");
        assert_eq!(bridge.outbound_token, "outbound-token-123456");
        assert_eq!(bridge.inbound_secret, "inbound-secret-abcdef");
        assert_eq!(bridge.request_timeout_secs, 25);
        assert_eq!(bridge.base_url_trimmed(), "https://bridge.example.com/base");
    }

    #[test]
    fn parses_partial_bridge_config_with_defaults() {
        let bridge = parse_bridge(
            r#"
[global.e2ee_bridge]
enabled = true
outbound_token = "0123456789abcdef"
"#,
        );

        assert!(bridge.enabled);
        assert_eq!(bridge.base_url, "http://127.0.0.1:29318");
        assert_eq!(bridge.outbound_token, "0123456789abcdef");
        assert_eq!(bridge.inbound_secret, "");
        assert_eq!(bridge.request_timeout_secs, 10);
    }

    #[test]
    fn missing_bridge_table_uses_defaults() {
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(default)]
            e2ee_bridge: IncompleteE2eeBridgeConfig,
        }

        let wrapper: Wrapper = Figment::new()
            .merge(
                Toml::string(
                    r#"
[global]
server_name = "example.org"
"#,
                )
                .nested(),
            )
            .extract()
            .expect("缺少 e2ee_bridge 表时应使用默认值");

        assert!(!wrapper.e2ee_bridge.enabled);
        assert_eq!(wrapper.e2ee_bridge.base_url, "http://127.0.0.1:29318");
        assert_eq!(wrapper.e2ee_bridge.request_timeout_secs, 10);
    }

    #[test]
    fn display_and_debug_redact_secrets() {
        let bridge = valid_config();
        let rendered = format!("{bridge}");
        assert!(!rendered.contains("outbound-secret-token"));
        assert!(!rendered.contains("inbound-secret-token"));
        assert!(rendered.contains("outbound_token=set (redacted)"));
        assert!(rendered.contains("inbound_secret=set (redacted)"));
        assert!(rendered.contains("enabled=true"));
        assert!(rendered.contains("base_url=http://127.0.0.1:29318"));
        assert!(rendered.contains("request_timeout_secs=10"));

        let debug = format!("{bridge:?}");
        assert!(!debug.contains("outbound-secret-token"));
        assert!(!debug.contains("inbound-secret-token"));
        assert!(debug.contains("redacted"));

        let incomplete = IncompleteE2eeBridgeConfig {
            enabled: true,
            outbound_token: "outbound-secret-token".to_owned(),
            inbound_secret: "inbound-secret-token".to_owned(),
            ..Default::default()
        };
        let incomplete_debug = format!("{incomplete:?}");
        assert!(!incomplete_debug.contains("outbound-secret-token"));
        assert!(!incomplete_debug.contains("inbound-secret-token"));

        let default_rendered = format!("{}", E2eeBridgeConfig::default());
        assert!(default_rendered.contains("outbound_token=not set"));
        assert!(default_rendered.contains("inbound_secret=not set"));
        assert!(default_rendered.contains("enabled=false"));
    }

    #[test]
    fn config_error_returns_none_when_disabled() {
        let mut bridge = valid_config();
        bridge.enabled = false;
        bridge.base_url = "not a url".to_owned();
        bridge.outbound_token = String::new();
        bridge.inbound_secret = String::new();

        assert_eq!(bridge.config_error(), None);
        assert!(!bridge.is_ready());
    }

    #[test]
    fn config_error_is_none_for_valid_config() {
        let bridge = valid_config();
        assert_eq!(bridge.config_error(), None);
        assert!(bridge.is_ready());
    }

    #[test]
    fn config_error_reports_all_missing_or_invalid_fields_without_secrets() {
        let mut bridge = valid_config();
        bridge.base_url = "   ".to_owned();
        bridge.outbound_token = "  ".to_owned();
        bridge.inbound_secret = "  ".to_owned();

        let msg = bridge.config_error().expect("应当报告配置错误");
        assert!(msg.contains("base_url"));
        assert!(msg.contains("outbound_token"));
        assert!(msg.contains("inbound_secret"));
        assert!(!msg.contains("outbound-secret-token"));
        assert!(!msg.contains("inbound-secret-token"));
        assert!(!bridge.is_ready());

        // 过短的密钥也被拒绝，且错误信息不含明文
        bridge.outbound_token = "short-token".to_owned();
        bridge.inbound_secret = "short-secret".to_owned();
        let msg = bridge.config_error().expect("过短的密钥应当报错");
        assert!(msg.contains("outbound_token"));
        assert!(msg.contains("inbound_secret"));
        assert!(!msg.contains("short-token"));
        assert!(!msg.contains("short-secret"));
    }

    #[test]
    fn config_error_validates_base_url() {
        let mut bridge = valid_config();

        for bad in [
            "",
            "   ",
            "not a url",
            "ftp://example.com",
            "ws://127.0.0.1:29318",
            "http://",
            "127.0.0.1:29318",
        ] {
            bridge.base_url = bad.to_owned();
            let msg = bridge.config_error().expect("非法的 base_url 应当报错");
            assert!(msg.contains("base_url"), "base_url={bad:?} 应报错");
        }

        for good in [
            "http://127.0.0.1:29318",
            "https://bridge.example.com/",
            "  http://localhost:8080  ",
        ] {
            bridge.base_url = good.to_owned();
            assert_eq!(bridge.config_error(), None, "base_url={good:?} 应当合法");
        }
    }

    #[test]
    fn base_url_trimmed_removes_trailing_slashes() {
        let mut bridge = valid_config();

        bridge.base_url = "http://127.0.0.1:29318".to_owned();
        assert_eq!(bridge.base_url_trimmed(), "http://127.0.0.1:29318");

        bridge.base_url = "http://127.0.0.1:29318/".to_owned();
        assert_eq!(bridge.base_url_trimmed(), "http://127.0.0.1:29318");

        bridge.base_url = "https://bridge.example.com/prefix///".to_owned();
        assert_eq!(bridge.base_url_trimmed(), "https://bridge.example.com/prefix");

        bridge.base_url = "  https://bridge.example.com/base/  ".to_owned();
        assert_eq!(bridge.base_url_trimmed(), "https://bridge.example.com/base");
    }

    #[test]
    fn secret_charset_rejects_whitespace_control_and_non_ascii() {
        let mut bridge = valid_config();
        let bad_values = [
            " outbound-token-123456",
            "outbound-token-123456 ",
            "outbound-token 123456",
            "outbound-token-123456\n",
            "outbound-token-123456\r",
            "outbound-token-123456\t",
            "outbound-token-12345\u{7f}",
            "outbound-tökén-123456",
            "outbound-token-中文字符",
        ];

        for bad in bad_values {
            bridge.outbound_token = bad.to_owned();
            let msg = bridge.config_error().expect("非法 outbound_token 应当报错");
            assert!(msg.contains("outbound_token"), "value={bad:?}");
            assert!(msg.contains("可见 ASCII"), "value={bad:?}: {msg}");
            assert!(!msg.contains(bad), "错误信息不得包含密钥值: {msg}");
        }

        // 恢复合法 token，再逐个检查 inbound_secret
        bridge.outbound_token = "outbound-secret-token".to_owned();
        for bad in bad_values {
            bridge.inbound_secret = bad.to_owned();
            let msg = bridge.config_error().expect("非法 inbound_secret 应当报错");
            assert!(msg.contains("inbound_secret"), "value={bad:?}");
            assert!(msg.contains("可见 ASCII"), "value={bad:?}: {msg}");
            assert!(!msg.contains(bad), "错误信息不得包含密钥值: {msg}");
        }
    }

    #[test]
    fn secret_validation_does_not_trim_values() {
        let mut bridge = valid_config();
        // 仅首尾空白也必须被拒绝，且不会在校验/运行时被静默裁剪
        bridge.outbound_token = "0123456789abcdef ".to_owned();
        bridge.inbound_secret = " 0123456789abcdef".to_owned();
        let msg = bridge.config_error().expect("首尾空白应当报错");
        assert!(msg.contains("outbound_token"));
        assert!(msg.contains("inbound_secret"));
        // 配置转换保留原值
        let incomplete = IncompleteE2eeBridgeConfig {
            enabled: true,
            outbound_token: "0123456789abcdef ".to_owned(),
            inbound_secret: " 0123456789abcdef".to_owned(),
            ..Default::default()
        };
        let complete = E2eeBridgeConfig::from(incomplete);
        assert_eq!(complete.outbound_token, "0123456789abcdef ");
        assert_eq!(complete.inbound_secret, " 0123456789abcdef");
    }

    #[test]
    fn secret_length_boundary() {
        let mut bridge = valid_config();
        bridge.outbound_token = "a".repeat(MIN_SECRET_LENGTH - 1);
        bridge.inbound_secret = "b".repeat(MIN_SECRET_LENGTH - 1);
        assert!(bridge.config_error().is_some());

        bridge.outbound_token = "a".repeat(MIN_SECRET_LENGTH);
        bridge.inbound_secret = "b".repeat(MIN_SECRET_LENGTH);
        assert_eq!(bridge.config_error(), None);
    }
}
