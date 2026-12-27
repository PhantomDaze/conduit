use std::fmt;

use ruma::RoomId;
use serde::Deserialize;
use url::Url;

/// 反序列化阶段的 Todo 集成配置
#[derive(Deserialize, Clone, Debug)]
pub struct IncompleteTodoConfig {
    /// 是否启用 Todo 集成
    #[serde(default = "false_fn")]
    pub enabled: bool,
    /// todo-system 服务的基础 URL
    #[serde(default = "default_todo_base_url")]
    pub base_url: String,
    /// 调用集成接口使用的 API 密钥
    #[serde(default)]
    pub api_key: String,
    /// Bot 应用的 app ID
    #[serde(default)]
    pub bot_app_id: String,
    /// 通知发送的目标 Matrix 房间 ID
    #[serde(default)]
    pub notification_room_id: String,
    /// 事件轮询间隔（秒）
    #[serde(default = "default_todo_poll_interval_secs")]
    pub poll_interval_secs: u64,
    /// 单次 HTTP 请求超时时间（秒）
    #[serde(default = "default_todo_request_timeout_secs")]
    pub request_timeout_secs: u64,
    /// 截止时间前多久开始提醒（秒）
    #[serde(default = "default_todo_due_remind_before_secs")]
    pub due_remind_before_secs: u64,
    /// 截止时间过去多久之后不再提醒（秒）
    #[serde(default = "default_todo_due_reminder_grace_secs")]
    pub due_reminder_grace_secs: u64,
    /// 每日摘要的发送时间（本地时间，HH:MM；留空表示不发送）
    #[serde(default = "default_todo_daily_digest_time")]
    pub daily_digest_time: String,
    /// 本地时区相对 UTC 的偏移（分钟，例如 480 表示 UTC+08:00）
    #[serde(default = "default_todo_utc_offset_minutes")]
    pub utc_offset_minutes: i32,
}

impl Default for IncompleteTodoConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: default_todo_base_url(),
            api_key: String::new(),
            bot_app_id: String::new(),
            notification_room_id: String::new(),
            poll_interval_secs: default_todo_poll_interval_secs(),
            request_timeout_secs: default_todo_request_timeout_secs(),
            due_remind_before_secs: default_todo_due_remind_before_secs(),
            due_reminder_grace_secs: default_todo_due_reminder_grace_secs(),
            daily_digest_time: default_todo_daily_digest_time(),
            utc_offset_minutes: default_todo_utc_offset_minutes(),
        }
    }
}

/// 校验完成后的 Todo 集成配置
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TodoConfig {
    /// 是否启用 Todo 集成
    pub enabled: bool,
    /// todo-system 服务的基础 URL
    pub base_url: String,
    /// 调用集成接口使用的 API 密钥
    pub api_key: String,
    /// Bot 应用的 app ID
    pub bot_app_id: String,
    /// 通知发送的目标 Matrix 房间 ID
    pub notification_room_id: String,
    /// 事件轮询间隔（秒）
    pub poll_interval_secs: u64,
    /// 单次 HTTP 请求超时时间（秒）
    pub request_timeout_secs: u64,
    /// 截止时间前多久开始提醒（秒）
    pub due_remind_before_secs: u64,
    /// 截止时间过去多久之后不再提醒（秒）
    pub due_reminder_grace_secs: u64,
    /// 每日摘要的发送时间（本地时间，HH:MM；留空表示不发送）
    pub daily_digest_time: String,
    /// 本地时区相对 UTC 的偏移（分钟，例如 480 表示 UTC+08:00）
    pub utc_offset_minutes: i32,
}

impl Default for TodoConfig {
    fn default() -> Self {
        Self::from(IncompleteTodoConfig::default())
    }
}

impl From<IncompleteTodoConfig> for TodoConfig {
    fn from(value: IncompleteTodoConfig) -> Self {
        let IncompleteTodoConfig {
            enabled,
            base_url,
            api_key,
            bot_app_id,
            notification_room_id,
            poll_interval_secs,
            request_timeout_secs,
            due_remind_before_secs,
            due_reminder_grace_secs,
            daily_digest_time,
            utc_offset_minutes,
        } = value;

        Self {
            enabled,
            base_url,
            api_key,
            bot_app_id,
            notification_room_id,
            poll_interval_secs,
            request_timeout_secs,
            due_remind_before_secs,
            due_reminder_grace_secs,
            daily_digest_time,
            utc_offset_minutes,
        }
    }
}

impl TodoConfig {
    /// 检查配置是否有效；未启用时返回 `None`（无需校验）
    ///
    /// 启用时会合并列出所有缺失或非法的配置项；错误信息中绝不包含 api_key 的值。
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

        // api_key 必须非空
        if self.api_key.trim().is_empty() {
            problems.push("api_key 不能为空".to_owned());
        }

        // bot_app_id 必须非空
        if self.bot_app_id.trim().is_empty() {
            problems.push("bot_app_id 不能为空".to_owned());
        }

        // notification_room_id 必须为合法的 Matrix 房间 ID
        let room_id = self.notification_room_id.trim();
        if room_id.is_empty() {
            problems.push("notification_room_id 不能为空".to_owned());
        } else if !room_id.contains(':') || RoomId::parse(room_id).is_err() {
            problems.push(
                "notification_room_id 不是合法的 Matrix 房间 ID（需形如 !xxx:server）".to_owned(),
            );
        }

        // daily_digest_time 允留空；非空时必须是严格的 HH:MM
        let digest_time = self.daily_digest_time.trim();
        if !digest_time.is_empty() && !is_valid_digest_time(digest_time) {
            problems.push("daily_digest_time 必须为 HH:MM 格式（00-23:00-59）".to_owned());
        }

        if problems.is_empty() {
            None
        } else {
            Some(format!("Todo 集成配置无效：{}", problems.join("；")))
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

impl fmt::Display for TodoConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // API 密钥只显示是否已设置，绝不输出实际值
        let api_key = if self.api_key.is_empty() {
            "not set"
        } else {
            "set (redacted)"
        };

        write!(
            f,
            "enabled={}, base_url={}, api_key={}, bot_app_id={}, notification_room_id={}, poll_interval_secs={}, request_timeout_secs={}, due_remind_before_secs={}, due_reminder_grace_secs={}, daily_digest_time={}, utc_offset_minutes={}",
            self.enabled,
            self.base_url,
            api_key,
            self.bot_app_id,
            self.notification_room_id,
            self.poll_interval_secs,
            self.request_timeout_secs,
            self.due_remind_before_secs,
            self.due_reminder_grace_secs,
            self.daily_digest_time,
            self.utc_offset_minutes,
        )
    }
}

/// 判断字符串是否为严格的 `HH:MM`（时 00-23，分 00-59）
fn is_valid_digest_time(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 5 || bytes[2] != b':' {
        return false;
    }

    let Some(hour) = parse_two_digits(&bytes[0..2]) else {
        return false;
    };
    let Some(minute) = parse_two_digits(&bytes[3..5]) else {
        return false;
    };

    hour <= 23 && minute <= 59
}

/// 解析两位十进制数字（仅接受 ASCII 数字）
fn parse_two_digits(bytes: &[u8]) -> Option<u32> {
    if bytes.len() == 2 && bytes[0].is_ascii_digit() && bytes[1].is_ascii_digit() {
        Some(u32::from(bytes[0] - b'0') * 10 + u32::from(bytes[1] - b'0'))
    } else {
        None
    }
}

fn false_fn() -> bool {
    false
}

fn default_todo_base_url() -> String {
    "http://127.0.0.1:8787".to_owned()
}

fn default_todo_poll_interval_secs() -> u64 {
    15
}

fn default_todo_request_timeout_secs() -> u64 {
    10
}

fn default_todo_due_remind_before_secs() -> u64 {
    900
}

fn default_todo_due_reminder_grace_secs() -> u64 {
    86_400
}

fn default_todo_daily_digest_time() -> String {
    "09:00".to_owned()
}

fn default_todo_utc_offset_minutes() -> i32 {
    480
}

#[cfg(test)]
mod tests {
    use figment::{
        Figment,
        providers::{Format as _, Toml},
    };

    use super::*;

    /// 按 main.rs 的方式从 `[global.todo]` 解析配置
    fn parse_todo(toml: &str) -> TodoConfig {
        let incomplete = Figment::new()
            .merge(Toml::string(toml).nested())
            .extract_inner::<IncompleteTodoConfig>("todo")
            .expect("Todo 配置应当可以解析");
        TodoConfig::from(incomplete)
    }

    fn valid_config() -> TodoConfig {
        TodoConfig {
            enabled: true,
            base_url: "http://127.0.0.1:8787".to_owned(),
            api_key: "todo-secret-key".to_owned(),
            bot_app_id: "bot-app-1".to_owned(),
            notification_room_id: "!notify:example.org".to_owned(),
            poll_interval_secs: 15,
            request_timeout_secs: 10,
            due_remind_before_secs: 900,
            due_reminder_grace_secs: 86_400,
            daily_digest_time: "09:00".to_owned(),
            utc_offset_minutes: 480,
        }
    }

    #[test]
    fn defaults_for_incomplete_and_complete_config() {
        let incomplete = IncompleteTodoConfig::default();
        assert!(!incomplete.enabled);
        assert_eq!(incomplete.base_url, "http://127.0.0.1:8787");
        assert_eq!(incomplete.api_key, "");
        assert_eq!(incomplete.bot_app_id, "");
        assert_eq!(incomplete.notification_room_id, "");
        assert_eq!(incomplete.poll_interval_secs, 15);
        assert_eq!(incomplete.request_timeout_secs, 10);
        assert_eq!(incomplete.due_remind_before_secs, 900);
        assert_eq!(incomplete.due_reminder_grace_secs, 86_400);
        assert_eq!(incomplete.daily_digest_time, "09:00");
        assert_eq!(incomplete.utc_offset_minutes, 480);

        let complete = TodoConfig::default();
        assert!(!complete.enabled);
        assert_eq!(complete.base_url, "http://127.0.0.1:8787");
        assert_eq!(complete.api_key, "");
        assert_eq!(complete.bot_app_id, "");
        assert_eq!(complete.notification_room_id, "");
        assert_eq!(complete.poll_interval_secs, 15);
        assert_eq!(complete.request_timeout_secs, 10);
        assert_eq!(complete.due_remind_before_secs, 900);
        assert_eq!(complete.due_reminder_grace_secs, 86_400);
        assert_eq!(complete.daily_digest_time, "09:00");
        assert_eq!(complete.utc_offset_minutes, 480);

        // From<IncompleteTodoConfig> 应得到与默认相同的值
        assert_eq!(TodoConfig::from(IncompleteTodoConfig::default()), complete);
    }

    #[test]
    fn parses_full_todo_config() {
        let todo = parse_todo(
            r#"
[global.todo]
enabled = true
base_url = "https://todo.example.com"
api_key = "todo-secret-test-key"
bot_app_id = "my-bot"
notification_room_id = "!room123:example.org"
poll_interval_secs = 30
request_timeout_secs = 20
due_remind_before_secs = 600
due_reminder_grace_secs = 43200
daily_digest_time = "08:30"
utc_offset_minutes = 540
"#,
        );

        assert!(todo.enabled);
        assert_eq!(todo.base_url, "https://todo.example.com");
        assert_eq!(todo.api_key, "todo-secret-test-key");
        assert_eq!(todo.bot_app_id, "my-bot");
        assert_eq!(todo.notification_room_id, "!room123:example.org");
        assert_eq!(todo.poll_interval_secs, 30);
        assert_eq!(todo.request_timeout_secs, 20);
        assert_eq!(todo.due_remind_before_secs, 600);
        assert_eq!(todo.due_reminder_grace_secs, 43_200);
        assert_eq!(todo.daily_digest_time, "08:30");
        assert_eq!(todo.utc_offset_minutes, 540);
    }

    #[test]
    fn parses_partial_todo_config_with_defaults() {
        let todo = parse_todo(
            r#"
[global.todo]
enabled = true
api_key = "k"
"#,
        );

        assert!(todo.enabled);
        assert_eq!(todo.base_url, "http://127.0.0.1:8787");
        assert_eq!(todo.api_key, "k");
        assert_eq!(todo.bot_app_id, "");
        assert_eq!(todo.poll_interval_secs, 15);
        assert_eq!(todo.request_timeout_secs, 10);
        assert_eq!(todo.due_remind_before_secs, 900);
        assert_eq!(todo.due_reminder_grace_secs, 86_400);
        assert_eq!(todo.daily_digest_time, "09:00");
        assert_eq!(todo.utc_offset_minutes, 480);
    }

    #[test]
    fn missing_todo_table_uses_defaults() {
        // 镜像 IncompleteConfig 上的 #[serde(default)] 行为：缺少 [global.todo] 时保持关闭与默认值
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(default)]
            todo: IncompleteTodoConfig,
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
            .expect("缺少 todo 表时应使用默认值");

        assert!(!wrapper.todo.enabled);
        assert_eq!(wrapper.todo.base_url, "http://127.0.0.1:8787");
        assert_eq!(wrapper.todo.poll_interval_secs, 15);
        assert_eq!(wrapper.todo.daily_digest_time, "09:00");
        assert_eq!(wrapper.todo.utc_offset_minutes, 480);
    }

    #[test]
    fn display_redacts_api_key() {
        let todo = parse_todo(
            r#"
[global.todo]
enabled = true
base_url = "https://todo.example.com"
api_key = "todo-secret-test-abc"
bot_app_id = "my-bot"
notification_room_id = "!room123:example.org"
poll_interval_secs = 30
request_timeout_secs = 20
due_remind_before_secs = 600
due_reminder_grace_secs = 43200
daily_digest_time = "08:30"
utc_offset_minutes = 540
"#,
        );

        let rendered = format!("{todo}");

        assert!(!rendered.contains("todo-secret-test-abc"));
        assert!(rendered.contains("api_key=set (redacted)"));
        assert!(rendered.contains("enabled=true"));
        assert!(rendered.contains("base_url=https://todo.example.com"));
        assert!(rendered.contains("bot_app_id=my-bot"));
        assert!(rendered.contains("notification_room_id=!room123:example.org"));
        assert!(rendered.contains("poll_interval_secs=30"));
        assert!(rendered.contains("request_timeout_secs=20"));
        assert!(rendered.contains("due_remind_before_secs=600"));
        assert!(rendered.contains("due_reminder_grace_secs=43200"));
        assert!(rendered.contains("daily_digest_time=08:30"));
        assert!(rendered.contains("utc_offset_minutes=540"));

        // 未设置 api_key 时显示 not set
        let rendered_unset = format!("{}", TodoConfig::default());
        assert!(rendered_unset.contains("api_key=not set"));
        assert!(rendered_unset.contains("enabled=false"));
    }

    #[test]
    fn config_error_returns_none_when_disabled() {
        // 未启用时无论其它字段多离谱都不报错
        let mut todo = valid_config();
        todo.enabled = false;
        todo.base_url = "not a url".to_owned();
        todo.api_key = String::new();
        todo.notification_room_id = "bad".to_owned();
        todo.daily_digest_time = "99:99".to_owned();

        assert_eq!(todo.config_error(), None);
        assert!(!todo.is_ready());
    }

    #[test]
    fn config_error_is_none_for_valid_config() {
        let todo = valid_config();
        assert_eq!(todo.config_error(), None);
        assert!(todo.is_ready());
    }

    #[test]
    fn config_error_reports_all_missing_or_invalid_fields() {
        let mut todo = valid_config();
        todo.base_url = "   ".to_owned();
        todo.api_key = "   ".to_owned();
        todo.bot_app_id = "  ".to_owned();
        todo.notification_room_id = "not-a-room".to_owned();
        todo.daily_digest_time = "25:00".to_owned();

        let msg = todo.config_error().expect("应当报告配置错误");
        assert!(msg.contains("base_url"));
        assert!(msg.contains("api_key"));
        assert!(msg.contains("bot_app_id"));
        assert!(msg.contains("notification_room_id"));
        assert!(msg.contains("daily_digest_time"));
        // 错误信息不得泄漏 api_key 值
        assert!(!msg.contains("   todo-secret-key"));
        assert!(!todo.is_ready());
    }

    #[test]
    fn config_error_keeps_api_key_value_out_of_message() {
        let mut todo = valid_config();
        todo.notification_room_id = String::new();

        let msg = todo.config_error().expect("应当报告配置错误");
        assert!(!msg.contains("todo-secret-key"));
        assert!(msg.contains("notification_room_id"));
    }

    #[test]
    fn config_error_validates_base_url() {
        let mut todo = valid_config();

        for bad in [
            "",
            "   ",
            "not a url",
            "ftp://example.com",
            "ws://127.0.0.1:8787",
            "http://",
            "127.0.0.1:8787",
        ] {
            todo.base_url = bad.to_owned();
            let msg = todo.config_error().expect("非法的 base_url 应当报错");
            assert!(msg.contains("base_url"), "base_url={bad:?} 应报错");
        }

        for good in [
            "http://127.0.0.1:8787",
            "https://todo.example.com/",
            "  http://localhost:8080  ",
        ] {
            todo.base_url = good.to_owned();
            assert_eq!(todo.config_error(), None, "base_url={good:?} 应当合法");
        }
    }

    #[test]
    fn config_error_validates_room_id() {
        let mut todo = valid_config();

        // 同时要求包含 `:server` 部分，避免接受 ruma 解析器容忍的 `!room` 简写
        for bad in [
            "",
            "   ",
            "room:example.org",
            "not-a-room",
            "!room",
            "@user:example.org",
        ] {
            todo.notification_room_id = bad.to_owned();
            let msg = todo
                .config_error()
                .unwrap_or_else(|| panic!("房间 ID {bad:?} 应当报错"));
            assert!(msg.contains("notification_room_id"), "room_id={bad:?}");
        }

        for good in ["!room123:example.org", "  !abc:server.test  "] {
            todo.notification_room_id = good.to_owned();
            assert_eq!(todo.config_error(), None, "room_id={good:?} 应当合法");
        }
    }

    #[test]
    fn config_error_validates_digest_time() {
        let mut todo = valid_config();

        for bad in [
            "24:00", "99:99", "9:00", "09:0", "09:00:00", "09-00", "ab:cd", "-1:00", "09:60",
            "0９:00", // 全角数字也不允许
        ] {
            todo.daily_digest_time = bad.to_owned();
            assert!(
                todo.config_error()
                    .expect("非法摘要时间应当报错")
                    .contains("daily_digest_time"),
                "daily_digest_time={bad:?} 应报错"
            );
        }

        for good in ["00:00", "09:00", "23:59", "  07:05  "] {
            todo.daily_digest_time = good.to_owned();
            assert_eq!(todo.config_error(), None, "digest_time={good:?} 应当合法");
        }

        // 留空表示不发送每日摘要，允许
        todo.daily_digest_time = String::new();
        assert_eq!(todo.config_error(), None);
        todo.daily_digest_time = "   ".to_owned();
        assert_eq!(todo.config_error(), None);
    }

    #[test]
    fn digest_time_boundaries() {
        assert!(is_valid_digest_time("00:00"));
        assert!(is_valid_digest_time("23:59"));
        assert!(!is_valid_digest_time("24:00"));
        assert!(!is_valid_digest_time("00:60"));
        assert!(!is_valid_digest_time("1:00"));
        assert!(!is_valid_digest_time("001:00"));
        assert!(!is_valid_digest_time(""));
    }

    #[test]
    fn base_url_trimmed_removes_trailing_slashes() {
        let mut todo = valid_config();

        todo.base_url = "http://127.0.0.1:8787".to_owned();
        assert_eq!(todo.base_url_trimmed(), "http://127.0.0.1:8787");

        todo.base_url = "http://127.0.0.1:8787/".to_owned();
        assert_eq!(todo.base_url_trimmed(), "http://127.0.0.1:8787");

        todo.base_url = "https://todo.example.com/prefix///".to_owned();
        assert_eq!(todo.base_url_trimmed(), "https://todo.example.com/prefix");

        todo.base_url = "  https://todo.example.com/base/  ".to_owned();
        assert_eq!(todo.base_url_trimmed(), "https://todo.example.com/base");
    }

    #[test]
    fn is_ready_requires_enabled_and_valid() {
        let mut todo = valid_config();
        assert!(todo.is_ready());

        todo.enabled = false;
        todo.base_url = "broken".to_owned();
        assert!(!todo.is_ready());
        assert_eq!(todo.config_error(), None);

        todo.enabled = true;
        assert!(!todo.is_ready());
        assert!(todo.config_error().is_some());
    }
}
