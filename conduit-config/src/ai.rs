use std::fmt;

use serde::Deserialize;
use url::Url;

/// AI 模型端点类型
#[derive(Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum AiModelKind {
    /// OpenAI 兼容的文本对话端点
    #[serde(rename = "openai_compatible")]
    OpenAiCompatible,
    /// OpenAI 兼容的视觉（图像理解）端点
    #[serde(rename = "openai_compatible_vision")]
    OpenAiCompatibleVision,
}

impl AiModelKind {
    /// 返回配置与展示中使用的稳定字符串表示
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OpenAiCompatible => "openai_compatible",
            Self::OpenAiCompatibleVision => "openai_compatible_vision",
        }
    }
}

/// 单个 AI 模型端点的配置
#[derive(Deserialize, Clone, Debug)]
pub struct AiModelConfig {
    /// 模型配置的唯一标识（用于日志和引用）
    pub id: String,
    /// 端点类型
    pub kind: AiModelKind,
    /// OpenAI 兼容接口的基础 URL
    pub base_url: Url,
    /// 远端模型名称
    pub model: String,
    /// API 密钥；默认空字符串表示无需鉴权
    #[serde(default)]
    pub api_key: String,
    /// 单次请求超时时间（秒）
    #[serde(default = "default_ai_timeout_secs")]
    pub timeout_secs: u64,
}

/// 反序列化阶段的 AI 配置（尚未按端点类型过滤模型）
#[derive(Deserialize, Clone, Debug)]
pub struct IncompleteAiConfig {
    /// 是否启用 AI 功能
    #[serde(default)]
    pub enabled: bool,
    /// 上下文保留的消息条数
    #[serde(default = "default_ai_context_messages")]
    pub context_messages: usize,
    /// 上下文最大字符数
    #[serde(default = "default_ai_max_context_chars")]
    pub max_context_chars: usize,
    /// 单张图片最大字节数
    #[serde(default = "default_ai_max_image_bytes")]
    pub max_image_bytes: usize,
    /// 翻译/对话模型列表
    #[serde(default)]
    pub translation_models: Vec<AiModelConfig>,
    /// OCR 视觉模型列表
    #[serde(default)]
    pub ocr_models: Vec<AiModelConfig>,
    /// 线程摘要模型列表（在 `[global.ai]` 下以 `[[global.ai.summary_models]]` 配置）。
    /// 按配置顺序回退，与翻译/OCR 模型列表相互独立；旧配置缺省为空。
    #[serde(default)]
    pub summary_models: Vec<AiModelConfig>,
}

impl Default for IncompleteAiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            context_messages: default_ai_context_messages(),
            max_context_chars: default_ai_max_context_chars(),
            max_image_bytes: default_ai_max_image_bytes(),
            translation_models: Vec::new(),
            ocr_models: Vec::new(),
            summary_models: Vec::new(),
        }
    }
}

/// 校验完成后的 AI 配置
#[derive(Clone, Debug)]
pub struct AiConfig {
    /// 是否启用 AI 功能
    pub enabled: bool,
    /// 上下文保留的消息条数
    pub context_messages: usize,
    /// 上下文最大字符数
    pub max_context_chars: usize,
    /// 单张图片最大字节数
    pub max_image_bytes: usize,
    /// 翻译/对话模型列表
    pub translation_models: Vec<AiModelConfig>,
    /// OCR 视觉模型列表
    pub ocr_models: Vec<AiModelConfig>,
    /// 线程摘要模型列表（与翻译/OCR 模型相互独立）
    pub summary_models: Vec<AiModelConfig>,
}

impl Default for AiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            context_messages: default_ai_context_messages(),
            max_context_chars: default_ai_max_context_chars(),
            max_image_bytes: default_ai_max_image_bytes(),
            translation_models: Vec::new(),
            ocr_models: Vec::new(),
            summary_models: Vec::new(),
        }
    }
}

impl From<IncompleteAiConfig> for AiConfig {
    fn from(value: IncompleteAiConfig) -> Self {
        let IncompleteAiConfig {
            enabled,
            context_messages,
            max_context_chars,
            max_image_bytes,
            translation_models,
            ocr_models,
            summary_models,
        } = value;

        Self {
            enabled,
            context_messages,
            max_context_chars,
            max_image_bytes,
            translation_models,
            ocr_models,
            summary_models,
        }
    }
}

impl AiConfig {
    /// 返回可用于翻译/对话的模型（仅保留 `openai_compatible` 类型）
    pub fn translation_models(&self) -> Vec<&AiModelConfig> {
        self.translation_models
            .iter()
            .filter(|model| model.kind == AiModelKind::OpenAiCompatible)
            .collect()
    }

    /// 返回可用于 OCR 的模型（仅保留 `openai_compatible_vision` 类型）
    pub fn ocr_models(&self) -> Vec<&AiModelConfig> {
        self.ocr_models
            .iter()
            .filter(|model| model.kind == AiModelKind::OpenAiCompatibleVision)
            .collect()
    }

    /// 返回可用于线程摘要的模型（仅保留 `openai_compatible` 类型）
    ///
    /// 摘要模型与翻译/OCR 模型列表分开配置，彼此不会互相回退。
    pub fn summary_models(&self) -> Vec<&AiModelConfig> {
        self.summary_models
            .iter()
            .filter(|model| model.kind == AiModelKind::OpenAiCompatible)
            .collect()
    }
}

/// 格式化模型列表摘要；API 密钥只显示是否已设置，绝不输出实际值
fn format_models(models: &[AiModelConfig]) -> String {
    if models.is_empty() {
        return "none".to_owned();
    }

    models
        .iter()
        .map(|model| {
            let api_key = if model.api_key.is_empty() {
                "not set"
            } else {
                "set (redacted)"
            };

            format!(
                "{{id={}, kind={}, base_url={}, model={}, timeout_secs={}, api_key={}}}",
                model.id,
                model.kind.as_str(),
                model.base_url,
                model.model,
                model.timeout_secs,
                api_key
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

impl fmt::Display for AiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "enabled={}, context_messages={}, max_context_chars={}, max_image_bytes={}, translation_models=[{}], ocr_models=[{}], summary_models=[{}]",
            self.enabled,
            self.context_messages,
            self.max_context_chars,
            self.max_image_bytes,
            format_models(&self.translation_models),
            format_models(&self.ocr_models),
            format_models(&self.summary_models),
        )
    }
}

fn default_ai_context_messages() -> usize {
    8
}

fn default_ai_max_context_chars() -> usize {
    6000
}

fn default_ai_max_image_bytes() -> usize {
    8_000_000
}

fn default_ai_timeout_secs() -> u64 {
    60
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use figment::{
        Figment,
        providers::{Format as _, Toml},
    };

    use super::*;

    /// 按 main.rs 的方式从 `[global.ai]` 解析配置
    fn parse_ai(toml: &str) -> AiConfig {
        let incomplete = Figment::new()
            .merge(Toml::string(toml).nested())
            .extract_inner::<IncompleteAiConfig>("ai")
            .expect("AI 配置应当可以解析");
        AiConfig::from(incomplete)
    }

    const FULL_TOML: &str = r#"
[global.ai]
enabled = true
context_messages = 8
max_context_chars = 6000
max_image_bytes = 8000000

[[global.ai.translation_models]]
id = "chat-primary"
kind = "openai_compatible"
base_url = "https://api.example.com/v1"
model = "gpt-4o-mini"
api_key = "sk-secret-test-primary"
timeout_secs = 45

[[global.ai.translation_models]]
id = "chat-backup"
kind = "openai_compatible"
base_url = "https://backup.example.com/v1"
model = "gpt-4o"
api_key = "sk-secret-test-backup"
timeout_secs = 60

[[global.ai.ocr_models]]
id = "ocr-vl"
kind = "openai_compatible_vision"
base_url = "https://vision.example.com/v1"
model = "qwen2-vl"
api_key = "sk-secret-test-ocr"
timeout_secs = 45

[[global.ai.summary_models]]
id = "summary-primary"
kind = "openai_compatible"
base_url = "https://summary.example.com/v1"
model = "gpt-4o-mini-summary"
api_key = "sk-secret-test-summary"
timeout_secs = 30
"#;

    #[test]
    fn parses_full_ai_config() {
        let ai = parse_ai(FULL_TOML);

        assert!(ai.enabled);
        assert_eq!(ai.context_messages, 8);
        assert_eq!(ai.max_context_chars, 6000);
        assert_eq!(ai.max_image_bytes, 8_000_000);

        assert_eq!(ai.translation_models.len(), 2);
        let primary = &ai.translation_models[0];
        assert_eq!(primary.id, "chat-primary");
        assert_eq!(primary.kind, AiModelKind::OpenAiCompatible);
        assert_eq!(primary.kind.as_str(), "openai_compatible");
        assert_eq!(
            primary.base_url,
            Url::from_str("https://api.example.com/v1").unwrap()
        );
        assert_eq!(primary.model, "gpt-4o-mini");
        assert_eq!(primary.api_key, "sk-secret-test-primary");
        assert_eq!(primary.timeout_secs, 45);

        let backup = &ai.translation_models[1];
        assert_eq!(backup.id, "chat-backup");
        assert_eq!(backup.kind, AiModelKind::OpenAiCompatible);
        assert_eq!(
            backup.base_url,
            Url::from_str("https://backup.example.com/v1").unwrap()
        );
        assert_eq!(backup.model, "gpt-4o");
        assert_eq!(backup.api_key, "sk-secret-test-backup");
        assert_eq!(backup.timeout_secs, 60);

        assert_eq!(ai.ocr_models.len(), 1);
        let ocr = &ai.ocr_models[0];
        assert_eq!(ocr.id, "ocr-vl");
        assert_eq!(ocr.kind, AiModelKind::OpenAiCompatibleVision);
        assert_eq!(ocr.kind.as_str(), "openai_compatible_vision");
        assert_eq!(
            ocr.base_url,
            Url::from_str("https://vision.example.com/v1").unwrap()
        );
        assert_eq!(ocr.model, "qwen2-vl");
        assert_eq!(ocr.api_key, "sk-secret-test-ocr");
        assert_eq!(ocr.timeout_secs, 45);

        assert_eq!(ai.summary_models.len(), 1);
        let summary = &ai.summary_models[0];
        assert_eq!(summary.id, "summary-primary");
        assert_eq!(summary.kind, AiModelKind::OpenAiCompatible);
        assert_eq!(
            summary.base_url,
            Url::from_str("https://summary.example.com/v1").unwrap()
        );
        assert_eq!(summary.model, "gpt-4o-mini-summary");
        assert_eq!(summary.api_key, "sk-secret-test-summary");
        assert_eq!(summary.timeout_secs, 30);
    }

    #[test]
    fn parses_minimal_ai_config_with_defaults() {
        let ai = parse_ai(
            r#"
[global.ai]
enabled = true

[[global.ai.translation_models]]
id = "default-model"
kind = "openai_compatible"
base_url = "https://api.example.com/v1"
model = "gpt-4o-mini"
"#,
        );

        assert!(ai.enabled);
        assert_eq!(ai.context_messages, 8);
        assert_eq!(ai.max_context_chars, 6000);
        assert_eq!(ai.max_image_bytes, 8_000_000);

        assert_eq!(ai.translation_models.len(), 1);
        let model = &ai.translation_models[0];
        assert_eq!(model.id, "default-model");
        assert_eq!(model.timeout_secs, 60);
        assert_eq!(model.api_key, "");
        assert!(ai.ocr_models.is_empty());
        assert!(ai.summary_models.is_empty(), "旧配置缺少 summary_models 时应默认为空");
    }

    #[test]
    fn missing_ai_table_uses_defaults() {
        // 镜像 IncompleteConfig 上的 #[serde(default)] 行为：缺少 [global.ai] 时保持关闭与默认值
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(default)]
            ai: IncompleteAiConfig,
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
            .expect("缺少 ai 表时应使用默认值");

        assert!(!wrapper.ai.enabled);
        assert_eq!(wrapper.ai.context_messages, 8);
        assert_eq!(wrapper.ai.max_context_chars, 6000);
        assert_eq!(wrapper.ai.max_image_bytes, 8_000_000);
        assert!(wrapper.ai.translation_models.is_empty());
        assert!(wrapper.ai.ocr_models.is_empty());
        assert!(wrapper.ai.summary_models.is_empty());
    }

    #[test]
    fn defaults_for_incomplete_and_complete_config() {
        let incomplete = IncompleteAiConfig::default();
        assert!(!incomplete.enabled);
        assert_eq!(incomplete.context_messages, 8);
        assert_eq!(incomplete.max_context_chars, 6000);
        assert_eq!(incomplete.max_image_bytes, 8_000_000);
        assert!(incomplete.translation_models.is_empty());
        assert!(incomplete.ocr_models.is_empty());
        assert!(incomplete.summary_models.is_empty());

        let complete = AiConfig::default();
        assert!(!complete.enabled);
        assert_eq!(complete.context_messages, 8);
        assert_eq!(complete.max_context_chars, 6000);
        assert_eq!(complete.max_image_bytes, 8_000_000);
        assert!(complete.translation_models.is_empty());
        assert!(complete.ocr_models.is_empty());
        assert!(complete.summary_models.is_empty());
    }

    #[test]
    fn display_redacts_api_keys() {
        let ai = parse_ai(
            r#"
[global.ai]
enabled = true
context_messages = 12
max_context_chars = 9000
max_image_bytes = 1234567

[[global.ai.translation_models]]
id = "chat-primary"
kind = "openai_compatible"
base_url = "https://api.example.com/v1"
model = "gpt-4o-mini"
api_key = "sk-secret-test-abc"
timeout_secs = 45

[[global.ai.ocr_models]]
id = "ocr-vl"
kind = "openai_compatible_vision"
base_url = "https://vision.example.com/v1"
model = "qwen2-vl"

[[global.ai.summary_models]]
id = "sum-1"
kind = "openai_compatible"
base_url = "https://summary.example.com/v1"
model = "gpt-4o-mini"
api_key = "sk-secret-test-summary-display"
"#,
        );

        let rendered = format!("{ai}");

        assert!(!rendered.contains("sk-secret-test"));
        assert!(rendered.contains("api_key=set (redacted)"));
        assert!(rendered.contains("api_key=not set"));
        assert!(rendered.contains("enabled=true"));
        assert!(rendered.contains("context_messages=12"));
        assert!(rendered.contains("max_context_chars=9000"));
        assert!(rendered.contains("max_image_bytes=1234567"));
        assert!(rendered.contains("id=chat-primary"));
        assert!(rendered.contains("kind=openai_compatible"));
        assert!(rendered.contains("base_url=https://api.example.com/v1"));
        assert!(rendered.contains("model=gpt-4o-mini"));
        assert!(rendered.contains("timeout_secs=45"));
        assert!(rendered.contains("id=ocr-vl"));
        assert!(rendered.contains("kind=openai_compatible_vision"));
        assert!(rendered.contains("base_url=https://vision.example.com/v1"));
        assert!(rendered.contains("model=qwen2-vl"));
        assert!(rendered.contains("timeout_secs=60"));
        assert!(rendered.contains("summary_models=["));
        assert!(rendered.contains("id=sum-1"));
        assert!(rendered.contains("model=gpt-4o-mini"));
        assert!(!rendered.contains("sk-secret-test-summary-display"));
    }

    #[test]
    fn filters_models_by_kind() {
        let ai = parse_ai(
            r#"
[global.ai]
enabled = true

[[global.ai.translation_models]]
id = "chat-ok"
kind = "openai_compatible"
base_url = "https://api.example.com/v1"
model = "gpt-4o-mini"

[[global.ai.translation_models]]
id = "chat-wrong-kind"
kind = "openai_compatible_vision"
base_url = "https://vision.example.com/v1"
model = "qwen2-vl"

[[global.ai.ocr_models]]
id = "ocr-ok"
kind = "openai_compatible_vision"
base_url = "https://vision.example.com/v1"
model = "qwen2-vl"

[[global.ai.ocr_models]]
id = "ocr-wrong-kind"
kind = "openai_compatible"
base_url = "https://api.example.com/v1"
model = "gpt-4o-mini"

[[global.ai.summary_models]]
id = "summary-ok"
kind = "openai_compatible"
base_url = "https://summary.example.com/v1"
model = "gpt-4o-mini-summary"

[[global.ai.summary_models]]
id = "summary-wrong-kind"
kind = "openai_compatible_vision"
base_url = "https://vision.example.com/v1"
model = "qwen2-vl"
"#,
        );

        let translations = ai.translation_models();
        assert_eq!(translations.len(), 1);
        assert_eq!(translations[0].id, "chat-ok");

        let ocr = ai.ocr_models();
        assert_eq!(ocr.len(), 1);
        assert_eq!(ocr[0].id, "ocr-ok");

        let summaries = ai.summary_models();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].id, "summary-ok");

        // 原始列表仍然保留全部条目，过滤只发生在访问方法中
        assert_eq!(ai.translation_models.len(), 2);
        assert_eq!(ai.ocr_models.len(), 2);
        assert_eq!(ai.summary_models.len(), 2);

        // 各功能模型列表彼此独立，不会跨列表回退
        assert!(ai.translation_models().iter().all(|m| m.id != "summary-ok"));
        assert!(ai.ocr_models().iter().all(|m| m.id != "summary-ok"));
        assert!(summaries.iter().all(|m| m.id != "chat-ok" && m.id != "ocr-ok"));
    }

    #[test]
    fn rejects_unknown_model_kind() {
        let result = Figment::new()
            .merge(
                Toml::string(
                    r#"
[global.ai]
enabled = true

[[global.ai.translation_models]]
id = "bad"
kind = "some_unknown_kind"
base_url = "https://api.example.com/v1"
model = "gpt-4o-mini"
"#,
                )
                .nested(),
            )
            .extract_inner::<IncompleteAiConfig>("ai");

        assert!(result.is_err());
    }
}
