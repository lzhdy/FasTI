//! 逐模型能力表（由 `scripts/extract_model_capabilities.py` 从 models.dev v2 生成）。
//!
//! 与 [`super::catalog`] 的分工：catalog 是“怎么连上这家”（baseURL/协议/鉴权），
//! 本模块是“这个模型支持什么”（思考档、输出上限、缓存 TTL、工具）。数据在编译期嵌入，
//! 运行时无 IO、无网络；刷新数据靠重跑生成脚本，不手工改 JSON。
//!
//! 匹配是**精确 id**（允许去掉 `provider/` 前缀）。不做“看起来像某版本”的模糊前缀匹配——
//! 选错模型的输出上限或思考档比查不到更危险；查不到时由调用方走协议保守默认或显式参数。

use std::collections::HashMap;
use std::sync::OnceLock;

use serde::Deserialize;

use super::thinking::{wire_name, ThinkingCapability};
use crate::types::ThinkingLevel;

const RAW: &str = include_str!("../../data/model-capabilities.json");

#[derive(Debug, Deserialize)]
struct Root {
    providers: HashMap<String, Provider>,
}

#[derive(Debug, Deserialize)]
struct Provider {
    models: HashMap<String, ModelCapability>,
}

/// 单个模型的能力子集（字段与生成脚本一一对应，缺省即可选）。
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ModelCapability {
    pub tools: bool,
    pub reasoning: bool,
    #[serde(default)]
    pub effort: Vec<String>,
    #[serde(default)]
    pub supports_reasoning_off: bool,
    #[serde(default)]
    pub max_output_tokens: Option<u64>,
    #[serde(default)]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub cache: Option<CacheCapability>,
    /// 是否有正的缓存写入定价（pi `cost.cacheWrite > 0`）；OpenAI Responses 据此启用
    /// 显式缓存模式 `prompt_cache_options`。
    #[serde(default)]
    pub supports_explicit_cache: bool,
}

/// 缓存能力：隐式自动缓存或显式断点 TTL。
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct CacheCapability {
    #[serde(default)]
    pub implicit: bool,
    #[serde(default)]
    pub explicit_ttl: Vec<String>,
}

static TABLE: OnceLock<Root> = OnceLock::new();

fn table() -> &'static Root {
    TABLE
        .get_or_init(|| serde_json::from_str(RAW).expect("model-capabilities.json 必须是合法 JSON"))
}

/// 去掉 `provider/` 形式的实验室前缀（如 `anthropic/claude-x` → `claude-x`）。
fn strip_provider_prefix(model: &str) -> &str {
    model.rsplit('/').next().unwrap_or(model)
}

/// 精确查询某 provider 下的模型能力；依次尝试原始 id、去前缀 id。
pub fn lookup(provider: &str, model: &str) -> Option<&'static ModelCapability> {
    let models = &table().providers.get(provider)?.models;
    if let Some(m) = models.get(model) {
        return Some(m);
    }
    let stripped = strip_provider_prefix(model);
    models.get(stripped)
}

/// 把数据驱动的 effort 列表翻译成统一思考能力表。
///
/// - 不支持推理：[`ThinkingCapability::none`]；
/// - `effort` 非空：它是权威枚举，列出的档发同名线值，未列出的思考档显式不支持
///   （对齐 pi `getEffortThinkingLevelMap`）；`off` 在本仓恒可表达（不发思考参数）；
/// - `effort` 为空但 `reasoning=true`：源数据不足，返回 `None`，由调用方回退到具体协议的
///   保守上限（如 Responses 到 high、Interactions 到 xhigh），不臆造逐档开关。
pub fn thinking_capability(cap: &ModelCapability) -> Option<ThinkingCapability> {
    if !cap.reasoning {
        return Some(ThinkingCapability::none());
    }
    if cap.effort.is_empty() {
        return None;
    }

    let mut thinking = ThinkingCapability::reasoning();
    for level in [
        ThinkingLevel::Minimal,
        ThinkingLevel::Low,
        ThinkingLevel::Medium,
        ThinkingLevel::High,
        ThinkingLevel::XHigh,
        ThinkingLevel::Max,
    ] {
        let name = wire_name(level);
        if cap.effort.iter().any(|v| v == name) {
            thinking = thinking.map(level, name);
        } else {
            thinking = thinking.deny(level);
        }
    }
    Some(thinking)
}

/// 便捷取模型最大输出 token（Anthropic 等必须显式给 max_tokens 的协议用）。
pub fn max_output_tokens(provider: &str, model: &str) -> Option<u64> {
    lookup(provider, model).and_then(|m| m.max_output_tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_table_loads_and_has_core_providers() {
        let root = table();
        assert!(root.providers.contains_key("openai"));
        assert!(root.providers.contains_key("anthropic"));
        assert!(root.providers.contains_key("deepseek"));
    }

    #[test]
    fn exact_and_prefixed_lookup() {
        let m = lookup("anthropic", "claude-fable-5").expect("anthropic 模型应存在");
        assert!(m.max_output_tokens >= Some(100_000));
        assert!(m.effort.contains(&"xhigh".to_string()));

        let prefixed = lookup("anthropic", "anthropic/claude-fable-5");
        assert_eq!(prefixed, Some(m));
    }

    #[test]
    fn unknown_is_none_not_guessed() {
        assert!(lookup("anthropic", "claude-does-not-exist-999").is_none());
        assert!(lookup("no-such-provider", "x").is_none());
    }

    #[test]
    fn deepseek_gap_clamps_up_to_high() {
        // deepseek effort=[low,high,max]：medium 未列出=不支持，按先向上找命中 high。
        let m = lookup("deepseek", "deepseek-flash").unwrap();
        let cap = thinking_capability(m).expect("effort 非空应生成精确表");
        assert_eq!(cap.clamp(ThinkingLevel::Medium), ThinkingLevel::High);
        assert_eq!(cap.clamp(ThinkingLevel::Max), ThinkingLevel::Max);
        assert_eq!(
            cap.resolve_wire(ThinkingLevel::High).as_deref(),
            Some("high")
        );
    }

    #[test]
    fn non_reasoning_model_only_off() {
        let m = lookup("openai", "gpt-4.1").unwrap();
        let cap = thinking_capability(m).unwrap();
        assert_eq!(cap.clamp(ThinkingLevel::High), ThinkingLevel::Off);
    }

    #[test]
    fn empty_effort_falls_back_to_none() {
        // reasoning=true 但源未给 effort 枚举：不编造档位表。
        let m = lookup("openai", "chat-latest").unwrap();
        assert!(m.reasoning);
        assert_eq!(thinking_capability(m), None);
    }

    #[test]
    fn cache_ttl_parsed() {
        let m = lookup("anthropic", "claude-fable-5").unwrap();
        let cache = m.cache.as_ref().unwrap();
        assert!(cache.explicit_ttl.contains(&"1h".to_string()));
    }
}
