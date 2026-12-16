//! pi `catalog/families` 手写修正的最小可消费子集。
//!
//! 通用能力表（[`super::model_capabilities`]）来自 models.dev；厂商家族按模型 id 做的
//! 兼容修正没有结构化数据源，由 `data/pi-family-overrides.json` 从 pi 源逐字收录当前翻译器
//! 已能消费的部分。未接线的家族规则在该 JSON 的 `not_wired_families` 中如实登记，
//! 不在代码里假装生效。

use std::sync::OnceLock;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct OverridesFile {
    anthropic: AnthropicFamily,
}

#[derive(Debug, Deserialize)]
struct AnthropicFamily {
    force_adaptive: AdaptiveRule,
}

#[derive(Debug, Deserialize, Default)]
struct AdaptiveRule {
    /// 模型 id（小写）包含任一片段即命中。
    #[serde(default)]
    any_contains: Vec<String>,
    /// 每一组内的所有片段都出现才命中（用于表达带前后缀的正则，如 OpenRouter latest 别名）。
    #[serde(default)]
    all_contains: Vec<Vec<String>>,
}

static RAW: &str = include_str!("../../data/pi-family-overrides.json");
static OVERRIDES: OnceLock<OverridesFile> = OnceLock::new();

fn overrides() -> &'static OverridesFile {
    OVERRIDES.get_or_init(|| {
        serde_json::from_str(RAW).expect("pi-family-overrides.json 必须是合法 JSON")
    })
}

/// pi `applyClaudeFamilyRules` 中 `forceAdaptiveThinking` 的模型判定
/// （`catalog/families/anthropic.ts`）。命中的 Claude 家族走 adaptive effort 而非 budget。
///
/// 匹配是大小写不敏感的子串匹配（pi `idIncludesAny` 语义），因此带日期、vendor 前缀或
/// 托管路径（如 Bedrock/OpenRouter）的模型 id 仍可命中。
pub fn anthropic_force_adaptive(model: &str) -> bool {
    let id = model.to_ascii_lowercase();
    let rule = &overrides().anthropic.force_adaptive;

    rule.any_contains
        .iter()
        .any(|fragment| id.contains(&fragment.to_ascii_lowercase()))
        || rule.all_contains.iter().any(|parts| {
            parts
                .iter()
                .all(|part| id.contains(&part.to_ascii_lowercase()))
        })
}

/// pi `isKimiK3FamilyId`（`catalog/families/kimi.ts`）：
/// `^kimi-k3(?:\.\d+)?(?:-|$)`，如 `kimi-k3`、`kimi-k3.1`、`kimi-k3.1-pro`。
/// 开头锚定，因此 `kimi-k30` 不算 K3。
pub fn is_kimi_k3_family(model: &str) -> bool {
    let id = model.to_ascii_lowercase();
    let Some(rest) = id.strip_prefix("kimi-k3") else {
        return false;
    };
    // 可选的 `.数字` 点版本段。
    let rest = if let Some(tail) = rest.strip_prefix('.') {
        let digits = tail.chars().take_while(|c| c.is_ascii_digit()).count();
        if digits == 0 {
            return false;
        }
        &tail[digits..]
    } else {
        rest
    };
    // 之后必须是结尾或 `-` 后缀（预览 / highspeed 等）。
    rest.is_empty() || rest.starts_with('-')
}

/// pi `detectCompat` 的 `isDeepSeek`（`api/openai-completions.ts`）：
/// provider id 为 `deepseek`，或 baseURL 主机含 `deepseek.com`。
pub fn is_deepseek_family(provider: &str, base_url: Option<&str>) -> bool {
    if provider.eq_ignore_ascii_case("deepseek") {
        return true;
    }
    base_url
        .map(|u| u.to_ascii_lowercase().contains("deepseek.com"))
        .unwrap_or(false)
}

/// Chat Completions 线上要求 assistant 历史携带 `reasoning_content` 的家族
/// （pi `requiresReasoningContentOnAssistantMessages`）：DeepSeek 全系，以及
/// Kimi K3（普通 K2 不强制，故不在此列）。
///
/// 仅决定“是否回传思考字段”；对没有思考文本的推理模型补空串，还要由装配层结合
/// 能力表的 `reasoning` 标志（pi 的 `model.reasoning`）决定，见 factory。
pub fn requires_reasoning_content(provider: &str, model: &str, base_url: Option<&str>) -> bool {
    is_deepseek_family(provider, base_url) || is_kimi_k3_family(model)
}

/// 上述家族在 Chat Completions 线上使用的思考回放字段名。
pub const REASONING_CONTENT_FIELD: &str = "reasoning_content";

/// 是否通过通用 `reasoning_effort` 字段发送思考档（pi `supportsReasoningEffort`
/// 与 DeepSeek V4 的 `NATIVE_EFFORT_PROVIDERS`）。
///
/// 已确认来源：
/// - Kimi K3 全系：pi `KIMI_K3_OPENAI_COMPAT.supportsReasoningEffort = true`
///   （`thinkingFormat = "openai"`），不限托管商；
/// - DeepSeek V4 经 `openrouter` / `opencode`：pi `NATIVE_EFFORT_PROVIDERS`，
///   这些宿主接受原生 effort 而非 DeepSeek 自己的思考开关。
///
/// 刻意不含 DeepSeek 官方、Azure、Qwen Token Plan：它们在 pi 中是
/// `thinkingFormat = "deepseek"` 或有独立档位/请求形态，不套通用字段。
/// 其余聚合商的完整排除名单尚未逐条移植，默认不发，避免向不支持的端点塞字段。
pub fn native_reasoning_effort(provider: &str, model: &str) -> bool {
    let p = provider.to_ascii_lowercase();
    is_kimi_k3_family(model) || matches!(p.as_str(), "openrouter" | "opencode")
}

/// DeepSeek 原生 `thinking` 开关（pi `thinkingFormat: "deepseek"`）的适用范围。
///
/// pi 只对 `deepseek-v4*` 且非 Qwen Token Plan、非 native-effort 聚合源
/// （openrouter/opencode 走通用 `reasoning_effort`）合并该 compat；Azure 仍用
/// deepseek 请求形态。老 `deepseek-reasoner` 由模型名决定思考，不发此对象。
pub fn deepseek_thinking_toggle(provider: &str, model: &str) -> bool {
    let p = provider.to_ascii_lowercase();
    let m = model.to_ascii_lowercase();
    let qwen_format = p.starts_with("qwen-token-plan");
    let native_effort_host = matches!(p.as_str(), "openrouter" | "opencode");
    m.contains("deepseek-v4") && !qwen_format && !native_effort_host
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_family_fragments_match_dated_and_prefixed_ids() {
        assert!(anthropic_force_adaptive("claude-fable-5"));
        assert!(anthropic_force_adaptive("claude-opus-4-7-20260201"));
        assert!(anthropic_force_adaptive("anthropic.claude-sonnet-5-v1:0"));
        assert!(anthropic_force_adaptive("~anthropic/claude-opus-latest"));
    }

    #[test]
    fn older_or_other_families_do_not_match() {
        // opus-4-5 不在 adaptive 列表（4-6 起）。
        assert!(!anthropic_force_adaptive("claude-opus-4-5-20251101"));
        assert!(!anthropic_force_adaptive("gpt-5"));
        assert!(!anthropic_force_adaptive("deepseek-v4"));
    }

    #[test]
    fn deepseek_detection_uses_provider_or_host() {
        assert!(is_deepseek_family("deepseek", None));
        assert!(is_deepseek_family(
            "some-gateway",
            Some("https://api.deepseek.com/v1")
        ));
        assert!(!is_deepseek_family(
            "openrouter",
            Some("https://openrouter.ai/api")
        ));
    }

    #[test]
    fn kimi_k3_anchored_id_rules() {
        for id in [
            "kimi-k3",
            "kimi-k3.1",
            "kimi-k3.1-pro",
            "kimi-k3.1-pro-highspeed",
            "Kimi-K3-0901",
        ] {
            assert!(is_kimi_k3_family(id), "{id} 应判为 K3");
        }
        for id in ["kimi-k2", "kimi-k30", "moonshot-kimi-k3", "kimi-k3x"] {
            assert!(!is_kimi_k3_family(id), "{id} 不应判为 K3");
        }
    }

    #[test]
    fn reasoning_content_required_for_deepseek_and_k3_only() {
        assert!(requires_reasoning_content(
            "deepseek",
            "deepseek-chat",
            None
        ));
        assert!(requires_reasoning_content("fireworks", "kimi-k3-pro", None));
        // K2 与其它家不强制。
        assert!(!requires_reasoning_content(
            "moonshot",
            "kimi-k2-0905",
            None
        ));
        assert!(!requires_reasoning_content("openai", "gpt-5", None));
    }

    #[test]
    fn native_reasoning_effort_sources_follow_pi() {
        // K3 不限托管商；K2 不发通用 effort。
        assert!(native_reasoning_effort("moonshot", "kimi-k3"));
        assert!(native_reasoning_effort("fireworks", "kimi-k3.1-pro"));
        assert!(!native_reasoning_effort("moonshot", "kimi-k2.6"));

        // DeepSeek V4 仅 native-effort 聚合源走通用字段。
        assert!(native_reasoning_effort("openrouter", "deepseek-v4-pro"));
        assert!(native_reasoning_effort("opencode", "deepseek-v4-flash"));
        assert!(!native_reasoning_effort("deepseek", "deepseek-v4-pro"));
        assert!(!native_reasoning_effort("azure", "deepseek-v4-pro"));
        assert!(!native_reasoning_effort(
            "qwen-token-plan",
            "deepseek-v4-pro"
        ));
    }

    #[test]
    fn deepseek_thinking_toggle_scope_follows_pi() {
        assert!(deepseek_thinking_toggle("deepseek", "deepseek-v4-pro"));
        assert!(deepseek_thinking_toggle("azure", "deepseek-v4-flash"));
        assert!(!deepseek_thinking_toggle("openrouter", "deepseek-v4-pro"));
        assert!(!deepseek_thinking_toggle("opencode", "deepseek-v4-flash"));
        assert!(!deepseek_thinking_toggle(
            "qwen-token-plan-cn",
            "deepseek-v4-pro"
        ));
        assert!(!deepseek_thinking_toggle("deepseek", "deepseek-reasoner"));
        assert!(!deepseek_thinking_toggle("deepseek", "deepseek-chat"));
    }
}
