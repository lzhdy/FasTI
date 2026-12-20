//! 模型厂商通讯录（pi `providers/` 注册表的 Rust 对应）。
//!
//! 这里只有“按名字找到翻译员与连接信息”的目录事实：厂商 id、显示名、baseURL、
//! 密钥环境变量、使用哪个线协议、鉴权大类。模型能力 / 价格 / 上下文窗口是 pi
//! `models.generated.ts` 那样的独立生成物，后续由模型目录数据灌入，不与连接配置混写。
//!
//! 数据由 `scripts/extract_pi_providers.py` 从 pi 快照机械提取到
//! `data/pi-providers.json`，可重跑、可审计；动态端点（Azure 部署、云区域等）
//! `base_url` 允许为空，由对应凭证 / 端点适配器在运行时解析，不在目录里猜。

use serde::Deserialize;

/// 一家 provider 的连接目录条目。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ProviderInfo {
    pub id: String,
    pub name: Option<String>,
    pub base_url: Option<String>,
    /// 密钥环境变量候选（按顺序）；空表示不是静态 env-key 鉴权。
    #[serde(default)]
    pub env: Vec<String>,
    /// 线协议标识（提取自 pi 的 `xxxApi()`）；多协议 provider 或内联定制 api 为 `None`。
    pub api: Option<String>,
    /// 一家 provider 支持的全部线协议（pi 的 `api: { 名称: 实现 }` map）。
    /// 单协议时与 [`Self::api`] 一致；空表示没有可静态装配的对话协议。
    #[serde(default)]
    pub apis: Vec<String>,
    /// 鉴权大类：`env_api_key` / `oauth` / `bedrock` / `vertex` / `cloudflare`。
    pub auth_kind: String,
    pub source: String,
}

/// 线协议翻译员种类。少数几种协议覆盖几十家 provider。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    OpenAiCompletions,
    OpenAiResponses,
    OpenAiCodexResponses,
    AnthropicMessages,
    GoogleGenerativeAi,
    GoogleVertex,
    GoogleInteractions,
    BedrockConverseStream,
    MistralConversations,
    CloudflareStreams,
    /// 内联定制 / 暂未归类；不臆造成已有协议。
    Custom,
}

impl Protocol {
    pub fn from_api(api: Option<&str>) -> Self {
        match api {
            Some("openAICompletions") => Self::OpenAiCompletions,
            Some("openAIResponses") => Self::OpenAiResponses,
            Some("openAICodexResponses") => Self::OpenAiCodexResponses,
            Some("anthropicMessages") => Self::AnthropicMessages,
            Some("googleGenerativeAI") => Self::GoogleGenerativeAi,
            Some("googleVertex") => Self::GoogleVertex,
            Some("googleInteractions") => Self::GoogleInteractions,
            Some("bedrockConverseStream") => Self::BedrockConverseStream,
            Some("mistralConversations") => Self::MistralConversations,
            Some("cloudflareStreams") => Self::CloudflareStreams,
            _ => Self::Custom,
        }
    }
}

impl ProviderInfo {
    /// 该 provider 支持的全部线协议（去重，保持通讯录顺序）。
    ///
    /// pi 允许一家挂多个协议、由具体模型选择；装配具体模型时应从这里选定一个，
    /// 多义时不能由通讯录替模型猜。纯分类器 / 特殊绑定可能返回空。
    pub fn protocols(&self) -> Vec<Protocol> {
        let raw: Vec<&str> = if !self.apis.is_empty() {
            self.apis.iter().map(String::as_str).collect()
        } else {
            self.api.iter().map(String::as_str).collect()
        };
        let mut out = Vec::new();
        for name in raw {
            let protocol = Protocol::from_api(Some(name));
            if !out.contains(&protocol) {
                out.push(protocol);
            }
        }
        out
    }

    /// 唯一协议便捷方法：恰好一个协议时返回它；多义或无协议返回 [`Protocol::Custom`]。
    /// 需要区分“多协议”与“未知/非对话协议”时用 [`Self::protocols`]。
    pub fn protocol(&self) -> Protocol {
        match self.protocols().as_slice() {
            [only] => *only,
            _ => Protocol::Custom,
        }
    }

    /// 按通讯录记录的密钥环境变量顺序，取第一个非空值。
    ///
    /// 只做确定性的 env 查找；OAuth / 云凭证（bedrock/vertex）`env` 为空，
    /// 由对应鉴权适配器（ADC / 默认凭证链 / SigV4）负责，不在这里造假 key。
    pub fn resolve_api_key(&self, get_env: impl Fn(&str) -> Option<String>) -> Option<String> {
        self.env
            .iter()
            .filter_map(|name| get_env(name))
            .find(|value| !value.trim().is_empty())
    }
}

/// 只读通讯录。
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    providers: Vec<ProviderInfo>,
}

impl Catalog {
    /// 从提取脚本生成的 JSON 文本加载。
    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        Ok(Self {
            providers: serde_json::from_str(json)?,
        })
    }

    /// 编译期内置的 pi 快照目录。
    pub fn builtin() -> Self {
        Self::from_json(include_str!("../../data/pi-providers.json"))
            .expect("内置 provider 目录 JSON 必须合法")
    }

    pub fn all(&self) -> &[ProviderInfo] {
        &self.providers
    }

    pub fn get(&self, id: &str) -> Option<&ProviderInfo> {
        self.providers.iter().find(|p| p.id == id)
    }

    /// 使用指定线协议的全部 provider（多协议 provider 命中任一即计入）。
    pub fn by_protocol(&self, protocol: Protocol) -> Vec<&ProviderInfo> {
        self.providers
            .iter()
            .filter(|p| p.protocols().contains(&protocol))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_catalog_has_all_pi_providers() {
        let catalog = Catalog::builtin();
        assert_eq!(catalog.all().len(), 43, "与 pi builtinProviders() 数量一致");

        let deepseek = catalog.get("deepseek").expect("deepseek 在目录中");
        assert_eq!(
            deepseek.base_url.as_deref(),
            Some("https://api.deepseek.com")
        );
        assert_eq!(deepseek.env, vec!["DEEPSEEK_API_KEY"]);
        assert_eq!(deepseek.protocol(), Protocol::OpenAiCompletions);

        // OpenAI 兼容是最大的一族，DeepSeek/xAI 之外的多数标准厂商都在这里。
        assert!(catalog.by_protocol(Protocol::OpenAiCompletions).len() >= 20);
    }

    #[test]
    fn special_cloud_providers_are_labeled_not_faked() {
        let catalog = Catalog::builtin();
        let bedrock = catalog.get("amazon-bedrock").unwrap();
        assert_eq!(bedrock.auth_kind, "bedrock");
        // 区域端点 / 凭证由专门适配器解析，目录不提供假 URL 与 env key。
        assert!(bedrock.env.is_empty());
    }

    #[test]
    fn multi_protocol_providers_expose_full_set() {
        let catalog = Catalog::builtin();

        // fireworks 在 pi 里同时挂 anthropic-messages 与 openai-completions。
        let fireworks = catalog.get("fireworks").unwrap();
        assert_eq!(
            fireworks.protocols(),
            vec![Protocol::AnthropicMessages, Protocol::OpenAiCompletions]
        );
        // 多义时单一 protocol() 不替具体模型猜，归为 Custom 占位。
        assert_eq!(fireworks.protocol(), Protocol::Custom);
        assert!(catalog
            .by_protocol(Protocol::OpenAiCompletions)
            .iter()
            .any(|p| p.id == "fireworks"));
        assert!(catalog
            .by_protocol(Protocol::AnthropicMessages)
            .iter()
            .any(|p| p.id == "fireworks"));

        // typesafe 只有 System One 分类器，没有对话流协议，不硬塞。
        let typesafe = catalog.get("typesafe").unwrap();
        assert!(typesafe.protocols().is_empty());

        // openrouter 的 baseURL 在 pi 里是文件级常量，提取器需解析而非留空。
        let openrouter = catalog.get("openrouter").unwrap();
        assert_eq!(
            openrouter.base_url.as_deref(),
            Some("https://openrouter.ai/api/v1")
        );
        assert!(openrouter
            .protocols()
            .contains(&Protocol::OpenAiCompletions));
    }

    #[test]
    fn resolves_first_non_empty_env_key_in_order() {
        let catalog = Catalog::builtin();
        let deepseek = catalog.get("deepseek").unwrap();

        // 第一个候选命中。
        let key = deepseek.resolve_api_key(|name| match name {
            "DEEPSEEK_API_KEY" => Some("sk-real".into()),
            _ => None,
        });
        assert_eq!(key.as_deref(), Some("sk-real"));

        // 空白值视为未配置；全部缺失返回 None（不造假）。
        let key = deepseek.resolve_api_key(|_| Some("   ".into()));
        assert_eq!(key, None);
        let key = deepseek.resolve_api_key(|_| None);
        assert_eq!(key, None);
    }

    #[test]
    fn multi_env_candidate_skips_blank_and_missing_in_order() {
        let catalog = Catalog::builtin();
        // qwen-token-plan 有 team / individual 两个候选，按 env 数组优先级取值。
        let provider = catalog.get("qwen-token-plan").unwrap();
        assert_eq!(
            provider.env,
            vec!["QWEN_TOKEN_PLAN_TEAM_API_KEY", "QWEN_TOKEN_PLAN_API_KEY"]
        );

        // 两个候选都有值时取第一个（team 优先），不被第二个抢先。
        let key = provider.resolve_api_key(|name| match name {
            "QWEN_TOKEN_PLAN_TEAM_API_KEY" => Some("team-key".into()),
            "QWEN_TOKEN_PLAN_API_KEY" => Some("individual-key".into()),
            _ => None,
        });
        assert_eq!(key.as_deref(), Some("team-key"));

        // 第一个候选缺失（环境未设）时跳到第二个。
        let key = provider.resolve_api_key(|name| match name {
            "QWEN_TOKEN_PLAN_API_KEY" => Some("individual-key".into()),
            _ => None,
        });
        assert_eq!(key.as_deref(), Some("individual-key"));

        // 第一个候选是空白时视同未配置，同样跳过到第二个。
        let key = provider.resolve_api_key(|name| match name {
            "QWEN_TOKEN_PLAN_TEAM_API_KEY" => Some("   ".into()),
            "QWEN_TOKEN_PLAN_API_KEY" => Some("individual-key".into()),
            _ => None,
        });
        assert_eq!(key.as_deref(), Some("individual-key"));
    }
}
