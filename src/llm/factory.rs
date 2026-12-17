//! 前台装配根：把“通讯录条目 + 模型 id + 凭证 + 传输”拼成可注册的 [`Model`]。
//!
//! 这是 pi 各 `providers/*.ts` 里 `createProvider({ baseUrl, auth, api })` 的对应物：
//! - 线协议 / baseURL / env 候选来自 [`Catalog`](super::catalog::Catalog)（机械提取自 pi，可审计）；
//! - 密钥由调用方给定（[`ProviderInfo::resolve_api_key`] 是 env 便利来源；OAuth / 云令牌
//!   由外层或 [`super::auth`] / [`super::aws_auth`] 提供）；
//! - 传输 `T` 可注入：生产用 [`super::ReqwestTransport`]，测试用脚本 / 录制传输。
//!
//! 云厂商（Bedrock SigV4、Vertex ADC）会改变传输装饰器类型，不走本函数，直接：
//! ```ignore
//! let http = ReqwestTransport::new()?;
//! let signed = SigV4Transport::bedrock(http, creds, region);
//! let model = BedrockModel::new(protocol, signed);
//! ```
//!
//! 模型能力（Anthropic 必填的 `max_output_tokens`、思考 / 缓存 compat）在 pi 来自
//! `models.generated.ts`；该目录尚未转换，因此这里由 [`StaticBuild`] 显式传入，
//! 不全局写死一个冒充 pi 精确值的上限。

use crate::ports::Model;
use crate::types::{ErrorCode, ModelError};

use super::anthropic_gateway::AnthropicProtocol;
use super::catalog::{Protocol, ProviderInfo};
use super::driver::HttpChatModel;
use super::family_overrides::{
    deepseek_thinking_toggle, native_reasoning_effort, requires_reasoning_content,
    REASONING_CONTENT_FIELD,
};
use super::google_gateway::GoogleProtocol;
use super::google_interactions_gateway::InteractionsProtocol;
use super::mistral_gateway::MistralProtocol;
use super::openai_compat::OpenAiCompat;
use super::openai_gateway::OpenAiProtocol;
use super::openai_responses_gateway::ResponsesProtocol;
use super::transport::HttpTransport;

/// 拼接 baseURL 与 SDK 风格路径：去掉 base 尾部 `/` 与 path 头部 `/` 后用单个 `/` 连接。
pub fn join_url(base: &str, path: &str) -> String {
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    )
}

/// 静态 API key 协议族（OpenAI 兼容 / Anthropic / Mistral / Google AI Studio）的装配参数。
pub struct StaticBuild<'a> {
    /// 通讯录条目（决定线协议与默认 baseURL）。
    pub provider: &'a ProviderInfo,
    /// 模型 id（放进请求体 / 路径）。
    pub model: &'a str,
    /// 显式密钥；为 None 时可先用 [`ProviderInfo::resolve_api_key`] 从 env 取。
    pub api_key: Option<String>,
    /// baseURL 覆盖（代理 / 私有部署）；为 None 用通讯录 base_url。按“根地址”处理，
    /// 版本路径由各协议规则补（与官方 SDK 一致）。
    pub base_url: Option<String>,
    /// Anthropic messages 必填的输出上限；其它协议忽略。
    pub max_output_tokens: Option<u32>,
    /// 显式线协议；一家 provider 挂多协议（pi 的 api map）时必须按目标模型指定。
    pub protocol: Option<Protocol>,
}

impl<'a> StaticBuild<'a> {
    pub fn new(provider: &'a ProviderInfo, model: &'a str) -> Self {
        Self {
            provider,
            model,
            api_key: None,
            base_url: None,
            max_output_tokens: None,
            protocol: None,
        }
    }

    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    pub fn max_output_tokens(mut self, n: u32) -> Self {
        self.max_output_tokens = Some(n);
        self
    }

    /// 按目标模型显式选择线协议（多协议 provider：fireworks/openrouter/copilot 等）。
    pub fn protocol(mut self, protocol: Protocol) -> Self {
        self.protocol = Some(protocol);
        self
    }
}

/// 按通讯录协议装配一个静态 key 模型，类型擦除为 [`Box<dyn Model>`] 供路由表注册。
///
/// 尚未实现的协议（Codex Responses、Google Interactions、Cloudflare、内联定制）
/// 与需要云签名 / ADC 的 Vertex / Bedrock 在这里返回明确错误，而不是悄悄套错协议。
pub fn build_static<T>(cfg: StaticBuild<'_>, transport: T) -> Result<Box<dyn Model>, ModelError>
where
    T: HttpTransport + 'static,
{
    let key = cfg.api_key.ok_or_else(|| {
        ModelError::new(
            ErrorCode::Auth,
            format!("provider {} 缺少 API key", cfg.provider.id),
        )
    })?;

    let base = cfg
        .base_url
        .as_deref()
        .or(cfg.provider.base_url.as_deref())
        .ok_or_else(|| {
            ModelError::new(
                ErrorCode::InvalidRequest,
                format!(
                    "provider {} 缺少 baseURL（动态端点需显式覆盖）",
                    cfg.provider.id
                ),
            )
        })?;

    let model = cfg.model;

    // 选定线协议：显式覆盖 > 唯一协议 > 多义/缺失报错。通讯录不替具体模型猜协议。
    let known = cfg.provider.protocols();
    let protocol = match cfg.protocol {
        Some(selected) => {
            if !known.is_empty() && !known.contains(&selected) {
                return Err(ModelError::new(
                    ErrorCode::InvalidRequest,
                    format!(
                        "provider {} 的通讯录协议集 {:?} 不含显式指定的 {selected:?}",
                        cfg.provider.id, known
                    ),
                ));
            }
            selected
        }
        None => match known.as_slice() {
            [only] => *only,
            [] => {
                return Err(ModelError::new(
                    ErrorCode::InvalidRequest,
                    format!(
                        "provider {} 没有可静态装配的对话协议（可能是分类器或特殊绑定）",
                        cfg.provider.id
                    ),
                ));
            }
            many => {
                return Err(ModelError::new(
                    ErrorCode::InvalidRequest,
                    format!(
                        "provider {} 按模型支持多协议 {many:?}，请用 StaticBuild::protocol(..) 指定",
                        cfg.provider.id
                    ),
                ));
            }
        },
    };

    let built: Box<dyn Model> = match protocol {
        Protocol::OpenAiCompletions => {
            let endpoint = join_url(base, "chat/completions");
            let mc = super::model_capabilities::lookup(&cfg.provider.id, model);
            // DeepSeek / Kimi K3 要求历史 assistant 消息带 reasoning_content；
            // 空串兜底仅对能力表标记为推理模型的当前模型开启（pi model.reasoning）。
            let reasoning_family = requires_reasoning_content(&cfg.provider.id, model, Some(base));
            let compat = OpenAiCompat {
                request_reasoning_effort: native_reasoning_effort(&cfg.provider.id, model),
                reasoning_replay_field: reasoning_family
                    .then(|| REASONING_CONTENT_FIELD.to_string()),
                fill_empty_reasoning_field: reasoning_family
                    && mc.as_ref().is_some_and(|m| m.reasoning),
                deepseek_thinking_toggle: deepseek_thinking_toggle(&cfg.provider.id, model),
                ..OpenAiCompat::default()
            };
            let mut protocol = OpenAiProtocol::new(model, endpoint, Some(key)).with_compat(compat);
            if let Some(cap) = mc.and_then(super::model_capabilities::thinking_capability) {
                protocol = protocol.with_thinking(cap);
            }
            Box::new(HttpChatModel::new(protocol, transport))
        }
        Protocol::OpenAiResponses => {
            let endpoint = join_url(base, "responses");
            let mut protocol = ResponsesProtocol::new(model, endpoint, Some(key));
            let mc = super::model_capabilities::lookup(&cfg.provider.id, model);

            // 缓存/推理 compat：
            // - 有缓存写入定价的模型启用显式缓存模式（pi cacheWrite>0）；
            // - 长保留在显式模型上走 30m options，否则官方 OpenAI 线按 pi 默认支持 24h；
            // - reasoning 字段仅对能力表标记为推理的模型发送。
            let explicit_cache = mc.as_ref().is_some_and(|m| m.supports_explicit_cache);
            let long_retention = explicit_cache || cfg.provider.id == "openai";
            protocol = protocol.with_compat(super::openai_responses::ResponsesCompat {
                request_reasoning: mc.as_ref().is_some_and(|m| m.reasoning),
                supports_long_cache_retention: long_retention,
                supports_explicit_prompt_cache_mode: explicit_cache,
            });

            if let Some(cap) = mc.and_then(super::model_capabilities::thinking_capability) {
                protocol = protocol.with_thinking(cap);
            }
            Box::new(HttpChatModel::new(protocol, transport))
        }
        Protocol::AnthropicMessages => {
            // 显式参数优先；否则查嵌入的模型能力表；都没有才要求调用方指定。
            let catalog_max = super::model_capabilities::max_output_tokens(&cfg.provider.id, model)
                .and_then(|n| u32::try_from(n).ok());
            let max_tokens = cfg.max_output_tokens.or(catalog_max).ok_or_else(|| {
                ModelError::new(
                    ErrorCode::InvalidRequest,
                    "Anthropic 装配需要 max_output_tokens：能力表未命中该模型，请显式传入",
                )
            })?;
            let endpoint = join_url(base, "v1/messages");
            // 能力表声明支持 1h 显式 TTL 时才开长缓存，否则用默认 5 分钟（不臆造）。
            let supports_1h_ttl = super::model_capabilities::lookup(&cfg.provider.id, model)
                .and_then(|m| m.cache.as_ref())
                .map(|c| c.explicit_ttl.iter().any(|ttl| ttl == "1h"))
                .unwrap_or(false);
            let mut protocol = AnthropicProtocol::new(model, endpoint, Some(key), max_tokens)
                .with_compat(super::anthropic::AnthropicCompat {
                    supports_long_cache_ttl: supports_1h_ttl,
                    // pi families/anthropic 按模型 id 判定的 adaptive 家族。
                    force_adaptive_thinking: super::family_overrides::anthropic_force_adaptive(
                        model,
                    ),
                    // 能力表尚未给温度支持标志；None 按 pi 默认支持，思考开启时仍由门控抑制。
                    supports_temperature: None,
                });
            // effort 逐档映射仍由能力表提供；adaptive/budget 形态由上面的家族开关决定。
            if let Some(cap) = super::model_capabilities::lookup(&cfg.provider.id, model)
                .and_then(super::model_capabilities::thinking_capability)
            {
                protocol = protocol.with_thinking(cap);
            }
            Box::new(HttpChatModel::new(protocol, transport))
        }
        Protocol::MistralConversations => Box::new(HttpChatModel::new(
            MistralProtocol::from_base(model, base, Some(key), Default::default()),
            transport,
        )),
        Protocol::GoogleGenerativeAi => Box::new(HttpChatModel::new(
            GoogleProtocol::from_base(model, base, Some(key), Default::default()),
            transport,
        )),
        Protocol::GoogleInteractions => {
            let endpoint = join_url(base, "interactions:createPerUserQuota");
            let mut protocol = InteractionsProtocol::new(model, endpoint, Some(key));
            if let Some(cap) = super::model_capabilities::lookup(&cfg.provider.id, model)
                .and_then(super::model_capabilities::thinking_capability)
            {
                protocol = protocol.with_thinking(cap);
            }
            Box::new(HttpChatModel::new(protocol, transport))
        }
        other => {
            return Err(ModelError::new(
                ErrorCode::InvalidRequest,
                format!(
                    "协议 {other:?} 不能用静态 key 通用装配：云协议请用专门鉴权装饰器，\
                     其余协议尚未实现"
                ),
            ));
        }
    };

    Ok(built)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::catalog::Catalog;
    use crate::llm::router::ModelRouter;
    use crate::llm::transport::{HttpTransport, WireRequest, WireResponse};
    use crate::ports::CancelToken;
    use crate::types::{ModelEvent, ModelRequest, Msg};
    use futures_util::{stream, StreamExt};
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn join_url_trims_slashes() {
        assert_eq!(
            join_url("https://api.deepseek.com/", "chat/completions"),
            "https://api.deepseek.com/chat/completions"
        );
        assert_eq!(
            join_url("https://h/openai/v1", "/chat/completions"),
            "https://h/openai/v1/chat/completions"
        );
    }

    struct RecTransport {
        url: Rc<RefCell<Option<String>>>,
        auth: Rc<RefCell<Option<String>>>,
        body: Vec<u8>,
    }

    #[async_trait::async_trait(?Send)]
    impl HttpTransport for RecTransport {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            *self.url.borrow_mut() = Some(request.url.clone());
            *self.auth.borrow_mut() = request
                .headers
                .iter()
                .find(|(k, _)| k == "authorization")
                .map(|(_, v)| v.clone());
            Ok(WireResponse {
                status: 200,
                retry_after_ms: None,
                retry_forbidden: false,
                body: Box::pin(stream::iter(vec![Ok(self.body.clone())])),
            })
        }
    }

    fn request() -> ModelRequest {
        ModelRequest {
            system: None,
            messages: vec![Msg::User("hi".into())],
            tools: vec![],
            options: Default::default(),
        }
    }

    fn openai_sse() -> Vec<u8> {
        b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n\
          data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
          data: [DONE]\n"
            .to_vec()
    }

    #[tokio::test]
    async fn builds_deepseek_from_catalog_env_and_routes() {
        let catalog = Catalog::builtin();
        let provider = catalog.get("deepseek").unwrap();
        let key = provider
            .resolve_api_key(|n| (n == "DEEPSEEK_API_KEY").then(|| "sk-x".into()))
            .unwrap();

        let url = Rc::new(RefCell::new(None));
        let auth = Rc::new(RefCell::new(None));
        let transport = RecTransport {
            url: url.clone(),
            auth: auth.clone(),
            body: openai_sse(),
        };

        let model = build_static(
            StaticBuild::new(provider, "deepseek-chat").api_key(key),
            transport,
        )
        .unwrap();

        let mut router = ModelRouter::new();
        router.insert("deepseek", model);

        let req = request();
        let events: Vec<ModelEvent> = router
            .stream("deepseek", &req, &CancelToken::default())
            .unwrap()
            .collect()
            .await;

        assert!(events
            .iter()
            .any(|e| matches!(e, ModelEvent::TextEnd { content, .. } if content == "ok")));
        assert_eq!(
            url.borrow().as_deref(),
            Some("https://api.deepseek.com/chat/completions")
        );
        assert_eq!(auth.borrow().as_deref(), Some("Bearer sk-x"));
    }

    #[tokio::test]
    async fn builds_openai_responses_against_responses_path() {
        let catalog = Catalog::builtin();
        let provider = catalog.get("openai").unwrap();

        let url = Rc::new(RefCell::new(None));
        let auth = Rc::new(RefCell::new(None));
        let sse = b"data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"hi\"}\n\n\
data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"hi\"}]}}\n\n\
data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}\n\n"
            .to_vec();
        let transport = RecTransport {
            url: url.clone(),
            auth: auth.clone(),
            body: sse,
        };

        let model = build_static(
            StaticBuild::new(provider, "gpt").api_key("sk-oai"),
            transport,
        )
        .unwrap();

        let req = request();
        let events: Vec<ModelEvent> = model
            .stream(&req, &CancelToken::default())
            .unwrap()
            .collect()
            .await;

        assert!(events
            .iter()
            .any(|e| matches!(e, ModelEvent::TextEnd { content, .. } if content == "hi")));
        assert!(events.iter().any(|e| matches!(e, ModelEvent::Done { .. })));
        assert_eq!(
            url.borrow().as_deref(),
            Some("https://api.openai.com/v1/responses")
        );
        assert_eq!(auth.borrow().as_deref(), Some("Bearer sk-oai"));
    }

    #[test]
    fn anthropic_requires_max_tokens_and_uses_v1_messages() {
        let catalog = Catalog::builtin();
        let provider = catalog.get("anthropic").unwrap();

        let err = build_static(
            StaticBuild::new(provider, "claude").api_key("k"),
            NoopTransport,
        )
        .err()
        .unwrap();
        assert_eq!(err.code, ErrorCode::InvalidRequest);

        // 给了上限即可构造（不发请求）；URL 规则由 join_url 单测与协议测试覆盖。
        let model = build_static(
            StaticBuild::new(provider, "claude")
                .api_key("k")
                .max_output_tokens(1024),
            NoopTransport,
        );
        assert!(model.is_ok());
    }

    #[test]
    fn anthropic_max_tokens_fall_back_to_capability_table() {
        let catalog = Catalog::builtin();
        let provider = catalog.get("anthropic").unwrap();

        // 命中嵌入能力表的模型：无需显式 max_output_tokens 也能装配。
        let model = build_static(
            StaticBuild::new(provider, "claude-fable-5").api_key("k"),
            NoopTransport,
        );
        assert!(model.is_ok(), "能力表兜底应允许装配");

        // 表中没有的模型名仍要求显式传入，不猜数值。
        let err = build_static(
            StaticBuild::new(provider, "claude-dated-unknown-0000").api_key("k"),
            NoopTransport,
        )
        .err()
        .unwrap();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
    }

    #[test]
    fn responses_protocol_builds_against_responses_endpoint() {
        let catalog = Catalog::builtin();
        // openai 目录当前是 openAIResponses。
        let provider = catalog.get("openai").unwrap();
        let model = build_static(
            StaticBuild::new(provider, "gpt").api_key("k"),
            NoopTransport,
        );
        assert!(model.is_ok(), "Responses 协议应可装配");
    }

    #[test]
    fn codex_responses_is_not_silently_routed() {
        // Codex Responses 有独立鉴权 / 传输形态，未实现前必须显式报错而非套普通 Responses。
        let provider = ProviderInfo {
            id: "openai-codex".into(),
            name: None,
            base_url: Some("https://chatgpt.com/backend-api".into()),
            env: vec![],
            api: Some("openAICodexResponses".into()),
            apis: vec!["openAICodexResponses".into()],
            auth_kind: "oauth".into(),
            source: "test".into(),
        };
        let err = build_static(
            StaticBuild::new(&provider, "gpt").api_key("k"),
            NoopTransport,
        )
        .err()
        .unwrap();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
    }

    #[test]
    fn multi_protocol_provider_requires_explicit_choice() {
        let catalog = Catalog::builtin();
        let fireworks = catalog.get("fireworks").unwrap();

        // 不指定协议：多义报错，不替模型猜。
        let ambiguous = build_static(StaticBuild::new(fireworks, "m").api_key("k"), NoopTransport);
        assert_eq!(ambiguous.err().unwrap().code, ErrorCode::InvalidRequest);

        // 显式选 OpenAI 兼容协议即可装配（base_url 通讯录已带）。
        let ok = build_static(
            StaticBuild::new(fireworks, "m")
                .api_key("k")
                .protocol(Protocol::OpenAiCompletions),
            NoopTransport,
        );
        assert!(ok.is_ok());

        // 指定通讯录不支持的协议：报错而不是静默套线。
        let mismatch = build_static(
            StaticBuild::new(fireworks, "m")
                .api_key("k")
                .protocol(Protocol::BedrockConverseStream),
            NoopTransport,
        );
        assert_eq!(mismatch.err().unwrap().code, ErrorCode::InvalidRequest);
    }

    struct NoopTransport;

    #[async_trait::async_trait(?Send)]
    impl HttpTransport for NoopTransport {
        async fn send(&self, _: WireRequest) -> Result<WireResponse, ModelError> {
            unreachable!("构造测试不发请求")
        }
    }
}
