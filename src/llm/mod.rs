//! AI 适配层（问题 006）：内核统一请求与各家模型协议之间的翻译、流式聚合与重试。
//!
//! 分层纪律：
//! - 只依赖 [`crate::types`] / [`crate::ports`]，不反向依赖 agent 循环；
//! - 通讯录 [`catalog`] 只描述“哪家、哪个协议、什么凭证 / 端点”，不含请求逻辑；
//! - 协议翻译员（如 [`openai_compat`]）负责请求 JSON 与统一 [`crate::types::ModelEvent`]
//!   之间的纯翻译；[`sse`] 负责传输编码分帧；[`transport`] 是 HTTP 字节端口；
//! - [`openai_gateway`] 把上述件组装成实现 [`crate::ports::Model`] 的网关；
//! - 重试 / 退避决策在 [`crate::recovery`]，网关与传输都不私自重发。

pub mod anthropic;
pub mod anthropic_gateway;
pub mod assembler;
pub mod auth;
pub mod aws_auth;
pub mod azure;
pub mod bedrock;
pub mod bedrock_gateway;
pub mod catalog;
pub mod codex;
pub mod copilot;
pub mod driver;
pub mod factory;
pub mod family_overrides;
pub mod google;
pub mod google_gateway;
pub mod google_interactions;
pub mod google_interactions_gateway;
pub mod mistral;
pub mod mistral_gateway;
pub mod model_capabilities;
pub mod multimodal;
pub mod oauth;
pub mod openai_compat;
pub mod openai_gateway;
pub mod openai_responses;
pub mod openai_responses_gateway;
pub mod reqwest_transport;
pub mod router;
pub mod sampling;
pub mod sse;
pub mod thinking;
pub mod transport;

pub use anthropic::{AnthropicCompat, AnthropicStreamTranslator};
pub use anthropic_gateway::AnthropicModel;
pub use assembler::Assembler;
pub use auth::{
    AccessTokenProvider, BearerAuthTransport, GoogleAdcTokens, StaticBearer, CLOUD_PLATFORM_SCOPE,
};
pub use aws_auth::{
    sign_wire, AwsCredential, AwsCredentialProvider, DefaultChainCredentials, SigV4Transport,
    StaticAwsCredentialProvider,
};
pub use azure::{
    azure_resource_base, normalize_azure_base, with_api_version, AzureKeyTransport,
    DEFAULT_AZURE_API_VERSION,
};
pub use bedrock::{
    bearer_token, build_request_body as build_bedrock_request_body, converse_stream_url,
    region_from_host, region_from_model_arn, resolve_region, runtime_endpoint,
    static_credentials_from_env, BedrockCompat, BedrockReasoning, BedrockTranslator,
};
pub use bedrock_gateway::{BedrockModel, BedrockProtocol};
pub use catalog::{Catalog, Protocol, ProviderInfo};
pub use codex::{
    apply_codex_ws_headers, codex_url, codex_ws_create_frame, codex_ws_url, extract_account_id,
    CodexAuthTransport, CODEX_BETA_HEADER, CODEX_WS_BETA_HEADER, DEFAULT_CODEX_BASE_URL,
};
pub use copilot::{
    api_base_from_copilot_token, copilot_token_url, github_login_domain, initiator_from_body,
    CopilotTokenProvider, CopilotTransport, GITHUB_COPILOT_CLIENT_ID, GITHUB_COPILOT_SCOPE,
};
pub use driver::{ChatProtocol, FrameDecoder, HttpChatModel};
pub use factory::{build_static, join_url, StaticBuild};
pub use google::{
    uses_google_thinking_level, GoogleCompat, GoogleStreamTranslator, GoogleThinkingMode,
};
pub use google_gateway::{
    normalize_vertex_api_key, resolve_vertex_location, resolve_vertex_project, GoogleModel,
    GoogleProtocol, VertexAuth, VertexModel, VertexProtocol,
};
pub use google_interactions::{
    build_request_body as build_interactions_request_body,
    thinking_level as interactions_thinking_level, InteractionsTranslator,
};
pub use google_interactions_gateway::{InteractionsModel, InteractionsProtocol};
pub use mistral::{MistralCompat, MistralReasoningMode, MistralStreamTranslator};
pub use mistral_gateway::{MistralModel, MistralProtocol};
pub use model_capabilities::{
    lookup as lookup_model_capability, max_output_tokens as model_max_output_tokens,
    thinking_capability as model_thinking_capability, ModelCapability,
};
pub use oauth::{
    complete_device_flow, now_unix_secs, poll_device_token, refresh_access_token,
    request_device_code, DeviceCode, DeviceFlowResult, JsonFileTokenStore, MemoryTokenStore,
    OAuthEndpoints, OAuthTokens, PollPace, RefreshingTokenProvider, StoredTokens, TokenPoll,
    TokenStore,
};
pub use openai_compat::{OpenAiCompat, OpenAiStreamTranslator};
pub use openai_gateway::OpenAiModel;
pub use openai_responses::{ResponsesCompat, ResponsesTranslator};
pub use openai_responses_gateway::{ResponsesModel, ResponsesProtocol};
pub use reqwest_transport::ReqwestTransport;
pub use router::ModelRouter;
pub use thinking::{wire_name, Slot, ThinkingCapability, ORDER as THINKING_ORDER};
pub use transport::{HttpTransport, StaticHeadersTransport, WireRequest, WireResponse};
