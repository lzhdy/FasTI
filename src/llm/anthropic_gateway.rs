//! Anthropic Messages 协议接入配置：请求构造 + 解码器工厂，连接循环复用 [`super::driver`]。
//!
//! 鉴权用 `x-api-key` + 固定 `anthropic-version`（env-key 路径）；OAuth / Claude Code
//! 身份伪装属于外层凭证端口与 compat，不在此处理。

use crate::types::{ErrorCode, ModelError, ModelRequest};

use super::anthropic::{build_request_body, AnthropicCompat, AnthropicStreamTranslator};
use super::driver::{ChatProtocol, HttpChatModel};
use super::thinking::ThinkingCapability;
use super::transport::WireRequest;

/// Anthropic Messages 协议配置。
pub struct AnthropicProtocol {
    pub model: String,
    pub endpoint: String,
    pub api_key: Option<String>,
    /// Anthropic 必填的输出上限；模型能力目录落地前由装配处显式给定。
    pub max_output_tokens: u32,
    pub compat: AnthropicCompat,
    /// 逐模型思考档映射（adaptive effort 优先用它）；`None` 走通用映射。
    pub thinking: Option<ThinkingCapability>,
}

impl AnthropicProtocol {
    pub fn new(
        model: impl Into<String>,
        endpoint: impl Into<String>,
        api_key: Option<String>,
        max_output_tokens: u32,
    ) -> Self {
        Self {
            model: model.into(),
            endpoint: endpoint.into(),
            api_key,
            max_output_tokens,
            compat: AnthropicCompat::default(),
            thinking: None,
        }
    }

    pub fn with_compat(mut self, compat: AnthropicCompat) -> Self {
        self.compat = compat;
        self
    }

    pub fn with_thinking(mut self, thinking: ThinkingCapability) -> Self {
        self.thinking = Some(thinking);
        self
    }
}

impl ChatProtocol for AnthropicProtocol {
    fn model_id(&self) -> Option<&str> {
        Some(&self.model)
    }
    type Decoder = AnthropicStreamTranslator;

    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError> {
        let api_key = self
            .api_key
            .clone()
            .ok_or_else(|| ModelError::new(ErrorCode::Auth, "缺少 Anthropic API key"))?;
        let body = build_request_body(
            &self.model,
            self.max_output_tokens,
            request,
            &self.compat,
            self.thinking.as_ref(),
        )
        .to_string();

        Ok(WireRequest::post(self.endpoint.clone(), body)
            .header("x-api-key", api_key)
            .header("anthropic-version", "2023-06-01"))
    }

    fn decoder(&self) -> Self::Decoder {
        AnthropicStreamTranslator::new()
    }
}

/// Anthropic 线的可运行模型网关：`HttpChatModel<AnthropicProtocol, T>`。
pub type AnthropicModel<T> = HttpChatModel<AnthropicProtocol, T>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Msg;

    #[test]
    fn wire_uses_x_api_key_version_and_max_tokens() {
        let protocol = AnthropicProtocol {
            model: "claude-test".into(),
            endpoint: "http://test/v1/messages".into(),
            api_key: Some("k".into()),
            max_output_tokens: 4096,
            compat: AnthropicCompat::default(),
            thinking: None,
        };
        let req = ModelRequest {
            system: None,
            messages: vec![Msg::User("hi".into())],
            tools: vec![],
            options: Default::default(),
        };

        let wire = protocol.build_wire(&req).expect("应有请求");
        assert_eq!(wire.url, "http://test/v1/messages");
        assert!(wire.body.contains("\"max_tokens\":4096"));
        assert!(wire.body.contains("claude-test"));
        let header = |name: &str| {
            wire.headers
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(header("x-api-key"), Some("k"));
        assert_eq!(header("anthropic-version"), Some("2023-06-01"));
        assert!(header("authorization").is_none());
    }

    #[test]
    fn missing_key_is_sync_error() {
        let protocol = AnthropicProtocol {
            model: "c".into(),
            endpoint: "u".into(),
            api_key: None,
            max_output_tokens: 1024,
            compat: AnthropicCompat::default(),
            thinking: None,
        };
        let req = ModelRequest {
            system: None,
            messages: vec![],
            tools: vec![],
            options: Default::default(),
        };
        assert_eq!(protocol.build_wire(&req).unwrap_err().code, ErrorCode::Auth);
    }
}
