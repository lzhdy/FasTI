//! OpenAI Responses 线网关：请求构造 + 解码器，连接循环复用 [`super::driver`]。
//!
//! 与 [`super::openai_gateway`] 共用同一 SSE HTTP 驱动（Responses 仍是 `text/event-stream`
//! 字节流），只替换请求体、URL 与事件翻译器。

use crate::types::{ModelError, ModelRequest};

use super::driver::{ChatProtocol, HttpChatModel};
use super::openai_responses::{build_request_body, ResponsesCompat, ResponsesTranslator};
use super::thinking::ThinkingCapability;
use super::transport::WireRequest;

/// Responses 协议配置；`endpoint` 为完整 `/responses` URL。
pub struct ResponsesProtocol {
    pub model: String,
    pub endpoint: String,
    pub api_key: Option<String>,
    pub compat: ResponsesCompat,
    /// 该模型的思考档能力表；`None` 时用 Responses 通用保守映射。
    pub thinking: Option<ThinkingCapability>,
}

impl ResponsesProtocol {
    pub fn new(
        model: impl Into<String>,
        endpoint: impl Into<String>,
        api_key: Option<String>,
    ) -> Self {
        Self {
            model: model.into(),
            endpoint: endpoint.into(),
            api_key,
            compat: ResponsesCompat::default(),
            thinking: None,
        }
    }

    pub fn with_compat(mut self, compat: ResponsesCompat) -> Self {
        self.compat = compat;
        self
    }

    pub fn with_thinking(mut self, thinking: ThinkingCapability) -> Self {
        self.thinking = Some(thinking);
        self
    }
}

impl ChatProtocol for ResponsesProtocol {
    fn model_id(&self) -> Option<&str> {
        Some(&self.model)
    }
    type Decoder = ResponsesTranslator;

    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError> {
        let body = build_request_body(&self.model, request, &self.compat, self.thinking.as_ref())
            .to_string();
        let mut wire = WireRequest::post(self.endpoint.clone(), body);
        // key 可缺省：OAuth / 云凭证由外层传输装饰器（如 CodexAuthTransport）注入。
        if let Some(api_key) = &self.api_key {
            wire = wire.bearer(api_key);
        }
        Ok(wire)
    }

    fn decoder(&self) -> Self::Decoder {
        ResponsesTranslator::new().with_model(self.model.clone())
    }
}

/// Responses 线可运行模型：`HttpChatModel<ResponsesProtocol, T>`。
pub type ResponsesModel<T> = HttpChatModel<ResponsesProtocol, T>;
