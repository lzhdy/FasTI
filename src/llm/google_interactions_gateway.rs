//! Google Interactions 线网关：请求构造 + SSE 解码，复用 [`super::driver`]。

use crate::types::{ModelError, ModelRequest};

use super::driver::{ChatProtocol, HttpChatModel};
use super::google_interactions::{build_request_body, InteractionsTranslator};
use super::thinking::ThinkingCapability;
use super::transport::WireRequest;

/// Interactions 协议配置；`endpoint` 为完整 `.../interactions:createPerUserQuota` URL。
pub struct InteractionsProtocol {
    pub model: String,
    pub endpoint: String,
    /// 静态 token；OAuth / ADC 场景留 `None`，由传输装饰器注入 `Authorization`。
    pub api_key: Option<String>,
    /// 该模型的思考档能力表；`None` 时用 Interactions 默认（最高 xhigh）映射。
    pub thinking: Option<ThinkingCapability>,
}

impl InteractionsProtocol {
    pub fn new(
        model: impl Into<String>,
        endpoint: impl Into<String>,
        api_key: Option<String>,
    ) -> Self {
        Self {
            model: model.into(),
            endpoint: endpoint.into(),
            api_key,
            thinking: None,
        }
    }

    pub fn with_thinking(mut self, thinking: ThinkingCapability) -> Self {
        self.thinking = Some(thinking);
        self
    }
}

impl ChatProtocol for InteractionsProtocol {
    fn model_id(&self) -> Option<&str> {
        Some(&self.model)
    }
    type Decoder = InteractionsTranslator;

    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError> {
        let body = build_request_body(&self.model, request, self.thinking.as_ref()).to_string();
        let mut wire = WireRequest::post(self.endpoint.clone(), body);
        if let Some(key) = &self.api_key {
            wire = wire.bearer(key);
        }
        Ok(wire)
    }

    fn decoder(&self) -> Self::Decoder {
        InteractionsTranslator::new()
    }
}

/// Interactions 可运行模型。
pub type InteractionsModel<T> = HttpChatModel<InteractionsProtocol, T>;
