//! Mistral 接入配置：请求构造 + 解码器工厂，连接循环复用 [`super::driver`]。
//!
//! 鉴权为 `Authorization: Bearer`；endpoint 由通讯录 `base_url` 拼 `v1/chat/completions`。
//! 响应头等待超时、组合取消信号属于真实传输实现（`HttpTransport`）的职责，不进解码器。

use crate::types::{ErrorCode, ModelError, ModelRequest};

use super::driver::{ChatProtocol, HttpChatModel};
use super::mistral::{build_request_body, MistralCompat, MistralStreamTranslator};
use super::transport::WireRequest;

/// Mistral Conversations 协议配置。
pub struct MistralProtocol {
    pub model: String,
    pub endpoint: String,
    pub api_key: Option<String>,
    pub compat: MistralCompat,
}

impl MistralProtocol {
    /// `base_url` 形如 `https://api.mistral.ai`（尾部斜杠可有可无）。
    pub fn from_base(
        model: impl Into<String>,
        base_url: impl AsRef<str>,
        api_key: Option<String>,
        compat: MistralCompat,
    ) -> Self {
        let base = base_url.as_ref().trim_end_matches('/');
        Self {
            model: model.into(),
            endpoint: format!("{base}/v1/chat/completions"),
            api_key,
            compat,
        }
    }
}

impl ChatProtocol for MistralProtocol {
    fn model_id(&self) -> Option<&str> {
        Some(&self.model)
    }
    type Decoder = MistralStreamTranslator;

    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError> {
        let api_key = self
            .api_key
            .clone()
            .ok_or_else(|| ModelError::new(ErrorCode::Auth, "缺少 Mistral API key"))?;
        // 会话缓存键待请求级会话标识进入 ModelRequest 后接入；当前不随机生成。
        let body = build_request_body(&self.model, request, &self.compat, None).to_string();
        Ok(WireRequest::post(self.endpoint.clone(), body).bearer(&api_key))
    }

    fn decoder(&self) -> Self::Decoder {
        MistralStreamTranslator::new()
    }
}

/// Mistral 线的可运行模型网关：`HttpChatModel<MistralProtocol, T>`。
pub type MistralModel<T> = HttpChatModel<MistralProtocol, T>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Msg;

    #[test]
    fn endpoint_joins_base_and_bearer_header() {
        let protocol = MistralProtocol::from_base(
            "mistral-large",
            "https://api.mistral.ai/",
            Some("k".into()),
            MistralCompat::default(),
        );
        assert_eq!(
            protocol.endpoint,
            "https://api.mistral.ai/v1/chat/completions"
        );

        let req = ModelRequest {
            system: None,
            messages: vec![Msg::User("hi".into())],
            tools: vec![],
            options: Default::default(),
        };
        let wire = protocol.build_wire(&req).expect("应有请求");
        assert_eq!(
            wire.headers
                .iter()
                .find(|(k, _)| k == "authorization")
                .map(|(_, v)| v.as_str()),
            Some("Bearer k")
        );
        assert!(wire.body.contains("mistral-large"));
    }

    #[test]
    fn missing_key_is_sync_error() {
        let protocol =
            MistralProtocol::from_base("m", "https://api.mistral.ai", None, Default::default());
        let req = ModelRequest {
            system: None,
            messages: vec![],
            tools: vec![],
            options: Default::default(),
        };
        assert_eq!(protocol.build_wire(&req).unwrap_err().code, ErrorCode::Auth);
    }
}
