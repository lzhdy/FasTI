//! OpenAI 兼容协议的接入配置：请求构造 + 解码器工厂，连接循环复用 [`super::driver`]。
//!
//! DeepSeek / xAI / OpenRouter / Groq / Qwen 等二十余家共用这一协议；差异通过
//! [`OpenAiCompat`] 与通讯录 endpoint/key 表达，不在驱动里写厂商分支。

use crate::types::{ModelError, ModelRequest};

use super::driver::{ChatProtocol, HttpChatModel};
use super::openai_compat::{build_request_body, OpenAiCompat, OpenAiStreamTranslator};
use super::thinking::ThinkingCapability;
use super::transport::WireRequest;

/// OpenAI Chat Completions 协议配置。
pub struct OpenAiProtocol {
    pub model: String,
    /// 完整 chat completions URL（含厂商路径前缀），由通讯录 / 外层装配决定。
    pub endpoint: String,
    pub api_key: Option<String>,
    pub compat: OpenAiCompat,
    /// 该模型的思考档能力表；`None` 时用通用四档保守映射。
    pub thinking: Option<ThinkingCapability>,
}

impl OpenAiProtocol {
    pub fn new(
        model: impl Into<String>,
        endpoint: impl Into<String>,
        api_key: Option<String>,
    ) -> Self {
        Self {
            model: model.into(),
            endpoint: endpoint.into(),
            api_key,
            compat: OpenAiCompat::default(),
            thinking: None,
        }
    }

    pub fn with_compat(mut self, compat: OpenAiCompat) -> Self {
        self.compat = compat;
        self
    }

    pub fn with_thinking(mut self, thinking: ThinkingCapability) -> Self {
        self.thinking = Some(thinking);
        self
    }
}

impl ChatProtocol for OpenAiProtocol {
    fn model_id(&self) -> Option<&str> {
        Some(&self.model)
    }
    type Decoder = OpenAiStreamTranslator;

    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError> {
        let api_key = self
            .api_key
            .clone()
            .ok_or_else(|| ModelError::new(crate::types::ErrorCode::Auth, "缺少模型 API key"))?;
        let body = build_request_body(&self.model, request, &self.compat, self.thinking.as_ref())
            .to_string();
        Ok(WireRequest::post(self.endpoint.clone(), body).bearer(&api_key))
    }

    fn decoder(&self) -> Self::Decoder {
        OpenAiStreamTranslator::new()
    }
}

/// OpenAI 兼容线的可运行模型网关：`HttpChatModel<OpenAiProtocol, T>`。
pub type OpenAiModel<T> = HttpChatModel<OpenAiProtocol, T>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::driver::HttpChatModel;
    use crate::llm::transport::{HttpTransport, WireResponse};
    use crate::ports::{CancelToken, Model};
    use crate::types::{DoneReason, ErrorCode, ErrorTerm, ModelError, ModelEvent, Msg};
    use futures_util::{stream, StreamExt};
    use std::cell::RefCell;
    use std::rc::Rc;

    type Bodies = Rc<RefCell<Vec<String>>>;
    type Headers = Rc<RefCell<Vec<Vec<(String, String)>>>>;

    enum Script {
        Response {
            status: u16,
            retry_after_ms: Option<u64>,
            chunks: Vec<Vec<u8>>,
        },
        OverrideResponse {
            status: u16,
            retry: bool,
            chunks: Vec<Vec<u8>>,
        },
        Connect(ModelError),
        PendingConnect,
        PendingResponse,
        PendingErrorBody,
    }

    struct ScriptedTransport {
        scripts: RefCell<Vec<Script>>,
        sent_bodies: Bodies,
        sent_headers: Headers,
    }

    #[async_trait::async_trait(?Send)]
    impl HttpTransport for ScriptedTransport {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            self.sent_bodies.borrow_mut().push(request.body);
            self.sent_headers.borrow_mut().push(request.headers);
            let script = self.scripts.borrow_mut().remove(0);
            match script {
                Script::Connect(error) => Err(error),
                Script::PendingConnect => std::future::pending().await,
                Script::PendingResponse => Ok(WireResponse {
                    status: 200,
                    retry_after_ms: None,
                    retry_override: None,
                    body: Box::pin(stream::pending()),
                }),
                Script::PendingErrorBody => Ok(WireResponse {
                    status: 429,
                    retry_after_ms: None,
                    retry_override: None,
                    body: Box::pin(stream::pending()),
                }),
                Script::Response {
                    status,
                    retry_after_ms,
                    chunks,
                } => Ok(WireResponse {
                    status,
                    retry_after_ms,
                    retry_override: None,
                    body: Box::pin(stream::iter(chunks.into_iter().map(Ok))),
                }),
                Script::OverrideResponse {
                    status,
                    retry,
                    chunks,
                } => Ok(WireResponse {
                    status,
                    retry_after_ms: None,
                    retry_override: Some(retry),
                    body: Box::pin(stream::iter(chunks.into_iter().map(Ok))),
                }),
            }
        }
    }

    fn request() -> ModelRequest {
        ModelRequest {
            system: None,
            messages: vec![Msg::User("你好".into())],
            tools: vec![],
            options: Default::default(),
        }
    }

    fn model_with(
        scripts: Vec<Script>,
        api_key: Option<&str>,
    ) -> (OpenAiModel<ScriptedTransport>, Bodies, Headers) {
        let bodies = Rc::new(RefCell::new(Vec::new()));
        let headers = Rc::new(RefCell::new(Vec::new()));
        let transport = ScriptedTransport {
            scripts: RefCell::new(scripts),
            sent_bodies: bodies.clone(),
            sent_headers: headers.clone(),
        };
        let model = HttpChatModel::new(
            OpenAiProtocol::new(
                "test-model",
                "http://test/v1/chat/completions",
                api_key.map(str::to_string),
            ),
            transport,
        );
        (model, bodies, headers)
    }

    async fn collect(model: &OpenAiModel<ScriptedTransport>) -> Vec<ModelEvent> {
        let req = request();
        let cancel = CancelToken::default();
        let mut stream = model.stream(&req, &cancel).expect("应有流");
        let mut events = Vec::new();
        while let Some(event) = futures_util::StreamExt::next(&mut stream).await {
            events.push(event);
        }
        events
    }

    fn sse_text_response() -> Vec<u8> {
        "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\n\
          data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
          data: [DONE]\n"
            .as_bytes()
            .to_vec()
    }

    #[tokio::test]
    async fn fragmented_bytes_still_assemble_full_reply() {
        let full = sse_text_response();
        let chunks: Vec<Vec<u8>> = full.chunks(2).map(<[u8]>::to_vec).collect();
        let (model, bodies, headers) = model_with(
            vec![Script::Response {
                status: 200,
                retry_after_ms: None,
                chunks,
            }],
            Some("k"),
        );

        let events = collect(&model).await;

        assert!(matches!(events[0], ModelEvent::Start));
        assert!(events
            .iter()
            .any(|e| matches!(e, ModelEvent::TextEnd { content, .. } if content == "你好")));
        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::Done {
                reason: DoneReason::Stop,
                ..
            }
        )));
        assert_eq!(bodies.borrow().len(), 1);
        assert!(bodies.borrow()[0].contains("你好"));
        let auth = headers
            .borrow()
            .last()
            .unwrap()
            .iter()
            .find(|(k, _)| k == "authorization")
            .map(|(_, v)| v.clone());
        assert_eq!(auth.as_deref(), Some("Bearer k"));
    }

    #[tokio::test]
    async fn cancel_wakes_pending_network_phases() {
        let cases = [
            ("connect", Script::PendingConnect, false),
            ("response body", Script::PendingResponse, true),
            ("error body", Script::PendingErrorBody, false),
        ];
        for (pending_name, pending, expects_start) in cases {
            let (model, _, _) = model_with(vec![pending], Some("k"));
            let request = request();
            let cancel = CancelToken::default();
            let mut stream = model.stream(&request, &cancel).expect("应有流");

            if expects_start {
                let start = stream.next().await.expect("应有 Start");
                assert!(matches!(start, ModelEvent::Start));
            }

            let next = stream.next();
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                let cancel_later = async {
                    tokio::task::yield_now().await;
                    cancel.cancel();
                };
                let (event, ()) = tokio::join!(next, cancel_later);
                event
            })
            .await
            .unwrap_or_else(|_| panic!("{pending_name} 等待期间取消应及时唤醒"));

            assert!(
                matches!(
                    outcome,
                    Some(ModelEvent::Error {
                        term: ErrorTerm::Aborted,
                        error: ModelError {
                            code: ErrorCode::Aborted,
                            ..
                        }
                    })
                ),
                "{pending_name} 应返回 Aborted，实际 {outcome:?}"
            );
        }
    }

    #[tokio::test]
    async fn http_429_before_start_is_retryable_error_with_retry_after() {
        let (model, _, _) = model_with(
            vec![Script::Response {
                status: 429,
                retry_after_ms: Some(30_000),
                chunks: vec![],
            }],
            Some("k"),
        );
        let events = collect(&model).await;
        assert_eq!(events.len(), 1);
        match &events[0] {
            ModelEvent::Error { term, error } => {
                assert_eq!(*term, ErrorTerm::Error);
                assert_eq!(error.code, ErrorCode::RateLimit);
                assert_eq!(error.retry_after_ms, Some(30_000));
            }
            other => panic!("期望 Error，实际 {other:?}"),
        }
    }

    #[tokio::test]
    async fn http_429_insufficient_quota_is_non_retryable() {
        let (model, _, _) = model_with(
            vec![Script::Response {
                status: 429,
                retry_after_ms: Some(30_000),
                chunks: vec![
                    br#"{"error":{"code":"insufficient_quota","message":"quota"}}"#.to_vec(),
                ],
            }],
            Some("k"),
        );
        let events = collect(&model).await;
        let Some(ModelEvent::Error { error, .. }) = events.first() else {
            panic!("期望 HTTP 错误事件");
        };
        assert_eq!(error.code, ErrorCode::Quota);
        assert!(!error.code.retryable());
        assert_eq!(error.retry_after_ms, Some(30_000));
    }

    #[tokio::test]
    async fn x_should_retry_false_overrides_retryable_status() {
        let (model, _, _) = model_with(
            vec![Script::OverrideResponse {
                status: 500,
                retry: false,
                chunks: vec![],
            }],
            Some("k"),
        );
        let events = collect(&model).await;
        let Some(ModelEvent::Error { error, .. }) = events.first() else {
            panic!("期望 HTTP 500 错误事件");
        };
        assert_eq!(error.code, ErrorCode::Server);
        assert!(error.code.retryable());
        assert_eq!(error.retry_override, Some(false));
        assert!(!error.should_retry());

        let mut retry = crate::recovery::BoundedRetry::default();
        assert_eq!(
            crate::recovery::RecoveryPolicy::recover(&mut retry, error, 0),
            crate::recovery::RecoveryAction::GiveUp
        );
    }

    #[tokio::test]
    async fn x_should_retry_true_overrides_non_retryable_status() {
        let (model, _, _) = model_with(
            vec![Script::OverrideResponse {
                status: 400,
                retry: true,
                chunks: vec![],
            }],
            Some("k"),
        );
        let events = collect(&model).await;
        let Some(ModelEvent::Error { error, .. }) = events.first() else {
            panic!("期望 HTTP 400 错误事件");
        };
        assert_eq!(error.code, ErrorCode::InvalidRequest);
        assert!(!error.code.retryable());
        assert_eq!(error.retry_override, Some(true));
        assert!(error.should_retry());

        let mut retry = crate::recovery::BoundedRetry::default();
        assert!(matches!(
            crate::recovery::RecoveryPolicy::recover(&mut retry, error, 0),
            crate::recovery::RecoveryAction::Retry { attempt: 1, .. }
        ));

        let aborted =
            ModelError::new(ErrorCode::Aborted, "用户取消").with_retry_override(Some(true));
        assert!(!aborted.should_retry());
    }

    #[tokio::test]
    async fn transport_connect_error_becomes_pre_start_error() {
        let (model, _, _) = model_with(
            vec![Script::Connect(ModelError::new(
                ErrorCode::Timeout,
                "连接超时",
            ))],
            Some("k"),
        );
        let events = collect(&model).await;
        assert!(matches!(
            events.first(),
            Some(ModelEvent::Error {
                error: ModelError {
                    code: ErrorCode::Timeout,
                    ..
                },
                ..
            })
        ));
    }

    #[tokio::test]
    async fn missing_key_is_sync_config_error() {
        let (model, _, _) = model_with(vec![], None);
        let req = request();
        let error = model
            .stream(&req, &CancelToken::default())
            .err()
            .expect("缺 key 应同步 Err");
        assert_eq!(error.code, ErrorCode::Auth);
    }

    #[tokio::test]
    async fn cancel_between_chunks_emits_aborted_terminal() {
        let frame = b"data: {\"choices\":[{\"delta\":{\"content\":\"A\"}}]}\n\n".to_vec();
        let (model, _, _) = model_with(
            vec![Script::Response {
                status: 200,
                retry_after_ms: None,
                chunks: vec![frame, b"data: [DONE]\n".to_vec()],
            }],
            Some("k"),
        );

        let req = request();
        let cancel = CancelToken::default();
        let mut stream = model.stream(&req, &cancel).expect("流");

        assert!(matches!(
            futures_util::StreamExt::next(&mut stream).await,
            Some(ModelEvent::Start)
        ));
        let mut saw_delta = false;
        while let Some(event) = futures_util::StreamExt::next(&mut stream).await {
            if matches!(event, ModelEvent::TextDelta { .. }) {
                cancel.cancel();
                saw_delta = true;
                break;
            }
        }
        assert!(saw_delta);

        match futures_util::StreamExt::next(&mut stream).await {
            Some(ModelEvent::Error { term, error }) => {
                assert_eq!(term, ErrorTerm::Aborted);
                assert_eq!(error.code, ErrorCode::Aborted);
            }
            other => panic!("期望取消错误终态，实际 {other:?}"),
        }
    }
}
