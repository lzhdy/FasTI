//! 前台模型路由器（pi `Models` / provider 注册表的对应物）。
//!
//! pi 的前台是一张 `providerId -> Provider` 表：`stream(model, ...)` 先按 provider
//! 找到翻译员、统一解析鉴权，再调用具体协议；Agent Loop 只拿到标准事件流，从不直接
//! 见各家翻译器。这里是同一职责的最小 Rust 形态：
//!
//! - 注册表里存已经装配好（协议 + 传输 + 鉴权）的 [`Model`]，按逻辑名 / provider id 查；
//! - [`ModelRouter::stream`] 是 loop 唯一打交道的前台入口，返回的仍是统一 12 事件流；
//! - 通讯录 [`super::catalog::Catalog`] 只描述“有哪些家、什么协议 / env / baseURL”，
//!   运行时由装配代码读它并把具体模型 `insert` 进来；路由器本身不读环境、不联网。
//!
//! 一个网关实例绑定一个具体模型 id（与 pi 每次把 `model` 传给 `stream` 等价：装配时
//! 选定，或由外层在换模型时选另一条注册项）。同一会话内按请求动态切模型等真有需求时，
//! 再在统一请求上加选择键，不提前改稳定的 loop 契约。

use std::collections::HashMap;

use crate::ports::{CancelToken, Model, ModelStream};
use crate::types::{ErrorCode, ModelError, ModelRequest};

/// 逻辑模型名 / provider id → 已装配模型网关的路由表。
pub struct ModelRouter {
    routes: HashMap<String, Box<dyn Model>>,
    default: Option<String>,
}

impl Default for ModelRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl ModelRouter {
    pub fn new() -> Self {
        Self {
            routes: HashMap::new(),
            default: None,
        }
    }

    /// 注册一个模型网关。同名覆盖（换 key / 换端点的重新装配）。
    pub fn insert(&mut self, name: impl Into<String>, model: Box<dyn Model>) -> &mut Self {
        let name = name.into();
        if self.default.is_none() {
            self.default = Some(name.clone());
        }
        self.routes.insert(name, model);
        self
    }

    /// 显式设置默认路由；名字必须已注册，否则返回 `false` 且不改。
    pub fn set_default(&mut self, name: &str) -> bool {
        if self.routes.contains_key(name) {
            self.default = Some(name.to_string());
            true
        } else {
            false
        }
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.routes.keys().map(String::as_str)
    }

    pub fn len(&self) -> usize {
        self.routes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    /// 按名取网关（装配 / 测试需要直接操作具体类型时使用）。
    pub fn get(&self, name: &str) -> Option<&dyn Model> {
        self.routes.get(name).map(Box::as_ref)
    }

    /// 默认网关；未注册任何模型时为 `None`。
    pub fn default_model(&self) -> Option<&dyn Model> {
        self.default.as_deref().and_then(|n| self.get(n))
    }

    /// 前台统一入口：按名路由并发起流。未注册是同步配置错误（不产生半截事件）。
    pub fn stream<'a>(
        &'a self,
        name: &str,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let model = self.get(name).ok_or_else(|| {
            ModelError::new(
                ErrorCode::InvalidRequest,
                format!("未注册的模型路由: {name}"),
            )
        })?;
        model.stream(request, cancel)
    }

    /// 走默认路由的入口；没有默认模型时返回配置错误。
    pub fn stream_default<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let name = self
            .default
            .as_deref()
            .ok_or_else(|| ModelError::new(ErrorCode::InvalidRequest, "模型路由表为空"))?;
        self.stream(name, request, cancel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DoneReason, ModelEvent, Msg};
    use futures_util::{stream, StreamExt};

    /// 不联网的最小 Model：直接吐出 Start + Done。
    struct StubModel;

    impl Model for StubModel {
        fn stream<'a>(
            &'a self,
            _request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            Ok(Box::pin(stream::iter(vec![
                ModelEvent::Start,
                ModelEvent::Done {
                    reason: DoneReason::Stop,
                    usage: None,
                    replay: vec![],
                },
            ])))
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

    #[tokio::test]
    async fn routes_by_name_and_sets_first_as_default() {
        let mut router = ModelRouter::new();
        assert!(router.is_empty());
        router.insert("deepseek", Box::new(StubModel));
        router.insert("claude", Box::new(StubModel));

        assert_eq!(router.len(), 2);
        assert!(router.names().any(|n| n == "deepseek"));
        assert_eq!(router.default.as_deref(), Some("deepseek"));
        assert!(router.set_default("claude"));
        assert_eq!(router.default.as_deref(), Some("claude"));
        assert!(!router.set_default("missing"));

        let req = request();
        let cancel = CancelToken::default();
        let events: Vec<ModelEvent> = router
            .stream("deepseek", &req, &cancel)
            .unwrap()
            .collect()
            .await;
        assert!(matches!(events[0], ModelEvent::Start));
        assert!(matches!(
            events[1],
            ModelEvent::Done {
                reason: DoneReason::Stop,
                ..
            }
        ));

        // 默认入口同样可用。
        let _ = router
            .stream_default(&req, &cancel)
            .unwrap()
            .collect::<Vec<_>>()
            .await;
    }

    #[tokio::test]
    async fn unknown_route_is_sync_config_error() {
        let router = ModelRouter::new();
        let req = request();
        let error = router
            .stream("nope", &req, &CancelToken::default())
            .err()
            .expect("未命中应同步报错");
        assert_eq!(error.code, ErrorCode::InvalidRequest);

        let error = router
            .stream_default(&req, &CancelToken::default())
            .err()
            .expect("空表默认入口应报错");
        assert_eq!(error.code, ErrorCode::InvalidRequest);
    }
}
