//! Azure OpenAI 连接装饰：端点归一、`api-key` 头与 `api-version` 查询参数。
//!
//! Azure 的线事件与 OpenAI Responses / Chat Completions 完全一致（pi 也是用
//! `azureStreams(openAIResponsesApi())` 包装，复用同一翻译器），差异只在连接层：
//! - 每家资源一个 host：`https://{resource}.openai.azure.com/openai/v1`；
//! - 鉴权用 `api-key: {key}` 头，而不是 `Authorization: Bearer`；
//! - 每个请求带 `api-version`（pi 快照默认 `"v1"`）；
//! - 请求体 `model` 字段填 deployment 名（调用方作为 model 传入）。
//!
//! 本模块是传输装饰器，包在任意 [`HttpTransport`] 外、协议网关内：网关照常生成
//! Bearer 占位头，这里在发出前改写成 Azure 形态。Azure AD / Entra token 鉴权则走
//! [`super::auth::BearerAuthTransport`]，不用本装饰器的静态 key。

use async_trait::async_trait;

use crate::types::ModelError;

use super::transport::{upsert_header, HttpTransport, WireRequest, WireResponse};

/// pi `DEFAULT_AZURE_API_VERSION`。
pub const DEFAULT_AZURE_API_VERSION: &str = "v1";

/// 由资源名拼默认 v1 根地址。
pub fn azure_resource_base(resource_name: &str) -> String {
    format!(
        "https://{}.openai.azure.com/openai/v1",
        resource_name.trim().trim_end_matches('/')
    )
}

/// 归一 Azure baseURL（对应 pi `normalizeAzureBaseUrl`）：
/// Azure 官方 host 上，空路径 / `/openai` / 误填的 `/openai/v1/responses` 都补成
/// `/openai/v1`；自定义网关 host 只去尾斜杠，不擅自改路径。
pub fn normalize_azure_base(input: &str) -> String {
    let trimmed = input.trim().trim_end_matches('/');
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return trimmed.to_string();
    };

    // 去掉 query / fragment，只留 authority + path。
    let rest = rest.split(['?', '#']).next().unwrap_or(rest);
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].trim_end_matches('/')),
        None => (rest, ""),
    };
    let host = authority
        .rsplit('@')
        .next()
        .unwrap_or(authority)
        .split(':')
        .next()
        .unwrap_or("");

    let is_azure_host = host.ends_with(".openai.azure.com")
        || host.ends_with(".cognitiveservices.azure.com")
        || host.ends_with(".ai.azure.com");

    if is_azure_host && matches!(path, "" | "/openai" | "/openai/v1/responses") {
        format!("{scheme}://{authority}/openai/v1")
    } else {
        format!("{scheme}://{authority}{path}")
    }
}

/// 追加 `api-version` 查询参数；已显式携带时不覆盖。
pub fn with_api_version(url: &str, api_version: &str) -> String {
    if url.contains("api-version=") {
        return url.to_string();
    }
    let sep = if url.contains('?') { '&' } else { '?' };
    format!("{url}{sep}api-version={api_version}")
}

/// 把标准 OpenAI 形态请求改写成 Azure 形态后转发的传输装饰器。
pub struct AzureKeyTransport<T> {
    inner: T,
    api_key: String,
    api_version: String,
}

impl<T> AzureKeyTransport<T> {
    /// 用默认 `v1` api-version 包装内层传输。
    pub fn new(inner: T, api_key: impl Into<String>) -> Self {
        Self::with_version(inner, api_key, DEFAULT_AZURE_API_VERSION)
    }

    /// 指定 api-version（如日期版 `2024-10-21`）。
    pub fn with_version(
        inner: T,
        api_key: impl Into<String>,
        api_version: impl Into<String>,
    ) -> Self {
        Self {
            inner,
            api_key: api_key.into(),
            api_version: api_version.into(),
        }
    }
}

#[async_trait(?Send)]
impl<T: HttpTransport> HttpTransport for AzureKeyTransport<T> {
    async fn send(&self, mut request: WireRequest) -> Result<WireResponse, ModelError> {
        // Azure 静态 key 用 api-key 头；移除网关生成的 Bearer，避免两套凭证同时发出。
        request
            .headers
            .retain(|(name, _)| !name.eq_ignore_ascii_case("authorization"));
        upsert_header(&mut request.headers, "api-key", self.api_key.clone());
        request.url = with_api_version(&request.url, &self.api_version);
        self.inner.send(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn resource_base_and_normalization_match_pi() {
        assert_eq!(
            azure_resource_base("myres"),
            "https://myres.openai.azure.com/openai/v1"
        );
        assert_eq!(
            normalize_azure_base("https://myres.openai.azure.com/"),
            "https://myres.openai.azure.com/openai/v1"
        );
        assert_eq!(
            normalize_azure_base("https://myres.cognitiveservices.azure.com/openai"),
            "https://myres.cognitiveservices.azure.com/openai/v1"
        );
        // 已正确的 v1 根与自定义网关路径不被破坏。
        assert_eq!(
            normalize_azure_base("https://myres.openai.azure.com/openai/v1"),
            "https://myres.openai.azure.com/openai/v1"
        );
        assert_eq!(
            normalize_azure_base("https://gw.example.com/azure/openai/v1"),
            "https://gw.example.com/azure/openai/v1"
        );
        // 误把完整 responses 端点当 base：去掉末段，交给协议重新拼。
        assert_eq!(
            normalize_azure_base("https://myres.openai.azure.com/openai/v1/responses"),
            "https://myres.openai.azure.com/openai/v1"
        );
    }

    #[test]
    fn api_version_query_is_added_once() {
        assert_eq!(
            with_api_version("https://h/openai/v1/responses", "v1"),
            "https://h/openai/v1/responses?api-version=v1"
        );
        assert_eq!(
            with_api_version("https://h/x?a=1", "2024-10-21"),
            "https://h/x?a=1&api-version=2024-10-21"
        );
        let already = "https://h/x?api-version=old";
        assert_eq!(with_api_version(already, "v1"), already);
    }

    struct Rec {
        url: Rc<RefCell<String>>,
        headers: Rc<RefCell<Vec<(String, String)>>>,
    }

    #[async_trait(?Send)]
    impl HttpTransport for Rec {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            *self.url.borrow_mut() = request.url;
            *self.headers.borrow_mut() = request.headers;
            Ok(WireResponse {
                status: 200,
                retry_after_ms: None,
                retry_forbidden: false,
                body: Box::pin(stream::iter(vec![])),
            })
        }
    }

    #[tokio::test]
    async fn rewrites_bearer_to_api_key_and_adds_version() {
        let url = Rc::new(RefCell::new(String::new()));
        let headers = Rc::new(RefCell::new(Vec::new()));
        let transport = AzureKeyTransport::new(
            Rec {
                url: url.clone(),
                headers: headers.clone(),
            },
            "secret",
        );

        let mut req = WireRequest::post(
            "https://r.openai.azure.com/openai/v1/responses",
            "{}".to_string(),
        )
        .bearer("sk-placeholder");
        // 再放一个无关头，确认只删 authorization。
        req = req.header("x-test", "1");

        transport.send(req).await.unwrap();

        assert_eq!(
            url.borrow().as_str(),
            "https://r.openai.azure.com/openai/v1/responses?api-version=v1"
        );
        let hs = headers.borrow();
        assert!(hs.iter().any(|(k, v)| k == "api-key" && v == "secret"));
        assert!(!hs.iter().any(|(k, _)| k == "authorization"));
        assert!(hs.iter().any(|(k, v)| k == "x-test" && v == "1"));
    }
}
