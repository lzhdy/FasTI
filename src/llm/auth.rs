//! 动态凭证端口与 Bearer 注入传输装饰器。
//!
//! 静态 API key 由各协议在 `build_wire` 里直接加头（与 pi 的请求构造一致）；但 Vertex ADC、
//! OAuth、云厂商临时令牌这类**需要异步获取 / 刷新**的凭证属于传输横切关注点（pi 里由
//! `GoogleAuth` / SDK client 在发送层处理，而不是 `buildParams`）。
//!
//! 接缝：实现 [`AccessTokenProvider`]，用 [`BearerAuthTransport`] 包住真实传输，发送前取令牌
//! 并注入 `Authorization: Bearer`。
//! - [`StaticBearer`]：外部已换取的短期令牌；
//! - [`GoogleAdcTokens`]：直接包 Google 官方 `google-cloud-auth`，自动走
//!   `GOOGLE_APPLICATION_CREDENTIALS` → gcloud ADC 文件 → 元数据服务，并缓存/刷新令牌，
//!   对应 pi Vertex 的 `GoogleAuth`。本模块不手写 JWT 签名与 OAuth 交换。

use async_trait::async_trait;
use google_cloud_auth::credentials::{AccessTokenCredentials, Builder as GoogleAuthBuilder};

use crate::types::{ErrorCode, ModelError};

use super::transport::{HttpTransport, WireRequest, WireResponse};

/// Vertex / 云平台所需的最小 OAuth scope。
pub const CLOUD_PLATFORM_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

/// 异步访问令牌来源（OAuth / ADC / 云 STS 等）。
#[async_trait(?Send)]
pub trait AccessTokenProvider {
    async fn access_token(&self) -> Result<String, ModelError>;
}

/// 固定令牌（外部已换取的短期 token、环境注入的 bearer）。
pub struct StaticBearer(pub String);

#[async_trait(?Send)]
impl AccessTokenProvider for StaticBearer {
    async fn access_token(&self) -> Result<String, ModelError> {
        Ok(self.0.clone())
    }
}

/// Google ADC / 服务账号令牌源：薄封装官方 [`AccessTokenCredentials`]。
///
/// 构造只做本地凭证发现与解析（不发网络请求）；首次取令牌时才可能做 JWT 交换或访问元数据
/// 服务，官方库内部负责缓存与到期刷新。未配置任何凭证且不在 GCP 环境时，错误在取令牌时
/// 以 [`ErrorCode::Auth`] 返回——这里不提供假令牌。
#[derive(Debug, Clone)]
pub struct GoogleAdcTokens {
    creds: AccessTokenCredentials,
}

impl GoogleAdcTokens {
    /// 用 cloud-platform scope 建立 ADC 凭据（Vertex 调用所需）。
    pub fn new() -> Result<Self, ModelError> {
        Self::with_scopes(&[CLOUD_PLATFORM_SCOPE])
    }

    /// 指定 OAuth scope 建立 ADC 凭据。
    pub fn with_scopes(scopes: &[&str]) -> Result<Self, ModelError> {
        let creds = GoogleAuthBuilder::default()
            .with_scopes(scopes.iter().copied())
            .build_access_token_credentials()
            .map_err(|e| {
                ModelError::new(
                    ErrorCode::Auth,
                    format!("加载 Google ADC 凭据失败（检查 GOOGLE_APPLICATION_CREDENTIALS）: {e}"),
                )
            })?;
        Ok(Self { creds })
    }

    /// 包一层外部构造的官方凭据（模拟/ impersonation / 自定义 keyFilename 等）。
    pub fn from_credentials(creds: AccessTokenCredentials) -> Self {
        Self { creds }
    }
}

#[async_trait(?Send)]
impl AccessTokenProvider for GoogleAdcTokens {
    async fn access_token(&self) -> Result<String, ModelError> {
        self.creds
            .access_token()
            .await
            .map(|t| t.token)
            .map_err(|e| ModelError::new(ErrorCode::Auth, format!("Google ADC 换取令牌失败: {e}")))
    }
}

/// 用令牌提供者给每个请求附加 Bearer 头，再交给内层传输。
pub struct BearerAuthTransport<T, P> {
    inner: T,
    tokens: P,
}

impl<T, P> BearerAuthTransport<T, P> {
    pub fn new(inner: T, tokens: P) -> Self {
        Self { inner, tokens }
    }
}

#[async_trait(?Send)]
impl<T: HttpTransport, P: AccessTokenProvider> HttpTransport for BearerAuthTransport<T, P> {
    async fn send(&self, mut request: WireRequest) -> Result<WireResponse, ModelError> {
        let token = self.tokens.access_token().await?;
        request
            .headers
            .push(("authorization".to_string(), format!("Bearer {token}")));
        self.inner.send(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ErrorCode;
    use std::cell::RefCell;
    use std::rc::Rc;

    type Headers = Rc<RefCell<Vec<Vec<(String, String)>>>>;

    struct RecordTransport {
        seen: Headers,
    }

    #[async_trait(?Send)]
    impl HttpTransport for RecordTransport {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            self.seen.borrow_mut().push(request.headers);
            Err(ModelError::new(ErrorCode::Timeout, "stop-after-header"))
        }
    }

    struct CountingTokens {
        calls: Rc<RefCell<u32>>,
        fail: bool,
    }

    #[async_trait(?Send)]
    impl AccessTokenProvider for CountingTokens {
        async fn access_token(&self) -> Result<String, ModelError> {
            *self.calls.borrow_mut() += 1;
            if self.fail {
                Err(ModelError::new(ErrorCode::Auth, "no token"))
            } else {
                Ok("tok".into())
            }
        }
    }

    fn empty_post() -> WireRequest {
        WireRequest::post("http://x", "{}".to_string())
    }

    #[tokio::test]
    async fn injects_bearer_before_send() {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let calls = Rc::new(RefCell::new(0));
        let transport = BearerAuthTransport::new(
            RecordTransport { seen: seen.clone() },
            CountingTokens {
                calls: calls.clone(),
                fail: false,
            },
        );

        let _ = transport.send(empty_post()).await;

        assert_eq!(*calls.borrow(), 1);
        let headers = seen.borrow();
        let auth = headers[0]
            .iter()
            .find(|(k, _)| k == "authorization")
            .map(|(_, v)| v.as_str());
        assert_eq!(auth, Some("Bearer tok"));
    }

    #[tokio::test]
    async fn token_error_aborts_before_inner_send() {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let calls = Rc::new(RefCell::new(0));
        let transport = BearerAuthTransport::new(
            RecordTransport { seen: seen.clone() },
            CountingTokens {
                calls: calls.clone(),
                fail: true,
            },
        );

        let result = transport.send(empty_post()).await;
        assert!(matches!(
            result,
            Err(ModelError {
                code: ErrorCode::Auth,
                ..
            })
        ));
        assert_eq!(*calls.borrow(), 1);
        assert!(seen.borrow().is_empty(), "取 token 失败不应发出请求");
    }
}
