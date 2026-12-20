//! AWS 凭证与 SigV4 签名传输装饰器（Bedrock 等 AWS 协议的发送层）。
//!
//! 分层与 [`super::auth`] 一致：协议翻译员只拼请求 JSON，**取凭证与请求签名是传输横切关注点**。
//! - 凭证来源：静态 AK/SK（[`StaticAwsCredentialProvider`]）或 AWS 默认凭证链
//!   （[`DefaultChainCredentials`]：环境变量 / profile / SSO / 实例元数据，由官方
//!   `aws-config` 提供，不手写）；
//! - [`SigV4Transport`] 在每次发送前取凭证、用官方 `aws-sigv4` 计算 SigV4 头，
//!   再交给内层 [`HttpTransport`]，因此仍可套录制传输做无网络测试。
//!
//! Bedrock bearer（`AWS_BEARER_TOKEN_BEDROCK`）不走 SigV4，直接用
//! [`super::auth::BearerAuthTransport`]。

use std::time::SystemTime;

use async_trait::async_trait;
use aws_credential_types::provider::ProvideCredentials;
use aws_credential_types::Credentials as SdkCredentials;
use aws_sigv4::http_request::{
    sign, SignableBody, SignableRequest, SigningParams as HttpRequestSigningParams, SigningSettings,
};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;

use crate::types::{ErrorCode, ModelError};

use super::transport::{upsert_header, HttpTransport, WireRequest, WireResponse};

/// AWS 访问凭证三元组。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsCredential {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl AwsCredential {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<impl Into<String>>,
    ) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: session_token.map(Into::into),
        }
    }

    fn to_sdk(&self) -> SdkCredentials {
        SdkCredentials::new(
            self.access_key_id.clone(),
            self.secret_access_key.clone(),
            self.session_token.clone(),
            None,
            "fasthi-loop",
        )
    }
}

/// 异步 AWS 凭证来源（静态或默认链 / SSO / 元数据）。
#[async_trait(?Send)]
pub trait AwsCredentialProvider {
    async fn aws_credentials(&self) -> Result<AwsCredential, ModelError>;
}

/// 固定 AK/SK（可带临时 session token）的凭证源。
pub struct StaticAwsCredentialProvider(pub AwsCredential);

#[async_trait(?Send)]
impl AwsCredentialProvider for StaticAwsCredentialProvider {
    async fn aws_credentials(&self) -> Result<AwsCredential, ModelError> {
        Ok(self.0.clone())
    }
}

/// AWS 默认凭证链：环境变量 → 共享 profile / SSO → 容器 / 实例元数据。
///
/// 内部持有官方 `SdkConfig`；region 不在这里决定（签名 region 由具体服务网关配置传入），
/// 因此加载时不强制要求 region。
pub struct DefaultChainCredentials {
    config: aws_config::SdkConfig,
}

impl DefaultChainCredentials {
    pub async fn load() -> Self {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .load()
            .await;
        Self { config }
    }
}

#[async_trait(?Send)]
impl AwsCredentialProvider for DefaultChainCredentials {
    async fn aws_credentials(&self) -> Result<AwsCredential, ModelError> {
        let provider = self.config.credentials_provider().ok_or_else(|| {
            ModelError::new(ErrorCode::Auth, "AWS 默认凭证链未配置任何凭证提供者")
        })?;
        let creds = provider.provide_credentials().await.map_err(|e| {
            ModelError::new(
                ErrorCode::Auth,
                format!("获取 AWS 凭证失败（检查 AWS_PROFILE/SSO/环境变量）: {e}"),
            )
        })?;
        Ok(AwsCredential::new(
            creds.access_key_id(),
            creds.secret_access_key(),
            creds.session_token().map(str::to_string),
        ))
    }
}

/// 用 SigV4 给每个出站请求签名，再交给内层传输。
pub struct SigV4Transport<T, P> {
    inner: T,
    provider: P,
    region: String,
    service: String,
}

impl<T, P> SigV4Transport<T, P> {
    pub fn new(
        inner: T,
        provider: P,
        region: impl Into<String>,
        service: impl Into<String>,
    ) -> Self {
        Self {
            inner,
            provider,
            region: region.into(),
            service: service.into(),
        }
    }

    /// Bedrock runtime 的便捷构造（签名服务名固定 `bedrock`）。
    pub fn bedrock(inner: T, provider: P, region: impl Into<String>) -> Self {
        Self::new(inner, provider, region, "bedrock")
    }
}

#[async_trait(?Send)]
impl<T: HttpTransport, P: AwsCredentialProvider> HttpTransport for SigV4Transport<T, P> {
    async fn send(&self, mut request: WireRequest) -> Result<WireResponse, ModelError> {
        let cred = self.provider.aws_credentials().await?;
        sign_wire(
            &mut request,
            &cred,
            &self.region,
            &self.service,
            SystemTime::now(),
        )?;
        self.inner.send(request).await
    }
}

/// 就地为 [`WireRequest`] 补上 host 与 SigV4 签名头。`now` 可注入以便测试。
pub fn sign_wire(
    request: &mut WireRequest,
    cred: &AwsCredential,
    region: &str,
    service: &str,
    now: SystemTime,
) -> Result<(), ModelError> {
    // SigV4 规范化请求必须包含 host；真实 HTTP 客户端也会自动补 host，这里显式签同一个。
    if let Some(host) = host_of(&request.url) {
        upsert_header(&mut request.headers, "host", host.to_string());
    }

    let identity = Identity::new(cred.to_sdk(), None);
    let settings = SigningSettings::default();
    let v4_params = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name(service)
        .time(now)
        .settings(settings)
        .build()
        .map_err(|e| {
            ModelError::new(ErrorCode::InvalidRequest, format!("AWS 签名参数无效: {e}"))
        })?;
    let params = HttpRequestSigningParams::from(v4_params);

    let header_pairs: Vec<(&str, &str)> = request
        .headers
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    let signable = SignableRequest::new(
        request.method,
        request.url.as_str(),
        header_pairs.into_iter(),
        SignableBody::Bytes(request.body.as_bytes()),
    )
    .map_err(|e| {
        ModelError::new(
            ErrorCode::InvalidRequest,
            format!("构造待签名请求失败: {e}"),
        )
    })?;

    let output = sign(signable, &params)
        .map_err(|e| ModelError::new(ErrorCode::Server, format!("AWS SigV4 计算失败: {e}")))?;

    for (name, value) in output.output().headers() {
        upsert_header(&mut request.headers, name, value.to_string());
    }
    if let Some(token) = &cred.session_token {
        upsert_header(&mut request.headers, "x-amz-security-token", token.clone());
    }
    Ok(())
}

/// 从绝对 URL 取 authority（保留端口，去掉 userinfo）。
fn host_of(url: &str) -> Option<&str> {
    let rest = url.split("://").nth(1)?;
    let authority = rest.split(['/', '?', '#']).next()?;
    Some(authority.rsplit('@').next().unwrap_or(authority)).filter(|h| !h.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signs_with_authorization_date_and_token() {
        let mut req = WireRequest::post(
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/x/converse-stream",
            "{}".into(),
        );
        let cred = AwsCredential::new("AKIDEXAMPLE", "secret", Some("session"));
        sign_wire(
            &mut req,
            &cred,
            "us-east-1",
            "bedrock",
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000),
        )
        .unwrap();

        let get = |name: &str| {
            req.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        let auth = get("authorization").expect("authorization");
        assert!(auth.starts_with("AWS4-HMAC-SHA256 "));
        assert!(auth.contains("Credential=AKIDEXAMPLE/"));
        assert!(auth.contains("/us-east-1/bedrock/aws4_request"));
        assert!(get("x-amz-date").is_some());
        assert_eq!(get("x-amz-security-token"), Some("session"));
        assert_eq!(get("host"), Some("bedrock-runtime.us-east-1.amazonaws.com"));

        // host 不重复。
        assert_eq!(
            req.headers
                .iter()
                .filter(|(k, _)| k.eq_ignore_ascii_case("host"))
                .count(),
            1
        );
    }

    #[test]
    fn host_parsing_keeps_port_and_drops_userinfo() {
        assert_eq!(host_of("https://u:p@h:8443/path?q=1"), Some("h:8443"));
        assert_eq!(host_of("not-a-url"), None);
    }

    #[test]
    fn omits_security_token_when_credential_has_no_session_token() {
        let mut req = WireRequest::post(
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/x/converse-stream",
            "{}".into(),
        );
        let cred = AwsCredential::new("AKIDEXAMPLE", "secret", None::<String>);
        sign_wire(
            &mut req,
            &cred,
            "us-east-1",
            "bedrock",
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000),
        )
        .unwrap();

        let get = |name: &str| {
            req.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        assert!(get("authorization")
            .unwrap()
            .starts_with("AWS4-HMAC-SHA256 "));
        assert!(get("host").is_some());
        assert!(get("x-amz-date").is_some());
        // 长期静态凭证无临时会话令牌时，不注入 security-token 头。
        assert!(get("x-amz-security-token").is_none());
    }
}
