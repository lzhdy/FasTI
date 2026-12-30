//! Google 两条线的接入配置，共用 [`GoogleStreamTranslator`] 与标准 SSE 驱动：
//! - AI Studio（`generativelanguage.googleapis.com`，版本段 `v1beta`）：`x-goog-api-key`；
//! - Vertex AI（`{location}-aiplatform.googleapis.com`，`v1`，projects/locations 路径）：
//!   express API key 用 `x-goog-api-key`，OAuth / ADC 用 `Authorization: Bearer`。
//!
//! ADC 自动取令牌（服务账号 JWT 换取 / 刷新）在传输层实现 [`super::auth::AccessTokenProvider`]，
//! 用 [`super::auth::BearerAuthTransport`] 注入；协议构造不持有云密钥文件与刷新逻辑（对齐 pi
//! 把 `GoogleAuth` 放在 SDK client / 发送层，而 `buildParams` 只拼业务请求）。

use crate::types::{ErrorCode, ModelError, ModelRequest};

use super::driver::{ChatProtocol, HttpChatModel};
use super::google::{build_request_body, GoogleCompat, GoogleStreamTranslator};
use super::transport::WireRequest;

pub struct GoogleProtocol {
    pub model: String,
    pub endpoint: String,
    pub api_key: Option<String>,
    pub compat: GoogleCompat,
}

impl GoogleProtocol {
    /// `base_url` 为含版本段的地址；尾部斜杠可有可无。
    pub fn from_base(
        model: impl Into<String>,
        base_url: impl AsRef<str>,
        api_key: Option<String>,
        compat: GoogleCompat,
    ) -> Self {
        let base = base_url.as_ref().trim_end_matches('/');
        let model = model.into();
        Self {
            endpoint: format!("{base}/models/{model}:streamGenerateContent?alt=sse"),
            model,
            api_key,
            compat,
        }
    }
}

impl ChatProtocol for GoogleProtocol {
    fn model_id(&self) -> Option<&str> {
        Some(&self.model)
    }
    type Decoder = GoogleStreamTranslator;

    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError> {
        let api_key = self
            .api_key
            .clone()
            .ok_or_else(|| ModelError::new(ErrorCode::Auth, "缺少 Google API key"))?;
        let body = build_request_body(&self.model, request, &self.compat).to_string();
        Ok(WireRequest::post(self.endpoint.clone(), body).header("x-goog-api-key", api_key))
    }

    fn decoder(&self) -> Self::Decoder {
        GoogleStreamTranslator::new()
    }
}

/// Google 线的可运行模型网关：`HttpChatModel<GoogleProtocol, T>`。
pub type GoogleModel<T> = HttpChatModel<GoogleProtocol, T>;

/// pi 用来表示“此处走 ADC 而非 API key”的占位值（`google-vertex.ts`）。
pub const VERTEX_CREDENTIALS_MARKER: &str = "gcp-vertex-credentials";

/// Vertex 静态鉴权头。动态 OAuth / ADC 令牌不走这里，用
/// [`super::auth::BearerAuthTransport`] 在传输层注入。
#[derive(Debug, Clone)]
pub enum VertexAuth {
    /// Express 模式 API key：`x-goog-api-key`。
    ApiKey(String),
    /// 外部已取得的 bearer 令牌。
    Bearer(String),
}

/// 把配置里的原始 key 归一化：空、ADC marker、`<...>` 占位都视为“无静态 key”（走 ADC）。
pub fn normalize_vertex_api_key(raw: Option<&str>) -> Option<String> {
    let key = raw?.trim();
    if key.is_empty() || key == VERTEX_CREDENTIALS_MARKER {
        return None;
    }
    if key.starts_with('<') && key.ends_with('>') {
        return None;
    }
    Some(key.to_string())
}

/// Vertex 项目 / 区域解析（对齐 pi：显式参数优先，再读环境变量）。
pub fn resolve_vertex_project(
    explicit: Option<&str>,
    get_env: impl Fn(&str) -> Option<String>,
) -> Result<String, ModelError> {
    explicit
        .map(str::to_string)
        .or_else(|| get_env("GOOGLE_CLOUD_PROJECT"))
        .or_else(|| get_env("GCLOUD_PROJECT"))
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            ModelError::new(
                ErrorCode::Auth,
                "Vertex AI 需要 project：设置 GOOGLE_CLOUD_PROJECT/GCLOUD_PROJECT 或显式传入",
            )
        })
}

pub fn resolve_vertex_location(
    explicit: Option<&str>,
    get_env: impl Fn(&str) -> Option<String>,
) -> Result<String, ModelError> {
    explicit
        .map(str::to_string)
        .or_else(|| get_env("GOOGLE_CLOUD_LOCATION"))
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            ModelError::new(
                ErrorCode::Auth,
                "Vertex AI 需要 location：设置 GOOGLE_CLOUD_LOCATION 或显式传入",
            )
        })
}

/// Vertex 流式端点（pi 固定 API 版本 `v1`，SDK `vertexai:true` 生成的 collection 路径）。
pub fn vertex_endpoint(project: &str, location: &str, model: &str) -> String {
    format!(
        "https://{location}-aiplatform.googleapis.com/v1/projects/{project}/locations/{location}\
/publishers/google/models/{model}:streamGenerateContent?alt=sse"
    )
}

/// Vertex 协议：请求体 / 响应翻译与 AI Studio 完全共用，只换端点与鉴权头。
///
/// `auth = None` 时 `build_wire` 不附加鉴权头——ADC/OAuth 由外层
/// [`super::auth::BearerAuthTransport`] 在发送时注入，因此这里不像 AI Studio 那样同步报缺 key。
pub struct VertexProtocol {
    pub model: String,
    pub endpoint: String,
    pub auth: Option<VertexAuth>,
    pub compat: GoogleCompat,
}

impl VertexProtocol {
    pub fn new(
        model: impl Into<String>,
        project: &str,
        location: &str,
        auth: Option<VertexAuth>,
        compat: GoogleCompat,
    ) -> Self {
        let model = model.into();
        Self {
            endpoint: vertex_endpoint(project, location, &model),
            model,
            auth,
            compat,
        }
    }
}

impl ChatProtocol for VertexProtocol {
    fn model_id(&self) -> Option<&str> {
        Some(&self.model)
    }
    type Decoder = GoogleStreamTranslator;

    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError> {
        let body = build_request_body(&self.model, request, &self.compat).to_string();
        let mut wire = WireRequest::post(self.endpoint.clone(), body);
        match &self.auth {
            Some(VertexAuth::ApiKey(key)) => {
                wire = wire.header("x-goog-api-key", key.clone());
            }
            Some(VertexAuth::Bearer(token)) => {
                wire = wire.header("authorization", format!("Bearer {token}"));
            }
            // ADC / 动态令牌：传输装饰器负责；无装饰器时由真实端点返回 401，不本地伪造。
            None => {}
        }
        Ok(wire)
    }

    fn decoder(&self) -> Self::Decoder {
        GoogleStreamTranslator::new()
    }
}

/// Vertex 线的可运行模型网关：`HttpChatModel<VertexProtocol, T>`。
pub type VertexModel<T> = HttpChatModel<VertexProtocol, T>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Msg;

    #[test]
    fn endpoint_and_key_header() {
        let p = GoogleProtocol::from_base(
            "gemini-2.5-flash",
            "https://generativelanguage.googleapis.com/v1beta/",
            Some("k".into()),
            GoogleCompat::default(),
        );
        assert_eq!(
            p.endpoint,
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:\
             streamGenerateContent?alt=sse"
        );

        let req = ModelRequest {
            system: None,
            messages: vec![Msg::User("hi".into())],
            tools: vec![],
            options: Default::default(),
        };
        let wire = p.build_wire(&req).expect("请求");
        assert_eq!(
            wire.headers
                .iter()
                .find(|(k, _)| k == "x-goog-api-key")
                .map(|(_, v)| v.as_str()),
            Some("k")
        );
        // key 不应出现在 URL。
        assert!(!wire.url.contains("key="));
    }

    #[test]
    fn missing_key_is_sync_error() {
        let p = GoogleProtocol::from_base("m", "https://x/v1beta", None, Default::default());
        let req = ModelRequest {
            system: None,
            messages: vec![],
            tools: vec![],
            options: Default::default(),
        };
        assert_eq!(p.build_wire(&req).unwrap_err().code, ErrorCode::Auth);
    }

    fn empty_req() -> ModelRequest {
        ModelRequest {
            system: None,
            messages: vec![],
            tools: vec![],
            options: Default::default(),
        }
    }

    #[test]
    fn vertex_endpoint_project_location_path() {
        let p = VertexProtocol::new(
            "gemini-2.5-flash",
            "proj-1",
            "us-central1",
            Some(VertexAuth::ApiKey("k".into())),
            GoogleCompat::default(),
        );
        assert_eq!(
            p.endpoint,
            "https://us-central1-aiplatform.googleapis.com/v1/projects/proj-1/locations/\
             us-central1/publishers/google/models/gemini-2.5-flash:streamGenerateContent?alt=sse"
        );
        let wire = p.build_wire(&empty_req()).expect("请求");
        assert_eq!(
            wire.headers
                .iter()
                .find(|(k, _)| k == "x-goog-api-key")
                .map(|(_, v)| v.as_str()),
            Some("k")
        );
    }

    #[test]
    fn vertex_bearer_and_adc_without_static_header() {
        let bearer = VertexProtocol::new(
            "m",
            "p",
            "l",
            Some(VertexAuth::Bearer("tok".into())),
            GoogleCompat::default(),
        );
        let wire = bearer.build_wire(&empty_req()).unwrap();
        assert_eq!(
            wire.headers
                .iter()
                .find(|(k, _)| k == "authorization")
                .map(|(_, v)| v.as_str()),
            Some("Bearer tok")
        );

        // ADC：协议层不报错也不伪造头，令牌由传输装饰器注入。
        let adc = VertexProtocol::new("m", "p", "l", None, GoogleCompat::default());
        let wire = adc.build_wire(&empty_req()).unwrap();
        assert!(!wire
            .headers
            .iter()
            .any(|(k, _)| k == "authorization" || k == "x-goog-api-key"));
    }

    #[test]
    fn vertex_key_marker_and_placeholder_mean_adc() {
        assert_eq!(normalize_vertex_api_key(Some("k")), Some("k".into()));
        assert_eq!(normalize_vertex_api_key(Some("  ")), None);
        assert_eq!(
            normalize_vertex_api_key(Some("gcp-vertex-credentials")),
            None
        );
        assert_eq!(normalize_vertex_api_key(Some("<YOUR_KEY>")), None);
    }

    #[test]
    fn vertex_project_location_resolution_order() {
        let env = |k: &str| match k {
            "GOOGLE_CLOUD_PROJECT" => Some("env-proj".to_string()),
            "GOOGLE_CLOUD_LOCATION" => Some("env-loc".to_string()),
            _ => None,
        };
        assert_eq!(
            resolve_vertex_project(Some("explicit"), env).unwrap(),
            "explicit"
        );
        assert_eq!(resolve_vertex_project(None, env).unwrap(), "env-proj");
        assert_eq!(resolve_vertex_location(None, env).unwrap(), "env-loc");

        let none = |_: &str| None;
        assert_eq!(
            resolve_vertex_project(None, none).unwrap_err().code,
            ErrorCode::Auth
        );
        assert_eq!(
            resolve_vertex_location(None, none).unwrap_err().code,
            ErrorCode::Auth
        );

        // GCLOUD_PROJECT 兜底。
        let gcloud = |k: &str| {
            if k == "GCLOUD_PROJECT" {
                Some("legacy".into())
            } else {
                None
            }
        };
        assert_eq!(resolve_vertex_project(None, gcloud).unwrap(), "legacy");
    }
}
