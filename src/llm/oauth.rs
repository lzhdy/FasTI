//! OAuth 设备码 / 刷新换票的确定部分（照抄 pi `auth/oauth/device-code.ts` 与各厂商流程）。
//!
//! 这里只做**一次 HTTP 交换 + 响应分类 + 轮询节奏**，全部可用录制传输测试，不依赖真人或网络：
//! - [`request_device_code`]：发起设备授权，拿到 `user_code` / 验证地址；
//! - [`poll_device_token`]：轮询一次令牌端点，分类成 pending / slow_down / 完成 / 失败；
//! - [`refresh_access_token`]：用 refresh_token 换新访问令牌；
//! - [`PollPace`]：RFC 8628 轮询间隔（缺省 5s、下限 1s、`slow_down` 加 5s 或采用服务端值）。
//!
//! 何时把 `user_code` 显示给用户、何时打开浏览器、如何持久化令牌，属于外层交互/凭证存储端口，
//! 本模块不弹浏览器、不写盘、不内置假登录。带睡眠的完整轮询循环由外层按 [`PollPace`] 驱动。

use futures_util::StreamExt;
use serde_json::Value;

use crate::types::{ErrorCode, ModelError};

use super::auth::AccessTokenProvider;
use super::transport::{HttpTransport, WireRequest, WireResponse};

/// RFC 8628：服务端省略 `interval` 时的默认轮询间隔（秒）。
pub const DEFAULT_POLL_INTERVAL_SECS: u64 = 5;
/// pi 的最小轮询间隔（毫秒）。
pub const MIN_INTERVAL_MS: u64 = 1000;
/// RFC 8628 3.5：`slow_down` 时间隔增加 5 秒。
pub const SLOW_DOWN_INCREMENT_MS: u64 = 5000;

/// 设备码授权会话。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceCode {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    pub interval_secs: Option<u64>,
    pub expires_in_secs: u64,
}

/// 一次令牌轮询的分类结果（对应 pi `OAuthDeviceCodePollResult`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenPoll {
    /// 用户尚未完成授权，按当前节奏继续轮询。
    Pending,
    /// 轮询过快；采用服务端新间隔（若给了合法 `interval`），否则本地加 5s。
    SlowDown(Option<u64>),
    /// 授权成功，拿到令牌。
    Complete(OAuthTokens),
    /// 授权被拒 / 过期 / 响应非法等终态失败。
    Failed(String),
}

/// OAuth 令牌响应（设备码完成或刷新共用）。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OAuthTokens {
    pub access_token: String,
    /// 刷新令牌；某些提供商（如 GitHub 设备流）不返回。
    pub refresh_token: Option<String>,
    /// 访问令牌有效期（秒），若提供商给出。
    pub expires_in_secs: Option<u64>,
    pub token_type: Option<String>,
    pub scope: Option<String>,
}

/// 轮询节奏状态机：纯计算，不睡眠，便于确定性测试。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollPace {
    interval_ms: u64,
}

impl PollPace {
    /// 用服务端 `interval`（秒）初始化；缺省走 RFC 默认 5s，下限 1s。
    pub fn new(interval_secs: Option<u64>) -> Self {
        let secs = interval_secs.unwrap_or(DEFAULT_POLL_INTERVAL_SECS);
        Self {
            interval_ms: (secs * 1000).max(MIN_INTERVAL_MS),
        }
    }

    /// 当前建议等待毫秒。
    pub fn wait_ms(&self) -> u64 {
        self.interval_ms
    }

    /// 收到 `slow_down` 后更新间隔：服务端给了合法正整数就采用，否则本地 +5s。
    pub fn on_slow_down(&mut self, server_interval_secs: Option<u64>) -> u64 {
        self.interval_ms = match server_interval_secs {
            Some(secs) if secs > 0 => (secs * 1000).max(MIN_INTERVAL_MS),
            _ => (self.interval_ms + SLOW_DOWN_INCREMENT_MS).max(MIN_INTERVAL_MS),
        };
        self.interval_ms
    }
}

/// 某 OAuth 域的设备码 / 令牌端点（GitHub 兼容：`github.com` 或企业域）。
#[derive(Debug, Clone)]
pub struct OAuthEndpoints {
    pub device_code_url: String,
    pub token_url: String,
}

impl OAuthEndpoints {
    /// `https://{domain}/login/device/code` 与 `/login/oauth/access_token`。
    pub fn github_like(domain: &str) -> Self {
        let domain = domain
            .trim()
            .trim_start_matches("https://")
            .trim_end_matches('/');
        Self {
            device_code_url: format!("https://{domain}/login/device/code"),
            token_url: format!("https://{domain}/login/oauth/access_token"),
        }
    }
}

fn form_body(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", percent_encode(k), percent_encode(v)))
        .collect::<Vec<_>>()
        .join("&")
}

/// 最小 application/x-www-form-urlencoded 编码（空格 `%20`，保留 unreserved 字符）。
fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn form_post(url: &str, body: String) -> WireRequest {
    WireRequest {
        method: "POST",
        url: url.to_string(),
        headers: vec![
            ("accept".to_string(), "application/json".to_string()),
            (
                "content-type".to_string(),
                "application/x-www-form-urlencoded".to_string(),
            ),
        ],
        body,
    }
}

async fn read_json(
    transport: &impl HttpTransport,
    request: WireRequest,
) -> Result<(u16, Value), ModelError> {
    let mut response: WireResponse = transport.send(request).await?;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.body.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    let value = serde_json::from_slice(&bytes).map_err(|e| {
        ModelError::new(
            ErrorCode::InvalidRequest,
            format!("OAuth 端点返回非 JSON（HTTP {}）: {e}", response.status),
        )
    })?;
    Ok((response.status, value))
}

fn as_u64(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(|v| v.as_u64())
}

fn parse_tokens(value: &Value) -> Option<OAuthTokens> {
    let access_token = value.get("access_token")?.as_str()?.to_string();
    if access_token.is_empty() {
        return None;
    }
    Some(OAuthTokens {
        access_token,
        refresh_token: value
            .get("refresh_token")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        expires_in_secs: as_u64(value, "expires_in"),
        token_type: value
            .get("token_type")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        scope: value
            .get("scope")
            .and_then(|v| v.as_str())
            .map(str::to_string),
    })
}

/// 发起设备码授权（RFC 8628 §3.1）。
pub async fn request_device_code<T: HttpTransport>(
    transport: &T,
    endpoints: &OAuthEndpoints,
    client_id: &str,
    scope: &str,
) -> Result<DeviceCode, ModelError> {
    let body = form_body(&[("client_id", client_id), ("scope", scope)]);
    let (status, value) = read_json(transport, form_post(&endpoints.device_code_url, body)).await?;

    let get = |k: &str| value.get(k).and_then(|v| v.as_str()).map(str::to_string);
    match (
        get("device_code"),
        get("user_code"),
        get("verification_uri"),
        as_u64(&value, "expires_in"),
    ) {
        (Some(device_code), Some(user_code), Some(verification_uri), Some(expires_in_secs))
            if !device_code.is_empty() && !user_code.is_empty() && !verification_uri.is_empty() =>
        {
            Ok(DeviceCode {
                device_code,
                user_code,
                verification_uri,
                interval_secs: as_u64(&value, "interval"),
                expires_in_secs,
            })
        }
        _ => Err(ModelError::new(
            ErrorCode::from_http(status),
            format!("设备码响应缺少必要字段（HTTP {status}）"),
        )),
    }
}

/// 轮询一次设备码令牌端点（RFC 8628 §3.4/§3.5）。
///
/// HTTP 4xx 通常仍带 JSON `error`，因此按错误码分类而非直接抛传输错误；只有非 JSON / 传输中断
/// 才作为 [`ModelError`] 返回。
pub async fn poll_device_token<T: HttpTransport>(
    transport: &T,
    endpoints: &OAuthEndpoints,
    client_id: &str,
    device_code: &str,
) -> Result<TokenPoll, ModelError> {
    let body = form_body(&[
        ("client_id", client_id),
        ("device_code", device_code),
        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
    ]);
    let (_status, value) = read_json(transport, form_post(&endpoints.token_url, body)).await?;

    if let Some(tokens) = parse_tokens(&value) {
        return Ok(TokenPoll::Complete(tokens));
    }

    let error = value
        .get("error")
        .and_then(|v| v.as_str())
        .unwrap_or("invalid_response");
    match error {
        "authorization_pending" => Ok(TokenPoll::Pending),
        "slow_down" => Ok(TokenPoll::SlowDown(as_u64(&value, "interval"))),
        other => {
            let description = value
                .get("error_description")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            Ok(TokenPoll::Failed(if description.is_empty() {
                format!("设备流失败: {other}")
            } else {
                format!("设备流失败: {other}: {description}")
            }))
        }
    }
}

/// 用 refresh_token 换取新访问令牌（RFC 6749 §6）。
pub async fn refresh_access_token<T: HttpTransport>(
    transport: &T,
    token_url: &str,
    client_id: &str,
    refresh_token: &str,
) -> Result<OAuthTokens, ModelError> {
    let body = form_body(&[
        ("client_id", client_id),
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh_token),
    ]);
    let (status, value) = read_json(transport, form_post(token_url, body)).await?;
    parse_tokens(&value).ok_or_else(|| {
        let error = value
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("invalid_response");
        ModelError::new(
            ErrorCode::from_http(status),
            format!("刷新令牌失败（HTTP {status}）: {error}"),
        )
    })
}

// read_json 用 StreamExt 收集响应块。

/// 落盘的令牌记录：令牌本身 + 签发/过期时刻（Unix 秒），按 provider/账号键存取。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredTokens {
    pub provider: String,
    pub tokens: OAuthTokens,
    pub obtained_at_unix_secs: u64,
    /// 提供商未给 `expires_in` 时为 `None`：只能在刷新被拒时被动发现过期。
    pub expires_at_unix_secs: Option<u64>,
}

impl StoredTokens {
    pub fn new(provider: impl Into<String>, tokens: OAuthTokens, now_unix_secs: u64) -> Self {
        let expires_at_unix_secs = tokens
            .expires_in_secs
            .map(|secs| now_unix_secs.saturating_add(secs));
        Self {
            provider: provider.into(),
            tokens,
            obtained_at_unix_secs: now_unix_secs,
            expires_at_unix_secs,
        }
    }

    /// 是否应提前 `skew_secs` 判定过期（避免临界时刻拿即将失效的令牌请求）。
    pub fn is_expired(&self, now_unix_secs: u64, skew_secs: u64) -> bool {
        self.expires_at_unix_secs
            .is_some_and(|exp| now_unix_secs.saturating_add(skew_secs) >= exp)
    }
}

/// 当前 Unix 秒；系统时钟早于纪元时退回 0，而不是让存储构造 panic。
pub fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// 按账号键持久化令牌的端口（内存 / JSON 文件 / 系统钥匙串等实现可互换）。
pub trait TokenStore {
    fn load(&self, key: &str) -> Result<Option<StoredTokens>, ModelError>;
    fn save(&self, key: &str, record: &StoredTokens) -> Result<(), ModelError>;
    fn remove(&self, key: &str) -> Result<(), ModelError>;
}

impl<S: TokenStore + ?Sized> TokenStore for &S {
    fn load(&self, key: &str) -> Result<Option<StoredTokens>, ModelError> {
        (**self).load(key)
    }
    fn save(&self, key: &str, record: &StoredTokens) -> Result<(), ModelError> {
        (**self).save(key, record)
    }
    fn remove(&self, key: &str) -> Result<(), ModelError> {
        (**self).remove(key)
    }
}

/// 进程内令牌存储（测试 / 单会话桩）；不跨重启保留。
#[derive(Default)]
pub struct MemoryTokenStore {
    inner: std::sync::Mutex<std::collections::HashMap<String, StoredTokens>>,
}

impl MemoryTokenStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl TokenStore for MemoryTokenStore {
    fn save(&self, key: &str, record: &StoredTokens) -> Result<(), ModelError> {
        self.inner
            .lock()
            .unwrap()
            .insert(key.to_string(), record.clone());
        Ok(())
    }

    fn load(&self, key: &str) -> Result<Option<StoredTokens>, ModelError> {
        Ok(self.inner.lock().unwrap().get(key).cloned())
    }

    fn remove(&self, key: &str) -> Result<(), ModelError> {
        self.inner.lock().unwrap().remove(key);
        Ok(())
    }
}

/// 一个键一个可读 JSON 文件的持久化存储（用户认可的结构化桩：可直接查看/手工改）。
pub struct JsonFileTokenStore {
    dir: std::path::PathBuf,
}

impl JsonFileTokenStore {
    pub fn new(dir: impl Into<std::path::PathBuf>) -> Result<Self, ModelError> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir).map_err(|e| {
            ModelError::new(
                ErrorCode::Unknown,
                format!("创建令牌目录失败 {}: {e}", dir.display()),
            )
        })?;
        Ok(Self { dir })
    }

    fn path_for(&self, key: &str) -> std::path::PathBuf {
        let safe: String = key
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let safe = if safe.is_empty() {
            "default".to_string()
        } else {
            safe
        };
        self.dir.join(format!("{safe}.tokens.json"))
    }
}

impl TokenStore for JsonFileTokenStore {
    fn save(&self, key: &str, record: &StoredTokens) -> Result<(), ModelError> {
        let bytes = serde_json::to_vec_pretty(record)
            .map_err(|e| ModelError::new(ErrorCode::Unknown, format!("序列化令牌失败: {e}")))?;
        std::fs::write(self.path_for(key), bytes)
            .map_err(|e| ModelError::new(ErrorCode::Unknown, format!("写入令牌文件失败: {e}")))
    }

    fn load(&self, key: &str) -> Result<Option<StoredTokens>, ModelError> {
        let path = self.path_for(key);
        match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| {
                ModelError::new(
                    ErrorCode::Unknown,
                    format!("解析令牌文件 {} 失败: {e}", path.display()),
                )
            }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(ModelError::new(
                ErrorCode::Unknown,
                format!("读取令牌文件失败: {e}"),
            )),
        }
    }

    fn remove(&self, key: &str) -> Result<(), ModelError> {
        match std::fs::remove_file(self.path_for(key)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(ModelError::new(
                ErrorCode::Unknown,
                format!("删除令牌文件失败: {e}"),
            )),
        }
    }
}

/// 设备码完整轮询的终态（传输错误走 `Err`，授权本身的失败/过期走本枚举）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeviceFlowResult {
    Granted(OAuthTokens),
    /// 用户拒绝、码失效、服务端返回不可恢复错误等。
    Denied(String),
    /// 超过 `expires_in` 仍未授权，或在最后一个轮询间隔前就会超时。
    Expired,
}

/// 按 RFC 8628 把单次轮询串成完整登录等待：`pending` 按节奏睡眠，`slow_down`
/// 退避，`complete/failed` 收口，并在设备码有效期外停止，避免无限轮询。
///
/// 真人交互（显示 `user_code` / 验证地址、打开浏览器）由调用方在发起
/// [`request_device_code`] 后、调用本函数前完成；本函数只负责令牌轮询。
pub async fn complete_device_flow<T: HttpTransport>(
    transport: &T,
    endpoints: &OAuthEndpoints,
    client_id: &str,
    device_code: &DeviceCode,
) -> Result<DeviceFlowResult, ModelError> {
    let mut pace = PollPace::new(device_code.interval_secs);
    let started = tokio::time::Instant::now();
    let lifetime = std::time::Duration::from_secs(device_code.expires_in_secs.max(1));

    loop {
        if started.elapsed() >= lifetime {
            return Ok(DeviceFlowResult::Expired);
        }

        match poll_device_token(transport, endpoints, client_id, &device_code.device_code).await? {
            TokenPoll::Complete(tokens) => return Ok(DeviceFlowResult::Granted(tokens)),
            TokenPoll::Failed(message) => return Ok(DeviceFlowResult::Denied(message)),
            TokenPoll::SlowDown(server_interval) => {
                pace.on_slow_down(server_interval);
            }
            TokenPoll::Pending => {}
        }

        let wait = std::time::Duration::from_millis(pace.wait_ms());
        // 睡完就超过设备码有效期时不再发下一次请求，直接判过期。
        if started.elapsed() + wait >= lifetime {
            return Ok(DeviceFlowResult::Expired);
        }
        tokio::time::sleep(wait).await;
    }
}

/// 从持久化存储取访问令牌，并在过期时用 refresh_token 换新、回写的提供者。
///
/// 适用于带标准 `refresh_token` 授权的厂商（RFC 6749 §6，端点 / client_id 由调用方按厂商
/// 配置传入）。GitHub 设备流这类不签发 refresh_token 的来源：未过期直接返回；一旦过期，
/// 这里返回 [`ErrorCode::Auth`] 要求重新走设备授权，而不是臆造刷新请求。
///
/// 单线程事件循环下与 [`super::CopilotTokenProvider`] 同级：缓存落在 [`TokenStore`]，
/// 暂不合并并发刷新（多个请求同时撞上过期会各自换票，以最后一次回写为准）。
pub struct RefreshingTokenProvider<T, S> {
    transport: T,
    store: S,
    key: String,
    token_url: String,
    client_id: String,
    skew_secs: u64,
}

impl<T, S> RefreshingTokenProvider<T, S> {
    /// 默认提前 60s 判定过期，避免临界时刻拿即将失效的令牌发请求。
    pub fn new(
        transport: T,
        store: S,
        key: impl Into<String>,
        token_url: impl Into<String>,
        client_id: impl Into<String>,
    ) -> Self {
        Self {
            transport,
            store,
            key: key.into(),
            token_url: token_url.into(),
            client_id: client_id.into(),
            skew_secs: 60,
        }
    }

    pub fn with_skew_secs(mut self, skew_secs: u64) -> Self {
        self.skew_secs = skew_secs;
        self
    }
}

#[async_trait::async_trait(?Send)]
impl<T, S> AccessTokenProvider for RefreshingTokenProvider<T, S>
where
    T: HttpTransport,
    S: TokenStore,
{
    async fn access_token(&self) -> Result<String, ModelError> {
        let now = now_unix_secs();
        let record = self.store.load(&self.key)?.ok_or_else(|| {
            ModelError::new(
                ErrorCode::Auth,
                format!("未找到 {key} 的登录凭证，请先完成设备授权", key = self.key),
            )
        })?;

        if !record.is_expired(now, self.skew_secs) {
            return Ok(record.tokens.access_token.clone());
        }

        let refresh_token = record
            .tokens
            .refresh_token
            .clone()
            .filter(|rt| !rt.is_empty())
            .ok_or_else(|| {
                ModelError::new(
                    ErrorCode::Auth,
                    format!(
                        "{key} 访问令牌已过期且无 refresh_token，需要重新登录",
                        key = self.key
                    ),
                )
            })?;

        let mut refreshed = refresh_access_token(
            &self.transport,
            &self.token_url,
            &self.client_id,
            &refresh_token,
        )
        .await?;

        // 部分厂商刷新响应不回传 refresh_token；保留旧值，避免一次换票后丢失续期能力。
        if refreshed.refresh_token.is_none() {
            refreshed.refresh_token = Some(refresh_token);
        }

        let updated = StoredTokens::new(record.provider.clone(), refreshed, now);
        let access = updated.tokens.access_token.clone();
        self.store.save(&self.key, &updated)?;
        Ok(access)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use std::cell::RefCell;
    use std::rc::Rc;

    type ReqLog = Rc<RefCell<Vec<WireRequest>>>;

    struct Script {
        log: ReqLog,
        status: u16,
        body: String,
    }

    #[async_trait::async_trait(?Send)]
    impl HttpTransport for Script {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            self.log.borrow_mut().push(request);
            Ok(WireResponse {
                status: self.status,
                retry_after_ms: None,
                retry_forbidden: false,
                body: Box::pin(stream::iter(vec![Ok(self.body.clone().into_bytes())])),
            })
        }
    }

    fn json_transport(status: u16, body: &str) -> (Script, ReqLog) {
        let log = Rc::new(RefCell::new(Vec::new()));
        let t = Script {
            log: log.clone(),
            status,
            body: body.to_string(),
        };
        (t, log)
    }

    #[test]
    fn endpoints_and_form_encoding() {
        let ep = OAuthEndpoints::github_like("https://ghe.x.com/");
        assert_eq!(ep.device_code_url, "https://ghe.x.com/login/device/code");
        assert_eq!(ep.token_url, "https://ghe.x.com/login/oauth/access_token");
        assert_eq!(percent_encode("a b/c"), "a%20b%2Fc");
    }

    #[test]
    fn pace_defaults_and_slow_down() {
        let mut pace = PollPace::new(None);
        assert_eq!(pace.wait_ms(), 5000);
        // 服务端给了新间隔，优先采用。
        assert_eq!(pace.on_slow_down(Some(8)), 8000);
        // 没给则本地 +5s。
        assert_eq!(pace.on_slow_down(None), 13000);
        // 非法/0 不采用；初始下限 1s。
        assert_eq!(PollPace::new(Some(0)).wait_ms(), MIN_INTERVAL_MS);
    }

    #[tokio::test]
    async fn request_device_code_parses_fields() {
        let (t, log) = json_transport(
            200,
            r#"{"device_code":"d1","user_code":"ABCD","verification_uri":"https://x/login","interval":5,"expires_in":900}"#,
        );
        let ep = OAuthEndpoints::github_like("github.com");
        let dc = request_device_code(&t, &ep, "cid", "read:user")
            .await
            .unwrap();
        assert_eq!(dc.user_code, "ABCD");
        assert_eq!(dc.interval_secs, Some(5));
        let req = &log.borrow()[0];
        assert_eq!(req.url, "https://github.com/login/device/code");
        assert!(req.body.contains("client_id=cid"));
        assert!(req.body.contains("scope=read%3Auser"));
    }

    #[tokio::test]
    async fn poll_classifies_pending_slow_down_complete_failed() {
        let ep = OAuthEndpoints::github_like("github.com");

        let (t, _) = json_transport(400, r#"{"error":"authorization_pending"}"#);
        assert_eq!(
            poll_device_token(&t, &ep, "c", "d").await.unwrap(),
            TokenPoll::Pending
        );

        let (t, _) = json_transport(400, r#"{"error":"slow_down","interval":10}"#);
        assert_eq!(
            poll_device_token(&t, &ep, "c", "d").await.unwrap(),
            TokenPoll::SlowDown(Some(10))
        );

        let (t, _) = json_transport(
            200,
            r#"{"access_token":"gho_x","token_type":"bearer","scope":"read:user"}"#,
        );
        match poll_device_token(&t, &ep, "c", "d").await.unwrap() {
            TokenPoll::Complete(tok) => assert_eq!(tok.access_token, "gho_x"),
            other => panic!("期望 Complete，实际 {other:?}"),
        }

        let (t, _) = json_transport(400, r#"{"error":"expired_token"}"#);
        match poll_device_token(&t, &ep, "c", "d").await.unwrap() {
            TokenPoll::Failed(msg) => assert!(msg.contains("expired_token")),
            other => panic!("期望 Failed，实际 {other:?}"),
        }
    }

    #[tokio::test]
    async fn refresh_parses_new_tokens() {
        let (t, log) = json_transport(
            200,
            r#"{"access_token":"new","refresh_token":"rot","expires_in":3600}"#,
        );
        let tokens = refresh_access_token(&t, "https://x/token", "cid", "old-rot")
            .await
            .unwrap();
        assert_eq!(tokens.access_token, "new");
        assert_eq!(tokens.refresh_token.as_deref(), Some("rot"));
        assert_eq!(tokens.expires_in_secs, Some(3600));
        assert!(log.borrow()[0].body.contains("grant_type=refresh_token"));
    }

    #[tokio::test]
    async fn refresh_error_is_classified() {
        let (t, _) = json_transport(401, r#"{"error":"invalid_grant"}"#);
        let err = refresh_access_token(&t, "u", "c", "r").await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Auth);
    }

    fn sample_tokens() -> OAuthTokens {
        OAuthTokens {
            access_token: "a".into(),
            refresh_token: Some("r".into()),
            expires_in_secs: Some(3600),
            token_type: Some("bearer".into()),
            scope: None,
        }
    }

    #[test]
    fn stored_tokens_expiry_uses_skew_and_handles_missing_expiry() {
        let record = StoredTokens::new("github", sample_tokens(), 1000);
        assert_eq!(record.expires_at_unix_secs, Some(4600));
        assert!(!record.is_expired(4589, 10));
        // 提前量把临界时刻判为过期。
        assert!(record.is_expired(4590, 10));

        let mut no_expiry = sample_tokens();
        no_expiry.expires_in_secs = None;
        let persistent = StoredTokens::new("github", no_expiry, 1000);
        assert_eq!(persistent.expires_at_unix_secs, None);
        assert!(!persistent.is_expired(u64::MAX / 2, 0));
    }

    #[test]
    fn memory_store_roundtrip_and_remove() {
        let store = MemoryTokenStore::new();
        assert!(store.load("u1").unwrap().is_none());
        let record = StoredTokens::new("github", sample_tokens(), 1000);
        store.save("u1", &record).unwrap();
        assert_eq!(store.load("u1").unwrap(), Some(record));
        store.remove("u1").unwrap();
        assert!(store.load("u1").unwrap().is_none());
    }

    fn expired_record(refresh: Option<&str>) -> StoredTokens {
        let mut tokens = sample_tokens();
        tokens.access_token = "old".into();
        tokens.refresh_token = refresh.map(str::to_string);
        let mut record = StoredTokens::new("p", tokens, 1000);
        record.expires_at_unix_secs = Some(1);
        record
    }

    #[tokio::test]
    async fn provider_returns_fresh_token_without_network() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let transport = SeqScript {
            log: log.clone(),
            bodies: RefCell::new(Vec::new()),
        };
        let store = MemoryTokenStore::new();
        store
            .save(
                "k",
                &StoredTokens::new("p", sample_tokens(), now_unix_secs()),
            )
            .unwrap();

        let provider =
            RefreshingTokenProvider::new(transport, store, "k", "https://x/token", "cid");
        assert_eq!(provider.access_token().await.unwrap(), "a");
        assert!(log.borrow().is_empty(), "未过期不应发起刷新请求");
    }

    #[tokio::test]
    async fn provider_refreshes_expired_token_persists_and_keeps_old_refresh() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let transport = SeqScript {
            log: log.clone(),
            // 刷新响应故意不回传 refresh_token，验证旧值被保留。
            bodies: RefCell::new(vec![
                r#"{"access_token":"new","expires_in":3600}"#.to_string()
            ]),
        };
        let store = MemoryTokenStore::new();
        store.save("k", &expired_record(Some("oldrt"))).unwrap();

        let provider =
            RefreshingTokenProvider::new(transport, &store, "k", "https://x/token", "cid");
        assert_eq!(provider.access_token().await.unwrap(), "new");

        let request_body = &log.borrow()[0].body;
        assert!(request_body.contains("grant_type=refresh_token"));
        assert!(request_body.contains("refresh_token=oldrt"));

        let saved = store.load("k").unwrap().unwrap();
        assert_eq!(saved.tokens.access_token, "new");
        assert_eq!(saved.tokens.refresh_token.as_deref(), Some("oldrt"));
        assert!(saved.expires_at_unix_secs.unwrap() > now_unix_secs());
    }

    #[tokio::test]
    async fn provider_without_record_requires_login() {
        let transport = SeqScript {
            log: Rc::new(RefCell::new(Vec::new())),
            bodies: RefCell::new(Vec::new()),
        };
        let provider = RefreshingTokenProvider::new(
            transport,
            MemoryTokenStore::new(),
            "missing",
            "https://x/token",
            "cid",
        );
        let err = provider.access_token().await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Auth);
    }

    #[tokio::test]
    async fn provider_expired_without_refresh_requires_relogin_and_no_request() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let transport = SeqScript {
            log: log.clone(),
            bodies: RefCell::new(Vec::new()),
        };
        let store = MemoryTokenStore::new();
        store.save("k", &expired_record(None)).unwrap();

        let provider =
            RefreshingTokenProvider::new(transport, store, "k", "https://x/token", "cid");
        let err = provider.access_token().await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Auth);
        assert!(log.borrow().is_empty(), "无 refresh_token 不应发刷新请求");
    }

    #[test]
    fn json_file_store_roundtrip_sanitizes_key_and_tolerates_missing() {
        let dir = std::env::temp_dir().join(format!(
            "fasti-oauth-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = JsonFileTokenStore::new(&dir).unwrap();
        assert!(store.load("user@example.com").unwrap().is_none());

        let record = StoredTokens::new("github.com/acme", sample_tokens(), 1000);
        store.save("user@example.com", &record).unwrap();
        // 特殊字符被净化为同一文件名，且文件确实可读回结构化 JSON。
        let files: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(files.len(), 1);
        assert!(files[0].ends_with(".tokens.json"));
        assert!(files[0].contains("user_example.com"));
        assert_eq!(store.load("user@example.com").unwrap(), Some(record));

        store.remove("user@example.com").unwrap();
        assert!(store.load("user@example.com").unwrap().is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    struct SeqScript {
        log: ReqLog,
        bodies: RefCell<Vec<String>>,
    }

    #[async_trait::async_trait(?Send)]
    impl HttpTransport for SeqScript {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            self.log.borrow_mut().push(request);
            let body = self.bodies.borrow_mut().remove(0);
            Ok(WireResponse {
                status: 200,
                retry_after_ms: None,
                retry_forbidden: false,
                body: Box::pin(stream::iter(vec![Ok(body.into_bytes())])),
            })
        }
    }

    #[tokio::test]
    async fn complete_flow_polls_pending_then_grants() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let transport = SeqScript {
            log: log.clone(),
            bodies: RefCell::new(vec![
                r#"{"error":"authorization_pending"}"#.to_string(),
                r#"{"access_token":"a","refresh_token":"r","expires_in":3600}"#.to_string(),
            ]),
        };
        let ep = OAuthEndpoints::github_like("github.com");
        let device = DeviceCode {
            device_code: "d".into(),
            user_code: "ABCD".into(),
            verification_uri: "https://github.com/login/device".into(),
            // 0 被下限钳到 1s；测试只经历一次等待。
            interval_secs: Some(0),
            expires_in_secs: 900,
        };

        let outcome = complete_device_flow(&transport, &ep, "cid", &device)
            .await
            .unwrap();
        match outcome {
            DeviceFlowResult::Granted(tokens) => {
                assert_eq!(tokens.access_token, "a");
            }
            other => panic!("期望授权成功，实际 {other:?}"),
        }
        assert_eq!(log.borrow().len(), 2);
    }

    #[tokio::test]
    async fn complete_flow_denies_on_terminal_error() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let transport = SeqScript {
            log,
            bodies: RefCell::new(vec![r#"{"error":"access_denied"}"#.to_string()]),
        };
        let ep = OAuthEndpoints::github_like("github.com");
        let device = DeviceCode {
            device_code: "d".into(),
            user_code: "ABCD".into(),
            verification_uri: "u".into(),
            interval_secs: Some(5),
            expires_in_secs: 900,
        };
        match complete_device_flow(&transport, &ep, "cid", &device)
            .await
            .unwrap()
        {
            DeviceFlowResult::Denied(msg) => assert!(msg.contains("access_denied")),
            other => panic!("期望 Denied，实际 {other:?}"),
        }
    }
}
