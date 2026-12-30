//! Optional local inter-process adapter. The decision process owns the authority and its store;
//! clients hold no database handle and cannot modify records. Only authenticated local Unix
//! domain socket connections are served. Windows has no implementation and no network fallback.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(unix)]
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::Authority;
use crate::authority_contracts::{
    Authorization, Change, Decision, DecisionPort, DecisionRecord, DecisionService, ExecutionInstance,
    ExecutionReport, Principal, Proposal, Receipt,
};

#[cfg(unix)]
const PROTOCOL: u16 = 2;
#[cfg(unix)]
const MAX_FRAME: usize = 16 * 1024 * 1024;

#[cfg(unix)]
const CLIENT_LABEL: &[u8] = b"fasti-decision-ipc/client/v1";
#[cfg(unix)]
const SERVER_LABEL: &[u8] = b"fasti-decision-ipc/server/v1";

/// A local client identity and the proposers it may submit. A client cannot claim another
/// principal through a proposal.
pub struct ServerCredential {
    pub id: String,
    pub token: [u8; 32],
    pub proposers: Vec<Principal>,
}

#[cfg(unix)]
#[derive(Serialize, Deserialize)]
struct Hello {
    protocol: u16,
    client_id: String,
    nonce: [u8; 32],
}

#[cfg(unix)]
#[derive(Serialize, Deserialize)]
struct Challenge {
    protocol: u16,
    nonce: [u8; 32],
}

#[cfg(unix)]
#[derive(Serialize, Deserialize)]
struct Auth {
    proof: [u8; 32],
}

#[cfg(unix)]
#[derive(Serialize, Deserialize)]
struct Ready {
    proof: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Request {
    Decide { proposal: Proposal },
    Get { id: String },
    Recent { limit: usize },
    Consume { grant: Authorization, actual: Change },
    ConsumeForInstance { grant: Authorization, actual: Change },
    Report { report: ExecutionReport },
    Instance,
    Activate { grant: Authorization },
    PauseAdmission,
    ResumeAdmission,
    PauseAdmissionFor { grant: Authorization },
    ResumeAdmissionFor { grant: Authorization },
    AdmissionPaused,
    InFlight,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Response {
    Decided { decision: Decision },
    Record { record: Option<DecisionRecord> },
    Records { records: Vec<DecisionRecord> },
    Receipt { receipt: Receipt },
    Instance { instance: Option<ExecutionInstance> },
    Activated { instance: ExecutionInstance },
    Admission { paused: bool },
    InFlight { in_flight: bool },
    Done,
    Error { message: String },
}

/// Client side of the local decision adapter. Bearer credentials stay in request frames over
/// an authenticated local socket. Any connection, authentication or protocol failure pauses
/// this client fail-closed and is never retried or replayed automatically.
pub struct DecisionClient {
    #[cfg(unix)]
    path: PathBuf,
    #[cfg(unix)]
    client_id: String,
    #[cfg(unix)]
    token: [u8; 32],
    paused: AtomicBool,
}

impl DecisionClient {
    pub fn new(path: impl Into<PathBuf>, client_id: impl Into<String>, token: [u8; 32]) -> Self {
        #[cfg(unix)]
        {
            Self {
                path: path.into(),
                client_id: client_id.into(),
                token,
                paused: AtomicBool::new(false),
            }
        }
        #[cfg(not(unix))]
        {
            let _: PathBuf = path.into();
            let _: String = client_id.into();
            let _ = token;
            Self {
                paused: AtomicBool::new(false),
            }
        }
    }

    /// A paused client stays unavailable until the host replaces it.
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    fn fail<T>(&self, message: &str) -> Result<T, String> {
        self.paused.store(true, Ordering::Release);
        Err(message.to_owned())
    }

    fn protocol_error<T>(&self) -> Result<T, String> {
        self.fail("决策 IPC 响应异常，相关成长已暂停")
    }

    fn call(&self, request: Request) -> Result<Response, String> {
        if self.paused.load(Ordering::Acquire) {
            return Err("决策连接异常，相关成长已暂停".into());
        }
        #[cfg(unix)]
        {
            match self.exchange(&request) {
                Ok(response) => Ok(response),
                Err(message) => self.fail(&message),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = request;
            self.fail("本地决策 IPC 仅支持 Unix 域套接字，相关成长已暂停")
        }
    }

    #[cfg(unix)]
    fn exchange(&self, request: &Request) -> Result<Response, String> {
        use std::os::unix::net::UnixStream;
        use std::time::Duration;

        let mut stream = UnixStream::connect(&self.path)
            .map_err(|_| "决策服务不可用，相关成长已暂停")?;
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
        let mut client_nonce = [0u8; 32];
        getrandom::fill(&mut client_nonce)
            .map_err(|_| "无法生成决策 IPC 挑战，相关成长已暂停")?;
        write_frame(
            &mut stream,
            &Hello {
                protocol: PROTOCOL,
                client_id: self.client_id.clone(),
                nonce: client_nonce,
            },
        )?;
        let challenge: Challenge = read_frame(&mut stream)?;
        if challenge.protocol != PROTOCOL {
            return Err("决策 IPC 协议版本不匹配，相关成长已暂停".into());
        }
        let proof = mac(
            &self.token,
            CLIENT_LABEL,
            &client_nonce,
            &challenge.nonce,
        );
        write_frame(&mut stream, &Auth { proof })?;
        let ready: Ready = read_frame(&mut stream)?;
        if !verify_mac(
            &self.token,
            SERVER_LABEL,
            &client_nonce,
            &challenge.nonce,
            &ready.proof,
        ) {
            return Err("决策服务认证失败，相关成长已暂停".into());
        }
        write_frame(&mut stream, request)?;
        read_frame(&mut stream)
    }
}

impl DecisionPort for DecisionClient {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        match self.call(Request::Consume {
            grant: grant.clone(),
            actual: actual.clone(),
        }) {
            Ok(Response::Receipt { receipt }) => Ok(receipt),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn consume_for_instance(
        &self,
        grant: &Authorization,
        actual: &Change,
    ) -> Result<Receipt, String> {
        match self.call(Request::ConsumeForInstance {
            grant: grant.clone(),
            actual: actual.clone(),
        }) {
            Ok(Response::Receipt { receipt }) => Ok(receipt),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        match self.call(Request::Report { report }) {
            Ok(Response::Done) => Ok(()),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn confirm_execution_instance(
        &self,
        expected: Option<&ExecutionInstance>,
    ) -> Result<(), String> {
        let current = <Self as DecisionService>::execution_instance(self)?;
        if current.as_ref() == expected {
            Ok(())
        } else {
            Err("执行实例已失效".into())
        }
    }
}

impl DecisionService for DecisionClient {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        match self.call(Request::Decide { proposal }) {
            Ok(Response::Decided { decision }) => Ok(decision),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        match self.call(Request::Get { id: id.to_owned() }) {
            Ok(Response::Record { record }) => Ok(record),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        match self.call(Request::Recent { limit }) {
            Ok(Response::Records { records }) => Ok(records),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        match self.call(Request::Instance) {
            Ok(Response::Instance { instance }) => Ok(instance),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn activate_execution_instance(
        &self,
        grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        match self.call(Request::Activate {
            grant: grant.clone(),
        }) {
            Ok(Response::Activated { instance }) => Ok(instance),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn pause_execution_admission(&self) -> Result<(), String> {
        match self.call(Request::PauseAdmission) {
            Ok(Response::Done) => Ok(()),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn resume_execution_admission(&self) -> Result<(), String> {
        match self.call(Request::ResumeAdmission) {
            Ok(Response::Done) => Ok(()),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn pause_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        match self.call(Request::PauseAdmissionFor {
            grant: grant.clone(),
        }) {
            Ok(Response::Done) => Ok(()),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn resume_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        match self.call(Request::ResumeAdmissionFor {
            grant: grant.clone(),
        }) {
            Ok(Response::Done) => Ok(()),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        match self.call(Request::AdmissionPaused) {
            Ok(Response::Admission { paused }) => Ok(paused),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn execution_in_flight(&self) -> Result<bool, String> {
        match self.call(Request::InFlight) {
            Ok(Response::InFlight { in_flight }) => Ok(in_flight),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }
}

/// Server side of the local decision adapter. It owns the `Authority` and its store. Each
/// connection authenticates both sides before a single framed request is served.
pub struct DecisionServer {
    #[cfg(unix)]
    listener: std::os::unix::net::UnixListener,
    #[cfg(unix)]
    authority: Arc<Authority>,
    #[cfg(unix)]
    credentials: Arc<Vec<ServerCredential>>,
}

impl DecisionServer {
    pub fn bind(
        path: impl AsRef<Path>,
        authority: Authority,
        credentials: Vec<ServerCredential>,
    ) -> Result<Self, String> {
        #[cfg(unix)]
        {
            for (index, credential) in credentials.iter().enumerate() {
                if credential.id.is_empty()
                    || credential
                        .proposers
                        .iter()
                        .any(|principal| principal.kind.is_empty() || principal.id.is_empty())
                {
                    return Err("决策 IPC 凭据配置无效".into());
                }
                if credentials[..index]
                    .iter()
                    .any(|other| other.id == credential.id)
                {
                    return Err("决策 IPC 客户端标识重复".into());
                }
            }
            use std::os::unix::fs::PermissionsExt;
            let listener = std::os::unix::net::UnixListener::bind(path.as_ref())
                .map_err(|error| format!("无法绑定决策 IPC 套接字：{error}"))?;
            if let Err(error) = std::fs::set_permissions(
                path.as_ref(),
                std::fs::Permissions::from_mode(0o600),
            ) {
                let _ = std::fs::remove_file(path.as_ref());
                return Err(format!("无法保护决策 IPC 套接字权限：{error}"));
            }
            Ok(Self {
                listener,
                authority: Arc::new(authority),
                credentials: Arc::new(credentials),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (path.as_ref(), authority, credentials);
            Err("本地决策 IPC 仅支持 Unix 域套接字".into())
        }
    }

    pub fn serve(&self) -> Result<(), String> {
        #[cfg(unix)]
        {
            use std::time::Duration;

            for connection in self.listener.incoming() {
                let Ok(stream) = connection else { continue };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
                let authority = self.authority.clone();
                let credentials = self.credentials.clone();
                std::thread::spawn(move || {
                    let _ = handle_connection(stream, &authority, &credentials);
                });
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            Err("本地决策 IPC 仅支持 Unix 域套接字".into())
        }
    }
}

#[cfg(unix)]
type HmacSha256 = hmac::Hmac<sha2::Sha256>;

#[cfg(unix)]
fn mac(
    token: &[u8; 32],
    label: &[u8],
    client_nonce: &[u8; 32],
    server_nonce: &[u8; 32],
) -> [u8; 32] {
    use hmac::{KeyInit, Mac};

    let mut instance = HmacSha256::new_from_slice(token).expect("HMAC accepts any key length");
    instance.update(label);
    instance.update(client_nonce);
    instance.update(server_nonce);
    let bytes = instance.finalize().into_bytes();
    let mut output = [0u8; 32];
    output.copy_from_slice(&bytes);
    output
}

#[cfg(unix)]
fn verify_mac(
    token: &[u8; 32],
    label: &[u8],
    client_nonce: &[u8; 32],
    server_nonce: &[u8; 32],
    proof: &[u8; 32],
) -> bool {
    use hmac::{KeyInit, Mac};

    let mut instance = HmacSha256::new_from_slice(token).expect("HMAC accepts any key length");
    instance.update(label);
    instance.update(client_nonce);
    instance.update(server_nonce);
    instance.verify_slice(proof).is_ok()
}

#[cfg(unix)]
fn write_frame<T: Serialize>(
    stream: &mut std::os::unix::net::UnixStream,
    value: &T,
) -> Result<(), String> {
    use std::io::Write;

    let encoded = serde_json::to_vec(value)
        .map_err(|_| "决策 IPC 消息无法编码，相关成长已暂停")?;
    if encoded.is_empty() || encoded.len() > MAX_FRAME {
        return Err("决策 IPC 消息超过大小限制，相关成长已暂停".into());
    }
    let length = u32::try_from(encoded.len())
        .map_err(|_| "决策 IPC 消息超过大小限制，相关成长已暂停".to_string())?;
    stream
        .write_all(&length.to_be_bytes())
        .map_err(|_| "决策 IPC 连接中断，相关成长已暂停")?;
    stream
        .write_all(&encoded)
        .map_err(|_| "决策 IPC 连接中断，相关成长已暂停")?;
    stream
        .flush()
        .map_err(|_| "决策 IPC 连接中断，相关成长已暂停")?;
    Ok(())
}

#[cfg(unix)]
fn read_frame<T: serde::de::DeserializeOwned>(
    stream: &mut std::os::unix::net::UnixStream,
) -> Result<T, String> {
    use std::io::Read;

    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .map_err(|_| "决策 IPC 连接中断，相关成长已暂停")?;
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 || length > MAX_FRAME {
        return Err("决策 IPC 消息超过大小限制，相关成长已暂停".into());
    }
    let mut encoded = vec![0u8; length];
    stream
        .read_exact(&mut encoded)
        .map_err(|_| "决策 IPC 连接中断，相关成长已暂停")?;
    serde_json::from_slice(&encoded)
        .map_err(|_| "决策 IPC 消息无法解析，相关成长已暂停".to_string())
}

#[cfg(unix)]
fn handle_connection(
    mut stream: std::os::unix::net::UnixStream,
    authority: &Authority,
    credentials: &[ServerCredential],
) -> Result<(), String> {
    let hello: Hello = read_frame(&mut stream)?;
    if hello.protocol != PROTOCOL {
        return Err("决策 IPC 协议版本不匹配".into());
    }
    let credential = credentials
        .iter()
        .find(|credential| credential.id == hello.client_id)
        .ok_or("未知决策 IPC 客户端")?;
    let mut server_nonce = [0u8; 32];
    getrandom::fill(&mut server_nonce).map_err(|_| "无法生成决策 IPC 挑战".to_string())?;
    write_frame(
        &mut stream,
        &Challenge {
            protocol: PROTOCOL,
            nonce: server_nonce,
        },
    )?;
    let auth: Auth = read_frame(&mut stream)?;
    if !verify_mac(
        &credential.token,
        CLIENT_LABEL,
        &hello.nonce,
        &server_nonce,
        &auth.proof,
    ) {
        return Err("决策 IPC 客户端认证失败".into());
    }
    let server_proof = mac(
        &credential.token,
        SERVER_LABEL,
        &hello.nonce,
        &server_nonce,
    );
    write_frame(&mut stream, &Ready { proof: server_proof })?;
    let request: Request = read_frame(&mut stream)?;
    let response = match request {
        Request::Decide { proposal } => {
            if credential.proposers.contains(&proposal.proposer) {
                match authority.decide(proposal) {
                    Ok(decision) => Response::Decided { decision },
                    Err(message) => Response::Error { message },
                }
            } else {
                Response::Error {
                    message: "提案发起者身份不受信任".into(),
                }
            }
        }
        Request::Get { id } => match authority.get(&id) {
            Ok(record) => Response::Record { record },
            Err(message) => Response::Error { message },
        },
        Request::Recent { limit } => match authority.recent(limit) {
            Ok(records) => Response::Records { records },
            Err(message) => Response::Error { message },
        },
        Request::Consume { grant, actual } => match authority.consume(&grant, &actual) {
            Ok(receipt) => Response::Receipt { receipt },
            Err(message) => Response::Error { message },
        },
        Request::ConsumeForInstance { grant, actual } => {
            match authority.consume_for_instance(&grant, &actual) {
                Ok(receipt) => Response::Receipt { receipt },
                Err(message) => Response::Error { message },
            }
        }
        Request::Report { report } => match authority.report(report) {
            Ok(()) => Response::Done,
            Err(message) => Response::Error { message },
        },
        Request::Instance => match authority.execution_instance() {
            Ok(instance) => Response::Instance { instance },
            Err(message) => Response::Error { message },
        },
        Request::Activate { grant } => match authority.activate_execution_instance(&grant) {
            Ok(instance) => Response::Activated { instance },
            Err(message) => Response::Error { message },
        },
        Request::PauseAdmission => match authority.pause_execution_admission() {
            Ok(()) => Response::Done,
            Err(message) => Response::Error { message },
        },
        Request::ResumeAdmission => match authority.resume_execution_admission() {
            Ok(()) => Response::Done,
            Err(message) => Response::Error { message },
        },
        Request::PauseAdmissionFor { grant } => {
            match authority.pause_execution_admission_for(&grant) {
                Ok(()) => Response::Done,
                Err(message) => Response::Error { message },
            }
        }
        Request::ResumeAdmissionFor { grant } => {
            match authority.resume_execution_admission_for(&grant) {
                Ok(()) => Response::Done,
                Err(message) => Response::Error { message },
            }
        }
        Request::AdmissionPaused => match authority.execution_admission_paused() {
            Ok(paused) => Response::Admission { paused },
            Err(message) => Response::Error { message },
        },
        Request::InFlight => match authority.execution_in_flight() {
            Ok(in_flight) => Response::InFlight { in_flight },
            Err(message) => Response::Error { message },
        },
    };
    write_frame(&mut stream, &response)
}
