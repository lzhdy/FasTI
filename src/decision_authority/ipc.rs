//! Optional local inter-process adapter. The decision process owns the authority and its store;
//! clients hold no database handle and cannot modify records. Unix uses authenticated local
//! domain sockets, Windows uses current-user named pipes. Other platforms have no transport.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(feature = "model-growth-review")]
use super::model_review::{ReviewProgress, ReviewTrialReply};
#[cfg(feature = "observability")]
use super::{
    evidence::{self, Check, EvidenceChecks},
    ProposalSource,
};
use super::{Authority, GrowthFeedbackDelivery};
use crate::authority_contracts::{
    millis, ApplicationReceipt, ApplicationStatus, Authorization, Change, Decision, DecisionPort,
    DecisionRecord, DecisionService, ExecutionInstance, ExecutionReport, GrowthApplication,
    GrowthApplicationRecord, GrowthCandidate, GrowthFeedback, GrowthFeedbackStatus, Principal,
    Proposal, Receipt,
};

#[cfg(any(unix, windows))]
const PROTOCOL: u16 = 2;
#[cfg(any(unix, windows))]
const MAX_FRAME: usize = 16 * 1024 * 1024;

#[cfg(any(unix, windows))]
const CLIENT_LABEL: &[u8] = b"fasti-decision-ipc/client/v1";
#[cfg(any(unix, windows))]
const SERVER_LABEL: &[u8] = b"fasti-decision-ipc/server/v1";

/// A local client identity and the proposers it may submit. A client cannot claim another
/// principal through a proposal.
pub struct ServerCredential {
    pub id: String,
    pub token: [u8; 32],
    pub proposers: Vec<Principal>,
}

#[cfg(any(unix, windows))]
#[derive(Serialize, Deserialize)]
struct Hello {
    protocol: u16,
    client_id: String,
    nonce: [u8; 32],
}

#[cfg(any(unix, windows))]
#[derive(Serialize, Deserialize)]
struct Challenge {
    protocol: u16,
    nonce: [u8; 32],
}

#[cfg(any(unix, windows))]
#[derive(Serialize, Deserialize)]
struct Auth {
    proof: [u8; 32],
}

#[cfg(any(unix, windows))]
#[derive(Serialize, Deserialize)]
struct Ready {
    proof: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Request {
    #[cfg(feature = "observability")]
    CheckEvidence {
        check: Check,
    },
    Decide {
        proposal: Proposal,
    },
    Get {
        id: String,
    },
    Recent {
        limit: usize,
    },
    Consume {
        grant: Authorization,
        actual: Change,
    },
    ConsumeForInstance {
        grant: Authorization,
        actual: Change,
    },
    Report {
        report: ExecutionReport,
    },
    Instance,
    Activate {
        grant: Authorization,
    },
    PauseAdmission,
    ResumeAdmission,
    PauseAdmissionFor {
        grant: Authorization,
    },
    ResumeAdmissionFor {
        grant: Authorization,
    },
    AdmissionPaused,
    InFlight,
    SubmitGrowthApplication {
        application: GrowthApplication,
    },
    SubmitGrowthApplicationDocument {
        document: Value,
    },
    GetGrowthApplication {
        id: String,
    },
    GrowthApplications {
        limit: usize,
    },
    GrowthCandidates {
        limit: usize,
    },
    ReviewGrowthApplication {
        application_id: String,
    },
    #[cfg(feature = "model-growth-review")]
    AdvanceModelGrowthReview {
        application_id: String,
        trial: Option<ReviewTrialReply>,
    },
    ReviewNextGrowthApplication,
    ReviewPendingGrowthApplications {
        limit: usize,
    },
    GrowthFeedback {
        limit: usize,
    },
    PendingGrowthFeedback {
        limit: usize,
    },
    MarkGrowthFeedbackDelivered {
        id: String,
    },
    GrowthApplicationGrant {
        application_id: String,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Response {
    #[cfg(feature = "observability")]
    EvidenceChecked {
        decision: Option<Decision>,
    },
    Decided {
        decision: Decision,
    },
    Record {
        record: Option<DecisionRecord>,
    },
    Records {
        records: Vec<DecisionRecord>,
    },
    Receipt {
        receipt: Receipt,
    },
    Instance {
        instance: Option<ExecutionInstance>,
    },
    Activated {
        instance: ExecutionInstance,
    },
    Admission {
        paused: bool,
    },
    InFlight {
        in_flight: bool,
    },
    ApplicationSubmitted {
        receipt: ApplicationReceipt,
    },
    GrowthRecord {
        record: Option<GrowthApplicationRecord>,
    },
    GrowthRecords {
        records: Vec<GrowthApplicationRecord>,
    },
    CandidateList {
        candidates: Vec<GrowthCandidate>,
    },
    FeedbackList {
        feedback: Vec<GrowthFeedback>,
    },
    PendingFeedbackList {
        feedback: Vec<GrowthFeedback>,
    },
    GrowthReviewed {
        decision: Decision,
    },
    #[cfg(feature = "model-growth-review")]
    ModelGrowthReviewAdvanced {
        progress: ReviewProgress,
    },
    GrowthReviewNext {
        decision: Option<Decision>,
    },
    GrowthReviewsPending {
        decisions: Vec<Decision>,
    },
    GrowthGrant {
        grant: Option<Authorization>,
    },
    GrowthFeedbackMarked {
        updated: bool,
    },
    Done,
    Error {
        message: String,
    },
}

/// Client side of the local decision adapter. Bearer credentials stay in request frames over
/// an authenticated local socket. Any connection, authentication or protocol failure pauses
/// this client fail-closed and is never retried or replayed automatically.
pub struct DecisionClient {
    #[cfg(any(unix, windows))]
    path: PathBuf,
    #[cfg(any(unix, windows))]
    client_id: String,
    #[cfg(any(unix, windows))]
    token: [u8; 32],
    paused: AtomicBool,
    growth_delivery: Mutex<Option<Arc<dyn GrowthFeedbackDelivery>>>,
}

impl DecisionClient {
    pub fn new(path: impl Into<PathBuf>, client_id: impl Into<String>, token: [u8; 32]) -> Self {
        #[cfg(any(unix, windows))]
        {
            Self {
                path: path.into(),
                client_id: client_id.into(),
                token,
                paused: AtomicBool::new(false),
                growth_delivery: Mutex::new(None),
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _: PathBuf = path.into();
            let _: String = client_id.into();
            let _ = token;
            Self {
                paused: AtomicBool::new(false),
                growth_delivery: Mutex::new(None),
            }
        }
    }

    /// Attach the local session router used when this client delivers pending
    /// growth feedback to an active session and acknowledges the durable record.
    pub fn set_growth_feedback_delivery(&self, delivery: Arc<dyn GrowthFeedbackDelivery>) {
        *self
            .growth_delivery
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(delivery);
    }

    #[cfg(feature = "model-growth-review")]
    pub fn advance_model_growth_review(
        &self,
        application_id: &str,
        trial: Option<ReviewTrialReply>,
    ) -> Result<ReviewProgress, String> {
        match self.call(Request::AdvanceModelGrowthReview {
            application_id: application_id.into(),
            trial,
        }) {
            Ok(Response::ModelGrowthReviewAdvanced { progress }) => Ok(progress),
            Ok(Response::Error { message }) | Err(message) => Err(message),
            Ok(_) => self.protocol_error(),
        }
    }

    #[cfg(feature = "observability")]
    pub fn check_evidence(&self, check: Check) -> Result<Option<Decision>, String> {
        match self.call(Request::CheckEvidence { check }) {
            Ok(Response::EvidenceChecked { decision }) => Ok(decision),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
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
        #[cfg(any(unix, windows))]
        {
            match self.exchange(&request) {
                Ok(response) => Ok(response),
                Err(message) => self.fail(&message),
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = request;
            self.fail("当前平台没有可用的本地决策 IPC 传输，相关成长已暂停")
        }
    }

    #[cfg(any(unix, windows))]
    fn exchange(&self, request: &Request) -> Result<Response, String> {
        let mut stream = connect_stream(&self.path)?;
        set_io_timeouts(&mut stream);
        let mut client_nonce = [0u8; 32];
        getrandom::fill(&mut client_nonce).map_err(|_| "无法生成决策 IPC 挑战，相关成长已暂停")?;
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
        let proof = mac(&self.token, CLIENT_LABEL, &client_nonce, &challenge.nonce);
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
        #[cfg(all(unix, feature = "model-growth-review"))]
        if matches!(request, Request::AdvanceModelGrowthReview { .. }) {
            let wait = super::model_review::MODEL_TIMEOUT + std::time::Duration::from_secs(15);
            stream
                .set_read_timeout(Some(wait))
                .map_err(|_| "无法设置评审 IPC 等待时限")?;
        }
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

    fn submit_growth_application(
        &self,
        application: GrowthApplication,
    ) -> Result<ApplicationReceipt, String> {
        match self.call(Request::SubmitGrowthApplication { application }) {
            Ok(Response::ApplicationSubmitted { receipt }) => Ok(receipt),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn submit_growth_application_document(
        &self,
        document: Value,
    ) -> Result<ApplicationReceipt, String> {
        match self.call(Request::SubmitGrowthApplicationDocument { document }) {
            Ok(Response::ApplicationSubmitted { receipt }) => Ok(receipt),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn get_growth_application(&self, id: &str) -> Result<Option<GrowthApplicationRecord>, String> {
        match self.call(Request::GetGrowthApplication { id: id.to_owned() }) {
            Ok(Response::GrowthRecord { record }) => Ok(record),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn growth_applications(&self, limit: usize) -> Result<Vec<GrowthApplicationRecord>, String> {
        match self.call(Request::GrowthApplications { limit }) {
            Ok(Response::GrowthRecords { records }) => Ok(records),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn growth_candidates(&self, limit: usize) -> Result<Vec<GrowthCandidate>, String> {
        match self.call(Request::GrowthCandidates { limit }) {
            Ok(Response::CandidateList { candidates }) => Ok(candidates),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn review_growth_application(&self, application_id: &str) -> Result<Decision, String> {
        match self.call(Request::ReviewGrowthApplication {
            application_id: application_id.to_owned(),
        }) {
            Ok(Response::GrowthReviewed { decision }) => Ok(decision),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn review_next_growth_application(&self) -> Result<Option<Decision>, String> {
        match self.call(Request::ReviewNextGrowthApplication) {
            Ok(Response::GrowthReviewNext { decision }) => Ok(decision),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn review_pending_growth_applications(&self, limit: usize) -> Result<Vec<Decision>, String> {
        match self.call(Request::ReviewPendingGrowthApplications { limit }) {
            Ok(Response::GrowthReviewsPending { decisions }) => Ok(decisions),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        match self.call(Request::GrowthFeedback { limit }) {
            Ok(Response::FeedbackList { feedback }) => Ok(feedback),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn pending_growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        match self.call(Request::PendingGrowthFeedback { limit }) {
            Ok(Response::PendingFeedbackList { feedback }) => Ok(feedback),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn deliver_pending_growth_feedback(&self) -> Result<Vec<GrowthFeedback>, String> {
        let pending = <Self as DecisionService>::pending_growth_feedback(self, 10_000)?;
        let delivery = self
            .growth_delivery
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let Some(delivery) = delivery else {
            return Ok(Vec::new());
        };
        let mut delivered = Vec::new();
        for mut feedback in pending {
            let sent = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                delivery.deliver(&feedback)
            }))
            .unwrap_or(false);
            if !sent {
                continue;
            }
            if <Self as DecisionService>::mark_growth_feedback_delivered(self, &feedback.id)? {
                feedback.status = GrowthFeedbackStatus::Delivered;
                feedback.delivered_at_ms = Some(millis());
                delivered.push(feedback);
            }
        }
        Ok(delivered)
    }

    fn mark_growth_feedback_delivered(&self, id: &str) -> Result<bool, String> {
        match self.call(Request::MarkGrowthFeedbackDelivered { id: id.to_owned() }) {
            Ok(Response::GrowthFeedbackMarked { updated }) => Ok(updated),
            Ok(Response::Error { message }) => Err(message),
            Ok(_) => self.protocol_error(),
            Err(message) => Err(message),
        }
    }

    fn growth_application_grant(
        &self,
        application_id: &str,
    ) -> Result<Option<Authorization>, String> {
        match self.call(Request::GrowthApplicationGrant {
            application_id: application_id.to_owned(),
        }) {
            Ok(Response::GrowthGrant { grant }) => Ok(grant),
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
    #[cfg(windows)]
    listener: WindowsPipeListener,
    #[cfg(any(unix, windows))]
    authority: Arc<Authority>,
    #[cfg(any(unix, windows))]
    credentials: Arc<Vec<ServerCredential>>,
    #[cfg(all(any(unix, windows), feature = "observability"))]
    evidence: Option<Arc<EvidenceChecks>>,
}

impl DecisionServer {
    pub fn bind(
        path: impl AsRef<Path>,
        authority: Authority,
        credentials: Vec<ServerCredential>,
    ) -> Result<Self, String> {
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
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let listener = std::os::unix::net::UnixListener::bind(path.as_ref())
                .map_err(|error| format!("无法绑定决策 IPC 套接字：{error}"))?;
            if let Err(error) =
                std::fs::set_permissions(path.as_ref(), std::fs::Permissions::from_mode(0o600))
            {
                let _ = std::fs::remove_file(path.as_ref());
                return Err(format!("无法保护决策 IPC 套接字权限：{error}"));
            }
            Ok(Self {
                listener,
                authority: Arc::new(authority),
                credentials: Arc::new(credentials),
                #[cfg(feature = "observability")]
                evidence: None,
            })
        }
        #[cfg(windows)]
        {
            let listener = WindowsPipeListener::bind(path.as_ref())?;
            Ok(Self {
                listener,
                authority: Arc::new(authority),
                credentials: Arc::new(credentials),
                #[cfg(feature = "observability")]
                evidence: None,
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (path.as_ref(), authority, credentials);
            Err("当前平台没有可用的本地决策 IPC 传输".into())
        }
    }

    #[cfg(all(any(unix, windows), feature = "observability"))]
    pub fn with_evidence(mut self, checks: EvidenceChecks) -> Self {
        self.evidence = Some(Arc::new(checks));
        self
    }

    #[cfg(any(unix, windows))]
    pub fn serve(&self) -> Result<(), String> {
        loop {
            let Ok(mut stream) = self.accept() else {
                continue;
            };
            set_io_timeouts(&mut stream);
            let authority = self.authority.clone();
            let credentials = self.credentials.clone();
            #[cfg(feature = "observability")]
            let checks = self.evidence.clone();
            std::thread::spawn(move || {
                let _ = handle_connection(
                    stream,
                    &authority,
                    &credentials,
                    #[cfg(feature = "observability")]
                    checks.as_deref(),
                );
            });
        }
    }

    #[cfg(unix)]
    fn accept(&self) -> Result<DecisionStream, String> {
        self.listener
            .accept()
            .map(|(stream, _)| stream)
            .map_err(|_| "接受决策 IPC 连接失败".into())
    }

    #[cfg(windows)]
    fn accept(&self) -> Result<DecisionStream, String> {
        self.listener.accept()
    }

    #[cfg(not(any(unix, windows)))]
    pub fn serve(&self) -> Result<(), String> {
        Err("当前平台没有可用的本地决策 IPC 传输".into())
    }
}

#[cfg(unix)]
type DecisionStream = std::os::unix::net::UnixStream;
#[cfg(windows)]
type DecisionStream = std::fs::File;

#[cfg(unix)]
fn connect_stream(path: &Path) -> Result<DecisionStream, String> {
    DecisionStream::connect(path).map_err(|_| "决策服务不可用，相关成长已暂停".into())
}

#[cfg(unix)]
fn set_io_timeouts(stream: &mut DecisionStream) {
    use std::time::Duration;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
}

#[cfg(windows)]
fn set_io_timeouts(_stream: &mut DecisionStream) {}

#[cfg(windows)]
fn wide_path(path: &Path) -> Result<Vec<u16>, String> {
    use std::os::windows::ffi::OsStrExt;
    let name = path.as_os_str().to_string_lossy();
    if !name.to_ascii_lowercase().starts_with(r"\\.\pipe\") {
        return Err("Windows 决策 IPC 需要完整的 \\\\.\\pipe\\ 管道名".into());
    }
    Ok(path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect())
}

#[cfg(windows)]
fn connect_stream(path: &Path) -> Result<DecisionStream, String> {
    use std::fs::OpenOptions;
    use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
    use windows_sys::Win32::System::Pipes::WaitNamedPipeW;

    let name = wide_path(path)?;
    for attempt in 0..20 {
        match OpenOptions::new().read(true).write(true).open(path) {
            Ok(stream) => return Ok(stream),
            Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) && attempt < 19 => {
                unsafe { WaitNamedPipeW(name.as_ptr(), 1000) };
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            Err(_) => return Err("决策服务不可用，相关成长已暂停".into()),
        }
    }
    Err("决策服务忙，相关成长已暂停".into())
}

#[cfg(windows)]
struct PipeSecurity(*mut core::ffi::c_void);

#[cfg(windows)]
impl PipeSecurity {
    fn new() -> Result<Self, String> {
        use windows_sys::Win32::Security::Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
        };
        use windows_sys::Win32::Security::PSECURITY_DESCRIPTOR;

        let sddl: Vec<u16> = "D:P(A;;GA;;;OW)(A;;GA;;;SY)"
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();
        let mut descriptor: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        let converted = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor,
                std::ptr::null_mut(),
            )
        };
        if converted == 0 || descriptor.is_null() {
            return Err("无法保护决策 IPC 管道权限".into());
        }
        Ok(Self(descriptor))
    }

    fn attributes(&self) -> windows_sys::Win32::Security::SECURITY_ATTRIBUTES {
        windows_sys::Win32::Security::SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<windows_sys::Win32::Security::SECURITY_ATTRIBUTES>()
                as u32,
            lpSecurityDescriptor: self.0,
            bInheritHandle: 0,
        }
    }
}

#[cfg(windows)]
impl Drop for PipeSecurity {
    fn drop(&mut self) {
        unsafe { windows_sys::Win32::Foundation::LocalFree(self.0) };
    }
}

#[cfg(windows)]
struct WindowsPipeListener {
    name: Vec<u16>,
    next: std::sync::Mutex<isize>,
}

#[cfg(windows)]
impl WindowsPipeListener {
    fn bind(path: &Path) -> Result<Self, String> {
        let name = wide_path(path)?;
        let handle = create_pipe(&name)?;
        Ok(Self {
            name,
            next: std::sync::Mutex::new(handle as isize),
        })
    }

    fn accept(&self) -> Result<DecisionStream, String> {
        use std::os::windows::io::FromRawHandle;
        use windows_sys::Win32::Foundation::{
            CloseHandle, GetLastError, ERROR_PIPE_CONNECTED, INVALID_HANDLE_VALUE,
        };
        use windows_sys::Win32::System::Pipes::ConnectNamedPipe;

        let mut slot = self
            .next
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let handle = if *slot == INVALID_HANDLE_VALUE as isize {
            create_pipe(&self.name)? as isize
        } else {
            let handle = *slot;
            *slot = INVALID_HANDLE_VALUE as isize;
            handle
        };
        drop(slot);

        let connected = unsafe { ConnectNamedPipe(handle as _, std::ptr::null_mut()) };
        if connected == 0 && unsafe { GetLastError() } != ERROR_PIPE_CONNECTED {
            unsafe { CloseHandle(handle as _) };
            return Err("接受决策 IPC 连接失败".into());
        }
        let stream = unsafe { std::fs::File::from_raw_handle(handle as _) };
        if let Ok(next) = create_pipe(&self.name) {
            *self
                .next
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = next as isize;
        }
        Ok(stream)
    }
}

#[cfg(windows)]
fn create_pipe(name: &[u16]) -> Result<*mut core::ffi::c_void, String> {
    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::Storage::FileSystem::{FILE_FLAG_WRITE_THROUGH, PIPE_ACCESS_DUPLEX};
    use windows_sys::Win32::System::Pipes::{
        CreateNamedPipeW, PIPE_READMODE_BYTE, PIPE_TYPE_BYTE, PIPE_UNLIMITED_INSTANCES, PIPE_WAIT,
    };

    let security = PipeSecurity::new()?;
    let attributes = security.attributes();
    let handle = unsafe {
        CreateNamedPipeW(
            name.as_ptr(),
            PIPE_ACCESS_DUPLEX | FILE_FLAG_WRITE_THROUGH,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT,
            PIPE_UNLIMITED_INSTANCES,
            64 * 1024,
            64 * 1024,
            0,
            &attributes,
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        Err("无法创建决策 IPC 命名管道".into())
    } else {
        Ok(handle)
    }
}

#[cfg(any(unix, windows))]
type HmacSha256 = hmac::Hmac<sha2::Sha256>;

#[cfg(any(unix, windows))]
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

#[cfg(any(unix, windows))]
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

#[cfg(any(unix, windows))]
fn write_frame<T: Serialize, W: std::io::Write>(stream: &mut W, value: &T) -> Result<(), String> {
    let encoded = serde_json::to_vec(value).map_err(|_| "决策 IPC 消息无法编码，相关成长已暂停")?;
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

#[cfg(any(unix, windows))]
fn read_frame<T: serde::de::DeserializeOwned, R: std::io::Read>(
    stream: &mut R,
) -> Result<T, String> {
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

#[cfg(any(unix, windows))]
fn handle_connection<S: std::io::Read + std::io::Write>(
    mut stream: S,
    authority: &Authority,
    credentials: &[ServerCredential],
    #[cfg(feature = "observability")] checks: Option<&EvidenceChecks>,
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
    let server_proof = mac(&credential.token, SERVER_LABEL, &hello.nonce, &server_nonce);
    write_frame(
        &mut stream,
        &Ready {
            proof: server_proof,
        },
    )?;
    let request: Request = read_frame(&mut stream)?;
    let response = match request {
        #[cfg(feature = "observability")]
        Request::CheckEvidence { check } => {
            let result = if credential.proposers.contains(&evidence::proposer()) {
                checks
                    .ok_or_else(|| "未配置证据检查".to_string())
                    .and_then(|checks| {
                        checks
                            .source(check)
                            .next_proposal()?
                            .map(|proposal| authority.decide(proposal))
                            .transpose()
                    })
            } else {
                Err("客户端未获准触发证据检查".into())
            };
            match result {
                Ok(decision) => Response::EvidenceChecked { decision },
                Err(message) => Response::Error { message },
            }
        }
        #[cfg(feature = "observability")]
        Request::Decide { proposal } if proposal.proposer == evidence::proposer() => {
            Response::Error {
                message: "证据提案由决策服务生成".into(),
            }
        }
        Request::Decide { proposal } => {
            #[cfg(feature = "model-growth-review")]
            let internal = proposal.proposer == super::model_review::trial_proposer();
            #[cfg(not(feature = "model-growth-review"))]
            let internal = false;
            if !internal && credential.proposers.contains(&proposal.proposer) {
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
        Request::SubmitGrowthApplication { application } => {
            if trusted_growth_applicant(&credential.proposers, &application.applicant) {
                match authority.submit_growth_application(application) {
                    Ok(receipt) => Response::ApplicationSubmitted { receipt },
                    Err(message) => Response::Error { message },
                }
            } else {
                Response::Error {
                    message: "成长申请发起者身份不受信任".into(),
                }
            }
        }
        Request::SubmitGrowthApplicationDocument { document } => {
            let trusted = document_applicant(&document).is_some_and(|applicant| {
                trusted_growth_applicant(&credential.proposers, &applicant)
            });
            if trusted {
                match authority.submit_growth_application_document(document) {
                    Ok(receipt) => Response::ApplicationSubmitted { receipt },
                    Err(message) => Response::Error { message },
                }
            } else {
                Response::Error {
                    message: "成长申请发起者身份不受信任".into(),
                }
            }
        }
        Request::GetGrowthApplication { id } => match authority.get_growth_application(&id) {
            Ok(record) => Response::GrowthRecord { record },
            Err(message) => Response::Error { message },
        },
        Request::GrowthApplications { limit } => match authority.growth_applications(limit) {
            Ok(records) => Response::GrowthRecords { records },
            Err(message) => Response::Error { message },
        },
        Request::GrowthCandidates { limit } => match authority.growth_candidates(limit) {
            Ok(candidates) => Response::CandidateList { candidates },
            Err(message) => Response::Error { message },
        },
        Request::ReviewGrowthApplication { application_id } => {
            match authority.get_growth_application(&application_id) {
                Ok(Some(record)) => {
                    if growth_record_trusted(&record, &credential.proposers) {
                        match authority.review_growth_application(&application_id) {
                            Ok(decision) => Response::GrowthReviewed { decision },
                            Err(message) => Response::Error { message },
                        }
                    } else {
                        Response::Error {
                            message: "成长申请发起者身份不受信任".into(),
                        }
                    }
                }
                Ok(None) => Response::Error {
                    message: format!("找不到成长申请 {application_id}"),
                },
                Err(message) => Response::Error { message },
            }
        }
        #[cfg(feature = "model-growth-review")]
        Request::AdvanceModelGrowthReview {
            application_id,
            trial,
        } => {
            let result = authority
                .get_growth_application(&application_id)
                .and_then(|record| {
                    if !record
                        .as_ref()
                        .is_some_and(|record| growth_record_trusted(record, &credential.proposers))
                    {
                        return Err("成长申请发起者身份不受信任或申请不存在".into());
                    }
                    authority.advance_model_growth_review(&application_id, trial)
                });
            match result {
                Ok(progress) => Response::ModelGrowthReviewAdvanced { progress },
                Err(message) => Response::Error { message },
            }
        }
        Request::ReviewNextGrowthApplication => {
            let result = review_pending_trusted(authority, &credential.proposers, 1)
                .map(|decisions| decisions.into_iter().next());
            match result {
                Ok(decision) => Response::GrowthReviewNext { decision },
                Err(message) => Response::Error { message },
            }
        }
        Request::ReviewPendingGrowthApplications { limit } => {
            match review_pending_trusted(authority, &credential.proposers, limit) {
                Ok(decisions) => Response::GrowthReviewsPending { decisions },
                Err(message) => Response::Error { message },
            }
        }
        Request::GrowthFeedback { limit } => match authority.growth_feedback(limit) {
            Ok(feedback) => Response::FeedbackList { feedback },
            Err(message) => Response::Error { message },
        },
        Request::PendingGrowthFeedback { limit } => {
            match authority.pending_growth_feedback(limit) {
                Ok(feedback) => Response::PendingFeedbackList { feedback },
                Err(message) => Response::Error { message },
            }
        }
        Request::MarkGrowthFeedbackDelivered { id } => {
            match authority.mark_growth_feedback_delivered(&id) {
                Ok(updated) => Response::GrowthFeedbackMarked { updated },
                Err(message) => Response::Error { message },
            }
        }
        Request::GrowthApplicationGrant { application_id } => {
            let result = (|| -> Result<Option<Authorization>, String> {
                let Some(record) = authority.get_growth_application(&application_id)? else {
                    return Ok(None);
                };
                if !growth_record_trusted(&record, &credential.proposers) {
                    return Err("成长申请发起者身份不受信任".into());
                }
                authority.growth_application_grant(&application_id)
            })();
            match result {
                Ok(grant) => Response::GrowthGrant { grant },
                Err(message) => Response::Error { message },
            }
        }
    };
    write_frame(&mut stream, &response)
}

#[cfg(any(unix, windows))]
fn trusted_growth_applicant(proposers: &[Principal], applicant: &Principal) -> bool {
    let evidence = Principal::new("system", "evidence_growth");
    #[cfg(feature = "model-growth-review")]
    if applicant == &super::model_review::trial_proposer() {
        return false;
    }
    !applicant.kind.trim().is_empty()
        && !applicant.id.trim().is_empty()
        && applicant != &evidence
        && proposers.contains(applicant)
}

#[cfg(any(unix, windows))]
fn document_applicant(document: &Value) -> Option<Principal> {
    let applicant = document.get("applicant")?.as_object()?;
    let kind = applicant.get("kind")?.as_str()?;
    let id = applicant.get("id")?.as_str()?;
    if kind.trim().is_empty() || id.trim().is_empty() {
        return None;
    }
    Some(Principal::new(kind, id))
}

#[cfg(any(unix, windows))]
fn growth_record_trusted(record: &GrowthApplicationRecord, proposers: &[Principal]) -> bool {
    record
        .application
        .as_ref()
        .is_some_and(|application| trusted_growth_applicant(proposers, &application.applicant))
}

#[cfg(any(unix, windows))]
fn review_pending_trusted(
    authority: &Authority,
    proposers: &[Principal],
    limit: usize,
) -> Result<Vec<Decision>, String> {
    let mut decisions = Vec::new();
    if limit == 0 {
        return Ok(decisions);
    }
    let records = authority.growth_applications(10_000)?;
    for record in records {
        if decisions.len() >= limit {
            break;
        }
        if record.status != ApplicationStatus::PendingReview
            || !growth_record_trusted(&record, proposers)
        {
            continue;
        }
        match authority.review_growth_application(&record.id) {
            Ok(decision) => decisions.push(decision),
            Err(error) if error.contains("不在待评审状态") => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(decisions)
}
