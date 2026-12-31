//! Real standalone decision process over Windows named pipes.
#![cfg(windows)]

use std::io::BufRead;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{Change, DecisionPort, DecisionService, ExecutionReport};
use fasthi_loop::decision_authority::ipc::DecisionClient;
use fasthi_loop::decision_authority::{Principal, Proposal, References, Status, Target};
use fasthi_loop::observability::{FactQuery, FactQueryTransport, TcpFactTransport};

const CLIENT_ID: &str = "windows-runtime";
const TOKEN: [u8; 32] = [0x5a; 32];
const TOKEN_HEX: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "fasti-decision-windows-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Observer {
    child: Child,
    address: String,
}

impl Observer {
    fn start(directory: &Scratch) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_fasti-observer"))
            .args([
                "serve",
                "--dir",
                directory.0.join("facts").to_str().unwrap(),
                "--listen",
                "127.0.0.1:0",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line
            .trim()
            .strip_prefix("fasti-observer listening ")
            .unwrap()
            .to_owned();
        Self { child, address }
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        let _ = child_kill(&mut self.child);
    }
}

struct DecisionProcess {
    child: Option<Child>,
    database: PathBuf,
    pipe: PathBuf,
    ready: PathBuf,
    policy: PathBuf,
    observer: String,
}

impl DecisionProcess {
    fn start(directory: &Scratch, observer: &Observer) -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let mut process = Self {
            child: None,
            database: directory.0.join("decisions.sqlite"),
            pipe: PathBuf::from(format!(
                r"\\.\pipe\fasti-decision-{}-{nonce}",
                std::process::id()
            )),
            ready: directory.0.join("ready"),
            policy: directory.0.join("policy.json"),
            observer: observer.address.clone(),
        };
        std::fs::write(
            &process.policy,
            serde_json::json!({
                "decider": {"kind": "policy", "id": "windows-test"},
                "version": "windows-test-1",
                "rules": [{
                    "proposer": {"kind": "model", "id": "agent-model"},
                    "target_kind": "tool",
                    "target_id": "scale",
                    "operations": ["create_tool"],
                    "acceptance": {"status": "applied"}
                }]
            })
            .to_string(),
        )
        .unwrap();
        process.launch();
        process
    }

    fn launch(&mut self) {
        let _ = std::fs::remove_file(&self.ready);
        let mut command = Command::new(env!("CARGO_BIN_EXE_fasti-decision"));
        command.env_clear();
        if let Ok(system_root) = std::env::var("SystemRoot") {
            command.env("SystemRoot", system_root);
        }
        command
            .env("FASTI_DECISION_DB", &self.database)
            .env("FASTI_DECISION_SOCKET", &self.pipe)
            .env("FASTI_DECISION_CLIENT_ID", CLIENT_ID)
            .env("FASTI_DECISION_TOKEN", TOKEN_HEX)
            .env(
                "FASTI_DECISION_PROPOSERS",
                "model:agent-model,model:other,user:test-operator",
            )
            .env("FASTI_DECISION_POLICY", &self.policy)
            .env("FASTI_DECISION_TTL_SECS", "120")
            .env("FASTI_DECISION_READY_FILE", &self.ready)
            .env("FASTI_DECISION_OBSERVER", &self.observer)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut child = command.spawn().expect("启动 fasti-decision 失败");
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.ready.exists() {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("fasti-decision 提前退出：{status}");
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("fasti-decision 启动超时");
            }
            std::thread::sleep(Duration::from_millis(30));
        }
        self.child = Some(child);
    }

    fn client(&self) -> DecisionClient {
        DecisionClient::new(&self.pipe, CLIENT_ID, TOKEN)
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child_kill(&mut child);
        }
        let _ = std::fs::remove_file(&self.ready);
    }

    fn restart(&mut self) {
        self.stop();
        self.launch();
    }
}

impl Drop for DecisionProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

fn child_kill(child: &mut Child) -> std::io::Result<()> {
    let _ = child.kill();
    child.wait().map(|_| ())
}

fn proposal(proposer: Principal, operation: &str) -> Proposal {
    Proposal {
        proposer,
        change: Change {
            scope: "session".into(),
            operation: operation.into(),
            target: Target {
                kind: "tool".into(),
                id: "scale".into(),
                version: None,
            },
            payload: serde_json::json!({"name": "scale"}),
        },
        references: References::default(),
    }
}

#[test]
fn standalone_process_supports_full_contract_restart_and_fail_closed_auth() {
    let directory = Scratch::new();
    let observer = Observer::start(&directory);
    let mut decision = DecisionProcess::start(&directory, &observer);

    let client = decision.client();
    let allowed = proposal(Principal::new("model", "agent-model"), "create_tool");
    let decision_value = client.decide(allowed.clone()).unwrap();
    assert_eq!(decision_value.record.status, Status::Ready);
    let grant = decision_value.authorization.unwrap();
    assert_eq!(grant.change, allowed.change);

    let denied = client
        .decide(proposal(Principal::new("user", "test-operator"), "pin"))
        .unwrap();
    assert_eq!(denied.record.status, Status::Denied);
    assert!(denied.authorization.is_none());

    let receipt = client.consume(&grant, &grant.change).unwrap();
    client
        .report(ExecutionReport {
            receipt,
            result: Ok(()),
        })
        .unwrap();
    assert_eq!(
        client.get(&grant.id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(client.consume(&grant, &grant.change).is_err());

    let untrusted = decision.client();
    assert!(untrusted
        .decide(proposal(Principal::new("model", "intruder"), "create_tool"))
        .is_err());
    assert!(!untrusted.is_paused(), "服务端明确拒绝不应暂停客户端");

    let wrong_token = DecisionClient::new(&decision.pipe, CLIENT_ID, [0x5b; 32]);
    assert!(wrong_token.decide(allowed.clone()).is_err());
    assert!(wrong_token.is_paused());
    assert!(client.recent(10).unwrap().len() >= 2);

    let pending = client.decide(allowed).unwrap().authorization.unwrap();
    decision.stop();
    let disconnected = decision.client();
    assert!(disconnected.recent(10).is_err());
    assert!(disconnected.is_paused());

    decision.restart();
    let restarted = decision.client();
    assert_eq!(
        restarted.get(&grant.id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert_eq!(
        restarted.get(&pending.id).unwrap().unwrap().status,
        Status::Ready
    );
    assert!(
        restarted.consume(&pending, &pending.change).is_err(),
        "重启后旧授权票据必须失效"
    );

    let deadline = Instant::now() + Duration::from_secs(10);
    let facts = loop {
        let page = TcpFactTransport::new(observer.address.clone())
            .query(&FactQuery::new().limit(500))
            .unwrap();
        let matching: Vec<_> = page
            .facts
            .into_iter()
            .filter(|fact| fact.operation_id == grant.id)
            .collect();
        if matching
            .iter()
            .any(|fact| fact.kind == "decision.decided" && fact.status == "approved")
            && matching
                .iter()
                .any(|fact| fact.kind == "decision.execution" && fact.status == "ok")
        {
            break matching;
        }
        if Instant::now() >= deadline {
            panic!("观察进程未收到完整决策事实：{matching:?}");
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    for fact in facts {
        let encoded = fact.json_value().to_string();
        assert!(!encoded.contains(TOKEN_HEX));
        assert!(!encoded.contains("authorization"));
        assert!(!encoded.contains("receipt"));
    }
}
