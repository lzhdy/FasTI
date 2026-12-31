//! Governed selection of the existing model-request recovery policy.
use std::cell::RefCell;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use fasthi_loop::authority_contracts::{Change, DecisionService, Principal, Proposal, Target};
use fasthi_loop::decision_authority::DecisionObserver;
use fasthi_loop::execution_authority::{
    handover::HandoverController, ipc::CapabilityRegistry, Capability,
};
use fasthi_loop::observability::{AgentObservation, ErrorDetail, FactEvent, Source};
use fasthi_loop::recovery::{BoundedRetry, RecoveryAction, RecoveryPolicy, RetryConfig};
use fasthi_loop::ModelError;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const TARGET_KIND: &str = "module";
const ID: &str = "recovery_policy";
const OPERATION: &str = "replace";
const SCOPE: &str = "interactive-runtime";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Selection {
    NoRetry,
    BoundedRetry,
}

struct NoRetry;

impl RecoveryPolicy for NoRetry {
    fn recover(&mut self, _: &ModelError, _: u32) -> RecoveryAction {
        RecoveryAction::GiveUp
    }
}

impl Selection {
    fn build(self) -> Box<dyn RecoveryPolicy> {
        match self {
            Self::NoRetry => Box::new(NoRetry),
            Self::BoundedRetry => Box::new(BoundedRetry::new(RetryConfig {
                max_retries: 1,
                base_delay_ms: 50,
                max_delay_ms: 500,
                jitter_ratio: 0.0,
            })),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::NoRetry => "no-retry",
            Self::BoundedRetry => "bounded-retry",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    selection: Selection,
    version: u64,
    decision_id: Option<String>,
}

struct Active {
    state: Saved,
    policy: Box<dyn RecoveryPolicy>,
}

pub(super) struct RecoveryModule {
    path: PathBuf,
    active: RefCell<Active>,
    observer: Option<(Source, AgentObservation)>,
}

impl RecoveryModule {
    pub(super) fn open(
        dir: &Path,
        enabled: bool,
        observer: Option<(Source, AgentObservation)>,
    ) -> Result<Option<Rc<Self>>, String> {
        let path = dir.join("recovery-policy.json");
        let state: Saved = match File::open(&path) {
            Ok(file) => serde_json::from_reader(file)
                .map_err(|error| format!("恢复策略记录无效：{error}"))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound && !enabled => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let state = Saved {
                    selection: Selection::NoRetry,
                    version: 1,
                    decision_id: None,
                };
                save(&path, &state)?;
                state
            }
            Err(error) => return Err(format!("读取恢复策略失败：{error}")),
        };
        let valid = match state.version {
            0 => false,
            1 => state.selection == Selection::NoRetry && state.decision_id.is_none(),
            _ => state.decision_id.as_ref().is_some_and(|id| !id.is_empty()),
        };
        if !valid {
            return Err("恢复策略版本或决策引用无效".into());
        }
        let policy = state.selection.build();
        let module = Rc::new(Self {
            path,
            active: RefCell::new(Active { state, policy }),
            observer,
        });
        {
            let active = module.active.borrow();
            module.emit(Self::fact(&active.state, "module.recovery.loaded", "ok"));
        }
        Ok(Some(module))
    }

    pub(super) fn policy(self: &Rc<Self>) -> Box<dyn RecoveryPolicy> {
        Box::new(LivePolicy(self.clone()))
    }

    fn emit(&self, mut fact: FactEvent) {
        if let Some((source, trace)) = &self.observer {
            let references = trace.references(None);
            fact.run_id = references.run_id;
            fact.caused_by = references.operation_id;
            source.emit(fact);
        }
    }

    fn fact(state: &Saved, kind: &str, status: &str) -> FactEvent {
        FactEvent::new(kind, status)
            .data("module", ID)
            .data("version", state.version)
            .data("selection", state.selection.name())
            .data("decision_id", state.decision_id.as_deref())
    }

    fn intent(&self, selection: Selection) -> Change {
        Change {
            target: Target {
                kind: TARGET_KIND.into(),
                id: ID.into(),
                version: Some(self.active.borrow().state.version),
            },
            operation: OPERATION.into(),
            scope: SCOPE.into(),
            payload: json!({"selection": selection}),
        }
    }

    pub(super) fn command(
        &self,
        line: &str,
        governance: Option<(&HandoverController, &dyn DecisionService)>,
    ) -> Option<Result<String, String>> {
        let mut parts = line.split_whitespace();
        if parts.next()? != "/recovery" {
            return None;
        }
        Some((|| {
            let selection = match (parts.next(), parts.next()) {
                (Some("no-retry"), None) => Selection::NoRetry,
                (Some("bounded-retry"), None) => Selection::BoundedRetry,
                _ => return Err("用法：/recovery no-retry 或 /recovery bounded-retry".into()),
            };
            let (controller, decisions) = governance.ok_or("治理不可用，策略更替已暂停")?;
            self.replace(selection, controller, decisions)
        })())
    }

    fn replace(
        &self,
        selection: Selection,
        controller: &HandoverController,
        decisions: &dyn DecisionService,
    ) -> Result<String, String> {
        if self.active.borrow().state.selection == selection {
            return Ok(format!("已在使用恢复策略 {}", selection.name()));
        }
        if controller.is_paused() {
            return Err("执行已暂停，无法更替恢复策略".into());
        }
        let change = self.intent(selection);
        let decision = decisions.decide(Proposal {
            proposer: Principal::new("user", "local_cli"),
            change,
            references: Default::default(),
        })?;
        let id = &decision.record.id;
        let previous = self.active.borrow().state.version;
        let outcome: Result<Option<String>, String> = (|| {
            let grant = decision
                .authorization
                .as_ref()
                .ok_or_else(|| format!("策略更替被拒绝：{}", decision.record.evaluation.reason))?;
            let capability = ReplacePolicy {
                module: self,
                selection,
                decision_id: id,
            };
            let mut registry = CapabilityRegistry::default();
            registry.register(ID, &capability)?;
            let execution = controller
                .execution_entry()
                .execute(grant, decisions, &registry)?;
            execution.result?;
            Ok(execution.record_error)
        })();
        let active = self.active.borrow();
        let status = match (&decision.authorization, &outcome) {
            (None, _) => "denied",
            (_, Ok(_)) => "ok",
            (_, Err(_)) => "error",
        };
        let mut fact = Self::fact(&active.state, "module.recovery.replace", status)
            .operation(id)
            .data("decision_id", id.as_str())
            .data("from_version", previous)
            .data("requested", selection.name());
        match &outcome {
            Ok(Some(_)) => fact.error = Some(ErrorDetail::message("策略已替换，决策回报异常")),
            Err(_) => fact.error = Some(ErrorDetail::message("策略更替未获准或未完成")),
            Ok(None) => {}
        }
        self.emit(fact);
        match outcome {
            Ok(None) => Ok(format!(
                "恢复策略已切换至 {} v{}（{id}）",
                selection.name(),
                active.state.version
            )),
            Ok(Some(error)) => Ok(format!(
                "恢复策略已切换至 {} v{}，决策回报异常（{id}）：{error}",
                selection.name(),
                active.state.version
            )),
            Err(error) => Err(format!("{error}（{id}）")),
        }
    }
}

/// The existing Agent builder installs this adapter once. The REPL only
/// changes the selected policy between completed calls to Agent::run.
struct LivePolicy(Rc<RecoveryModule>);

impl RecoveryPolicy for LivePolicy {
    fn recover(&mut self, error: &ModelError, retries_done: u32) -> RecoveryAction {
        let mut active = self.0.active.borrow_mut();
        let action = active.policy.recover(error, retries_done);
        let fact = RecoveryModule::fact(&active.state, "module.recovery.action", "ok")
            .data(
                "action",
                match action {
                    RecoveryAction::GiveUp => "give_up",
                    RecoveryAction::Retry { .. } => "retry",
                },
            )
            .data("retries_done", retries_done)
            .data("error_code", format!("{:?}", error.code));
        drop(active);
        self.0.emit(fact);
        action
    }
}

struct ReplacePolicy<'a> {
    module: &'a RecoveryModule,
    selection: Selection,
    decision_id: &'a str,
}

impl Capability for ReplacePolicy<'_> {
    fn supports(&self, change: &Change) -> bool {
        change.target.kind == TARGET_KIND
            && change.target.id == ID
            && change.operation == OPERATION
            && change.scope == SCOPE
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        Ok(self.module.intent(self.selection))
    }

    fn apply(&self, actual: &Change, acceptance: &Value) -> Result<(), String> {
        if &self.module.intent(self.selection) != actual {
            return Err("恢复策略目标或版本已变化".into());
        }
        let version = actual
            .target
            .version
            .and_then(|v| v.checked_add(1))
            .ok_or("恢复策略版本已耗尽")?;
        if acceptance != &json!({"status":"applied"})
            && acceptance != &json!({"generation":version})
        {
            return Err("不支持的恢复策略验收条件".into());
        }
        let state = Saved {
            selection: self.selection,
            version,
            decision_id: Some(self.decision_id.into()),
        };
        let policy = self.selection.build();
        save(&self.module.path, &state)?;
        *self.module.active.borrow_mut() = Active { state, policy };
        Ok(())
    }
}

// The runtime directory is exclusively locked. Replace the previous durable
// selection only after writing and syncing the complete next state.
fn save(path: &Path, state: &Saved) -> Result<(), String> {
    let temporary = path.with_extension("json.next");
    let result = (|| -> io::Result<()> {
        let mut file = File::create(&temporary)?;
        serde_json::to_writer(&mut file, state)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, path)?;
        #[cfg(unix)]
        if let Some(dir) = path.parent().and_then(|parent| File::open(parent).ok()) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result.map_err(|error| format!("保存恢复策略失败：{error}"))
}
