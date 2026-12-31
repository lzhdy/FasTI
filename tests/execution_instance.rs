use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{
    Authorization, DecisionPort, ExecutionActivation, ExecutionInstance, ExecutionReport, Receipt,
};
use fasthi_loop::decision_authority::{
    AdmissionBinding, Authority, BindAdmissionOutcome, Change, ConsumeOutcome, DecisionRecord,
    DecisionStore, Evaluation, Policy, Principal, Proposal, References, ResumeAdmissionOutcome,
    SqliteDecisionStore, Status, Target,
};
use fasthi_loop::execution_authority::{Capability, ExecutionAuthority};
use serde_json::json;

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "fasti-instance-{name}-{}-{now}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        Self(directory)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct AllowPolicy;

impl Policy for AllowPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "test")
    }

    fn version(&self) -> &str {
        "2026-1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let approved = match proposal.proposer.kind.as_str() {
            "operator" => ExecutionActivation::parse(&proposal.change).is_ok(),
            "model" => {
                proposal.change.target.kind == "tool" && proposal.change.operation == "create_tool"
            }
            _ => false,
        };
        Ok(Evaluation {
            approved,
            reason: if approved { "allowed" } else { "denied" }.into(),
        })
    }
}

fn open(path: &Path, ttl: Duration) -> Authority {
    Authority::new(SqliteDecisionStore::open(path).unwrap(), AllowPolicy, ttl)
}

fn change() -> Change {
    Change {
        scope: "scope".into(),
        operation: "create_tool".into(),
        target: Target {
            kind: "tool".into(),
            id: "scale".into(),
            version: Some(1),
        },
        payload: json!({"factor": 2}),
    }
}

fn change_proposal() -> Proposal {
    Proposal {
        proposer: Principal::new("model", "test"),
        change: change(),
        references: References::default(),
    }
}

fn activation_proposal(identity: &str, version: &str, expected_generation: u64) -> Proposal {
    Proposal {
        proposer: Principal::new("operator", "test"),
        change: ExecutionActivation {
            identity: identity.into(),
            version: version.into(),
            expected_generation,
        }
        .change(),
        references: References::default(),
    }
}

fn instance(identity: &str, version: &str, generation: u64) -> ExecutionInstance {
    ExecutionInstance {
        identity: identity.into(),
        version: version.into(),
        generation,
    }
}

fn consume_error(service: &Authority, grant: &Authorization, actual: &Change) -> String {
    match service.consume(grant, actual) {
        Ok(_) => panic!("consume unexpectedly succeeded"),
        Err(error) => error,
    }
}

fn consume_instance_error(service: &Authority, grant: &Authorization, actual: &Change) -> String {
    match service.consume_for_instance(grant, actual) {
        Ok(_) => panic!("consume unexpectedly succeeded"),
        Err(error) => error,
    }
}

fn result_error(result: Result<Receipt, String>) -> String {
    match result {
        Ok(_) => panic!("consume unexpectedly succeeded"),
        Err(error) => error,
    }
}

struct TestCapability {
    actual: Change,
    calls: Cell<usize>,
}

impl Capability for TestCapability {
    fn supports(&self, change: &Change) -> bool {
        change.target.kind == self.actual.target.kind
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        Ok(self.actual.clone())
    }

    fn apply(&self, actual: &Change, acceptance: &serde_json::Value) -> Result<(), String> {
        assert_eq!(actual, &self.actual);
        assert_eq!(acceptance, &json!({"status":"applied"}));
        self.calls.set(self.calls.get() + 1);
        Ok(())
    }
}

#[test]
fn generation_persists_across_restart_and_stale_expected_cannot_reset() {
    let temp = Scratch::new("persist");
    let path = temp.0.join("decisions.sqlite");
    let service = open(&path, Duration::from_secs(20));
    assert_eq!(service.execution_instance().unwrap(), None);

    let first = service
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap();
    let first_grant = first.authorization.as_ref().unwrap();
    assert_eq!(first_grant.execution_instance, None);
    assert_eq!(
        service.activate_execution_instance(first_grant).unwrap(),
        instance("worker-a", "v1", 1)
    );
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-a", "v1", 1))
    );
    assert_eq!(
        service.get(&first.record.id).unwrap().unwrap().status,
        Status::Succeeded
    );

    let second_grant = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(
        second_grant.execution_instance,
        Some(instance("worker-a", "v1", 1))
    );
    assert!(service
        .activate_execution_instance(&second_grant)
        .unwrap_err()
        .contains("准入尚未暂停"));
    service
        .pause_execution_admission_for(&second_grant)
        .unwrap();
    assert_eq!(
        service.activate_execution_instance(&second_grant).unwrap(),
        instance("worker-b", "v2", 2)
    );
    service
        .resume_execution_admission_for(&second_grant)
        .unwrap();
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-b", "v2", 2))
    );

    let pending = service
        .decide(change_proposal())
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(
        pending.execution_instance,
        Some(instance("worker-b", "v2", 2))
    );
    drop(service);

    let reopened = open(&path, Duration::from_secs(20));
    assert_eq!(
        reopened.execution_instance().unwrap(),
        Some(instance("worker-b", "v2", 2))
    );
    for stale in [0, 1] {
        let grant = reopened
            .decide(activation_proposal("stale", "v-old", stale))
            .unwrap()
            .authorization
            .unwrap();
        let error = reopened.activate_execution_instance(&grant).unwrap_err();
        assert!(error.contains("代次不匹配"), "{error}");
        assert_eq!(
            reopened.execution_instance().unwrap(),
            Some(instance("worker-b", "v2", 2))
        );
        assert_eq!(
            reopened.get(grant.decision_id()).unwrap().unwrap().status,
            Status::Ready
        );
    }

    let execution = ExecutionAuthority::new(&reopened);
    let capability = TestCapability {
        actual: pending.change.clone(),
        calls: Cell::new(0),
    };
    assert!(execution.execute(&pending, &[&capability]).is_err());
    assert!(reopened.consume(&pending, &pending.change).is_err());
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        reopened.get(pending.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );

    let third_grant = reopened
        .decide(activation_proposal("worker-c", "v3", 2))
        .unwrap()
        .authorization
        .unwrap();
    reopened
        .pause_execution_admission_for(&third_grant)
        .unwrap();
    assert_eq!(
        reopened.activate_execution_instance(&third_grant).unwrap(),
        instance("worker-c", "v3", 3)
    );
    reopened
        .resume_execution_admission_for(&third_grant)
        .unwrap();
    assert_eq!(
        reopened.execution_instance().unwrap(),
        Some(instance("worker-c", "v3", 3))
    );
    assert!(execution.execute(&pending, &[&capability]).is_err());
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        reopened.get(pending.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );
    drop(execution);
    drop(reopened);

    let reopened_again = open(&path, Duration::from_secs(20));
    assert_eq!(
        reopened_again.execution_instance().unwrap(),
        Some(instance("worker-c", "v3", 3))
    );
}

#[test]
fn concurrent_switches_only_one_succeeds() {
    let temp = Scratch::new("concurrent");
    let path = temp.0.join("decisions.sqlite");
    let initial = open(&path, Duration::from_secs(20));
    let initial_grant = initial
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    initial.activate_execution_instance(&initial_grant).unwrap();

    let service_a = Arc::new(open(&path, Duration::from_secs(20)));
    let service_b = Arc::new(open(&path, Duration::from_secs(20)));
    let grant_a = service_a
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    let grant_b = service_b
        .decide(activation_proposal("worker-c", "v3", 1))
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(
        grant_a.execution_instance,
        Some(instance("worker-a", "v1", 1))
    );
    assert_eq!(
        grant_b.execution_instance,
        Some(instance("worker-a", "v1", 1))
    );

    let barrier = Arc::new(Barrier::new(2));
    let spawn = |service: Arc<Authority>, grant, barrier: Arc<Barrier>| {
        thread::spawn(move || {
            barrier.wait();
            service.pause_execution_admission_for(&grant)?;
            service.activate_execution_instance(&grant)
        })
    };
    let thread_a = spawn(service_a.clone(), grant_a.clone(), barrier.clone());
    let thread_b = spawn(service_b.clone(), grant_b.clone(), barrier);
    let result_a = thread_a.join().unwrap();
    let result_b = thread_b.join().unwrap();
    let a_ok = result_a.is_ok();
    assert_ne!(a_ok, result_b.is_ok());

    let effective = service_a.execution_instance().unwrap().unwrap();
    assert_eq!(effective.generation, 2);
    let (winner_service, winner_grant, winner_result, loser) = if a_ok {
        (
            service_a.clone(),
            &grant_a,
            result_a.unwrap(),
            grant_b.decision_id(),
        )
    } else {
        (
            service_b.clone(),
            &grant_b,
            result_b.unwrap(),
            grant_a.decision_id(),
        )
    };
    assert_eq!(winner_result, effective);
    assert_eq!(
        service_b.execution_instance().unwrap(),
        Some(effective.clone())
    );
    assert_eq!(
        service_a
            .get(winner_grant.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Succeeded
    );
    assert_eq!(service_a.get(loser).unwrap().unwrap().status, Status::Ready);

    assert!(service_a.activate_execution_instance(&grant_a).is_err());
    assert!(service_b.activate_execution_instance(&grant_b).is_err());
    assert_eq!(
        service_a.execution_instance().unwrap(),
        Some(effective.clone())
    );
    assert!(service_a.resume_execution_admission().is_err());
    winner_service
        .resume_execution_admission_for(winner_grant)
        .unwrap();
    assert!(!service_a.execution_admission_paused().unwrap());
    drop(service_a);
    drop(service_b);
    drop(initial);

    let reopened = open(&path, Duration::from_secs(20));
    assert_eq!(reopened.execution_instance().unwrap(), Some(effective));
}

#[test]
fn stale_generation_credentials_fail_after_switch_and_rollback() {
    let temp = Scratch::new("stale");
    let path = temp.0.join("decisions.sqlite");
    let service = open(&path, Duration::from_secs(20));

    let gen1_grant = service
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    service.activate_execution_instance(&gen1_grant).unwrap();

    let old_grant = service
        .decide(change_proposal())
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(
        old_grant.execution_instance,
        Some(instance("worker-a", "v1", 1))
    );

    let switch_grant = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    service
        .pause_execution_admission_for(&switch_grant)
        .unwrap();
    assert_eq!(
        service.activate_execution_instance(&switch_grant).unwrap(),
        instance("worker-b", "v2", 2)
    );
    service
        .resume_execution_admission_for(&switch_grant)
        .unwrap();

    let execution = ExecutionAuthority::new(&service);
    let capability = TestCapability {
        actual: old_grant.change.clone(),
        calls: Cell::new(0),
    };
    let error = execution.execute(&old_grant, &[&capability]).unwrap_err();
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service
            .get(old_grant.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );
    let error = consume_error(&service, &old_grant, &old_grant.change);
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(
        service
            .get(old_grant.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );

    let rollback_grant = service
        .decide(activation_proposal("worker-a", "v1", 2))
        .unwrap()
        .authorization
        .unwrap();
    service
        .pause_execution_admission_for(&rollback_grant)
        .unwrap();
    assert_eq!(
        service
            .activate_execution_instance(&rollback_grant)
            .unwrap(),
        instance("worker-a", "v1", 3)
    );
    service
        .resume_execution_admission_for(&rollback_grant)
        .unwrap();
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-a", "v1", 3))
    );

    let error = execution.execute(&old_grant, &[&capability]).unwrap_err();
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service
            .get(old_grant.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );

    let mut forged = old_grant.clone();
    forged.execution_instance = service.execution_instance().unwrap();
    let error = consume_error(&service, &forged, &forged.change);
    assert!(error.contains("绑定不匹配"), "{error}");
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service
            .get(old_grant.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );

    let fresh = service
        .decide(change_proposal())
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(
        fresh.execution_instance,
        Some(instance("worker-a", "v1", 3))
    );
    let error = execution.execute(&fresh, &[&capability]).unwrap_err();
    assert!(error.contains("只能通过独立执行实例消费"), "{error}");
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service.get(fresh.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );
    let receipt = service.consume_for_instance(&fresh, &fresh.change).unwrap();
    service
        .report(ExecutionReport {
            receipt,
            result: Ok(()),
        })
        .unwrap();
    assert_eq!(
        service.get(fresh.decision_id()).unwrap().unwrap().status,
        Status::Succeeded
    );
}

#[test]
fn grants_are_single_use_and_switches_use_the_activation_entry() {
    let temp = Scratch::new("single-use");
    let path = temp.0.join("decisions.sqlite");
    let service = open(&path, Duration::from_secs(20));

    let grant = service
        .decide(change_proposal())
        .unwrap()
        .authorization
        .unwrap();
    let execution = ExecutionAuthority::new(&service);
    let capability = TestCapability {
        actual: grant.change.clone(),
        calls: Cell::new(0),
    };
    let outcome = execution.execute(&grant, &[&capability]).unwrap();
    assert!(outcome.result.is_ok());
    assert_eq!(capability.calls.get(), 1);
    assert_eq!(
        service.get(grant.decision_id()).unwrap().unwrap().status,
        Status::Succeeded
    );
    let error = execution.execute(&grant, &[&capability]).unwrap_err();
    assert!(error.contains("已消费"), "{error}");
    assert_eq!(capability.calls.get(), 1);
    assert_eq!(
        service.get(grant.decision_id()).unwrap().unwrap().status,
        Status::Succeeded
    );

    let switch = service
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    let error = consume_error(&service, &switch, &switch.change);
    assert!(error.contains("激活入口"), "{error}");
    assert_eq!(
        service.get(switch.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(
        service.activate_execution_instance(&switch).unwrap(),
        instance("worker-a", "v1", 1)
    );
    let error = service.activate_execution_instance(&switch).unwrap_err();
    assert!(error.contains("已消费"), "{error}");
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-a", "v1", 1))
    );
}

struct Gate {
    entered: Mutex<bool>,
    entered_cv: Condvar,
    released: Mutex<bool>,
    released_cv: Condvar,
}

impl Gate {
    fn new() -> Self {
        Self {
            entered: Mutex::new(false),
            entered_cv: Condvar::new(),
            released: Mutex::new(false),
            released_cv: Condvar::new(),
        }
    }

    fn block(&self) {
        {
            let mut entered = self.entered.lock().unwrap();
            *entered = true;
            self.entered_cv.notify_all();
        }
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.released_cv.wait(released).unwrap();
        }
    }

    fn wait_entered(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut entered = self.entered.lock().unwrap();
        while !*entered {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            entered = self.entered_cv.wait_timeout(entered, remaining).unwrap().0;
        }
        true
    }

    fn release(&self) {
        let mut released = self.released.lock().unwrap();
        *released = true;
        self.released_cv.notify_all();
    }
}

struct GatedStore {
    inner: SqliteDecisionStore,
    gate: Arc<Gate>,
}

impl GatedStore {
    fn new(inner: SqliteDecisionStore, gate: Arc<Gate>) -> Self {
        Self { inner, gate }
    }
}

impl DecisionStore for GatedStore {
    fn insert(&self, record: &DecisionRecord) -> Result<(), String> {
        self.inner.insert(record)
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        self.inner.get(id)
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        self.inner.recent(limit)
    }

    fn transition(
        &self,
        id: &str,
        from: Status,
        to: Status,
        error: Option<&str>,
    ) -> Result<bool, String> {
        self.inner.transition(id, from, to, error)
    }

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        self.inner.execution_instance()
    }

    fn activate_execution_instance(
        &self,
        decision_id: &str,
        expected_current: Option<&ExecutionInstance>,
        next: &ExecutionInstance,
    ) -> Result<bool, String> {
        self.inner
            .activate_execution_instance(decision_id, expected_current, next)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        self.inner.execution_admission_paused()
    }

    fn set_execution_admission_paused(&self, paused: bool) -> Result<(), String> {
        self.inner.set_execution_admission_paused(paused)
    }

    fn has_consumed_execution(&self, instance: &ExecutionInstance) -> Result<bool, String> {
        self.inner.has_consumed_execution(instance)
    }

    fn consume_ready(
        &self,
        decision_id: &str,
        expected_instance: Option<&ExecutionInstance>,
        independent: bool,
    ) -> Result<ConsumeOutcome, String> {
        self.gate.block();
        self.inner
            .consume_ready(decision_id, expected_instance, independent)
    }

    fn bind_handover_admission(
        &self,
        decision_id: &str,
        expected: &ExecutionInstance,
    ) -> Result<BindAdmissionOutcome, String> {
        self.inner.bind_handover_admission(decision_id, expected)
    }

    fn resume_handover_admission(
        &self,
        decision_id: &str,
        expected: &ExecutionInstance,
        target: &ExecutionInstance,
    ) -> Result<ResumeAdmissionOutcome, String> {
        self.inner
            .resume_handover_admission(decision_id, expected, target)
    }

    fn execution_admission_binding(&self) -> Result<Option<AdmissionBinding>, String> {
        self.inner.execution_admission_binding()
    }

    fn clear_generic_execution_admission(&self) -> Result<bool, String> {
        self.inner.clear_generic_execution_admission()
    }
}

#[test]
fn consume_check_interleaves_atomically_with_pause_and_activation() {
    let temp = Scratch::new("consume-interleave");
    let path = temp.0.join("decisions.sqlite");
    let service = open(&path, Duration::from_secs(20));
    let initial = service
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    service.activate_execution_instance(&initial).unwrap();
    let switch = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();

    let gate = Arc::new(Gate::new());
    let checker = Arc::new(Authority::new(
        GatedStore::new(SqliteDecisionStore::open(&path).unwrap(), gate.clone()),
        AllowPolicy,
        Duration::from_secs(20),
    ));
    let change = checker
        .decide(change_proposal())
        .unwrap()
        .authorization
        .unwrap();
    let runner = checker.clone();
    let attempt = change.clone();
    let thread = thread::spawn(move || runner.consume_for_instance(&attempt, &attempt.change));
    assert!(
        gate.wait_entered(Duration::from_secs(5)),
        "消费未进入原子检查"
    );
    service.pause_execution_admission_for(&switch).unwrap();
    gate.release();
    let error = result_error(thread.join().unwrap());
    assert!(error.contains("已暂停新增变更"), "{error}");
    assert_eq!(
        checker.get(change.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-a", "v1", 1))
    );
    service.resume_execution_admission_for(&switch).unwrap();

    let gate = Arc::new(Gate::new());
    let checker = Arc::new(Authority::new(
        GatedStore::new(SqliteDecisionStore::open(&path).unwrap(), gate.clone()),
        AllowPolicy,
        Duration::from_secs(20),
    ));
    let change = checker
        .decide(change_proposal())
        .unwrap()
        .authorization
        .unwrap();
    let runner = checker.clone();
    let attempt = change.clone();
    let thread = thread::spawn(move || runner.consume_for_instance(&attempt, &attempt.change));
    assert!(
        gate.wait_entered(Duration::from_secs(5)),
        "消费未进入原子检查"
    );
    service.pause_execution_admission_for(&switch).unwrap();
    assert_eq!(
        service.activate_execution_instance(&switch).unwrap(),
        instance("worker-b", "v2", 2)
    );
    gate.release();
    let error = result_error(thread.join().unwrap());
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(
        checker.get(change.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-b", "v2", 2))
    );
}

#[test]
fn direct_pause_cannot_activate_and_bound_resume_is_required() {
    let temp = Scratch::new("direct-pause");
    let path = temp.0.join("decisions.sqlite");
    let service = open(&path, Duration::from_secs(20));
    let initial = service
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    service.activate_execution_instance(&initial).unwrap();
    let switch = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();

    service.pause_execution_admission().unwrap();
    let error = service.activate_execution_instance(&switch).unwrap_err();
    assert!(error.contains("未绑定"), "{error}");
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-a", "v1", 1))
    );
    assert_eq!(
        service.get(switch.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );
    service.resume_execution_admission().unwrap();
    assert!(!service.execution_admission_paused().unwrap());

    service.pause_execution_admission_for(&switch).unwrap();
    let error = service.resume_execution_admission().unwrap_err();
    assert!(error.contains("绑定"), "{error}");
    assert!(service.execution_admission_paused().unwrap());
    assert_eq!(
        service.activate_execution_instance(&switch).unwrap(),
        instance("worker-b", "v2", 2)
    );
    let error = service.resume_execution_admission().unwrap_err();
    assert!(error.contains("绑定"), "{error}");
    assert!(service.execution_admission_paused().unwrap());
    service.resume_execution_admission_for(&switch).unwrap();
    assert!(!service.execution_admission_paused().unwrap());
}

#[test]
fn bound_admission_entries_verify_grant_credentials() {
    let temp = Scratch::new("bound-credentials");
    let path = temp.0.join("decisions.sqlite");
    let service = open(&path, Duration::from_secs(20));
    let initial = service
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    service.activate_execution_instance(&initial).unwrap();
    let switch = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    let mut forged = switch.clone();
    forged.token[0] ^= 1;

    let error = service.pause_execution_admission_for(&forged).unwrap_err();
    assert!(error.contains("凭据"), "{error}");
    assert!(!service.execution_admission_paused().unwrap());
    assert_eq!(
        service.get(switch.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );

    service.pause_execution_admission_for(&switch).unwrap();
    let error = service.resume_execution_admission_for(&forged).unwrap_err();
    assert!(error.contains("凭据"), "{error}");
    assert!(service.execution_admission_paused().unwrap());

    assert_eq!(
        service.activate_execution_instance(&switch).unwrap(),
        instance("worker-b", "v2", 2)
    );
    let error = service.resume_execution_admission_for(&forged).unwrap_err();
    assert!(error.contains("凭据"), "{error}");
    assert!(service.execution_admission_paused().unwrap());

    service.resume_execution_admission_for(&switch).unwrap();
    assert!(!service.execution_admission_paused().unwrap());
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-b", "v2", 2))
    );
}

#[test]
fn bound_admission_entries_reject_expired_grants() {
    let pause_temp = Scratch::new("bound-expired-pause");
    let pause_path = pause_temp.0.join("decisions.sqlite");
    let setup = open(&pause_path, Duration::from_secs(20));
    let initial = setup
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    setup.activate_execution_instance(&initial).unwrap();
    drop(setup);
    let expired = open(&pause_path, Duration::ZERO);
    let pause_grant = expired
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    let error = expired
        .pause_execution_admission_for(&pause_grant)
        .unwrap_err();
    assert!(error.contains("过期"), "{error}");
    assert!(!expired.execution_admission_paused().unwrap());
    assert_eq!(
        expired
            .get(pause_grant.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );

    let resume_temp = Scratch::new("bound-expired-resume");
    let resume_path = resume_temp.0.join("decisions.sqlite");
    let setup = open(&resume_path, Duration::from_secs(20));
    let initial = setup
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    setup.activate_execution_instance(&initial).unwrap();
    drop(setup);
    let service = open(&resume_path, Duration::from_millis(500));
    let switch = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    service.pause_execution_admission_for(&switch).unwrap();
    assert_eq!(
        service.activate_execution_instance(&switch).unwrap(),
        instance("worker-b", "v2", 2)
    );
    thread::sleep(Duration::from_millis(650));
    let error = service.resume_execution_admission_for(&switch).unwrap_err();
    assert!(error.contains("过期"), "{error}");
    assert!(service.execution_admission_paused().unwrap());
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-b", "v2", 2))
    );
}

#[test]
fn stale_generation_cannot_resume_admission_or_consume() {
    let temp = Scratch::new("stale-admission");
    let path = temp.0.join("decision.sqlite");
    let service = open(&path, Duration::from_secs(20));
    let initial = service
        .decide(activation_proposal("worker-a", "v1", 0))
        .unwrap()
        .authorization
        .unwrap();
    service.activate_execution_instance(&initial).unwrap();
    let old_change = service
        .decide(change_proposal())
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(
        old_change.execution_instance,
        Some(instance("worker-a", "v1", 1))
    );

    let first = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    service.pause_execution_admission_for(&first).unwrap();
    assert_eq!(
        service.activate_execution_instance(&first).unwrap(),
        instance("worker-b", "v2", 2)
    );
    let error = consume_instance_error(&service, &old_change, &old_change.change);
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(
        service
            .get(old_change.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );

    let second = service
        .decide(activation_proposal("worker-c", "v3", 2))
        .unwrap()
        .authorization
        .unwrap();
    service.pause_execution_admission_for(&second).unwrap();
    assert_eq!(
        service.activate_execution_instance(&second).unwrap(),
        instance("worker-c", "v3", 3)
    );
    let error = service.resume_execution_admission_for(&first).unwrap_err();
    assert!(error.contains("未绑定"), "{error}");
    assert!(service.execution_admission_paused().unwrap());
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-c", "v3", 3))
    );
    service.resume_execution_admission_for(&second).unwrap();
    assert!(!service.execution_admission_paused().unwrap());
    let error = service.resume_execution_admission_for(&first).unwrap_err();
    assert!(error.contains("未绑定"), "{error}");
    let error = consume_instance_error(&service, &old_change, &old_change.change);
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(
        service
            .get(old_change.decision_id())
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );
}
