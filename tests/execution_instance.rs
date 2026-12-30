use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{
    Authorization, DecisionPort, ExecutionActivation, ExecutionInstance, ExecutionReport,
};
use fasthi_loop::decision_authority::{
    Authority, Change, Evaluation, Policy, Principal, Proposal, References, SqliteDecisionStore,
    Status, Target,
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
                proposal.change.target.kind == "tool"
                    && proposal.change.operation == "create_tool"
            }
            _ => false,
        };
        Ok(Evaluation {
            approved,
            reason: if approved {
                "allowed"
            } else {
                "denied"
            }
            .into(),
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
    service.pause_execution_admission().unwrap();
    assert_eq!(
        service.activate_execution_instance(&second_grant).unwrap(),
        instance("worker-b", "v2", 2)
    );
    service.resume_execution_admission().unwrap();
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-b", "v2", 2))
    );

    let pending = service.decide(change_proposal()).unwrap().authorization.unwrap();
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
    reopened.pause_execution_admission().unwrap();
    assert_eq!(
        reopened.activate_execution_instance(&third_grant).unwrap(),
        instance("worker-c", "v3", 3)
    );
    reopened.resume_execution_admission().unwrap();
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
    initial.pause_execution_admission().unwrap();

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
    let winner = if a_ok {
        (grant_a.decision_id(), result_a.unwrap())
    } else {
        (grant_b.decision_id(), result_b.unwrap())
    };
    let loser = if a_ok {
        grant_b.decision_id()
    } else {
        grant_a.decision_id()
    };
    assert_eq!(winner.1, effective);
    assert_eq!(service_b.execution_instance().unwrap(), Some(effective.clone()));
    assert_eq!(
        service_a.get(winner.0).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert_eq!(
        service_a.get(loser).unwrap().unwrap().status,
        Status::Ready
    );

    assert!(service_a.activate_execution_instance(&grant_a).is_err());
    assert!(service_b.activate_execution_instance(&grant_b).is_err());
    assert_eq!(
        service_a.execution_instance().unwrap(),
        Some(effective.clone())
    );
    service_a.resume_execution_admission().unwrap();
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

    let old_grant = service.decide(change_proposal()).unwrap().authorization.unwrap();
    assert_eq!(
        old_grant.execution_instance,
        Some(instance("worker-a", "v1", 1))
    );

    let switch_grant = service
        .decide(activation_proposal("worker-b", "v2", 1))
        .unwrap()
        .authorization
        .unwrap();
    service.pause_execution_admission().unwrap();
    assert_eq!(
        service.activate_execution_instance(&switch_grant).unwrap(),
        instance("worker-b", "v2", 2)
    );
    service.resume_execution_admission().unwrap();

    let execution = ExecutionAuthority::new(&service);
    let capability = TestCapability {
        actual: old_grant.change.clone(),
        calls: Cell::new(0),
    };
    let error = execution.execute(&old_grant, &[&capability]).unwrap_err();
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service.get(old_grant.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );
    let error = consume_error(&service, &old_grant, &old_grant.change);
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(service.get(old_grant.decision_id()).unwrap().unwrap().status, Status::Ready);

    let rollback_grant = service
        .decide(activation_proposal("worker-a", "v1", 2))
        .unwrap()
        .authorization
        .unwrap();
    service.pause_execution_admission().unwrap();
    assert_eq!(
        service.activate_execution_instance(&rollback_grant).unwrap(),
        instance("worker-a", "v1", 3)
    );
    service.resume_execution_admission().unwrap();
    assert_eq!(
        service.execution_instance().unwrap(),
        Some(instance("worker-a", "v1", 3))
    );

    let error = execution.execute(&old_grant, &[&capability]).unwrap_err();
    assert!(error.contains("执行实例已失效"), "{error}");
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service.get(old_grant.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );

    let mut forged = old_grant.clone();
    forged.execution_instance = service.execution_instance().unwrap();
    let error = consume_error(&service, &forged, &forged.change);
    assert!(error.contains("绑定不匹配"), "{error}");
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service.get(old_grant.decision_id()).unwrap().unwrap().status,
        Status::Ready
    );

    let fresh = service.decide(change_proposal()).unwrap().authorization.unwrap();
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
    let receipt = service
        .consume_for_instance(&fresh, &fresh.change)
        .unwrap();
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

    let grant = service.decide(change_proposal()).unwrap().authorization.unwrap();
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
