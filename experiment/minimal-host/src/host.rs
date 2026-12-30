use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::facts::{FactLog, JsonVal};
use crate::state::{
    control_dir, ensure_dirs, heartbeat_path, host_lock_path, load_host_artifact,
    load_host_config, load_instance_artifact, load_instances, load_or_init_desired, logs_dir,
    plan_dir, prepare_artifact, read_heartbeat, save_desired, status_path, stop_marker_path,
    DesiredState, HostConfig, InstanceSpec,
};
use crate::util::{
    detach_command, kill_pid, now_ms, open_append, path_string, pid_alive, read_kv_opt, sleep_ms,
    unique_id, valid_component, write_kv_atomic,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Running,
    Starting,
    Backoff,
    Stopped,
    Failed,
}

impl Phase {
    fn as_str(self) -> &'static str {
        match self {
            Phase::Running => "running",
            Phase::Starting => "starting",
            Phase::Backoff => "backoff",
            Phase::Stopped => "stopped",
            Phase::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChangeKind {
    Switch,
    Rollback,
}

impl ChangeKind {
    fn as_str(self) -> &'static str {
        match self {
            ChangeKind::Switch => "switch",
            ChangeKind::Rollback => "rollback",
        }
    }
}

struct ManagedInstance {
    spec: InstanceSpec,
    desired: DesiredState,
    child: Option<Child>,
    pid: Option<u32>,
    adopted: bool,
    phase: Phase,
    ready_reported: bool,
    stop_requested: bool,
    stop_reason: Option<String>,
    restarts: u32,
    restart_at_ms: Option<u64>,
    spawned_at_ms: u64,
    last_heartbeat_ts: Option<u64>,
    last_failure: Option<String>,
}

enum ExitAction {
    None,
    Handoff { hard_code: Option<i32> },
    Shutdown,
}

struct ChangeOutcome {
    ok: bool,
    rolled_back: bool,
    message: String,
    from_version: String,
    to_version: String,
    old_pid: Option<u32>,
    new_pid: Option<u32>,
    failed_version: Option<String>,
}

pub struct Host {
    root: PathBuf,
    version: String,
    host_id: String,
    pid: u32,
    started_at_ms: u64,
    start_token: String,
    host_config: HostConfig,
    facts: FactLog,
    instances: BTreeMap<String, ManagedInstance>,
    lock_file: Option<File>,
    exit_action: ExitAction,
    last_status_write_ms: u64,
}

pub fn run_host(root: PathBuf, version: &str, start_token: String) -> Result<i32, String> {
    let mut host = Host::acquire(root, version, start_token)?;
    host.reconcile_startup();
    host.emit_started();
    host.write_status("ready");
    host.loop_main();
    Ok(0)
}

impl Host {
    fn acquire(root: PathBuf, version: &str, start_token: String) -> Result<Self, String> {
        ensure_dirs(&root)?;
        let lock_path = host_lock_path(&root);
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| format!("open lock {} failed: {e}", lock_path.display()))?;
        if let Err(error) = lock_file.try_lock() {
            return Err(format!(
                "another host holds {} ({error:?})",
                lock_path.display()
            ));
        }
        let specs = load_instances(&root)?;
        let host_config = load_host_config(&root);
        let pid = std::process::id();
        let started_at_ms = now_ms();
        let host_id = format!("{version}-{pid}-{started_at_ms}");
        let facts = FactLog::new(&root, "host", &format!("host-{host_id}"));
        let mut instances = BTreeMap::new();
        for spec in specs {
            let desired = load_or_init_desired(&root, &spec)?;
            instances.insert(
                spec.id.clone(),
                ManagedInstance {
                    spec,
                    desired,
                    child: None,
                    pid: None,
                    adopted: false,
                    phase: Phase::Stopped,
                    ready_reported: false,
                    stop_requested: false,
                    stop_reason: None,
                    restarts: 0,
                    restart_at_ms: None,
                    spawned_at_ms: 0,
                    last_heartbeat_ts: None,
                    last_failure: None,
                },
            );
        }
        Ok(Self {
            root,
            version: version.to_string(),
            host_id,
            pid,
            started_at_ms,
            start_token,
            host_config,
            facts,
            instances,
            lock_file: Some(lock_file),
            exit_action: ExitAction::None,
            last_status_write_ms: 0,
        })
    }

    fn emit_started(&mut self) {
        let adopted = self.instances.values().filter(|i| i.adopted).count();
        let spawned = self
            .instances
            .values()
            .filter(|i| matches!(i.phase, Phase::Starting | Phase::Running) && !i.adopted)
            .count();
        let host_id = self.host_id.clone();
        let pid = self.pid;
        let version = self.version.clone();
        let started = self.started_at_ms;
        let token_present = !self.start_token.is_empty();
        self.facts.emit(
            "host.started",
            "ok",
            &[
                ("host_id", JsonVal::from(host_id.as_str())),
                ("version", JsonVal::from(version.as_str())),
                ("pid", JsonVal::from(pid)),
                ("started_at_ms", JsonVal::from(started)),
                ("adopted_instances", JsonVal::from(adopted as u64)),
                ("spawned_instances", JsonVal::from(spawned as u64)),
                ("start_token_present", JsonVal::from(token_present)),
            ],
        );
    }

    fn write_status(&mut self, state: &str) {
        let mut map = BTreeMap::new();
        map.insert("state".to_string(), state.to_string());
        map.insert("host_id".to_string(), self.host_id.clone());
        map.insert("version".to_string(), self.version.clone());
        map.insert("pid".to_string(), self.pid.to_string());
        map.insert("started_at_ms".to_string(), self.started_at_ms.to_string());
        map.insert("updated_at_ms".to_string(), now_ms().to_string());
        map.insert("start_token".to_string(), self.start_token.clone());
        map.insert(
            "exe".to_string(),
            std::env::current_exe()
                .map(|p| path_string(&p))
                .unwrap_or_default(),
        );
        map.insert("instances".to_string(), self.instances.len().to_string());
        let _ = write_kv_atomic(&status_path(&self.root), &map);
        self.last_status_write_ms = now_ms();
    }

    fn reconcile_startup(&mut self) {
        let ids: Vec<String> = self.instances.keys().cloned().collect();
        for id in ids {
            self.reconcile_one(&id);
        }
    }

    fn reconcile_one(&mut self, id: &str) {
        let root = self.root.clone();
        let (spec, desired) = {
            let inst = self.instances.get(id).expect("instance exists");
            (inst.spec.clone(), inst.desired.clone())
        };
        let now = now_ms();
        if let Some(hb) = read_heartbeat(&root, id) {
            let fresh = now.saturating_sub(hb.ts_ms) <= spec.heartbeat_timeout_ms;
            if fresh && hb.state == "running" && hb.version == desired.version {
                let age = now.saturating_sub(hb.ts_ms);
                {
                    let inst = self.instances.get_mut(id).expect("instance exists");
                    inst.pid = Some(hb.pid);
                    inst.adopted = true;
                    inst.phase = Phase::Running;
                    inst.ready_reported = true;
                    inst.last_heartbeat_ts = Some(hb.ts_ms);
                    inst.stop_requested = false;
                }
                self.facts.emit(
                    "instance.adopted",
                    "ok",
                    &[
                        ("instance", JsonVal::from(id)),
                        ("version", JsonVal::from(desired.version.as_str())),
                        ("pid", JsonVal::from(hb.pid)),
                        ("heartbeat_age_ms", JsonVal::from(age)),
                        ("heartbeat_seq", JsonVal::from(hb.seq)),
                    ],
                );
                return;
            }
            if hb.state == "running" {
                let kind = if fresh {
                    "instance.version_mismatch"
                } else {
                    "instance.stale_heartbeat"
                };
                let age = now.saturating_sub(hb.ts_ms);
                self.facts.emit(
                    kind,
                    "error",
                    &[
                        ("instance", JsonVal::from(id)),
                        ("heartbeat_pid", JsonVal::from(hb.pid)),
                        ("heartbeat_version", JsonVal::from(hb.version.as_str())),
                        ("desired_version", JsonVal::from(desired.version.as_str())),
                        ("heartbeat_age_ms", JsonVal::from(age)),
                    ],
                );
                let _ = fs::write(stop_marker_path(&root, id), "stop\n");
                if pid_alive(hb.pid) {
                    kill_pid(hb.pid);
                }
                sleep_ms(30);
            }
        }
        let _ = fs::remove_file(heartbeat_path(&root, id));
        let _ = fs::remove_file(stop_marker_path(&root, id));
        match self.spawn_process(id, &desired.version, Path::new(&desired.command), "startup") {
            Ok(_) => {}
            Err(error) => {
                let spawned = now_ms();
                self.record_failure(
                    id,
                    &desired.version,
                    None,
                    &format!("spawn_failed: {error}"),
                    None,
                    spawned,
                );
            }
        }
    }

    fn spawn_process(
        &mut self,
        id: &str,
        version: &str,
        command: &Path,
        reason: &str,
    ) -> Result<u32, String> {
        if !command.is_file() {
            return Err(format!("command {} is not a file", command.display()));
        }
        let root = self.root.clone();
        let (args, heartbeat_ms) = {
            let inst = self.instances.get(id).ok_or_else(|| format!("unknown instance {id}"))?;
            (inst.spec.args.clone(), inst.spec.heartbeat_interval_ms)
        };
        let _ = fs::remove_file(stop_marker_path(&root, id));
        let _ = fs::remove_file(heartbeat_path(&root, id));
        let log_path = logs_dir(&root).join(format!("instance-{id}.log"));
        let stdout = open_append(&log_path).map_err(|e| format!("open log failed: {e}"))?;
        let stderr = stdout
            .try_clone()
            .map_err(|e| format!("clone log handle failed: {e}"))?;
        let mut command_builder = Command::new(command);
        command_builder
            .args(&args)
            .arg("--root")
            .arg(&root)
            .arg("--instance-id")
            .arg(id)
            .arg("--heartbeat-ms")
            .arg(heartbeat_ms.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr));
        detach_command(&mut command_builder);
        let child = command_builder
            .spawn()
            .map_err(|e| format!("spawn {} failed: {e}", command.display()))?;
        let pid = child.id();
        {
            let inst = self.instances.get_mut(id).expect("instance exists");
            inst.child = Some(child);
            inst.pid = Some(pid);
            inst.adopted = false;
            inst.phase = Phase::Starting;
            inst.ready_reported = false;
            inst.stop_requested = false;
            inst.stop_reason = None;
            inst.spawned_at_ms = now_ms();
            inst.restart_at_ms = None;
            inst.last_heartbeat_ts = None;
        }
        self.facts.emit(
            "instance.starting",
            "started",
            &[
                ("instance", JsonVal::from(id)),
                ("version", JsonVal::from(version)),
                ("pid", JsonVal::from(pid)),
                ("reason", JsonVal::from(reason)),
            ],
        );
        Ok(pid)
    }

    fn wait_ready_expected(
        &mut self,
        id: &str,
        expected_version: &str,
        reason: &str,
    ) -> Result<u32, String> {
        let root = self.root.clone();
        let (timeout_ms, heartbeat_timeout_ms) = {
            let inst = self.instances.get(id).expect("instance exists");
            (inst.spec.start_timeout_ms, inst.spec.heartbeat_timeout_ms)
        };
        let pid = self.instances.get(id).and_then(|inst| inst.pid);
        let started = Instant::now();
        loop {
            let exited = {
                let inst = self.instances.get_mut(id).expect("instance exists");
                match inst.child.as_mut() {
                    Some(child) => match child.try_wait() {
                        Ok(Some(status)) => {
                            inst.child = None;
                            inst.pid = None;
                            Some(Some(status.to_string()))
                        }
                        Ok(None) => None,
                        Err(error) => {
                            inst.child = None;
                            inst.pid = None;
                            Some(Some(format!("try_wait error: {error}")))
                        }
                    },
                    None => Some(None),
                }
            };
            if let Some(status) = exited {
                return Err(match status {
                    Some(status) => format!("exited before ready ({status})"),
                    None => "no child process".to_string(),
                });
            }
            if let Some(hb) = read_heartbeat(&root, id) {
                let fresh = now_ms().saturating_sub(hb.ts_ms) <= heartbeat_timeout_ms;
                if fresh
                    && hb.state == "running"
                    && hb.version == expected_version
                    && Some(hb.pid) == pid
                {
                    {
                        let inst = self.instances.get_mut(id).expect("instance exists");
                        inst.phase = Phase::Running;
                        inst.ready_reported = true;
                        inst.last_heartbeat_ts = Some(hb.ts_ms);
                        inst.adopted = false;
                    }
                    self.facts.emit(
                        "instance.ready",
                        "ok",
                        &[
                            ("instance", JsonVal::from(id)),
                            ("version", JsonVal::from(expected_version)),
                            ("pid", JsonVal::from(hb.pid)),
                            ("adopted", JsonVal::from(false)),
                            ("reason", JsonVal::from(reason)),
                        ],
                    );
                    return Ok(hb.pid);
                }
            }
            if started.elapsed().as_millis() as u64 > timeout_ms {
                return Err(format!("ready timeout after {timeout_ms}ms"));
            }
            sleep_ms(25);
        }
    }

    fn kill_current_child(&mut self, id: &str) -> bool {
        let mut killed = false;
        if let Some(inst) = self.instances.get_mut(id) {
            if let Some(mut child) = inst.child.take() {
                let _ = child.kill();
                let _ = child.wait();
                killed = true;
            }
            inst.pid = None;
            inst.ready_reported = false;
            inst.last_heartbeat_ts = None;
        }
        killed
    }

    fn stop_instance_sync(&mut self, id: &str, reason: &str) -> Result<(), String> {
        let root = self.root.clone();
        let (already_stopped, spec, version, original_pid) = {
            let inst = self
                .instances
                .get(id)
                .ok_or_else(|| format!("unknown instance {id}"))?;
            (
                inst.phase == Phase::Stopped
                    && inst.child.is_none()
                    && inst.pid.is_none()
                    && inst.restart_at_ms.is_none(),
                inst.spec.clone(),
                inst.desired.version.clone(),
                inst.pid,
            )
        };
        if already_stopped {
            return Ok(());
        }
        let stop_path = stop_marker_path(&root, id);
        if let Some(parent) = stop_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(&stop_path, "stop\n");
        let deadline = Instant::now() + Duration::from_millis(spec.stop_timeout_ms);
        let mut exit_code: Option<i32> = None;
        let mut killed = false;
        loop {
            let child_wait = {
                let inst = self.instances.get_mut(id).expect("instance exists");
                match inst.child.as_mut() {
                    Some(child) => Some(child.try_wait()),
                    None => None,
                }
            };
            match child_wait {
                Some(Ok(Some(status))) => {
                    exit_code = status.code();
                    let inst = self.instances.get_mut(id).expect("instance exists");
                    inst.child = None;
                    inst.pid = None;
                    break;
                }
                Some(Ok(None)) => {}
                Some(Err(_)) => {
                    let inst = self.instances.get_mut(id).expect("instance exists");
                    inst.child = None;
                    inst.pid = None;
                    break;
                }
                None => {
                    let hb = read_heartbeat(&root, id);
                    let stopped = match hb {
                        None => true,
                        Some(hb) => {
                            hb.state == "stopped"
                                || now_ms().saturating_sub(hb.ts_ms) > spec.heartbeat_timeout_ms
                                || !pid_alive(hb.pid)
                        }
                    };
                    if stopped {
                        break;
                    }
                }
            }
            if Instant::now() >= deadline {
                let inst = self.instances.get_mut(id).expect("instance exists");
                if let Some(child) = inst.child.as_mut() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                if let Some(pid) = inst.pid {
                    kill_pid(pid);
                }
                inst.child = None;
                inst.pid = None;
                killed = true;
                break;
            }
            sleep_ms(25);
        }
        let _ = fs::remove_file(&stop_path);
        {
            let inst = self.instances.get_mut(id).expect("instance exists");
            inst.phase = Phase::Stopped;
            inst.ready_reported = false;
            inst.stop_requested = false;
            inst.stop_reason = None;
            inst.restart_at_ms = None;
            inst.last_heartbeat_ts = None;
            inst.adopted = false;
            inst.child = None;
            inst.pid = None;
        }
        self.facts.emit(
            "instance.stopped",
            "ok",
            &[
                ("instance", JsonVal::from(id)),
                ("version", JsonVal::from(version.as_str())),
                ("pid", JsonVal::from(original_pid.map(|p| p.to_string()).unwrap_or_default())),
                ("reason", JsonVal::from(reason)),
                (
                    "exit_code",
                    JsonVal::from(exit_code.map(|c| c.to_string()).unwrap_or_default()),
                ),
                ("killed", JsonVal::from(killed)),
            ],
        );
        Ok(())
    }

    fn record_failure(
        &mut self,
        id: &str,
        version: &str,
        pid: Option<u32>,
        reason: &str,
        exit_code: Option<i32>,
        now: u64,
    ) {
        let (restart_always, max_restarts, backoff_ms, restarts_now) = {
            let inst = self.instances.get_mut(id).expect("instance exists");
            inst.ready_reported = false;
            inst.last_heartbeat_ts = None;
            inst.child = None;
            inst.pid = None;
            inst.last_failure = Some(reason.to_string());
            (
                inst.spec.restart_always,
                inst.spec.max_restarts,
                inst.spec.restart_backoff_ms,
                inst.restarts,
            )
        };
        self.facts.emit(
            "instance.failed",
            "error",
            &[
                ("instance", JsonVal::from(id)),
                ("version", JsonVal::from(version)),
                ("pid", JsonVal::from(pid.map(|p| p.to_string()).unwrap_or_default())),
                ("reason", JsonVal::from(reason)),
                (
                    "exit_code",
                    JsonVal::from(exit_code.map(|c| c.to_string()).unwrap_or_default()),
                ),
                ("restarts", JsonVal::from(restarts_now)),
                ("max_restarts", JsonVal::from(max_restarts)),
            ],
        );
        if restart_always && restarts_now < max_restarts {
            let attempt = restarts_now + 1;
            {
                let inst = self.instances.get_mut(id).expect("instance exists");
                inst.restarts = attempt;
                inst.phase = Phase::Backoff;
                inst.restart_at_ms = Some(now + backoff_ms);
            }
            self.facts.emit(
                "instance.restarting",
                "started",
                &[
                    ("instance", JsonVal::from(id)),
                    ("version", JsonVal::from(version)),
                    ("attempt", JsonVal::from(attempt)),
                    ("max_restarts", JsonVal::from(max_restarts)),
                    ("delay_ms", JsonVal::from(backoff_ms)),
                    ("reason", JsonVal::from(reason)),
                ],
            );
        } else {
            {
                let inst = self.instances.get_mut(id).expect("instance exists");
                inst.phase = Phase::Failed;
                inst.restart_at_ms = None;
            }
            self.facts.emit(
                "instance.gave_up",
                "failed",
                &[
                    ("instance", JsonVal::from(id)),
                    ("version", JsonVal::from(version)),
                    ("restarts", JsonVal::from(restarts_now)),
                    ("max_restarts", JsonVal::from(max_restarts)),
                    ("reason", JsonVal::from(reason)),
                ],
            );
        }
    }

    fn monitor_one(&mut self, id: &str) {
        let now = now_ms();
        let root = self.root.clone();
        enum Action {
            None,
            Restart,
            ChildStopped {
                pid: Option<u32>,
                version: String,
                exit_code: Option<i32>,
            },
            ChildExited {
                pid: Option<u32>,
                version: String,
                exit_code: Option<i32>,
                reason: String,
            },
        }
        let action = {
            let Some(inst) = self.instances.get_mut(id) else {
                return;
            };
            if matches!(inst.phase, Phase::Stopped | Phase::Failed) {
                return;
            }
            if inst.phase == Phase::Backoff {
                if inst.restart_at_ms.is_some_and(|at| now >= at) {
                    Action::Restart
                } else {
                    return;
                }
            } else {
                let wait_result = match inst.child.as_mut() {
                    Some(child) => Some(child.try_wait()),
                    None => None,
                };
                match wait_result {
                    Some(Ok(Some(status))) => {
                        let pid = inst.pid.take();
                        inst.child = None;
                        if inst.stop_requested {
                            inst.phase = Phase::Stopped;
                            inst.ready_reported = false;
                            inst.stop_requested = false;
                            inst.stop_reason = None;
                            Action::ChildStopped {
                                pid,
                                version: inst.desired.version.clone(),
                                exit_code: status.code(),
                            }
                        } else {
                            Action::ChildExited {
                                pid,
                                version: inst.desired.version.clone(),
                                exit_code: status.code(),
                                reason: format!("process exited ({status})"),
                            }
                        }
                    }
                    Some(Err(error)) => Action::ChildExited {
                        pid: inst.pid.take(),
                        version: inst.desired.version.clone(),
                        exit_code: None,
                        reason: format!("try_wait failed: {error}"),
                    },
                    _ => Action::None,
                }
            }
        };
        match action {
            Action::None => {}
            Action::Restart => {
                let (version, command) = {
                    let inst = self.instances.get(id).expect("instance exists");
                    (inst.desired.version.clone(), inst.desired.command.clone())
                };
                if let Err(error) =
                    self.spawn_process(id, &version, Path::new(&command), "restart")
                {
                    let now = now_ms();
                    self.record_failure(
                        id,
                        &version,
                        None,
                        &format!("spawn_failed: {error}"),
                        None,
                        now,
                    );
                }
                return;
            }
            Action::ChildStopped {
                pid,
                version,
                exit_code,
            } => {
                self.facts.emit(
                    "instance.stopped",
                    "ok",
                    &[
                        ("instance", JsonVal::from(id)),
                        ("version", JsonVal::from(version.as_str())),
                        ("pid", JsonVal::from(pid.map(|p| p.to_string()).unwrap_or_default())),
                        ("reason", JsonVal::from("signaled")),
                        (
                            "exit_code",
                            JsonVal::from(exit_code.map(|c| c.to_string()).unwrap_or_default()),
                        ),
                        ("killed", JsonVal::from(false)),
                    ],
                );
                return;
            }
            Action::ChildExited {
                pid,
                version,
                exit_code,
                reason,
            } => {
                let now = now_ms();
                self.record_failure(id, &version, pid, &reason, exit_code, now);
                return;
            }
        }

        // No child exit detected: validate heartbeat/readiness.
        let snapshot = {
            let Some(inst) = self.instances.get_mut(id) else {
                return;
            };
            (
                inst.phase,
                inst.spec.clone(),
                inst.desired.version.clone(),
                inst.pid,
                inst.spawned_at_ms,
                inst.adopted,
                inst.last_heartbeat_ts,
            )
        };
        let (phase, spec, desired_version, expected_pid, spawned_at, adopted, last_hb) = snapshot;
        let hb = read_heartbeat(&root, id);
        if let Some(hb) = &hb {
            let fresh = now.saturating_sub(hb.ts_ms) <= spec.heartbeat_timeout_ms;
            let pid_ok = expected_pid.map_or(true, |pid| pid == hb.pid);
            if fresh
                && hb.state == "running"
                && hb.version == desired_version
                && pid_ok
            {
                let mut emit_ready = false;
                {
                    let inst = self.instances.get_mut(id).expect("instance exists");
                    inst.last_heartbeat_ts = Some(hb.ts_ms);
                    if !inst.ready_reported {
                        inst.ready_reported = true;
                        inst.phase = Phase::Running;
                        emit_ready = true;
                    } else if inst.phase == Phase::Starting {
                        inst.phase = Phase::Running;
                    }
                }
                if emit_ready {
                    self.facts.emit(
                        "instance.ready",
                        "ok",
                        &[
                            ("instance", JsonVal::from(id)),
                            ("version", JsonVal::from(desired_version.as_str())),
                            ("pid", JsonVal::from(hb.pid)),
                            ("adopted", JsonVal::from(adopted)),
                            ("reason", JsonVal::from("heartbeat")),
                        ],
                    );
                }
                return;
            }
        }

        if phase == Phase::Starting
            && spawned_at > 0
            && now.saturating_sub(spawned_at) < spec.start_timeout_ms
        {
            return;
        }
        if phase == Phase::Starting
            && last_hb.is_none()
            && spawned_at > 0
            && now.saturating_sub(spawned_at) < spec.heartbeat_timeout_ms
        {
            return;
        }

        let failure_reason = match &hb {
            Some(hb) if hb.version != desired_version => "version_mismatch".to_string(),
            Some(hb) if hb.state != "running" => format!("heartbeat_state_{}", hb.state),
            Some(hb) if now.saturating_sub(hb.ts_ms) > spec.heartbeat_timeout_ms => {
                "heartbeat_timeout".to_string()
            }
            Some(_) => "heartbeat_pid_mismatch".to_string(),
            None => "heartbeat_missing".to_string(),
        };
        let delete_marker = adopted || expected_pid.is_some();
        if let Some(pid) = expected_pid {
            if adopted {
                let _ = fs::write(stop_marker_path(&root, id), "stop\n");
                kill_pid(pid);
            } else {
                self.kill_current_child(id);
            }
        }
        let _ = delete_marker;
        let now = now_ms();
        self.record_failure(
            id,
            &desired_version,
            expected_pid,
            &failure_reason,
            None,
            now,
        );
    }

    fn change_version(
        &mut self,
        id: &str,
        target_version: &str,
        target_program: &Path,
        kind: ChangeKind,
    ) -> Result<ChangeOutcome, String> {
        let root = self.root.clone();
        let (old_version, old_command, old_pid, phase) = {
            let inst = self
                .instances
                .get(id)
                .ok_or_else(|| format!("unknown instance {id}"))?;
            (
                inst.desired.version.clone(),
                inst.desired.command.clone(),
                inst.pid,
                inst.phase,
            )
        };
        let kind_str = kind.as_str();
        let requested_kind = format!("instance.version.{kind_str}.requested");
        self.facts.emit(
            &requested_kind,
            "started",
            &[
                ("instance", JsonVal::from(id)),
                ("from_version", JsonVal::from(old_version.as_str())),
                ("to_version", JsonVal::from(target_version)),
                ("old_pid", JsonVal::from(old_pid.map(|p| p.to_string()).unwrap_or_default())),
            ],
        );

        if phase != Phase::Stopped {
            self.stop_instance_sync(id, "version_change")?;
        }

        let target_result = match self.spawn_process(id, target_version, target_program, kind_str) {
            Ok(_) => self.wait_ready_expected(id, target_version, kind_str),
            Err(error) => Err(error),
        };

        match target_result {
            Ok(new_pid) => {
                {
                    let inst = self.instances.get_mut(id).expect("instance exists");
                    inst.desired = DesiredState {
                        version: target_version.to_string(),
                        command: path_string(target_program),
                        previous_version: Some(old_version.clone()),
                        previous_command: Some(old_command.clone()),
                    };
                    inst.restarts = 0;
                }
                let desired = self.instances.get(id).expect("instance exists").desired.clone();
                save_desired(&root, id, &desired)?;
                let completed_kind = format!("instance.version.{kind_str}.completed");
                self.facts.emit(
                    &completed_kind,
                    "ok",
                    &[
                        ("instance", JsonVal::from(id)),
                        ("from_version", JsonVal::from(old_version.as_str())),
                        ("to_version", JsonVal::from(target_version)),
                        ("old_pid", JsonVal::from(old_pid.map(|p| p.to_string()).unwrap_or_default())),
                        ("new_pid", JsonVal::from(new_pid)),
                    ],
                );
                let message = if kind == ChangeKind::Switch {
                    format!("switched {id} {old_version} -> {target_version}")
                } else {
                    format!("rolled back {id} {old_version} -> {target_version}")
                };
                Ok(ChangeOutcome {
                    ok: true,
                    rolled_back: false,
                    message,
                    from_version: old_version,
                    to_version: target_version.to_string(),
                    old_pid,
                    new_pid: Some(new_pid),
                    failed_version: None,
                })
            }
            Err(target_error) => {
                self.kill_current_child(id);
                {
                    let inst = self.instances.get_mut(id).expect("instance exists");
                    inst.phase = Phase::Failed;
                }
                let failed_kind = format!("instance.version.{kind_str}.failed");
                self.facts.emit(
                    &failed_kind,
                    "error",
                    &[
                        ("instance", JsonVal::from(id)),
                        ("from_version", JsonVal::from(old_version.as_str())),
                        ("to_version", JsonVal::from(target_version)),
                        ("stage", JsonVal::from("start_target")),
                        ("error", JsonVal::from(target_error.as_str())),
                    ],
                );
                let restore_result =
                    match self.spawn_process(id, &old_version, Path::new(&old_command), "restore") {
                        Ok(_) => self.wait_ready_expected(id, &old_version, "restore"),
                        Err(error) => Err(error),
                    };
                match restore_result {
                    Ok(restored_pid) => {
                        if kind == ChangeKind::Switch {
                            self.facts.emit(
                                "instance.version.rollback.completed",
                                "ok",
                                &[
                                    ("instance", JsonVal::from(id)),
                                    ("from_version", JsonVal::from(target_version)),
                                    ("to_version", JsonVal::from(old_version.as_str())),
                                    ("reason", JsonVal::from("switch_failed")),
                                    ("new_pid", JsonVal::from(restored_pid)),
                                ],
                            );
                        } else {
                            self.facts.emit(
                                "instance.version.restored",
                                "ok",
                                &[
                                    ("instance", JsonVal::from(id)),
                                    ("from_version", JsonVal::from(target_version)),
                                    ("to_version", JsonVal::from(old_version.as_str())),
                                    ("reason", JsonVal::from("rollback_failed")),
                                    ("new_pid", JsonVal::from(restored_pid)),
                                ],
                            );
                        }
                        Ok(ChangeOutcome {
                            ok: false,
                            rolled_back: true,
                            message: format!(
                                "target version {target_version} failed ({target_error}); restored {old_version}"
                            ),
                            from_version: old_version,
                            to_version: target_version.to_string(),
                            old_pid,
                            new_pid: Some(restored_pid),
                            failed_version: Some(target_version.to_string()),
                        })
                    }
                    Err(restore_error) => {
                        self.kill_current_child(id);
                        {
                            let inst = self.instances.get_mut(id).expect("instance exists");
                            inst.phase = Phase::Failed;
                        }
                        self.facts.emit(
                            "instance.version.rollback.failed",
                            "error",
                            &[
                                ("instance", JsonVal::from(id)),
                                ("from_version", JsonVal::from(target_version)),
                                ("to_version", JsonVal::from(old_version.as_str())),
                                ("target_error", JsonVal::from(target_error.as_str())),
                                ("error", JsonVal::from(restore_error.as_str())),
                            ],
                        );
                        Ok(ChangeOutcome {
                            ok: false,
                            rolled_back: false,
                            message: format!(
                                "target {target_version} failed ({target_error}); restore {old_version} failed ({restore_error})"
                            ),
                            from_version: old_version,
                            to_version: target_version.to_string(),
                            old_pid,
                            new_pid: None,
                            failed_version: Some(target_version.to_string()),
                        })
                    }
                }
            }
        }
    }

    fn process_control_requests(&mut self) {
        let dir = control_dir(&self.root);
        let mut requests: Vec<PathBuf> = match fs::read_dir(&dir) {
            Ok(entries) => entries
                .filter_map(|entry| entry.ok().map(|e| e.path()))
                .filter(|path| {
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| name.starts_with("req-") && name.ends_with(".conf"))
                })
                .collect(),
            Err(_) => return,
        };
        requests.sort();
        for request_path in requests {
            let Some(req) = read_kv_opt(&request_path) else {
                let _ = fs::remove_file(&request_path);
                continue;
            };
            let op = req.get("op").cloned().unwrap_or_default();
            let id = req.get("id").cloned().unwrap_or_default();
            let (mut response, action) = self.handle_control(&op, &req);
            response.insert("id".to_string(), id);
            let response_path = request_path.with_extension("res");
            let _ = write_kv_atomic(&response_path, &response);
            let _ = fs::remove_file(&request_path);
            if !matches!(action, ExitAction::None) {
                self.exit_action = action;
                break;
            }
        }
    }

    fn ok_response(message: &str) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        map.insert("ok".to_string(), "true".to_string());
        map.insert("message".to_string(), message.to_string());
        map
    }

    fn err_response(message: &str) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        map.insert("ok".to_string(), "false".to_string());
        map.insert("message".to_string(), message.to_string());
        map
    }

    fn handle_control(
        &mut self,
        op: &str,
        req: &BTreeMap<String, String>,
    ) -> (BTreeMap<String, String>, ExitAction) {
        match op {
            "status" => {
                let mut map = Self::ok_response("status");
                map.insert("host_id".to_string(), self.host_id.clone());
                map.insert("host_version".to_string(), self.version.clone());
                map.insert("host_pid".to_string(), self.pid.to_string());
                map.insert(
                    "host_started_at_ms".to_string(),
                    self.started_at_ms.to_string(),
                );
                map.insert("instance_count".to_string(), self.instances.len().to_string());
                for (id, inst) in &self.instances {
                    map.insert(format!("instance.{id}.phase"), inst.phase.as_str().to_string());
                    map.insert(
                        format!("instance.{id}.pid"),
                        inst.pid.map(|p| p.to_string()).unwrap_or_default(),
                    );
                    map.insert(
                        format!("instance.{id}.version"),
                        inst.desired.version.clone(),
                    );
                    map.insert(
                        format!("instance.{id}.restarts"),
                        inst.restarts.to_string(),
                    );
                    map.insert(
                        format!("instance.{id}.adopted"),
                        inst.adopted.to_string(),
                    );
                }
                (map, ExitAction::None)
            }
            "start" => {
                let Some(id) = req.get("instance").cloned() else {
                    return (Self::err_response("missing instance"), ExitAction::None);
                };
                (self.control_start(&id, false), ExitAction::None)
            }
            "stop" => {
                let Some(id) = req.get("instance").cloned() else {
                    return (Self::err_response("missing instance"), ExitAction::None);
                };
                if !self.instances.contains_key(&id) {
                    return (Self::err_response("unknown instance"), ExitAction::None);
                }
                match self.stop_instance_sync(&id, "ctl_stop") {
                    Ok(()) => (
                        Self::ok_response(&format!("stopped {id}")),
                        ExitAction::None,
                    ),
                    Err(error) => (Self::err_response(&error), ExitAction::None),
                }
            }
            "restart" => {
                let Some(id) = req.get("instance").cloned() else {
                    return (Self::err_response("missing instance"), ExitAction::None);
                };
                if !self.instances.contains_key(&id) {
                    return (Self::err_response("unknown instance"), ExitAction::None);
                }
                if let Err(error) = self.stop_instance_sync(&id, "ctl_restart") {
                    return (Self::err_response(&error), ExitAction::None);
                }
                (self.control_start(&id, true), ExitAction::None)
            }
            "prepare_version" => {
                let (Some(instance), Some(version), Some(command)) = (
                    req.get("instance"),
                    req.get("version"),
                    req.get("command"),
                ) else {
                    return (Self::err_response("missing instance/version/command"), ExitAction::None);
                };
                if !self.instances.contains_key(instance) {
                    return (Self::err_response("unknown instance"), ExitAction::None);
                }
                match prepare_artifact(&self.root, Some(instance), version, Path::new(command)) {
                    Ok(meta) => {
                        self.facts.emit(
                            "instance.version.prepared",
                            "ok",
                            &[
                                ("instance", JsonVal::from(instance.as_str())),
                                ("version", JsonVal::from(version.as_str())),
                                ("hash", JsonVal::from(meta.hash.as_str())),
                                ("size", JsonVal::from(meta.size)),
                                ("artifact", JsonVal::from(path_string(&meta.program))),
                            ],
                        );
                        let mut map = Self::ok_response("version prepared");
                        map.insert("version".to_string(), version.clone());
                        map.insert("hash".to_string(), meta.hash);
                        map.insert("size".to_string(), meta.size.to_string());
                        (map, ExitAction::None)
                    }
                    Err(error) => {
                        self.facts.emit(
                            "instance.version.prepare_failed",
                            "error",
                            &[
                                ("instance", JsonVal::from(instance.as_str())),
                                ("version", JsonVal::from(version.as_str())),
                                ("error", JsonVal::from(error.as_str())),
                            ],
                        );
                        (Self::err_response(&error), ExitAction::None)
                    }
                }
            }
            "prepare_host_version" => {
                let (Some(version), Some(command)) = (req.get("version"), req.get("command")) else {
                    return (Self::err_response("missing version/command"), ExitAction::None);
                };
                match prepare_artifact(&self.root, None, version, Path::new(command)) {
                    Ok(meta) => {
                        self.facts.emit(
                            "host.version.prepared",
                            "ok",
                            &[
                                ("version", JsonVal::from(version.as_str())),
                                ("hash", JsonVal::from(meta.hash.as_str())),
                                ("size", JsonVal::from(meta.size)),
                                ("artifact", JsonVal::from(path_string(&meta.program))),
                            ],
                        );
                        let mut map = Self::ok_response("host version prepared");
                        map.insert("version".to_string(), version.clone());
                        map.insert("hash".to_string(), meta.hash);
                        map.insert("size".to_string(), meta.size.to_string());
                        (map, ExitAction::None)
                    }
                    Err(error) => {
                        self.facts.emit(
                            "host.version.prepare_failed",
                            "error",
                            &[
                                ("version", JsonVal::from(version.as_str())),
                                ("error", JsonVal::from(error.as_str())),
                            ],
                        );
                        (Self::err_response(&error), ExitAction::None)
                    }
                }
            }
            "switch_version" => {
                let (Some(instance), Some(version)) = (req.get("instance"), req.get("version"))
                else {
                    return (Self::err_response("missing instance/version"), ExitAction::None);
                };
                if !self.instances.contains_key(instance) {
                    return (Self::err_response("unknown instance"), ExitAction::None);
                }
                if !valid_component(version) {
                    return (Self::err_response("invalid version"), ExitAction::None);
                }
                let current_version = self
                    .instances
                    .get(instance)
                    .map(|inst| inst.desired.version.clone())
                    .unwrap_or_default();
                if current_version == *version {
                    return (
                        Self::ok_response("already on target version"),
                        ExitAction::None,
                    );
                }
                let artifact = match load_instance_artifact(&self.root, instance, version) {
                    Ok(artifact) => artifact,
                    Err(error) => {
                        self.facts.emit(
                            "instance.version.switch.failed",
                            "error",
                            &[
                                ("instance", JsonVal::from(instance.as_str())),
                                ("from_version", JsonVal::from(current_version.as_str())),
                                ("to_version", JsonVal::from(version.as_str())),
                                ("stage", JsonVal::from("verify_artifact")),
                                ("error", JsonVal::from(error.as_str())),
                            ],
                        );
                        let mut map = Self::err_response(&error);
                        map.insert("rolled_back".to_string(), "false".to_string());
                        map.insert("failed_version".to_string(), version.clone());
                        return (map, ExitAction::None);
                    }
                };
                match self.change_version(instance, version, &artifact.program, ChangeKind::Switch) {
                    Ok(outcome) => (self.outcome_response(outcome), ExitAction::None),
                    Err(error) => (Self::err_response(&error), ExitAction::None),
                }
            }
            "rollback" => {
                let Some(instance) = req.get("instance").cloned() else {
                    return (Self::err_response("missing instance"), ExitAction::None);
                };
                let Some(inst) = self.instances.get(&instance) else {
                    return (Self::err_response("unknown instance"), ExitAction::None);
                };
                let desired = inst.desired.clone();
                let (Some(previous_version), Some(previous_command)) =
                    (desired.previous_version, desired.previous_command)
                else {
                    return (Self::err_response("no previous version"), ExitAction::None);
                };
                let expected_artifact = crate::state::instance_version_dir(
                    &self.root,
                    &instance,
                    &previous_version,
                )
                .join(crate::state::program_file_name());
                let target_program = if Path::new(&previous_command) == expected_artifact {
                    match load_instance_artifact(&self.root, &instance, &previous_version) {
                        Ok(meta) => meta.program,
                        Err(error) => {
                            return (Self::err_response(&error), ExitAction::None);
                        }
                    }
                } else {
                    let path = PathBuf::from(&previous_command);
                    if !path.is_file() {
                        return (
                            Self::err_response("previous command does not exist"),
                            ExitAction::None,
                        );
                    }
                    path
                };
                match self.change_version(
                    &instance,
                    &previous_version,
                    &target_program,
                    ChangeKind::Rollback,
                ) {
                    Ok(outcome) => (self.outcome_response(outcome), ExitAction::None),
                    Err(error) => (Self::err_response(&error), ExitAction::None),
                }
            }
            "handoff_host" => {
                let Some(version) = req.get("version").cloned() else {
                    return (Self::err_response("missing version"), ExitAction::None);
                };
                if !valid_component(&version) {
                    return (Self::err_response("invalid version"), ExitAction::None);
                }
                if version == self.version {
                    return (
                        Self::err_response("already running this host version"),
                        ExitAction::None,
                    );
                }
                let artifact = match load_host_artifact(&self.root, &version) {
                    Ok(artifact) => artifact,
                    Err(error) => {
                        self.facts.emit(
                            "host.handoff.launch_failed",
                            "error",
                            &[
                                ("target_version", JsonVal::from(version.as_str())),
                                ("stage", JsonVal::from("verify_artifact")),
                                ("error", JsonVal::from(error.as_str())),
                            ],
                        );
                        return (Self::err_response(&error), ExitAction::None);
                    }
                };
                let handoff_bin = match self.resolve_handoff_bin() {
                    Ok(path) => path,
                    Err(error) => {
                        return (Self::err_response(&error), ExitAction::None);
                    }
                };
                let old_exe = match std::env::current_exe() {
                    Ok(path) => path,
                    Err(error) => {
                        return (
                            Self::err_response(&format!("current_exe failed: {error}")),
                            ExitAction::None,
                        );
                    }
                };
                let plan_id = unique_id("plan");
                let plan_path = plan_dir(&self.root).join(format!("{plan_id}.conf"));
                let mut plan = BTreeMap::new();
                plan.insert("plan_id".to_string(), plan_id.clone());
                plan.insert("created_at_ms".to_string(), now_ms().to_string());
                plan.insert("root".to_string(), path_string(&self.root));
                plan.insert("old_host_pid".to_string(), self.pid.to_string());
                plan.insert("old_host_version".to_string(), self.version.clone());
                plan.insert("old_host_exe".to_string(), path_string(&old_exe));
                plan.insert("new_host_version".to_string(), version.clone());
                plan.insert(
                    "new_host_exe".to_string(),
                    path_string(&artifact.program),
                );
                plan.insert("new_host_hash".to_string(), artifact.hash.clone());
                plan.insert("ready_timeout_ms".to_string(), "10000".to_string());
                plan.insert("wait_lock_timeout_ms".to_string(), "10000".to_string());
                if let Err(error) = write_kv_atomic(&plan_path, &plan) {
                    return (Self::err_response(&error), ExitAction::None);
                }
                self.facts.emit(
                    "host.handoff.requested",
                    "started",
                    &[
                        ("plan_id", JsonVal::from(plan_id.as_str())),
                        ("from_version", JsonVal::from(self.version.as_str())),
                        ("to_version", JsonVal::from(version.as_str())),
                        ("old_host_pid", JsonVal::from(self.pid)),
                        ("new_host_hash", JsonVal::from(artifact.hash.as_str())),
                    ],
                );
                let log_path = logs_dir(&self.root).join(format!("handoff-{plan_id}.log"));
                let log_stdout = match open_append(&log_path) {
                    Ok(file) => file,
                    Err(error) => {
                        return (
                            Self::err_response(&format!("open log failed: {error}")),
                            ExitAction::None,
                        );
                    }
                };
                let log_stderr = match log_stdout.try_clone() {
                    Ok(file) => file,
                    Err(error) => {
                        return (
                            Self::err_response(&format!("clone log handle failed: {error}")),
                            ExitAction::None,
                        );
                    }
                };
                let mut command = Command::new(&handoff_bin);
                command
                    .arg("--plan")
                    .arg(&plan_path)
                    .stdin(Stdio::null())
                    .stdout(Stdio::from(log_stdout))
                    .stderr(Stdio::from(log_stderr));
                detach_command(&mut command);
                let child = match command.spawn() {
                    Ok(child) => child,
                    Err(error) => {
                        self.facts.emit(
                            "host.handoff.launch_failed",
                            "error",
                            &[
                                ("plan_id", JsonVal::from(plan_id.as_str())),
                                ("target_version", JsonVal::from(version.as_str())),
                                ("error", JsonVal::from(error.to_string().as_str())),
                            ],
                        );
                        return (
                            Self::err_response(&format!("spawn handoff failed: {error}")),
                            ExitAction::None,
                        );
                    }
                };
                let handoff_pid = child.id();
                self.facts.emit(
                    "host.handoff.launched",
                    "ok",
                    &[
                        ("plan_id", JsonVal::from(plan_id.as_str())),
                        ("target_version", JsonVal::from(version.as_str())),
                        ("handoff_pid", JsonVal::from(handoff_pid)),
                    ],
                );
                let crash = req
                    .get("crash_after_spawn")
                    .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes"));
                let mut map = Self::ok_response("handoff launched");
                map.insert("plan_id".to_string(), plan_id);
                map.insert("handoff_pid".to_string(), handoff_pid.to_string());
                map.insert("hard_exit".to_string(), crash.to_string());
                (
                    map,
                    ExitAction::Handoff {
                        hard_code: if crash { Some(9) } else { None },
                    },
                )
            }
            "shutdown" => {
                let ids: Vec<String> = self.instances.keys().cloned().collect();
                for id in ids {
                    let _ = self.stop_instance_sync(&id, "host_shutdown");
                }
                (Self::ok_response("shutdown"), ExitAction::Shutdown)
            }
            other => (Self::err_response(&format!("unknown op {other}")), ExitAction::None),
        }
    }

    fn control_start(&mut self, id: &str, _restarted: bool) -> BTreeMap<String, String> {
        let Some(inst) = self.instances.get(id) else {
            return Self::err_response("unknown instance");
        };
        if matches!(inst.phase, Phase::Running | Phase::Starting) {
            return Self::ok_response("already running");
        }
        let (version, command) = (inst.desired.version.clone(), inst.desired.command.clone());
        {
            let inst = self.instances.get_mut(id).expect("instance exists");
            inst.restarts = 0;
            inst.restart_at_ms = None;
            inst.phase = Phase::Stopped;
        }
        match self.spawn_process(id, &version, Path::new(&command), "ctl_start") {
            Ok(_) => match self.wait_ready_expected(id, &version, "ctl_start") {
                Ok(pid) => {
                    let mut map = Self::ok_response(&format!("started {id}"));
                    map.insert("pid".to_string(), pid.to_string());
                    map.insert("version".to_string(), version);
                    map
                }
                Err(error) => {
                    self.kill_current_child(id);
                    let now = now_ms();
                    self.record_failure(id, &version, None, &error, None, now);
                    Self::err_response(&error)
                }
            },
            Err(error) => {
                let now = now_ms();
                self.record_failure(id, &version, None, &error, None, now);
                Self::err_response(&error)
            }
        }
    }

    fn outcome_response(&self, outcome: ChangeOutcome) -> BTreeMap<String, String> {
        let mut map = if outcome.ok {
            Self::ok_response(&outcome.message)
        } else {
            Self::err_response(&outcome.message)
        };
        map.insert("rolled_back".to_string(), outcome.rolled_back.to_string());
        map.insert("from_version".to_string(), outcome.from_version);
        map.insert("to_version".to_string(), outcome.to_version);
        map.insert(
            "old_pid".to_string(),
            outcome.old_pid.map(|p| p.to_string()).unwrap_or_default(),
        );
        map.insert(
            "new_pid".to_string(),
            outcome.new_pid.map(|p| p.to_string()).unwrap_or_default(),
        );
        map.insert(
            "failed_version".to_string(),
            outcome.failed_version.unwrap_or_default(),
        );
        map
    }

    fn resolve_handoff_bin(&self) -> Result<PathBuf, String> {
        if let Some(command) = &self.host_config.handoff_command {
            let path = PathBuf::from(command);
            if path.is_file() {
                return Ok(path);
            }
            return Err(format!("configured handoff_command {} is not a file", path.display()));
        }
        let exe = std::env::current_exe()
            .map_err(|e| format!("current_exe failed: {e}"))?;
        let sibling = exe
            .parent()
            .map(|dir| dir.join(format!("handoff{}", std::env::consts::EXE_SUFFIX)))
            .ok_or_else(|| "cannot locate handoff binary".to_string())?;
        if sibling.is_file() {
            Ok(sibling)
        } else {
            Err(format!(
                "handoff binary {} not found (set handoff_command in config/host.conf)",
                sibling.display()
            ))
        }
    }

    fn finish_exit(&mut self, reason: &str) {
        let pid = self.pid;
        let version = self.version.clone();
        self.facts.emit(
            "host.stopping",
            "started",
            &[
                ("version", JsonVal::from(version.as_str())),
                ("pid", JsonVal::from(pid)),
                ("reason", JsonVal::from(reason)),
            ],
        );
        self.write_status("stopped");
        self.facts.emit(
            "host.stopped",
            "ok",
            &[
                ("version", JsonVal::from(version.as_str())),
                ("pid", JsonVal::from(pid)),
                ("reason", JsonVal::from(reason)),
            ],
        );
        self.lock_file.take();
    }

    fn loop_main(&mut self) {
        let mut last_status = now_ms();
        loop {
            self.process_control_requests();
            let ids: Vec<String> = self.instances.keys().cloned().collect();
            for id in ids {
                self.monitor_one(&id);
            }
            if now_ms().saturating_sub(last_status) >= 1000 {
                self.write_status("ready");
                last_status = now_ms();
            }
            match std::mem::replace(&mut self.exit_action, ExitAction::None) {
                ExitAction::None => {}
                ExitAction::Handoff { hard_code } => {
                    if let Some(code) = hard_code {
                        // Deliberately skip graceful host shutdown to prove that the
                        // independent handoff process handles takeover after hard exit.
                        std::process::exit(code);
                    }
                    self.finish_exit("handoff");
                    return;
                }
                ExitAction::Shutdown => {
                    self.finish_exit("shutdown");
                    return;
                }
            }
            sleep_ms(40);
        }
    }
}

pub fn host_bin_entry(version: &str, args: &[String]) -> i32 {
    let mut root: Option<PathBuf> = None;
    let mut start_token = String::new();
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "run" => {}
            "--root" => {
                index += 1;
                if index < args.len() {
                    root = Some(PathBuf::from(&args[index]));
                }
            }
            "--start-token" => {
                index += 1;
                if index < args.len() {
                    start_token = args[index].clone();
                }
            }
            _ => {}
        }
        index += 1;
    }
    let Some(root) = root else {
        eprintln!("usage: host run --root <dir> [--start-token <token>]");
        return 2;
    };
    if let Err(error) = fs::create_dir_all(&root) {
        eprintln!("create root {} failed: {error}", root.display());
        return 2;
    }
    let root = fs::canonicalize(&root).unwrap_or(root);
    match run_host(root, version, start_token) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("host error: {error}");
            2
        }
    }
}

pub fn ctl_entry(args: &[String]) -> i32 {
    let mut root: Option<PathBuf> = None;
    let mut positional: Vec<String> = Vec::new();
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--root" {
            index += 1;
            if index < args.len() {
                root = Some(PathBuf::from(&args[index]));
            }
        } else if let Some(rest) = args[index].strip_prefix("--root=") {
            root = Some(PathBuf::from(rest));
        } else {
            positional.push(args[index].clone());
        }
        index += 1;
    }
    let Some(root) = root else {
        eprintln!("usage: minimal-host ctl --root <dir> <op> [key=value...]");
        return 2;
    };
    let Some(op) = positional.first().cloned() else {
        eprintln!("missing control op");
        return 2;
    };
    let id = unique_id("req");
    let mut request = BTreeMap::new();
    request.insert("id".to_string(), id.clone());
    request.insert("op".to_string(), op);
    for item in positional.iter().skip(1) {
        if let Some((key, value)) = item.split_once('=') {
            request.insert(key.to_string(), value.to_string());
        } else {
            eprintln!("invalid key=value argument: {item}");
            return 2;
        }
    }
    let dir = control_dir(&root);
    if let Err(error) = fs::create_dir_all(&dir) {
        eprintln!("create control dir failed: {error}");
        return 2;
    }
    let request_path = dir.join(format!("req-{id}.conf"));
    if let Err(error) = write_kv_atomic(&request_path, &request) {
        eprintln!("write request failed: {error}");
        return 2;
    }
    let response_path = request_path.with_extension("res");
    let started = Instant::now();
    loop {
        if let Some(response) = read_kv_opt(&response_path) {
            let ok = response.get("ok").map(String::as_str) == Some("true");
            for (key, value) in &response {
                println!("{key}={value}");
            }
            let _ = fs::remove_file(&response_path);
            return if ok { 0 } else { 1 };
        }
        if started.elapsed().as_millis() > 30_000 {
            eprintln!("control request timed out");
            let _ = fs::remove_file(&request_path);
            return 2;
        }
        sleep_ms(25);
    }
}
