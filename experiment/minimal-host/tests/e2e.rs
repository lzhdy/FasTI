use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn bin_dir() -> PathBuf {
    let exe = std::env::current_exe().expect("current_exe");
    exe.parent()
        .expect("deps dir")
        .parent()
        .expect("target profile dir")
        .to_path_buf()
}

fn bin(name: &str) -> PathBuf {
    bin_dir().join(format!("{name}{}", std::env::consts::EXE_SUFFIX))
}

fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

fn read_kv(path: &Path) -> Option<BTreeMap<String, String>> {
    minimal_host::util::read_kv_opt(path)
}

fn parse_kv_text(text: &str) -> BTreeMap<String, String> {
    minimal_host::util::parse_kv(text)
}

struct Env {
    root: PathBuf,
    hosts: Vec<Child>,
}

impl Env {
    fn new(name: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::SeqCst);
        let root = std::env::temp_dir().join(format!(
            "fasti-mh-{name}-{}-{}-{id}",
            std::process::id(),
            now_ms()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("config")).expect("create config");
        Env {
            root,
            hosts: Vec::new(),
        }
    }

    fn instances(&self, specs: &[(&str, &str, Vec<String>)]) {
        let mut text = String::new();
        for (name, version, args) in specs {
            let worker = if *version == "1.0.0" {
                bin("worker-v1")
            } else if *version == "2.0.0" {
                bin("worker-v2")
            } else {
                bin("worker-bad")
            };
            text.push_str(&format!("[{name}]\n"));
            text.push_str("version=1.0.0\n");
            text.push_str(&format!("command={}\n", worker.display()));
            for (index, arg) in args.iter().enumerate() {
                text.push_str(&format!("arg.{index}={arg}\n"));
            }
            text.push_str("restart=always\n");
            text.push_str("max_restarts=2\n");
            text.push_str("heartbeat_interval_ms=100\n");
            text.push_str("heartbeat_timeout_ms=1200\n");
            text.push_str("start_timeout_ms=1500\n");
            text.push_str("stop_timeout_ms=1200\n");
            text.push_str("restart_backoff_ms=120\n");
        }
        fs::write(self.root.join("config").join("instances.conf"), text).expect("write manifest");
        let host_conf = format!("handoff_command={}\n", bin("handoff").display());
        fs::write(self.root.join("config").join("host.conf"), host_conf).expect("write host conf");
    }

    fn spawn_host(&mut self, host_bin: &str, extra: &[&str]) -> u32 {
        let log_path = self.root.join(format!("logs/test-{host_bin}.log"));
        fs::create_dir_all(log_path.parent().unwrap()).unwrap();
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();
        let log_err = log.try_clone().unwrap();
        let mut command = Command::new(bin(host_bin));
        command
            .arg("run")
            .arg("--root")
            .arg(&self.root)
            .args(extra)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(log_err));
        let child = command.spawn().expect("spawn host");
        let pid = child.id();
        self.hosts.push(child);
        pid
    }

    fn ctl(&self, args: &[&str]) -> CtlOutput {
        let output = Command::new(bin("minimal-host"))
            .arg("ctl")
            .arg("--root")
            .arg(&self.root)
            .args(args)
            .output()
            .expect("run ctl");
        let stdout = String::from_utf8_lossy(&output.stdout).to_string();
        CtlOutput {
            code: output.status.code().unwrap_or(-1),
            map: parse_kv_text(&stdout),
            stdout,
        }
    }

    fn status(&self) -> Option<BTreeMap<String, String>> {
        read_kv(&self.root.join("host").join("status.conf"))
    }

    fn facts_text(&self) -> String {
        fs::read_to_string(self.root.join("facts.jsonl")).unwrap_or_default()
    }

    fn facts_lines(&self) -> Vec<String> {
        self.facts_text()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(str::to_string)
            .collect()
    }

    fn has_fact(&self, kind: &str, substr: &str) -> bool {
        self.facts_lines()
            .iter()
            .any(|line| line.contains(&format!("\"kind\":\"{kind}\"")) && line.contains(substr))
    }

    fn reap_hosts(&mut self) {
        for child in &mut self.hosts {
            let _ = child.try_wait();
        }
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        // Best-effort cleanup: ask a live host to shut down, then force any leftovers.
        if let Some(status) = self.status() {
            if status.get("state").map(String::as_str) == Some("ready") {
                if let Some(pid) = status.get("pid").and_then(|v| v.parse::<u32>().ok()) {
                    if minimal_host::util::pid_alive(pid) {
                        let _ = Command::new(bin("minimal-host"))
                            .arg("ctl")
                            .arg("--root")
                            .arg(&self.root)
                            .arg("shutdown")
                            .stdout(Stdio::null())
                            .stderr(Stdio::null())
                            .status();
                    }
                }
            }
        }
        sleep_ms(80);
        for child in &mut self.hosts {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(status) = self.status() {
            if let Some(pid) = status.get("pid").and_then(|v| v.parse::<u32>().ok()) {
                minimal_host::util::kill_pid(pid);
            }
        }
        let run_instances = self.root.join("run").join("instances");
        if let Ok(entries) = fs::read_dir(&run_instances) {
            for entry in entries.flatten() {
                if let Some(hb) = read_kv(&entry.path().join("heartbeat.conf")) {
                    if let Some(pid) = hb.get("pid").and_then(|v| v.parse::<u32>().ok()) {
                        minimal_host::util::kill_pid(pid);
                    }
                }
            }
        }
        sleep_ms(40);
        if !panicking {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

struct CtlOutput {
    code: i32,
    map: BTreeMap<String, String>,
    stdout: String,
}

impl CtlOutput {
    fn ok(&self) -> bool {
        self.map.get("ok").map(String::as_str) == Some("true")
    }
    fn get(&self, key: &str) -> &str {
        self.map.get(key).map(String::as_str).unwrap_or("")
    }
}

fn wait_until<F: FnMut() -> bool>(desc: &str, timeout_ms: u64, mut f: F) {
    let started = Instant::now();
    loop {
        if f() {
            return;
        }
        if started.elapsed().as_millis() as u64 > timeout_ms {
            panic!("timeout waiting for {desc}");
        }
        sleep_ms(25);
    }
}

fn wait_host_ready(env: &Env, expected_version: &str, not_pid: Option<u32>, timeout_ms: u64) -> u32 {
    let mut found = 0u32;
    wait_until(
        &format!("host ready version={expected_version}"),
        timeout_ms,
        || {
            if let Some(status) = env.status() {
                if status.get("state").map(String::as_str) == Some("ready")
                    && status.get("version").map(String::as_str) == Some(expected_version)
                {
                    if let Some(pid) = status.get("pid").and_then(|v| v.parse::<u32>().ok()) {
                        if Some(pid) != not_pid {
                            found = pid;
                            return true;
                        }
                    }
                }
            }
            false
        },
    );
    found
}

fn instance_pid(env: &Env, id: &str) -> u32 {
    let out = env.ctl(&["status"]);
    out.get(&format!("instance.{id}.pid"))
        .parse::<u32>()
        .unwrap_or(0)
}

fn wait_instance_ready(env: &Env, id: &str, version: &str, timeout_ms: u64) {
    wait_until(&format!("instance {id} ready at {version}"), timeout_ms, || {
        let out = env.ctl(&["status"]);
        out.get(&format!("instance.{id}.phase")) == "running"
            && out.get(&format!("instance.{id}.version")) == version
            && !out.get(&format!("instance.{id}.pid")).is_empty()
    });
}

fn kill_process(pid: u32) {
    minimal_host::util::kill_pid(pid);
}

#[test]
fn multi_instance_failure_isolation_stop_start() {
    let mut env = Env::new("multi");
    env.instances(&[
        (
            "flaky",
            "1.0.0",
            vec![
                "--fail-after-ms".to_string(),
                "350".to_string(),
                "--exit-code".to_string(),
                "7".to_string(),
            ],
        ),
        ("beta", "1.0.0", vec![]),
        ("gamma", "1.0.0", vec![]),
    ]);
    let host_pid = env.spawn_host("host-v1", &[]);
    wait_host_ready(&env, "1.0.0", None, 3000);
    wait_instance_ready(&env, "beta", "1.0.0", 3000);
    wait_instance_ready(&env, "gamma", "1.0.0", 3000);
    let beta_pid = instance_pid(&env, "beta");
    let gamma_pid = instance_pid(&env, "gamma");
    assert_ne!(beta_pid, 0);
    assert_ne!(gamma_pid, 0);

    // flaky exhausts its configured restart budget; other instances stay untouched.
    wait_until("flaky gives up", 4000, || {
        let out = env.ctl(&["status"]);
        out.get("instance.flaky.phase") == "failed"
    });
    let out = env.ctl(&["status"]);
    assert_eq!(out.get("instance.flaky.restarts"), "2");
    assert_eq!(instance_pid(&env, "beta"), beta_pid);
    assert_eq!(instance_pid(&env, "gamma"), gamma_pid);
    assert_eq!(out.get("host_pid"), host_pid.to_string());
    assert!(env.has_fact("instance.gave_up", "\"instance\":\"flaky\""));
    assert!(env.has_fact("instance.failed", "\"reason\":\"process exited"));

    // Killing one healthy instance is recovered independently.
    kill_process(beta_pid);
    wait_until("beta restarted", 3000, || {
        let out = env.ctl(&["status"]);
        out.get("instance.beta.phase") == "running"
            && out.get("instance.beta.pid") != beta_pid.to_string()
            && !out.get("instance.beta.pid").is_empty()
    });
    let beta_pid2 = instance_pid(&env, "beta");
    assert_ne!(beta_pid2, beta_pid);
    assert_eq!(instance_pid(&env, "gamma"), gamma_pid);
    assert!(env.has_fact("instance.restarting", "\"instance\":\"beta\""));

    // Stop/start one instance without affecting the other running instance.
    let stopped = env.ctl(&["stop", "instance=gamma"]);
    assert!(stopped.ok(), "stop failed: {}", stopped.stdout);
    let out = env.ctl(&["status"]);
    assert_eq!(out.get("instance.gamma.phase"), "stopped");
    assert!(out.get("instance.gamma.pid").is_empty());
    assert_eq!(instance_pid(&env, "beta"), beta_pid2);
    let started = env.ctl(&["start", "instance=gamma"]);
    assert!(started.ok(), "start failed: {}", started.stdout);
    let gamma_pid2 = instance_pid(&env, "gamma");
    assert_ne!(gamma_pid2, gamma_pid);
    assert_eq!(instance_pid(&env, "beta"), beta_pid2);

    // Facts summary CLI remains available as an export surface.
    let summary = Command::new(bin("minimal-host"))
        .arg("facts")
        .arg("--root")
        .arg(&env.root)
        .arg("--summary")
        .output()
        .expect("facts summary");
    assert!(summary.status.success());
    let summary_text = String::from_utf8_lossy(&summary.stdout);
    assert!(summary_text.contains("instance.gave_up"), "{summary_text}");
    assert!(summary_text.contains("instance.restarting"), "{summary_text}");

    let stopped = env.ctl(&["shutdown"]);
    assert!(stopped.ok());
    wait_until("host exited", 2000, || {
        env.reap_hosts();
        !minimal_host::util::pid_alive(host_pid)
    });
    wait_until("workers stopped", 2000, || {
        !minimal_host::util::pid_alive(beta_pid2) && !minimal_host::util::pid_alive(gamma_pid2)
    });
}

#[test]
fn version_prepare_switch_rollback_and_failed_switch() {
    let mut env = Env::new("versions");
    env.instances(&[("alpha", "1.0.0", vec![])]);
    let host_pid = env.spawn_host("host-v1", &[]);
    wait_host_ready(&env, "1.0.0", None, 3000);
    wait_instance_ready(&env, "alpha", "1.0.0", 3000);
    let p1 = instance_pid(&env, "alpha");

    let prep = env.ctl(&[
        "prepare_version",
        "instance=alpha",
        "version=2.0.0",
        &format!("command={}", bin("worker-v2").display()),
    ]);
    assert!(prep.ok(), "prepare failed: {}", prep.stdout);
    let artifact = env.root.join("versions").join("alpha").join("2.0.0");
    assert!(artifact.join("program").is_file());
    assert!(artifact.join("manifest.conf").is_file());

    let switched = env.ctl(&["switch_version", "instance=alpha", "version=2.0.0"]);
    assert!(switched.ok(), "switch failed: {}", switched.stdout);
    assert_eq!(switched.get("old_pid"), p1.to_string());
    let p2 = instance_pid(&env, "alpha");
    assert_ne!(p2, p1);
    assert_eq!(instance_pid(&env, "alpha"), p2);
    let status = env.ctl(&["status"]);
    assert_eq!(status.get("instance.alpha.version"), "2.0.0");
    assert_eq!(status.get("instance.alpha.phase"), "running");
    env.reap_hosts();
    assert!(!minimal_host::util::pid_alive(p1), "old program must exit");

    // Old exits before new starts: verify fact ordering in the append-only stream.
    let lines = env.facts_lines();
    let stop_index = lines
        .iter()
        .position(|line| {
            line.contains("\"kind\":\"instance.stopped\"")
                && line.contains(&format!("\"pid\":\"{p1}\""))
        })
        .expect("old stopped fact");
    let start_index = lines
        .iter()
        .position(|line| {
            line.contains("\"kind\":\"instance.starting\"")
                && line.contains(&format!("\"pid\":{p2}"))
        })
        .expect("new starting fact");
    assert!(stop_index < start_index, "old must stop before new starts");

    // Explicit rollback returns to the previous version.
    let rolled = env.ctl(&["rollback", "instance=alpha"]);
    assert!(rolled.ok(), "rollback failed: {}", rolled.stdout);
    let status = env.ctl(&["status"]);
    assert_eq!(status.get("instance.alpha.version"), "1.0.0");
    let p3 = instance_pid(&env, "alpha");
    assert_ne!(p3, p2);
    env.reap_hosts();
    // p2 was started by the host (child), host reaped it; pid should be gone.
    assert!(!minimal_host::util::pid_alive(p2));

    // Failed switch to a bad artifact must roll back to the currently desired version.
    let prep_bad = env.ctl(&[
        "prepare_version",
        "instance=alpha",
        "version=9.9.9",
        &format!("command={}", bin("worker-bad").display()),
    ]);
    assert!(prep_bad.ok());
    let failed = env.ctl(&["switch_version", "instance=alpha", "version=9.9.9"]);
    assert_eq!(failed.code, 1, "bad switch must fail: {}", failed.stdout);
    assert!(!failed.ok());
    assert_eq!(failed.get("rolled_back"), "true");
    assert_eq!(failed.get("failed_version"), "9.9.9");
    let status = env.ctl(&["status"]);
    assert_eq!(status.get("instance.alpha.version"), "1.0.0");
    assert_eq!(status.get("instance.alpha.phase"), "running");
    let p4 = instance_pid(&env, "alpha");
    assert_ne!(p4, p3);
    assert!(env.has_fact("instance.version.switch.failed", "\"stage\":\"start_target\""));
    assert!(env.has_fact("instance.version.rollback.completed", "\"reason\":\"switch_failed\""));

    // Corrupted prepared artifact is rejected before stopping the running old program.
    let prep_corrupt = env.ctl(&[
        "prepare_version",
        "instance=alpha",
        "version=3.0.0",
        &format!("command={}", bin("worker-v2").display()),
    ]);
    assert!(prep_corrupt.ok());
    let corrupt_program = env
        .root
        .join("versions")
        .join("alpha")
        .join("3.0.0")
        .join("program");
    let mut bytes = fs::read(&corrupt_program).unwrap();
    bytes.push(0xAA);
    fs::write(&corrupt_program, bytes).unwrap();
    let corrupt = env.ctl(&["switch_version", "instance=alpha", "version=3.0.0"]);
    assert_eq!(corrupt.code, 1);
    assert_eq!(corrupt.get("rolled_back"), "false");
    let status = env.ctl(&["status"]);
    assert_eq!(status.get("instance.alpha.version"), "1.0.0");
    assert_eq!(instance_pid(&env, "alpha"), p4, "corrupt artifact must not stop old");
    assert!(env.has_fact("instance.version.switch.failed", "\"stage\":\"verify_artifact\""));

    // Missing prepared artifact also fails before touching the running process.
    let missing = env.ctl(&["switch_version", "instance=alpha", "version=7.7.7"]);
    assert_eq!(missing.code, 1);
    assert_eq!(instance_pid(&env, "alpha"), p4);

    let stopped = env.ctl(&["shutdown"]);
    assert!(stopped.ok());
    wait_until("host gone", 2000, || {
        env.reap_hosts();
        !minimal_host::util::pid_alive(host_pid)
    });
}

#[test]
fn host_handoff_rollback_preserves_instances() {
    let mut env = Env::new("handoff");
    env.instances(&[("alpha", "1.0.0", vec![]), ("beta", "1.0.0", vec![])]);
    let h1 = env.spawn_host("host-v1", &[]);
    wait_host_ready(&env, "1.0.0", None, 3000);
    wait_instance_ready(&env, "alpha", "1.0.0", 3000);
    wait_instance_ready(&env, "beta", "1.0.0", 3000);
    let alpha_pid = instance_pid(&env, "alpha");
    let beta_pid = instance_pid(&env, "beta");

    let prepared = env.ctl(&[
        "prepare_host_version",
        "version=2.0.0",
        &format!("command={}", bin("host-v2").display()),
    ]);
    assert!(prepared.ok(), "{}", prepared.stdout);
    let launched = env.ctl(&["handoff_host", "version=2.0.0"]);
    assert!(launched.ok(), "{}", launched.stdout);
    let h2 = wait_host_ready(&env, "2.0.0", Some(h1), 5000);
    env.reap_hosts();
    assert!(!minimal_host::util::pid_alive(h1));
    assert!(minimal_host::util::pid_alive(h2));
    wait_until("adoption facts", 3000, || {
        env.has_fact("instance.adopted", "\"instance\":\"alpha\"")
            && env.has_fact("instance.adopted", "\"instance\":\"beta\"")
    });
    let status = env.ctl(&["status"]);
    assert_eq!(status.get("instance.alpha.pid"), alpha_pid.to_string());
    assert_eq!(status.get("instance.beta.pid"), beta_pid.to_string());
    assert_eq!(status.get("instance.alpha.adopted"), "true");
    assert_eq!(status.get("instance.beta.adopted"), "true");
    assert!(env.has_fact("host.handoff.completed", "\"version\":\"2.0.0\""));

    // New host still controls instances: switch one version after handoff.
    let prep = env.ctl(&[
        "prepare_version",
        "instance=alpha",
        "version=2.0.0",
        &format!("command={}", bin("worker-v2").display()),
    ]);
    assert!(prep.ok(), "{}", prep.stdout);
    let switched = env.ctl(&["switch_version", "instance=alpha", "version=2.0.0"]);
    assert!(switched.ok(), "{}", switched.stdout);
    assert_eq!(instance_pid(&env, "beta"), beta_pid);

    // Bad host handoff rolls back to the previous host version.
    let prep_bad = env.ctl(&[
        "prepare_host_version",
        "version=9.9.9",
        &format!("command={}", bin("host-bad").display()),
    ]);
    assert!(prep_bad.ok());
    let launched_bad = env.ctl(&["handoff_host", "version=9.9.9"]);
    assert!(launched_bad.ok());
    wait_until("handoff rollback fact", 5000, || {
        env.has_fact("host.handoff.rollback.completed", "\"restored_version\":\"2.0.0\"")
    });
    let h3 = wait_host_ready(&env, "2.0.0", Some(h2), 5000);
    env.reap_hosts();
    // h2 was started by handoff (not our child); give OS a moment to reap it.
    wait_until("old v2 host gone", 3000, || {
        !minimal_host::util::pid_alive(h2)
    });
    assert!(minimal_host::util::pid_alive(h3));
    assert!(env.has_fact("host.handoff.failed", "\"target_version\":\"9.9.9\""));
    let status = env.ctl(&["status"]);
    assert_eq!(status.get("instance.beta.pid"), beta_pid.to_string());
    let alpha_pid_after = instance_pid(&env, "alpha");
    assert_ne!(alpha_pid_after, 0);
    assert!(env.has_fact("instance.adopted", "\"instance\":\"beta\""));

    let stopped = env.ctl(&["shutdown"]);
    assert!(stopped.ok());
    wait_until("host gone", 2000, || {
        !minimal_host::util::pid_alive(h3)
    });
}

#[test]
fn host_handoff_survives_old_host_hard_exit() {
    let mut env = Env::new("handoff_hard");
    env.instances(&[("alpha", "1.0.0", vec![])]);
    let h1 = env.spawn_host("host-v1", &[]);
    wait_host_ready(&env, "1.0.0", None, 3000);
    wait_instance_ready(&env, "alpha", "1.0.0", 3000);
    let worker_pid = instance_pid(&env, "alpha");
    let prepared = env.ctl(&[
        "prepare_host_version",
        "version=2.0.0",
        &format!("command={}", bin("host-v2").display()),
    ]);
    assert!(prepared.ok());
    let launched = env.ctl(&["handoff_host", "version=2.0.0", "crash_after_spawn=1"]);
    assert!(launched.ok(), "{}", launched.stdout);
    assert_eq!(launched.get("hard_exit"), "true");
    let h2 = wait_host_ready(&env, "2.0.0", Some(h1), 5000);
    env.reap_hosts();
    wait_until("hard-exited old host gone", 3000, || {
        !minimal_host::util::pid_alive(h1)
    });
    assert!(minimal_host::util::pid_alive(h2));
    assert_eq!(instance_pid(&env, "alpha"), worker_pid);
    let out = env.ctl(&["status"]);
    assert_eq!(out.get("instance.alpha.adopted"), "true");
    assert!(env.has_fact("host.handoff.old_lock_released", ""));
    assert!(env.has_fact("host.handoff.completed", "\"old_host_pid\""));
    // Hard exit skips graceful shutdown facts from the old host.
    let old_stopped = env
        .facts_lines()
        .iter()
        .any(|line| {
            line.contains("\"kind\":\"host.stopped\"")
                && line.contains(&format!("\"pid\":{h1}"))
        });
    assert!(!old_stopped, "hard-exit host must not rely on graceful shutdown");
    let stopped = env.ctl(&["shutdown"]);
    assert!(stopped.ok());
    wait_until("host gone", 2000, || {
        !minimal_host::util::pid_alive(h2)
    });
}

#[test]
fn host_crash_manual_recovery_and_single_writer_lock() {
    let mut env = Env::new("crash");
    env.instances(&[("alpha", "1.0.0", vec![])]);
    let h1 = env.spawn_host("host-v1", &[]);
    wait_host_ready(&env, "1.0.0", None, 3000);
    wait_instance_ready(&env, "alpha", "1.0.0", 3000);
    let worker_pid = instance_pid(&env, "alpha");

    // A second host on the same root must refuse to start while the lock is held.
    let second = Command::new(bin("host-v1"))
        .arg("run")
        .arg("--root")
        .arg(&env.root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("second host");
    assert_eq!(second.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("another host holds"), "{stderr}");

    // Kill the host without graceful shutdown: OS releases lock, instance survives.
    if let Some(child) = env.hosts.first_mut() {
        let _ = child.kill();
        let _ = child.wait();
    }
    wait_until("host killed", 2000, || {
        !minimal_host::util::pid_alive(h1)
    });
    sleep_ms(150);
    assert!(minimal_host::util::pid_alive(worker_pid), "worker must survive host crash");

    // Manual restart adopts the already-running instance by fresh heartbeat.
    let h2 = env.spawn_host("host-v1", &[]);
    wait_host_ready(&env, "1.0.0", Some(h1), 3000);
    wait_until("adoption", 3000, || {
        env.has_fact("instance.adopted", "\"instance\":\"alpha\"")
    });
    let out = env.ctl(&["status"]);
    assert_eq!(out.get("instance.alpha.pid"), worker_pid.to_string());
    assert_eq!(out.get("instance.alpha.adopted"), "true");
    assert!(minimal_host::util::pid_alive(h2));
    let stopped = env.ctl(&["shutdown"]);
    assert!(stopped.ok());
    wait_until("host gone", 2000, || {
        env.reap_hosts();
        !minimal_host::util::pid_alive(h2)
    });
}

#[cfg(unix)]
#[test]
fn stale_heartbeat_detects_hung_instance_and_restarts() {
    unsafe extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    let mut env = Env::new("hung");
    env.instances(&[("alpha", "1.0.0", vec![]), ("beta", "1.0.0", vec![])]);
    let host_pid = env.spawn_host("host-v1", &[]);
    wait_host_ready(&env, "1.0.0", None, 3000);
    wait_instance_ready(&env, "alpha", "1.0.0", 3000);
    wait_instance_ready(&env, "beta", "1.0.0", 3000);
    let alpha_pid = instance_pid(&env, "alpha");
    let beta_pid = instance_pid(&env, "beta");
    unsafe {
        assert_eq!(kill(alpha_pid as i32, 19), 0, "SIGSTOP failed");
    }
    wait_until("hung alpha restarted", 5000, || {
        let out = env.ctl(&["status"]);
        out.get("instance.alpha.phase") == "running"
            && out.get("instance.alpha.pid") != alpha_pid.to_string()
            && !out.get("instance.alpha.pid").is_empty()
    });
    assert_eq!(instance_pid(&env, "beta"), beta_pid);
    assert!(env.has_fact("instance.failed", "\"reason\":\"heartbeat_timeout\""));
    assert!(env.has_fact("instance.restarting", "\"instance\":\"alpha\""));
    let stopped = env.ctl(&["shutdown"]);
    assert!(stopped.ok());
    wait_until("host gone", 2000, || {
        env.reap_hosts();
        !minimal_host::util::pid_alive(host_pid)
    });
}
