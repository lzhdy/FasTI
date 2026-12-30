use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

use crate::facts::{FactLog, JsonVal};
use crate::state::{host_lock_path, logs_dir, status_path};
use crate::util::{detach_command, open_append, path_string, read_kv, sleep_ms, unique_id};

fn plan_arg(args: &[String]) -> Option<PathBuf> {
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--plan" {
            return args.get(index + 1).map(PathBuf::from);
        }
        if let Some(rest) = args[index].strip_prefix("--plan=") {
            return Some(PathBuf::from(rest));
        }
        index += 1;
    }
    None
}

fn wait_for_lock_release(lock_path: &Path, timeout_ms: u64) -> Result<(), String> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|e| format!("open lock {} failed: {e}", lock_path.display()))?;
    let started = Instant::now();
    loop {
        if file.try_lock().is_ok() {
            let _ = file.unlock();
            return Ok(());
        }
        if started.elapsed().as_millis() as u64 > timeout_ms {
            return Err("old host still holds host.lock".to_string());
        }
        sleep_ms(25);
    }
}

struct LaunchResult {
    pid: u32,
}

fn launch_host_and_wait(
    root: &Path,
    exe: &Path,
    expected_version: &str,
    timeout_ms: u64,
    label: &str,
    facts: &mut FactLog,
) -> Result<LaunchResult, String> {
    if !exe.is_file() {
        return Err(format!("host executable {} is not a file", exe.display()));
    }
    let token = unique_id("start");
    let log_path = logs_dir(root).join(format!("{label}-{token}.log"));
    let log_stdout = open_append(&log_path)
        .map_err(|e| format!("open log {} failed: {e}", log_path.display()))?;
    let log_stderr = log_stdout
        .try_clone()
        .map_err(|e| format!("clone log handle failed: {e}"))?;
    let mut command = Command::new(exe);
    command
        .arg("run")
        .arg("--root")
        .arg(root)
        .arg("--start-token")
        .arg(&token)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_stdout))
        .stderr(Stdio::from(log_stderr));
    detach_command(&mut command);
    let mut child = command
        .spawn()
        .map_err(|e| format!("spawn {} failed: {e}", exe.display()))?;
    let pid = child.id();
    facts.emit(
        "host.handoff.launching",
        "started",
        &[
            ("target_version", JsonVal::from(expected_version)),
            ("host_pid", JsonVal::from(pid)),
            ("exe", JsonVal::from(path_string(exe))),
            ("start_token", JsonVal::from(token.as_str())),
        ],
    );

    let started = Instant::now();
    let status_path = status_path(root);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return Err(format!("host process exited before ready: {status}"));
            }
            Ok(None) => {}
            Err(error) => return Err(format!("try_wait failed: {error}")),
        }
        if let Some(status) = crate::util::read_kv_opt(&status_path) {
            let state_ok = status.get("state").map(String::as_str) == Some("ready");
            let version_ok = status.get("version").map(String::as_str) == Some(expected_version);
            let token_ok = status.get("start_token").map(String::as_str) == Some(token.as_str());
            let pid_ok = status
                .get("pid")
                .and_then(|v| v.parse::<u32>().ok())
                == Some(pid);
            if state_ok && version_ok && token_ok && pid_ok {
                return Ok(LaunchResult { pid });
            }
        }
        if started.elapsed().as_millis() as u64 > timeout_ms {
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!(
                "timeout after {timeout_ms}ms waiting for host version {expected_version} to become ready"
            ));
        }
        sleep_ms(30);
    }
}

pub fn handoff_entry(args: &[String]) -> i32 {
    let Some(plan_path) = plan_arg(args) else {
        eprintln!("usage: handoff --plan <plan.conf>");
        return 2;
    };
    let plan = match read_kv(&plan_path) {
        Ok(plan) => plan,
        Err(error) => {
            eprintln!("handoff read plan failed: {error}");
            return 2;
        }
    };
    let required = |key: &str| -> Option<String> {
        plan.get(key).filter(|v| !v.is_empty()).cloned()
    };
    let Some(root) = required("root").map(PathBuf::from) else {
        eprintln!("handoff plan missing root");
        return 2;
    };
    let Some(plan_id) = required("plan_id") else {
        eprintln!("handoff plan missing plan_id");
        return 2;
    };
    let Some(old_version) = required("old_host_version") else {
        eprintln!("handoff plan missing old_host_version");
        return 2;
    };
    let Some(old_exe) = required("old_host_exe").map(PathBuf::from) else {
        eprintln!("handoff plan missing old_host_exe");
        return 2;
    };
    let Some(new_version) = required("new_host_version") else {
        eprintln!("handoff plan missing new_host_version");
        return 2;
    };
    let Some(new_exe) = required("new_host_exe").map(PathBuf::from) else {
        eprintln!("handoff plan missing new_host_exe");
        return 2;
    };
    let old_pid = required("old_host_pid").unwrap_or_default();
    let timeout_ms = required("ready_timeout_ms")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(10_000);
    let wait_lock_timeout_ms = required("wait_lock_timeout_ms")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(10_000);

    let mut facts = FactLog::new(&root, "handoff", &format!("handoff-{plan_id}"));
    facts.emit(
        "host.handoff.process_started",
        "started",
        &[
            ("plan_id", JsonVal::from(plan_id.as_str())),
            ("old_host_version", JsonVal::from(old_version.as_str())),
            ("new_host_version", JsonVal::from(new_version.as_str())),
            ("old_host_pid", JsonVal::from(old_pid.as_str())),
            ("handoff_pid", JsonVal::from(std::process::id())),
        ],
    );

    if let Err(error) = wait_for_lock_release(&host_lock_path(&root), wait_lock_timeout_ms) {
        facts.emit(
            "host.handoff.failed",
            "error",
            &[
                ("plan_id", JsonVal::from(plan_id.as_str())),
                ("stage", JsonVal::from("wait_old_host_exit")),
                ("error", JsonVal::from(error.as_str())),
            ],
        );
        return 1;
    }
    facts.emit(
        "host.handoff.old_lock_released",
        "ok",
        &[
            ("plan_id", JsonVal::from(plan_id.as_str())),
            ("old_host_pid", JsonVal::from(old_pid.as_str())),
        ],
    );

    match launch_host_and_wait(
        &root,
        &new_exe,
        &new_version,
        timeout_ms,
        "new-host",
        &mut facts,
    ) {
        Ok(result) => {
            facts.emit(
                "host.handoff.completed",
                "ok",
                &[
                    ("plan_id", JsonVal::from(plan_id.as_str())),
                    ("version", JsonVal::from(new_version.as_str())),
                    ("host_pid", JsonVal::from(result.pid)),
                    ("old_host_pid", JsonVal::from(old_pid.as_str())),
                    ("old_host_version", JsonVal::from(old_version.as_str())),
                ],
            );
            return 0;
        }
        Err(error) => {
            facts.emit(
                "host.handoff.failed",
                "error",
                &[
                    ("plan_id", JsonVal::from(plan_id.as_str())),
                    ("stage", JsonVal::from("launch_new_host")),
                    ("target_version", JsonVal::from(new_version.as_str())),
                    ("error", JsonVal::from(error.as_str())),
                ],
            );
        }
    }

    // New host did not become ready. The handoff process owns rollback.
    match launch_host_and_wait(
        &root,
        &old_exe,
        &old_version,
        timeout_ms,
        "rollback-host",
        &mut facts,
    ) {
        Ok(result) => {
            facts.emit(
                "host.handoff.rollback.completed",
                "ok",
                &[
                    ("plan_id", JsonVal::from(plan_id.as_str())),
                    ("restored_version", JsonVal::from(old_version.as_str())),
                    ("host_pid", JsonVal::from(result.pid)),
                    ("failed_version", JsonVal::from(new_version.as_str())),
                ],
            );
            0
        }
        Err(error) => {
            facts.emit(
                "host.handoff.rollback.failed",
                "error",
                &[
                    ("plan_id", JsonVal::from(plan_id.as_str())),
                    ("restored_version", JsonVal::from(old_version.as_str())),
                    ("error", JsonVal::from(error.as_str())),
                ],
            );
            1
        }
    }
}
