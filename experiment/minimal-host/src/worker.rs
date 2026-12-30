use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use crate::state::{heartbeat_path, run_dir, stop_marker_path, write_heartbeat};
use crate::util::now_ms;

fn arg_value(args: &[String], key: &str) -> Option<String> {
    let mut index = 0;
    while index < args.len() {
        if args[index] == key {
            return args.get(index + 1).cloned();
        }
        if let Some((left, right)) = args[index].split_once('=') {
            if left == key {
                return Some(right.to_string());
            }
        }
        index += 1;
    }
    None
}

/// Opaque supervised process. It only knows how to renew a heartbeat file,
/// exit gracefully when the stop marker appears, and optionally simulate a
/// crash. It contains no observation/decision/execution logic.
pub fn worker_entry(version: &str) -> i32 {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(root) = arg_value(&args, "--root").map(PathBuf::from) else {
        eprintln!("worker missing --root");
        return 2;
    };
    let Some(instance) = arg_value(&args, "--instance-id") else {
        eprintln!("worker missing --instance-id");
        return 2;
    };
    let fail_after_ms: u64 = arg_value(&args, "--fail-after-ms")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let exit_code: i32 = arg_value(&args, "--exit-code")
        .and_then(|v| v.parse().ok())
        .unwrap_or(7);
    let heartbeat_ms: u64 = arg_value(&args, "--heartbeat-ms")
        .and_then(|v| v.parse().ok())
        .unwrap_or(100)
        .max(20);

    let dir = run_dir(&root, &instance);
    if let Err(error) = fs::create_dir_all(&dir) {
        eprintln!("worker create {} failed: {error}", dir.display());
        return 2;
    }
    let _ = fs::remove_file(stop_marker_path(&root, &instance));
    let stop = stop_marker_path(&root, &instance);
    let pid = std::process::id();
    let started = Instant::now();
    let mut seq = 0u64;
    let mut last_heartbeat_ms = 0u64;

    loop {
        let elapsed_ms = started.elapsed().as_millis() as u64;
        if stop.exists() {
            seq += 1;
            if let Err(error) = write_heartbeat(&root, &instance, pid, version, "stopped", seq) {
                eprintln!("worker write stopped heartbeat failed: {error}");
            }
            return 0;
        }
        if fail_after_ms > 0 && elapsed_ms >= fail_after_ms {
            // Abrupt simulated crash: no stopped heartbeat, no cleanup.
            return exit_code;
        }
        if seq == 0 || now_ms().saturating_sub(last_heartbeat_ms) >= heartbeat_ms {
            seq += 1;
            if let Err(error) = write_heartbeat(&root, &instance, pid, version, "running", seq) {
                eprintln!("worker heartbeat failed: {error}");
                return 3;
            }
            last_heartbeat_ms = now_ms();
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

pub fn bad_worker_entry() -> i32 {
    // Deterministic startup failure used by rollback scenarios.
    std::thread::sleep(std::time::Duration::from_millis(80));
    eprintln!("bad worker {} exiting with code 42", std::process::id());
    42
}

#[allow(dead_code)]
pub fn heartbeat_file_exists(root: &std::path::Path, instance: &str) -> bool {
    heartbeat_path(root, instance).is_file()
}
