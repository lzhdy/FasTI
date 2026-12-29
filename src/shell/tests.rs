use super::*;
use crate::ports::CancelToken;
use serde_json::{json, Value};
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

fn execute(
    command: &str,
    cwd: &Path,
    limits: ShellLimits,
    cancel: CancelToken,
) -> (ToolOutput, Value) {
    let shell = Shell::new(cwd, SystemShell, limits).unwrap();
    let ctx = ToolCtx::new("shell-test".into(), cancel, std::sync::Arc::new(|_| {}));
    let result = shell
        .run(&json!({ "command": command }).to_string(), &ctx)
        .unwrap();
    let value = serde_json::from_str(&result.content).unwrap();
    (result, value)
}

#[test]
fn captures_exit_code_stderr_and_limited_stdout_without_api_key() {
    const CHILD: &str = "FASTI_SHELL_CAPTURE_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "shell::tests::captures_exit_code_stderr_and_limited_stdout_without_api_key",
            ])
            .env(CHILD, "1")
            .env("FASTI_API_KEY", "fake-key-for-local-test")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }
    #[cfg(windows)]
    let script = "if (Test-Path Env:FASTI_API_KEY) { exit 91 }; [Console]::Out.Write('BEGIN' + ('0' * 100000) + 'RESULT'); [Console]::Error.Write('problem'); exit 7";
    #[cfg(unix)]
    let script = r#"if [ -n "${FASTI_API_KEY+x}" ]; then exit 91; fi; printf 'BEGIN%0100000dRESULT' 0; printf problem >&2; exit 7"#;
    let (result, value) = execute(
        script,
        &std::env::temp_dir(),
        ShellLimits {
            output_bytes: 32,
            ..ShellLimits::default()
        },
        CancelToken::default(),
    );
    assert!(result.is_error);
    assert_eq!(value["exit_code"], 7, "{value}");
    assert_eq!(value["stderr"], "problem");
    assert_eq!(
        value["stdout"],
        "BEGIN00000000000\n[已省略 99979 字节]\n0000000000RESULT"
    );
    assert_eq!(value["truncated"], true);
    assert!(value["error"].is_null());
}

#[test]
fn capture_preserves_short_output_and_counts_partial_utf8_at_both_cuts() {
    for (limit, expected, omitted) in [
        (9, "a中x文z", 0),
        (6, "a\n[已省略 7 字节]\nz", 3),
        (0, "\n[已省略 9 字节]\n", 9),
    ] {
        let mut capture = Capture::default();
        for chunk in "a中x文z".as_bytes().chunks(2) {
            capture.append(chunk, limit);
        }
        assert_eq!(capture.omitted, omitted);
        assert_eq!(capture.text(), expected);
    }
}

#[test]
fn optional_timeout_reaches_backend_only_within_host_ceiling() {
    struct Inspect;
    impl ShellBackend for Inspect {
        fn execute(
            &self,
            _: &str,
            _: &Path,
            limits: ShellLimits,
            _: &ToolCtx,
        ) -> io::Result<ShellResult> {
            Ok(ShellResult {
                exit_code: Some(0),
                stdout: limits.timeout.as_secs().to_string(),
                stderr: String::new(),
                truncated: false,
                error: None,
            })
        }
    }
    let limits = ShellLimits {
        timeout: Duration::from_secs(90),
        ..ShellLimits::default()
    };
    let shell = Shell::new(std::env::temp_dir(), Inspect, limits).unwrap();
    let ctx = ToolCtx::new(
        "timeout".into(),
        CancelToken::default(),
        std::sync::Arc::new(|_| {}),
    );
    assert!(shell.description().contains("上限 90 秒"));
    let schema: Value = serde_json::from_str(shell.json_schema()).unwrap();
    assert_eq!(schema["properties"]["timeout_seconds"]["minimum"], 1);
    for (args, seconds) in [
        (json!({"command":"test"}), "30"),
        (json!({"command":"test","timeout_seconds":90}), "90"),
        (json!({"command":"test","timeout_seconds":2}), "2"),
    ] {
        let result = shell.run(&args.to_string(), &ctx).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&result.content).unwrap(),
            json!({"stdout":seconds, "stderr":"", "exit_code":0, "truncated":false, "error":null})
        );
    }
    for (seconds, message) in [(91, "宿主上限 90 秒"), (0, "正整数")] {
        let args = json!({"command":"test","timeout_seconds":seconds});
        assert!(shell
            .run(&args.to_string(), &ctx)
            .err()
            .unwrap()
            .contains(message));
    }
}

#[test]
fn timeout_and_cancellation_stop_a_running_command() {
    #[cfg(windows)]
    let command = "[Console]::Out.Write('started'); Start-Sleep -Seconds 30";
    #[cfg(unix)]
    let command = "printf started; sleep 30";

    let cwd = std::env::temp_dir();
    let (result, value) = execute(
        command,
        &cwd,
        ShellLimits {
            timeout: Duration::from_secs(3),
            ..ShellLimits::default()
        },
        CancelToken::default(),
    );
    assert!(result.is_error);
    assert_eq!(value["error"], "命令执行超时", "{value}");

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let workspace = cwd.join(format!("fasti-shell-cancel-{}-{stamp}", std::process::id()));
    fs::create_dir(&workspace).unwrap();
    let marker = workspace.join("started");
    #[cfg(windows)]
    let command =
        "Set-Content -NoNewline -LiteralPath started -Value 'ready'; Start-Sleep -Seconds 30";
    #[cfg(unix)]
    let command = "printf ready > started; sleep 30";
    let cancel = CancelToken::default();
    let (result, value) = thread::scope(|scope| {
        let trigger = cancel.clone();
        let marker = &marker;
        scope.spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(15);
            while !marker.is_file() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(20));
            }
            trigger.cancel();
        });
        execute(command, &workspace, ShellLimits::default(), cancel)
    });
    let started = marker.is_file();
    let _ = fs::remove_file(marker);
    let _ = fs::remove_dir(workspace);
    assert!(started, "命令未进入运行阶段：{value}");
    assert!(result.is_error);
    assert_eq!(value["error"], "命令已取消", "{value}");
}
