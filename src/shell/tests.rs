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
    let script = "if (Test-Path Env:FASTI_API_KEY) { exit 91 }; [Console]::Out.Write('x' * 100000); [Console]::Error.Write('problem'); exit 7";
    #[cfg(unix)]
    let script = r#"if [ -n "${FASTI_API_KEY+x}" ]; then exit 91; fi; printf '%0100000d' 0; printf problem >&2; exit 7"#;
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
    assert_eq!(value["stdout"].as_str().unwrap().len(), 32);
    assert_eq!(value["truncated"], true);
    assert!(value["error"].is_null());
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
