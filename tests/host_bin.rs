//! `fasti-host` 启动配置的离线契约：缺配置必须清楚失败，不能 panic 或偷偷联网。

use std::process::{Command, Output};

fn host_command() -> Command {
    Command::new(env!("CARGO_BIN_EXE_fasti-host"))
}

fn run_with_env(envs: &[(&str, &str)]) -> Output {
    let mut command = host_command();
    command.env_clear();
    for (name, value) in envs {
        command.env(name, value);
    }
    command.output().expect("启动 fasti-host 失败")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn missing_api_key_exits_2_without_panic() {
    let output = run_with_env(&[("FASTI_MODEL", "offline-test-model")]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("FASTI_API_KEY"), "{text}");
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn missing_model_exits_2_after_key_is_present() {
    let output = run_with_env(&[("FASTI_API_KEY", "offline-not-a-real-key")]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("FASTI_MODEL"), "{text}");
    assert!(
        !text.contains("offline-not-a-real-key"),
        "不得回显密钥：{text}"
    );
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn blank_api_key_is_rejected_as_missing() {
    let output = run_with_env(&[
        ("FASTI_API_KEY", "   "),
        ("FASTI_MODEL", "offline-test-model"),
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("FASTI_API_KEY"), "{text}");
    assert!(text.contains("为空"), "{text}");
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn invalid_journal_exits_2_before_serving() {
    let output = run_with_env(&[
        ("FASTI_API_KEY", "offline-not-a-real-key"),
        ("FASTI_MODEL", "offline-test-model"),
        ("FASTI_ADDR", "127.0.0.1:0"),
        // 目录不能当 JSONL 文件读取；用于验证账本装配错误被清楚返回。
        ("FASTI_JOURNAL", "."),
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("打开 JSONL 账本失败"), "{text}");
    assert!(!text.contains("panicked"), "{text}");
}
