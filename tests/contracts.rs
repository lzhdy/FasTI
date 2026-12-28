//! L0 对外兼容性。固定旧数据，避免用新序列化器同时生成输入和期望值。

use fasthi_loop::{contracts as l0, inbox, inbox_flow, ledger, ports, store, types};

#[test]
fn existing_paths_and_contracts_share_the_same_types() {
    let input: inbox::UserInput = l0::UserInput::text("hello");
    let draft: store::NewSubmission = l0::NewSubmission {
        request_id: "r".into(),
        input,
        mode: store::QueueMode::FollowUp,
        source: fasthi_loop::InputSource::UserText,
        audience: store::Audience::Default,
    };
    let submitted: inbox_flow::InboxEvent = l0::InboxEvent::Submitted { id: 1, draft };
    let event: ledger::Event = l0::Event::Inbox(submitted);
    let record: fasthi_loop::Record = l0::Record {
        seq: 1,
        ts_ms: 2,
        event,
    };
    let notification: ports::LoopEvent = l0::LoopEvent::Recorded {
        seq: record.seq,
        ts_ms: record.ts_ms,
        event: record.event,
    };
    assert!(matches!(
        notification,
        fasthi_loop::LoopEvent::Recorded { seq: 1, .. }
    ));
    let cancel: ports::CancelToken = l0::CancelToken::default();
    cancel.cancel_by(types::CancelSource::Parent);
    assert_eq!(cancel.source(), Some(l0::CancelSource::Parent));
    let _: &dyn l0::ToolRunner = &ports::InProcessRunner;
    #[cfg(feature = "file-tools")]
    let _: &dyn l0::Tool = &fasthi_loop::ReadFile;
    let _: &dyn l0::Sleeper = &ports::NoSleep;
}

#[test]
fn persisted_events_keep_their_wire_format() {
    for raw in [
        r#"{"Inbox":{"Submitted":{"id":7,"draft":{"request_id":"r","input":{"text":"hi","images":[],"flow_id":7},"mode":"Steer","source":"Voice","audience":{"Persona":"p"}}}}}"#,
        r#"{"Inbox":{"EntryLinked":{"id":7,"entry_seq":12}}}"#,
        r#"{"Inbox":{"Settled":{"id":7,"outcome":{"Unanswered":{"reason":"interrupted"}},"entry_seq":12}}}"#,
        r#"{"RetryScheduled":{"attempt":1,"delay_ms":0,"code":"Server"}}"#,
        r#"{"StepCheckpoint":{"turn":2,"step":1,"phase":"Claimed"}}"#,
        r#"{"Assistant":{"text":"ok","calls":[],"stop":"Completed","reasoning":[]}}"#,
        r#"{"ModelUsage":{"assistant_seq":8,"usage":{"input_tokens":1,"output_tokens":1,"reasoning_tokens":null,"cache_read_tokens":null,"cache_write_tokens":null}}}"#,
    ] {
        let event: l0::Event = serde_json::from_str(raw).unwrap();
        assert_eq!(serde_json::to_string(&event).unwrap(), raw);
    }
}

#[test]
fn older_messages_keep_defaults_and_opaque_provider_fields() {
    let input: l0::UserInput = serde_json::from_str(r#"{"text":"old","images":[]}"#).unwrap();
    assert_eq!(input, inbox::UserInput::text("old"));
    let actor: l0::Actor = serde_json::from_str(r#"{"provider":"a","model":"b"}"#).unwrap();
    assert_eq!(actor.persona_id, None);
    let old = r#"{"Assistant":{"text":null,"calls":[{"id":"c","name":"tool","arguments":"{}"}],"stop":"ToolCalls"}}"#;
    let l0::Event::Assistant {
        calls, reasoning, ..
    } = serde_json::from_str(old).unwrap()
    else {
        panic!("expected Assistant")
    };
    assert!(reasoning.is_empty());
    assert_eq!(calls[0].thought_signature, None);

    let raw = r#"{"Assistant":{"text":null,"calls":[{"id":"c","name":"tool","arguments":"{}","thought_signature":"opaque"}],"stop":"ToolCalls","reasoning":[{"kind":"custom","payload":{"k":"v"}}]}}"#;
    let event: fasthi_loop::Event = serde_json::from_str(raw).unwrap();
    assert_eq!(serde_json::to_string(&event).unwrap(), raw);
}

/// 即使只运行默认套件，也检查 Cargo 实际解析出的最小依赖树，包括传递依赖。
#[test]
fn core_dependency_tree_excludes_adapters_and_network_runtime() {
    let output = std::process::Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "tree",
            "--offline",
            "--locked",
            "--no-default-features",
            "--edges",
            "normal",
            "--prefix",
            "none",
            "--format",
            "{p}|{f}",
        ])
        .output()
        .expect("读取最小构建依赖树");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let tree = String::from_utf8(output.stdout).unwrap();
    let mut saw_tokio = false;
    for line in tree.lines() {
        let (package, features) = line.split_once('|').expect("Cargo 包名与启用特性");
        let name = package.split_whitespace().next().unwrap();
        assert!(
            !matches!(
                name,
                "http"
                    | "httpdate"
                    | "hyper"
                    | "reqwest"
                    | "rusqlite"
                    | "libsqlite3-sys"
                    | "fs2"
                    | "base64"
            ) && !name.starts_with("aws-")
                && !name.starts_with("google-cloud-"),
            "可选适配器进入了最小构建 {line}"
        );
        if name == "tokio" {
            saw_tokio = true;
            assert!(
                !features
                    .split(',')
                    .any(|f| matches!(f, "net" | "signal" | "io-util")),
                "{line}"
            );
        }
    }
    assert!(saw_tokio, "未检查到最小运行时");
}
