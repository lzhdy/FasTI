use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use fasthi_loop::inbox_flow::{FlowStatus, InboxEvent};
use fasthi_loop::store::NewSubmission;
use fasthi_loop::{Event, Ledger};

#[test]
fn inspect_bin_reads_active_submissions_while_writer_is_open_without_printing_text() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "fasti-inspect-{}-{nanos}.jsonl",
        std::process::id()
    ));
    let mut lock_path = path.clone().into_os_string();
    lock_path.push(".lock");

    let mut writer = Ledger::open(&path, "inspect-test").unwrap();
    writer
        .try_append(Event::Inbox(InboxEvent::Submitted {
            id: 0,
            draft: NewSubmission::user_text("rid-inspect", "不应出现在检查报告中的正文"),
        }))
        .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_fasti-inspect"))
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("不应出现在检查报告中的正文"));
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["records"], 1);
    assert_eq!(report["next_seq"], 1);
    assert_eq!(report["submissions_total"], 1);
    assert_eq!(report["settled_total"], 0);
    assert_eq!(report["turn_queue"], serde_json::json!([0]));
    assert_eq!(report["active"][0]["request_id"], "rid-inspect");
    assert!(matches!(
        serde_json::from_value::<FlowStatus>(report["active"][0]["status"].clone()).unwrap(),
        FlowStatus::Queued
    ));

    drop(writer);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(lock_path);
}
