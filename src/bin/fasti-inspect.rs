//! 只读检查 JSONL 账本：不写文件、不抢写锁，也不打印用户消息正文。
//!
//! 用法：`cargo run --offline --bin fasti-inspect -- <账本路径>`
//! 输出记录数、下一序号、忽略的撕裂尾行字节数、当前队列与未结算提交；完整行损坏或收件箱状态非法时
//! 以退出码 2 失败。末尾未换行的撕裂行只在本次内存快照中忽略，文件保持不变。

use std::path::PathBuf;
use std::process::ExitCode;

use fasthi_loop::inbox_flow::FlowStatus;
use fasthi_loop::Ledger;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("fasti-inspect: {message}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<(), String> {
    let mut args = std::env::args_os().skip(1);
    let path = match (args.next(), args.next()) {
        (Some(path), None) => PathBuf::from(path),
        _ => return Err("用法：fasti-inspect <JSONL 账本路径>".to_string()),
    };

    let ledger = Ledger::open_readonly(&path).map_err(|error| format!("打开账本失败：{error}"))?;
    let flow = ledger
        .inbox_flow()
        .map_err(|error| format!("收件箱投影无效：{error}"))?;

    let mut submissions: Vec<_> = flow.submissions.values().collect();
    submissions.sort_by_key(|submission| submission.id);
    let mut settled_total = 0usize;
    let mut active = Vec::new();
    for submission in submissions {
        if matches!(submission.status, FlowStatus::Settled(_)) {
            settled_total += 1;
            continue;
        }
        active.push(serde_json::json!({
            "id": submission.id,
            "request_id": submission.request_id,
            "status": submission.status,
            "entry_seq": submission.entry_seq,
        }));
    }

    let report = serde_json::json!({
        "records": ledger.records().len(),
        "next_seq": ledger.next_seq(),
        "torn_tail_bytes": ledger.torn_tail_bytes(),
        "submissions_total": flow.submissions.len(),
        "settled_total": settled_total,
        "turn_queue": flow.turn,
        "step_queue": flow.step,
        "active": active,
    });
    let text = serde_json::to_string_pretty(&report)
        .map_err(|error| format!("生成检查报告失败：{error}"))?;
    println!("{text}");
    Ok(())
}
