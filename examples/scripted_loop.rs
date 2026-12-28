//! 文件进、文件出的最小 loop 走查。
//!
//! 输入：`dev/scenario.txt`（可用第一个参数覆盖路径）。
//! 输出：`target/loop-journal.jsonl`（可用第二个参数覆盖路径），
//! 一行一个带版本 / 序号 / 来源运行的事件，可被 `Ledger::open` 重新读回。
//!
//! 这里的模型是把脚本回复一次性发出的内存流，工具 / 等待也是假件：
//! 只用来把异步流式 loop 主干从头跑到尾，不代表已经接了真实 HTTP 模型、
//! 子进程隔离、持久事务或调度（对应问题 002/004/005/006）。

use std::cell::RefCell;
use std::fs;

use futures_util::stream::{self, StreamExt};

use fasthi_loop::*;

/// 按脚本顺序返回模型结果；每次请求消费一行。
struct ScriptedModel {
    steps: RefCell<Vec<Result<AssistantReply, ModelError>>>,
}

/// 把一条完整脚本回复还原成一次性事件流。
fn reply_events(reply: AssistantReply) -> Vec<ModelEvent> {
    let mut events = vec![ModelEvent::Start];
    let mut index = 0u32;
    if let Some(text) = reply.text.filter(|t| !t.is_empty()) {
        events.push(ModelEvent::TextStart { index });
        events.push(ModelEvent::TextDelta {
            index,
            delta: text.clone(),
        });
        events.push(ModelEvent::TextEnd {
            index,
            content: text,
        });
        index += 1;
    }
    for call in reply.calls {
        events.push(ModelEvent::ToolCallStart {
            index,
            id: Some(call.id.clone()),
            name: Some(call.name.clone()),
        });
        events.push(ModelEvent::ToolCallDelta {
            index,
            arguments_delta: call.arguments.clone(),
        });
        events.push(ModelEvent::ToolCallEnd { index, call });
        index += 1;
    }
    let reason = match reply.stop {
        Stop::MaxTokens => DoneReason::Length,
        Stop::ToolCalls => DoneReason::ToolUse,
        _ => DoneReason::Stop,
    };
    events.push(ModelEvent::Done {
        reason,
        usage: None,
        replay: vec![],
    });
    events
}

impl Model for ScriptedModel {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let next = {
            let mut steps = self.steps.borrow_mut();
            if steps.is_empty() {
                panic!("脚本模型的回复已用完：loop 发起了超出脚本的请求");
            }
            steps.remove(0)
        };
        match next {
            Ok(reply) => Ok(stream::iter(reply_events(reply)).boxed_local()),
            Err(error) => Err(error),
        }
    }
}

/// 假工具：参数里带 missing 就报错，否则固定返回 3 行。
struct CountLines;

impl Tool for CountLines {
    fn name(&self) -> &str {
        "count_lines"
    }

    fn run(&self, arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if arguments.contains("missing") {
            Err("No such file: missing.txt".to_string())
        } else {
            Ok(ToolOutput::ok("3"))
        }
    }
}

/// 解析 scenario.txt：返回依次开轮的用户输入，和按请求顺序消费的模型脚本。
fn parse_scenario(text: &str) -> (Vec<String>, Vec<Result<AssistantReply, ModelError>>) {
    let mut users = Vec::new();
    let mut steps = Vec::new();

    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        let tag = line.split_whitespace().next().unwrap_or("");
        let rest = line.split_once(' ').map(|(_, r)| r.trim()).unwrap_or("");

        match tag {
            "USER" => users.push(rest.to_string()),
            "TEXT" => steps.push(Ok(AssistantReply {
                text: Some(rest.to_string()),
                calls: vec![],
                stop: Stop::Completed,
                reasoning: vec![],
            })),
            "CALL" => {
                // CALL <id> <工具名> <JSON 参数>，JSON 内部可能有空格，只切前三刀。
                let mut parts = rest.splitn(3, ' ');
                let id = parts.next().unwrap_or("c").to_string();
                let name = parts.next().unwrap_or("tool").to_string();
                let arguments = parts.next().unwrap_or("{}").to_string();
                steps.push(Ok(AssistantReply {
                    text: None,
                    calls: vec![ToolCall {
                        id,
                        name,
                        arguments,
                        thought_signature: None,
                    }],
                    stop: Stop::ToolCalls,
                    reasoning: vec![],
                }));
            }
            "ERROR" => {
                let mut parts = rest.splitn(2, ' ');
                let code = parse_error_code(parts.next().unwrap_or("UNKNOWN"));
                let message = parts.next().unwrap_or("脚本错误").to_string();
                steps.push(Err(ModelError::new(code, message)));
            }
            other => eprintln!("忽略无法识别的脚本行：{other}"),
        }
    }

    (users, steps)
}

fn parse_error_code(s: &str) -> ErrorCode {
    match s {
        "RATE_LIMIT" => ErrorCode::RateLimit,
        "SERVER" => ErrorCode::Server,
        "TIMEOUT" => ErrorCode::Timeout,
        "OVERLOADED" => ErrorCode::Overloaded,
        "EMPTY" => ErrorCode::EmptyResponse,
        "AUTH" => ErrorCode::Auth,
        "QUOTA" => ErrorCode::Quota,
        "INVALID" => ErrorCode::InvalidRequest,
        "ABORTED" => ErrorCode::Aborted,
        _ => ErrorCode::Unknown,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let input_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "dev/scenario.txt".to_string());
    let output_path = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "target/loop-journal.jsonl".to_string());

    let scenario = fs::read_to_string(&input_path)
        .unwrap_or_else(|e| panic!("读不到输入脚本 {input_path}：{e}"));
    let (users, steps) = parse_scenario(&scenario);

    fs::create_dir_all("target").ok();
    // 示例每次从头生成，避免追加到上一次；真实运行重开同一文件时不应删除。
    let _ = fs::remove_file(&output_path);

    let mut agent = Agent::new(Box::new(ScriptedModel {
        steps: RefCell::new(steps),
    }))
    .tool(Box::new(CountLines))
    .sleeper(Box::new(NoSleep)) // 退避不真睡；真实等待 / 调度归外层。
    .journal(&output_path, "scripted")
    .unwrap_or_else(|e| panic!("打不开账本 {output_path}：{e}"));

    let mut report = String::new();
    for user in &users {
        let outcome = agent.run(user.clone()).await;
        report.push_str(&format!("USER {user:?} -> {outcome:?}\n"));
    }

    let count = agent.session.history().records().len();
    println!("{report}");
    println!("事件流（{count} 条）已写入 {output_path}");
}
