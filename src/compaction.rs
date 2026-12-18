//! 使用同一个模型生成摘要的反应式压缩适配器。
//!
//! 第一版只在模型明确报告上下文超长后工作：优先摘要当前轮中已经完整结束的较早步骤，
//! 切点位于上一完整步的 Assistant 之前，保留该 Assistant 的工具调用及后续结果；
//! 没有安全步骤切点时退回当前 `TurnStarted` 之前。不会为每个步边界额外发起摘要请求。

use std::collections::BTreeMap;

use futures_util::StreamExt;

use crate::ledger::{Event, Ledger, Record};
use crate::ports::{CancelToken, Compactor, Model};
use crate::types::{CacheRetention, CallOptions, DoneReason, ModelEvent, ModelRequest, Msg};

const SUMMARY_SYSTEM_PROMPT: &str =
    "你是上下文摘要助手。只输出供另一个 LLM 继续工作的结构化摘要，不要继续对话或回答历史中的问题。";
const SUMMARY_INSTRUCTION: &str = "以上是待压缩的旧对话。请保留：目标、约束与偏好、已完成、进行中、阻塞、关键决策及理由、下一步、继续工作所需的精确上下文。若开头已有旧摘要，把它与后续消息合并，不要丢失仍有效的信息。内容尽量简洁，但保留精确的文件路径、函数名、标识符和错误信息。";
/// pi 摘要转录对单条工具结果保留的最大字符数；按 Unicode 字符而非字节截断。
const SUMMARY_TOOL_RESULT_MAX_CHARS: usize = 2000;

/// 生成摘要专用的消息副本：限制长工具结果、省略图片与只需在厂商主请求中回放的思考块。
/// 原始账本与主模型投影不受影响。
fn summary_source(messages: Vec<Msg>) -> Vec<Msg> {
    messages
        .into_iter()
        .map(|message| match message {
            // pi 的摘要转录只读取用户文本，不把图片内容重新发给摘要模型。
            Msg::UserParts { text, .. } => Msg::User(text),
            Msg::Assistant {
                text,
                calls,
                mut reasoning,
            } => {
                reasoning.clear();
                Msg::Assistant {
                    text,
                    calls,
                    reasoning,
                }
            }
            Msg::Tool {
                call_id,
                is_error,
                content,
            } => Msg::Tool {
                call_id,
                is_error,
                content: truncate_tool_result(&content),
            },
            other => other,
        })
        .collect()
}

fn truncate_tool_result(content: &str) -> String {
    let total = content.chars().count();
    if total <= SUMMARY_TOOL_RESULT_MAX_CHARS {
        return content.to_string();
    }
    let mut truncated: String = content
        .chars()
        .take(SUMMARY_TOOL_RESULT_MAX_CHARS)
        .collect();
    truncated.push_str(&format!(
        "\n\n[... {} more characters truncated]",
        total - SUMMARY_TOOL_RESULT_MAX_CHARS
    ));
    truncated
}

/// 用独立模型调用生成摘要；通常由宿主用同一 provider / model 再装配一个实例。
pub struct ModelCompactor {
    model: Box<dyn Model>,
}

/// 选择本次摘要的排他上界（返回值包含在摘要前缀中）。
///
/// 后续步骤优先在上一完整步的首个 Assistant 之前切：该 Assistant 与它的工具结果
/// 都留在保留尾部，不会出现“工具结果还在、调用已被摘要掉”。若找不到这个安全点，
/// 退回当前 TurnStarted 之前，至少保留完整当前轮。
fn select_cutoff(records: &[Record]) -> Option<u64> {
    let turn_start = records
        .iter()
        .rposition(|record| matches!(&record.event, Event::TurnStarted { .. }))?;
    let turn_cutoff = turn_start
        .checked_sub(1)
        .and_then(|index| records.get(index))
        .map(|record| record.seq);

    let step_start = records.iter().rposition(|record| {
        matches!(
            &record.event,
            Event::StepStarted { .. } | Event::TurnStarted { .. }
        )
    })?;
    if step_start <= turn_start {
        return turn_cutoff;
    }
    let (turn, step) = match &records[step_start].event {
        Event::StepStarted { turn, step } => (*turn, *step),
        _ => return turn_cutoff,
    };
    if step < 2 {
        return turn_cutoff;
    }

    let previous_start = records[turn_start..step_start]
        .iter()
        .rposition(|record| {
            matches!(
                &record.event,
                Event::StepStarted {
                    turn: event_turn,
                    step: event_step,
                } if *event_turn == turn && *event_step == step - 1
            )
        })
        .map(|index| turn_start + index);
    let Some(previous_start) = previous_start else {
        return turn_cutoff;
    };

    let previous_end = records[previous_start + 1..step_start]
        .iter()
        .position(|record| {
            matches!(
                &record.event,
                Event::StepEnded {
                    turn: event_turn,
                    step: event_step,
                } if *event_turn == turn && *event_step == step - 1
            )
        })
        .map(|index| previous_start + 1 + index);
    let Some(previous_end) = previous_end else {
        return turn_cutoff;
    };

    let assistant = records[previous_start + 1..previous_end]
        .iter()
        .position(|record| matches!(&record.event, Event::Assistant { .. }))
        .map(|index| previous_start + 1 + index);
    let Some(assistant) = assistant else {
        return turn_cutoff;
    };
    let Some(before_assistant) = assistant.checked_sub(1) else {
        return turn_cutoff;
    };
    Some(records[before_assistant].seq)
}

impl ModelCompactor {
    pub fn new(model: Box<dyn Model>) -> Self {
        Self { model }
    }

    async fn compact_overflow(
        &self,
        ledger: &Ledger,
        cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        let records = ledger.records();
        let cutoff = select_cutoff(records)?;

        let previous_checkpoint = records.iter().rev().find_map(|record| match &record.event {
            Event::Compaction { up_to_seq, .. } => Some(*up_to_seq),
            _ => None,
        });
        if previous_checkpoint.is_some_and(|up_to_seq| up_to_seq >= cutoff) {
            return None;
        }
        let messages = summary_source(ledger.project_for_model_through(cutoff));
        let has_new_history = match previous_checkpoint {
            Some(_) => messages.len() > 1,
            None => !messages.is_empty(),
        };
        if !has_new_history {
            return None;
        }

        let mut request_messages = messages;
        request_messages.push(Msg::User(SUMMARY_INSTRUCTION.to_string()));
        let request = ModelRequest {
            system: Some(SUMMARY_SYSTEM_PROMPT.to_string()),
            messages: request_messages,
            tools: Vec::new(),
            options: CallOptions {
                cache: Some(CacheRetention::None),
                ..CallOptions::default()
            },
        };

        let mut stream = self.model.stream(&request, cancel).ok()?;
        let mut text_parts = BTreeMap::<u32, String>::new();
        let mut done_reason = None;
        let mut saw_tool_call = false;
        while let Some(event) = stream.next().await {
            if cancel.is_cancelled() {
                return None;
            }
            match event {
                ModelEvent::TextDelta { index, delta } => {
                    text_parts.entry(index).or_default().push_str(&delta);
                }
                ModelEvent::TextEnd { index, content } => {
                    text_parts.insert(index, content);
                }
                ModelEvent::ToolCallStart { .. }
                | ModelEvent::ToolCallDelta { .. }
                | ModelEvent::ToolCallEnd { .. } => saw_tool_call = true,
                ModelEvent::Error { .. } => return None,
                ModelEvent::Done { reason, .. } => {
                    done_reason = Some(reason);
                    break;
                }
                _ => {}
            }
        }

        // 截断、工具调用或缺少权威 Done 的流都可能只有半截摘要；不能用它替换旧历史。
        if done_reason != Some(DoneReason::Stop) || saw_tool_call {
            return None;
        }

        let summary = text_parts
            .into_values()
            .collect::<Vec<_>>()
            .join("\n")
            .trim()
            .to_string();
        if summary.is_empty() {
            return None;
        }
        Some((cutoff, summary))
    }
}

#[async_trait::async_trait(?Send)]
impl Compactor for ModelCompactor {
    async fn maybe_compact(
        &self,
        _ledger: &Ledger,
        _cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        // 尚无 token 阈值与主动调度；避免每个步边界都产生一次额外模型调用。
        None
    }

    async fn compact_on_overflow(
        &self,
        ledger: &Ledger,
        cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        self.compact_overflow(ledger, cancel).await
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::*;
    use crate::types::{DoneReason, Stop, ToolCall, TurnEnd::Completed};

    struct RecordingModel {
        requests: Rc<RefCell<Vec<Vec<Msg>>>>,
    }

    impl Model for RecordingModel {
        fn stream<'a>(
            &'a self,
            request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<crate::ports::ModelStream<'a>, crate::types::ModelError> {
            self.requests.borrow_mut().push(request.messages.clone());
            let events = vec![
                ModelEvent::TextStart { index: 0 },
                ModelEvent::TextDelta {
                    index: 0,
                    delta: "旧历史".to_string(),
                },
                ModelEvent::TextEnd {
                    index: 0,
                    content: "旧历史摘要".to_string(),
                },
                ModelEvent::Done {
                    reason: DoneReason::Stop,
                    usage: None,
                    replay: Vec::new(),
                },
            ];
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    struct FixedEventsModel {
        events: Vec<ModelEvent>,
    }

    impl Model for FixedEventsModel {
        fn stream<'a>(
            &'a self,
            _request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<crate::ports::ModelStream<'a>, crate::types::ModelError> {
            Ok(Box::pin(futures_util::stream::iter(
                self.events.iter().cloned(),
            )))
        }
    }

    fn done(reason: DoneReason) -> ModelEvent {
        ModelEvent::Done {
            reason,
            usage: None,
            replay: Vec::new(),
        }
    }

    fn push(ledger: &mut Ledger, event: Event) -> u64 {
        ledger.try_append(event).unwrap()
    }

    fn old_assistant(text: &str) -> Event {
        Event::Assistant {
            text: Some(text.to_string()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        }
    }

    #[tokio::test]
    async fn overflow_summary_keeps_current_turn_and_does_not_repeat_same_cutoff() {
        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(&mut ledger, Event::User("第一轮旧任务".into()));
        push(&mut ledger, old_assistant("第一轮旧回答"));
        push(
            &mut ledger,
            Event::TurnEnded {
                turn: 1,
                reason: Completed,
            },
        );
        push(&mut ledger, Event::TurnStarted { turn: 2 });
        push(&mut ledger, Event::User("第二轮当前任务".into()));

        let requests = Rc::new(RefCell::new(Vec::new()));
        let compactor = ModelCompactor::new(Box::new(RecordingModel {
            requests: requests.clone(),
        }));
        let cancel = CancelToken::default();

        let checkpoint = compactor.compact_on_overflow(&ledger, &cancel).await;
        assert_eq!(checkpoint, Some((3, "旧历史摘要".to_string())));
        let first_request = format!("{:?}", requests.borrow()[0]);
        assert!(first_request.contains("第一轮旧任务"), "{first_request}");
        assert!(!first_request.contains("第二轮当前任务"), "{first_request}");
        assert!(first_request.contains("待压缩的旧对话"), "{first_request}");

        push(
            &mut ledger,
            Event::Compaction {
                up_to_seq: 3,
                summary: "旧历史摘要".into(),
            },
        );
        let projected = format!("{:?}", ledger.project_for_model());
        assert!(projected.contains("旧历史摘要"), "{projected}");
        assert!(!projected.contains("第一轮旧任务"), "{projected}");
        assert!(projected.contains("第二轮当前任务"), "{projected}");

        assert_eq!(
            compactor.compact_on_overflow(&ledger, &cancel).await,
            None,
            "同一旧区间已有检查点且没有新历史时不应再次调用模型"
        );
        assert_eq!(requests.borrow().len(), 1);

        push(&mut ledger, old_assistant("第二轮回答"));
        push(
            &mut ledger,
            Event::TurnEnded {
                turn: 2,
                reason: Completed,
            },
        );
        push(&mut ledger, Event::TurnStarted { turn: 3 });
        push(&mut ledger, Event::User("第三轮当前任务".into()));

        let next = compactor.compact_on_overflow(&ledger, &cancel).await;
        assert_eq!(next, Some((8, "旧历史摘要".to_string())));
        assert_eq!(requests.borrow().len(), 2);
        let second_request = format!("{:?}", requests.borrow()[1]);
        assert!(second_request.contains("旧历史摘要"), "{second_request}");
        assert!(
            second_request.contains("第二轮当前任务"),
            "{second_request}"
        );
        assert!(!second_request.contains("第一轮旧任务"), "{second_request}");
        assert!(
            !second_request.contains("第三轮当前任务"),
            "{second_request}"
        );
    }

    #[tokio::test]
    async fn later_step_cut_keeps_previous_assistant_and_tool_result_together() {
        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(&mut ledger, Event::User("当前轮最初的大任务".into()));
        push(&mut ledger, Event::StepStarted { turn: 1, step: 1 });
        let assistant_seq = push(
            &mut ledger,
            Event::Assistant {
                text: Some("先读文件".into()),
                calls: vec![ToolCall {
                    id: "call_1".into(),
                    name: "read_file".into(),
                    arguments: "{\"path\":\"a\"}".into(),
                    thought_signature: None,
                }],
                stop: Stop::ToolCalls,
                reasoning: Vec::new(),
            },
        );
        push(
            &mut ledger,
            Event::ToolStarted {
                call_id: "call_1".into(),
            },
        );
        push(
            &mut ledger,
            Event::ToolResult {
                call_id: "call_1".into(),
                is_error: false,
                content: "文件内容必须保留在调用之后".into(),
            },
        );
        push(&mut ledger, Event::StepEnded { turn: 1, step: 1 });
        push(&mut ledger, Event::StepStarted { turn: 1, step: 2 });
        let cutoff = assistant_seq - 1;

        let requests = Rc::new(RefCell::new(Vec::new()));
        let compactor = ModelCompactor::new(Box::new(RecordingModel {
            requests: requests.clone(),
        }));
        let checkpoint = compactor
            .compact_on_overflow(&ledger, &CancelToken::default())
            .await;
        assert_eq!(checkpoint, Some((cutoff, "旧历史摘要".to_string())));
        let summary_request = format!("{:?}", requests.borrow()[0]);
        assert!(summary_request.contains("当前轮最初的大任务"));

        push(
            &mut ledger,
            Event::Compaction {
                up_to_seq: cutoff,
                summary: "旧历史摘要".into(),
            },
        );
        let projected = ledger.project_for_model();
        assert_eq!(projected.len(), 3, "应只剩摘要、Assistant 与 Tool 消息");
        assert!(matches!(&projected[0], Msg::Summary(text) if text == "旧历史摘要"));
        assert!(matches!(
            &projected[1],
            Msg::Assistant { calls, .. } if calls.len() == 1 && calls[0].id == "call_1"
        ));
        assert!(matches!(
            &projected[2],
            Msg::Tool { call_id, content, .. }
                if call_id == "call_1" && content.contains("文件内容必须保留")
        ));
    }

    #[tokio::test]
    async fn summary_request_bounds_tool_output_and_omits_reasoning_and_images() {
        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(
            &mut ledger,
            Event::UserParts {
                text: "旧任务".into(),
                images: vec![crate::types::ImagePart::new("ZmFrZQ==", "image/png")],
            },
        );
        push(
            &mut ledger,
            Event::Assistant {
                text: Some("读取大文件".into()),
                calls: vec![ToolCall {
                    id: "call_large".into(),
                    name: "read_file".into(),
                    arguments: "{\"path\":\"large.txt\"}".into(),
                    thought_signature: None,
                }],
                stop: Stop::ToolCalls,
                reasoning: vec![crate::types::ReasoningBlock {
                    kind: "text".into(),
                    payload: serde_json::json!({"text": "只供主模型回放的思考"}),
                }],
            },
        );
        push(
            &mut ledger,
            Event::ToolResult {
                call_id: "call_large".into(),
                is_error: false,
                content: "工".repeat(2500),
            },
        );
        push(
            &mut ledger,
            Event::TurnEnded {
                turn: 1,
                reason: Completed,
            },
        );
        push(&mut ledger, Event::TurnStarted { turn: 2 });
        push(&mut ledger, Event::User("当前任务".into()));

        let requests = Rc::new(RefCell::new(Vec::new()));
        let compactor = ModelCompactor::new(Box::new(RecordingModel {
            requests: requests.clone(),
        }));
        let checkpoint = compactor
            .compact_on_overflow(&ledger, &CancelToken::default())
            .await;
        assert!(checkpoint.is_some());

        let requests = requests.borrow();
        let request = &requests[0];
        let assistant = request
            .iter()
            .find_map(|message| match message {
                Msg::Assistant { reasoning, .. } => Some(reasoning),
                _ => None,
            })
            .expect("摘要请求应保留旧 Assistant 文本与工具调用");
        assert!(assistant.is_empty(), "摘要请求不应携带厂商思考回放块");
        assert!(
            request
                .iter()
                .any(|message| { matches!(message, Msg::User(text) if text == "旧任务") }),
            "图片所在 UserParts 应只保留文本：{request:?}"
        );
        assert!(
            !request
                .iter()
                .any(|message| matches!(message, Msg::UserParts { .. })),
            "摘要请求不应重发图片：{request:?}"
        );
        let tool_content = request
            .iter()
            .find_map(|message| match message {
                Msg::Tool { content, .. } => Some(content),
                _ => None,
            })
            .expect("摘要请求应保留工具结果身份");
        assert_eq!(tool_content.chars().filter(|c| *c == '工').count(), 2000);
        assert!(
            tool_content.ends_with("\n\n[... 500 more characters truncated]"),
            "{tool_content}"
        );

        let original = ledger.project_for_model();
        let original_tool = original
            .iter()
            .find_map(|message| match message {
                Msg::Tool { content, .. } => Some(content),
                _ => None,
            })
            .expect("原始主模型投影仍应保留完整工具结果");
        assert_eq!(original_tool.chars().count(), 2500);
        assert!(
            original.iter().any(|message| matches!(
                message,
                Msg::UserParts { text, images }
                    if text == "旧任务" && images.len() == 1
            )),
            "摘要转换不应修改原始主模型投影中的图片"
        );
    }

    #[tokio::test]
    async fn summary_joins_multiple_text_blocks_with_newline() {
        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(&mut ledger, Event::User("旧任务".into()));
        push(&mut ledger, old_assistant("旧回答"));
        push(
            &mut ledger,
            Event::TurnEnded {
                turn: 1,
                reason: Completed,
            },
        );
        push(&mut ledger, Event::TurnStarted { turn: 2 });
        push(&mut ledger, Event::User("当前任务".into()));

        let compactor = ModelCompactor::new(Box::new(FixedEventsModel {
            events: vec![
                ModelEvent::TextEnd {
                    index: 0,
                    content: "## 目标".into(),
                },
                ModelEvent::TextEnd {
                    index: 1,
                    content: "## 下一步".into(),
                },
                done(DoneReason::Stop),
            ],
        }));
        let (_, summary) = compactor
            .compact_on_overflow(&ledger, &CancelToken::default())
            .await
            .expect("干净 Stop 的多文本块应形成摘要");
        assert_eq!(summary, "## 目标\n## 下一步");
    }

    #[tokio::test]
    async fn incomplete_or_tool_calling_summary_is_not_checkpointed() {
        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(&mut ledger, Event::User("旧任务必须保留到摘要成功".into()));
        push(&mut ledger, old_assistant("旧回答"));
        push(
            &mut ledger,
            Event::TurnEnded {
                turn: 1,
                reason: Completed,
            },
        );
        push(&mut ledger, Event::TurnStarted { turn: 2 });
        push(&mut ledger, Event::User("当前任务".into()));

        let tool_call = ToolCall {
            id: "summary-tool".into(),
            name: "read_file".into(),
            arguments: "{}".into(),
            thought_signature: None,
        };
        let cases = vec![
            (
                "length",
                vec![
                    ModelEvent::TextEnd {
                        index: 0,
                        content: "被截断的摘要".into(),
                    },
                    done(DoneReason::Length),
                ],
            ),
            (
                "tool-use-reason",
                vec![
                    ModelEvent::TextEnd {
                        index: 0,
                        content: "不应保存".into(),
                    },
                    ModelEvent::ToolCallEnd {
                        index: 1,
                        call: tool_call.clone(),
                    },
                    done(DoneReason::ToolUse),
                ],
            ),
            (
                "tool-call-with-stop-reason",
                vec![
                    ModelEvent::TextEnd {
                        index: 0,
                        content: "不应保存".into(),
                    },
                    ModelEvent::ToolCallStart {
                        index: 1,
                        id: Some(tool_call.id.clone()),
                        name: Some(tool_call.name.clone()),
                    },
                    ModelEvent::ToolCallEnd {
                        index: 1,
                        call: tool_call,
                    },
                    done(DoneReason::Stop),
                ],
            ),
            (
                "missing-terminal-event",
                vec![ModelEvent::TextEnd {
                    index: 0,
                    content: "连接提前结束".into(),
                }],
            ),
        ];

        for (name, events) in cases {
            let compactor = ModelCompactor::new(Box::new(FixedEventsModel { events }));
            assert_eq!(
                compactor
                    .compact_on_overflow(&ledger, &CancelToken::default())
                    .await,
                None,
                "{name} 不得产生可替换旧历史的摘要检查点"
            );
        }
    }

    #[tokio::test]
    async fn first_turn_has_no_prior_history_to_summarize() {
        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(&mut ledger, Event::User("只有当前轮".into()));
        let requests = Rc::new(RefCell::new(Vec::new()));
        let compactor = ModelCompactor::new(Box::new(RecordingModel {
            requests: requests.clone(),
        }));

        assert_eq!(
            compactor
                .compact_on_overflow(&ledger, &CancelToken::default())
                .await,
            None
        );
        assert!(requests.borrow().is_empty());
    }
}
