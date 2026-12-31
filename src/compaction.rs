//! 使用同一个模型生成摘要的反应式压缩适配器。
//!
//! 支持阈值触发与模型报告上下文超长后的反应式压缩：优先摘要当前轮中已经完整结束的较早步骤，
//! 切点位于上一完整步的 Assistant 之前，保留该 Assistant 的工具调用及后续结果；
//! 没有安全步骤切点时退回当前 `TurnStarted` 之前。阈值未超过时不会额外发起摘要请求。

use std::collections::BTreeMap;

use futures_util::StreamExt;

use crate::contracts::{
    CacheRetention, CallOptions, DoneReason, ModelEvent, ModelRequest, Msg, Stop, ToolSpec,
};
use crate::contracts::{Event, Record};
use crate::ledger::Ledger;
use crate::ports::{CancelToken, CompactionOutcome, Compactor, Model};
use crate::session::History;

const SUMMARY_SYSTEM_PROMPT: &str =
    "你是上下文摘要助手。只输出供另一个 LLM 继续工作的结构化摘要，不要继续对话或回答历史中的问题。";
const SUMMARY_INSTRUCTION: &str = "以上是待压缩的旧对话。请保留：目标、约束与偏好、已完成、进行中、阻塞、关键决策及理由、下一步、继续工作所需的精确上下文。若开头已有旧摘要，把它与后续消息合并，不要丢失仍有效的信息。内容尽量简洁，但保留精确的文件路径、函数名、标识符和错误信息。";
/// pi 摘要转录对单条工具结果保留的最大字符数；按 Unicode 字符而非字节截断。
const SUMMARY_TOOL_RESULT_MAX_CHARS: usize = 2000;
/// pi 默认为输出与压缩预留 16384 tokens；FasTI 暂不开放单独的环境变量。
pub const DEFAULT_COMPACTION_RESERVE_TOKENS: u64 = 16_384;
/// pi 对每张图片使用 4800 字符的估算；这里按 UTF-8 字节计数。
const ESTIMATED_IMAGE_BYTES: u64 = 4800;

/// Host-configured limit for the assembled request and its reserved reply.
/// Counts the provider-neutral request with a byte-based estimate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestBudget {
    pub context_window: u64,
    pub output_reserve: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestTokens {
    pub fixed_input: u64,
    pub messages: u64,
    pub output_reserve: u64,
}

impl RequestTokens {
    pub fn fixed_total(self) -> u64 {
        self.fixed_input.saturating_add(self.output_reserve)
    }

    pub fn total(self) -> u64 {
        self.fixed_total().saturating_add(self.messages)
    }
}

impl RequestBudget {
    pub fn estimate(self, request: &ModelRequest) -> RequestTokens {
        self.estimate_with_baseline(request, None)
    }

    /// 使用持久 usage 作为至少本次上下文估算的基数；字节估算仍覆盖请求期新增内容。
    pub(crate) fn estimate_with_baseline(
        self,
        request: &ModelRequest,
        baseline: Option<u64>,
    ) -> RequestTokens {
        let option_bytes = serde_json::to_vec(&request.options).map_or(0, |json| json.len() as u64);
        let declared_output = [
            "max_tokens",
            "max_completion_tokens",
            "max_output_tokens",
            "maxOutputTokens",
        ]
        .iter()
        .filter_map(|key| {
            request
                .options
                .sampling
                .get(*key)
                .and_then(serde_json::Value::as_u64)
        })
        .max()
        .unwrap_or(0);
        let message_bytes = request.messages.iter().fold(0u64, |total, message| {
            let metadata = match message {
                Msg::Assistant {
                    calls, reasoning, ..
                } => {
                    let calls = calls
                        .iter()
                        .map(|call| {
                            24 + call.id.len() as u64
                                + call
                                    .thought_signature
                                    .as_ref()
                                    .map_or(0, |s| s.len() as u64)
                        })
                        .sum::<u64>();
                    calls
                        + reasoning
                            .iter()
                            .map(|block| 12 + block.kind.len() as u64)
                            .sum::<u64>()
                }
                Msg::Tool { call_id, .. } => call_id.len() as u64,
                _ => 0,
            };
            total
                .saturating_add(16)
                .saturating_add(metadata)
                .saturating_add(message_bytes(message))
        });
        let mut tokens = RequestTokens {
            fixed_input: estimate_fixed_context_tokens(request.system.as_deref(), &request.tools)
                .saturating_add(tokens_from_bytes(option_bytes))
                .saturating_add(request.tools.len() as u64 * 8)
                .saturating_add(8),
            messages: tokens_from_bytes(message_bytes),
            output_reserve: self.output_reserve.max(declared_output),
        };
        if let Some(baseline) = baseline {
            tokens.messages = tokens
                .messages
                .max(baseline.saturating_sub(tokens.fixed_input));
        }
        tokens
    }
}

/// 估算将进入主模型的消息体量。pi 使用字符数 / 3.5；FasTI 使用 UTF-8 字节数 / 4，
/// 避免把中文等多字节文本低估成单字节。它不是厂商 tokenizer；无可用 usage 时，
/// 调用方另加系统提示与工具定义，溢出仍有反应式压缩兜底。
fn estimate_context_tokens(messages: &[Msg]) -> u64 {
    let bytes = messages.iter().fold(0u64, |total, message| {
        total.saturating_add(message_bytes(message))
    });
    tokens_from_bytes(bytes)
}

fn tokens_from_bytes(bytes: u64) -> u64 {
    bytes.saturating_add(3) / 4
}

/// 无有效 usage 时补算系统提示与工具正文；只是字符启发式，不含协议 JSON 的全部标点。
pub(crate) fn estimate_fixed_context_tokens(system: Option<&str>, tools: &[ToolSpec]) -> u64 {
    let bytes = system.map_or(0, |text| text.len() as u64);
    let bytes = tools.iter().fold(bytes, |total, tool| {
        total
            .saturating_add(tool.name.len() as u64)
            .saturating_add(tool.description.len() as u64)
            .saturating_add(tool.json_schema.len() as u64)
    });
    tokens_from_bytes(bytes)
}

fn assistant_bytes(
    text: &Option<String>,
    calls: &[crate::contracts::ToolCall],
    reasoning: &[crate::contracts::ReasoningBlock],
) -> u64 {
    let text_bytes = text.as_ref().map_or(0, |text| text.len() as u64);
    let call_bytes = calls.iter().fold(0u64, |sum, call| {
        sum + call.name.len() as u64 + call.arguments.to_string().len() as u64
    });
    let reasoning_bytes = reasoning.iter().fold(0u64, |sum, block| {
        sum + block
            .as_text()
            .map_or_else(|| block.payload.to_string().len(), str::len) as u64
    });
    text_bytes + call_bytes + reasoning_bytes
}

fn message_bytes(message: &Msg) -> u64 {
    match message {
        Msg::User(text)
        | Msg::Tool { content: text, .. }
        | Msg::Summary(text)
        | Msg::Context(text) => text.len() as u64,
        Msg::UserParts { text, images } => {
            text.len() as u64 + images.len() as u64 * ESTIMATED_IMAGE_BYTES
        }
        Msg::Assistant {
            text,
            calls,
            reasoning,
        } => assistant_bytes(text, calls, reasoning),
    }
}

/// usage 只估算它之后新入账的可见消息；控制事件、工具启停与计量事件本身不占上下文。
fn ledger_event_bytes(event: &Event) -> u64 {
    match event {
        Event::User(text) => text.len() as u64,
        Event::UserParts { text, images } => {
            text.len() as u64 + images.len() as u64 * ESTIMATED_IMAGE_BYTES
        }
        Event::Assistant {
            text,
            calls,
            reasoning,
            stop,
        } if *stop != Stop::Aborted => assistant_bytes(text, calls, reasoning),
        Event::ToolResult { content, .. } => content.len() as u64,
        Event::RuntimeContext { text, .. } | Event::InjectedContext { text, .. } => {
            text.len() as u64
        }
        // Compaction / ToolCatalogChanged 会使命中的旧 usage 整体失效，不会走到这里。
        _ => 0,
    }
}

/// 对齐 pi `estimateContextTokens`：最近有效 Assistant usage 作为当时完整前缀的实测基数，
/// 其后的消息再估算。压缩发生在 usage 之后时，旧 usage 的输入已被摘要改变，必须弃用。
pub(crate) fn usage_based_context_tokens(ledger: &History) -> Option<u64> {
    let records = ledger.records();
    let latest_prefix_edit = records.iter().rposition(|record| {
        matches!(
            record.event,
            Event::Compaction { .. } | Event::ToolCatalogChanged { .. }
        )
    });

    for (index, record) in records.iter().enumerate().rev() {
        let Event::ModelUsage {
            assistant_seq,
            usage,
        } = &record.event
        else {
            continue;
        };
        if latest_prefix_edit.is_some_and(|cut| index < cut) {
            return None;
        }
        let usage_tokens = usage.context_tokens();
        if usage_tokens == 0 {
            continue;
        }
        let Some(assistant_index) = records[..index]
            .iter()
            .rposition(|record| record.seq == *assistant_seq)
        else {
            continue;
        };
        let valid_assistant = matches!(
            &records[assistant_index].event,
            Event::Assistant { stop, .. } if *stop != Stop::Aborted
        );
        if !valid_assistant {
            continue;
        }
        let trailing_bytes = records[index + 1..].iter().fold(0u64, |sum, record| {
            sum.saturating_add(ledger_event_bytes(&record.event))
        });
        return Some(usage_tokens.saturating_add(tokens_from_bytes(trailing_bytes)));
    }
    None
}

fn projected_context_tokens(ledger: &History, fixed_context_tokens: u64) -> u64 {
    usage_based_context_tokens(ledger).unwrap_or_else(|| {
        estimate_context_tokens(&ledger.project_for_model()).saturating_add(fixed_context_tokens)
    })
}

/// 生成摘要专用的消息副本：限制长工具结果、省略图片与只需在厂商主请求中回放的思考块。
/// 只有图片而没有文本的用户消息直接省略，避免图片被去掉后留下空 User。
/// 原始账本与主模型投影不受影响。
fn summary_source(messages: Vec<Msg>) -> Vec<Msg> {
    messages
        .into_iter()
        .filter_map(|message| match message {
            // pi 的摘要转录只读取用户文本，不把图片内容重新发给摘要模型；
            // 没有文本时 serializeConversation 也不会生成 [User] 行。
            Msg::UserParts { text, .. } if text.is_empty() => None,
            Msg::UserParts { text, .. } => Some(Msg::User(text)),
            Msg::Assistant {
                text,
                calls,
                mut reasoning,
            } => {
                reasoning.clear();
                Some(Msg::Assistant {
                    text,
                    calls,
                    reasoning,
                })
            }
            Msg::Tool {
                call_id,
                is_error,
                content,
            } => Some(Msg::Tool {
                call_id,
                is_error,
                content: truncate_tool_result(&content),
            }),
            other => Some(other),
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
    context_window: Option<u64>,
    reserve_tokens: u64,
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
        Self {
            model,
            context_window: None,
            reserve_tokens: DEFAULT_COMPACTION_RESERVE_TOKENS,
        }
    }

    /// 启用请求前阈值压缩；`None` 表示继续只在 ContextTooLong / 可恢复 length 后压缩。
    pub fn with_threshold(mut self, context_window: Option<u64>, reserve_tokens: u64) -> Self {
        self.context_window = context_window.filter(|window| *window > 0);
        self.reserve_tokens = reserve_tokens;
        self
    }

    fn threshold_exceeded(&self, ledger: &History, fixed_context_tokens: u64) -> bool {
        let Some(context_window) = self.context_window else {
            return false;
        };
        let projected = projected_context_tokens(ledger, fixed_context_tokens);
        projected > context_window.saturating_sub(self.reserve_tokens)
    }

    async fn compact_detailed(&self, ledger: &History, cancel: &CancelToken) -> CompactionOutcome {
        let mut usage = None;
        let mut outcome: CompactionOutcome =
            self.summarize(ledger, cancel, &mut usage).await.into();
        outcome.usage = usage;
        outcome
    }

    async fn summarize(
        &self,
        ledger: &History,
        cancel: &CancelToken,
        usage: &mut Option<crate::contracts::Usage>,
    ) -> Result<Option<(u64, String)>, String> {
        let records = ledger.records();
        let Some(cutoff) = select_cutoff(records) else {
            return Ok(None);
        };

        let previous_checkpoint = records.iter().rev().find_map(|record| match &record.event {
            Event::Compaction { up_to_seq, .. } => Some(*up_to_seq),
            _ => None,
        });
        if previous_checkpoint.is_some_and(|up_to_seq| up_to_seq >= cutoff) {
            return Ok(None);
        }
        let messages = summary_source(ledger.project_for_model_through(cutoff));
        let has_new_history = match previous_checkpoint {
            Some(_) => messages.len() > 1,
            None => !messages.is_empty(),
        };
        if !has_new_history {
            return Ok(None);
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

        let mut stream = self
            .model
            .stream(&request, cancel)
            .map_err(|error| format!("压缩模型请求失败（{:?}）：{}", error.code, error.message))?;
        let mut text_parts = BTreeMap::<u32, String>::new();
        let mut done_reason = None;
        let mut saw_tool_call = false;
        let mut stream_error = None;
        while let Some(event) = stream.next().await {
            if cancel.is_cancelled() {
                return Ok(None);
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
                ModelEvent::Error { error, .. } => {
                    stream_error = Some(format!(
                        "压缩模型流失败（{:?}）：{}",
                        error.code, error.message
                    ));
                    break;
                }
                ModelEvent::Done {
                    reason,
                    usage: measured,
                    ..
                } => {
                    *usage = measured;
                    done_reason = Some(reason);
                    break;
                }
                _ => {}
            }
        }

        if let Some(error) = stream_error {
            return Err(error);
        }
        if cancel.is_cancelled() {
            return Ok(None);
        }
        // 截断、工具调用或缺少权威 Done 的流都可能只有半截摘要；不能用它替换旧历史。
        if saw_tool_call {
            return Err("压缩模型返回了工具调用，摘要检查点未采用".into());
        }
        if done_reason != Some(DoneReason::Stop) {
            return Err(match done_reason {
                Some(reason) => format!("压缩摘要未正常结束（{reason:?}），检查点未采用"),
                None => "压缩模型流在权威 Done 前结束，检查点未采用".into(),
            });
        }

        let summary = text_parts
            .into_values()
            .collect::<Vec<_>>()
            .join("\n")
            .trim()
            .to_string();
        if summary.is_empty() {
            return Err("压缩模型未返回非空摘要，检查点未采用".into());
        }
        Ok(Some((cutoff, summary)))
    }
}

#[async_trait::async_trait(?Send)]
impl Compactor for ModelCompactor {
    fn request_budget(&self) -> Option<RequestBudget> {
        self.context_window.map(|context_window| RequestBudget {
            context_window,
            output_reserve: self.reserve_tokens,
        })
    }

    async fn compact_for_request(
        &self,
        ledger: &Ledger,
        _request: &ModelRequest,
        _tokens: RequestTokens,
        cancel: &CancelToken,
    ) -> CompactionOutcome {
        self.compact_detailed(ledger.history(), cancel).await
    }
    async fn maybe_compact(
        &self,
        ledger: &Ledger,
        fixed_context_tokens: u64,
        cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        self.maybe_compact_with_diagnostic(ledger, fixed_context_tokens, cancel)
            .await
            .checkpoint
    }

    async fn maybe_compact_with_diagnostic(
        &self,
        ledger: &Ledger,
        fixed_context_tokens: u64,
        cancel: &CancelToken,
    ) -> CompactionOutcome {
        if !self.threshold_exceeded(ledger.history(), fixed_context_tokens) {
            return CompactionOutcome::no_checkpoint();
        }
        self.compact_detailed(ledger.history(), cancel).await
    }

    async fn compact_on_overflow(
        &self,
        ledger: &Ledger,
        cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        self.compact_on_overflow_with_diagnostic(ledger, cancel)
            .await
            .checkpoint
    }

    async fn compact_on_overflow_with_diagnostic(
        &self,
        ledger: &Ledger,
        cancel: &CancelToken,
    ) -> CompactionOutcome {
        self.compact_detailed(ledger.history(), cancel).await
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::*;
    use crate::contracts::{
        DoneReason, ImagePart, ReasoningBlock, Stop, ToolCall, TurnEnd::Completed, Usage,
    };

    struct RecordingModel {
        requests: Rc<RefCell<Vec<Vec<Msg>>>>,
    }

    impl Model for RecordingModel {
        fn stream<'a>(
            &'a self,
            request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<crate::ports::ModelStream<'a>, crate::contracts::ModelError> {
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
        ) -> Result<crate::ports::ModelStream<'a>, crate::contracts::ModelError> {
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
    async fn threshold_compacts_large_projection_only_after_limit_is_exceeded() {
        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(&mut ledger, Event::User("旧任务".repeat(2_000)));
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

        let requests = Rc::new(RefCell::new(Vec::new()));
        let model = || {
            Box::new(RecordingModel {
                requests: requests.clone(),
            })
        };
        let cancel = CancelToken::default();
        let below = ModelCompactor::new(model()).with_threshold(Some(100_000), 20);
        assert_eq!(below.maybe_compact(&ledger, 0, &cancel).await, None);
        assert_eq!(requests.borrow().len(), 0, "未超过阈值不应请求摘要");

        let above = ModelCompactor::new(model()).with_threshold(Some(100), 20);
        let (cutoff, summary) = above
            .maybe_compact(&ledger, 0, &cancel)
            .await
            .expect("超过阈值且存在上一轮安全切点时应生成摘要");
        assert_eq!(summary, "旧历史摘要");
        assert!(cutoff > 0);
        assert_eq!(requests.borrow().len(), 1);
        let request = format!("{:?}", requests.borrow()[0]);
        assert!(request.contains("待压缩的旧对话"), "{request}");
        assert!(!request.contains("当前任务"), "{request}");
    }

    #[tokio::test]
    async fn agent_threshold_includes_large_system_prompt() {
        use crate::agent::{Agent, Turn};

        let mut ledger = Ledger::default();
        push(&mut ledger, Event::TurnStarted { turn: 1 });
        push(&mut ledger, Event::User("旧任务".repeat(20)));
        push(&mut ledger, old_assistant(&"旧回答".repeat(20)));
        push(
            &mut ledger,
            Event::TurnEnded {
                turn: 1,
                reason: Completed,
            },
        );

        let requests = Rc::new(RefCell::new(Vec::new()));
        let model = || {
            Box::new(RecordingModel {
                requests: requests.clone(),
            })
        };
        // 窗口须容纳固定输入与输出预留，否则会按不可压缩固定内容直接失败；
        // 未计入大系统提示时历史本身不超过窗口，计入后才触发一次压缩。
        let compactor = ModelCompactor::new(model()).with_threshold(Some(200), 20);
        #[cfg(feature = "observability")]
        let observation = crate::observability::Observation::with_store(
            Box::new(crate::observability::MemoryFactStore::new()),
            crate::observability::ObservationConfig::default(),
        )
        .unwrap();
        let mut agent = Agent::new(model())
            .system("s".repeat(400))
            .compactor(Box::new(compactor));
        #[cfg(feature = "observability")]
        {
            agent = agent.add_loop_sink(observation.agent("compaction-test").into_sink());
        }
        agent.session = crate::session_state::SessionState::from_ledger(ledger);

        let outcome = agent.run(Turn::new("当前任务")).await;
        assert!(
            matches!(outcome, crate::agent::RunOutcome::Completed),
            "{outcome:?}"
        );
        assert_eq!(
            requests.borrow().len(),
            2,
            "大系统提示应触发一次摘要和一次主请求"
        );
        assert!(agent
            .session
            .history()
            .records()
            .iter()
            .any(|record| matches!(record.event, Event::Compaction { .. })));
        #[cfg(feature = "observability")]
        {
            let facts = observation
                .query(&crate::observability::FactQuery::new().limit(1000))
                .unwrap()
                .facts;
            assert!(facts
                .iter()
                .any(|fact| fact.kind == "context.compaction.started"));
            let finished = facts
                .iter()
                .find(|fact| fact.kind == "context.compaction.finished")
                .unwrap();
            assert_eq!(finished.status, "committed");
        }
    }

    #[test]
    fn fixed_estimate_counts_system_and_all_tool_definition_text() {
        let tool = ToolSpec {
            name: "1234".into(),
            description: "5678".into(),
            json_schema: "abcd".into(),
        };
        assert_eq!(
            estimate_fixed_context_tokens(Some("wxyz"), &[tool]),
            4,
            "系统提示 4 字节与工具名称 / 描述 / schema 共 12 字节，合计 16 字节估算为 4 token"
        );
    }

    #[test]
    fn usage_is_context_baseline_and_compaction_invalidates_old_usage() {
        let mut ledger = Ledger::default();
        let assistant_seq = push(&mut ledger, old_assistant("这段正文不应再按字符重复估算"));
        push(
            &mut ledger,
            Event::ModelUsage {
                assistant_seq,
                usage: Usage {
                    input_tokens: 100,
                    output_tokens: 10,
                    cache_read_tokens: Some(20),
                    cache_write_tokens: Some(30),
                    ..Usage::default()
                },
            },
        );
        push(&mut ledger, Event::User("abcd".into()));

        assert_eq!(
            usage_based_context_tokens(ledger.history()),
            Some(161),
            "160 usage tokens + 4 字节后续 User 向上估算为 1"
        );
        assert_eq!(
            projected_context_tokens(ledger.history(), 10_000),
            161,
            "有效 usage 已包含系统提示与工具定义，不能再叠加固定开销"
        );

        push(
            &mut ledger,
            Event::Compaction {
                up_to_seq: assistant_seq,
                summary: "新摘要".into(),
            },
        );
        assert_eq!(
            usage_based_context_tokens(ledger.history()),
            None,
            "压缩改变了旧 usage 对应的输入前缀，必须回退到投影估算"
        );

        let new_assistant_seq = push(&mut ledger, old_assistant("压缩后的新回答"));
        push(
            &mut ledger,
            Event::ModelUsage {
                assistant_seq: new_assistant_seq,
                usage: Usage {
                    input_tokens: 80,
                    output_tokens: 5,
                    ..Usage::default()
                },
            },
        );
        assert_eq!(usage_based_context_tokens(ledger.history()), Some(85));
        push(
            &mut ledger,
            Event::ToolCatalogChanged {
                turn: 1,
                step: 1,
                added: vec!["new_tool".into()],
                removed: Vec::new(),
            },
        );
        assert_eq!(
            usage_based_context_tokens(ledger.history()),
            None,
            "工具定义变化后，旧 usage 也不能代表新的完整请求"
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
                images: vec![crate::contracts::ImagePart::new("ZmFrZQ==", "image/png")],
            },
        );
        push(
            &mut ledger,
            Event::UserParts {
                text: String::new(),
                images: vec![crate::contracts::ImagePart::new("aW1n", "image/png")],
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
                reasoning: vec![crate::contracts::ReasoningBlock {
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
        assert!(
            !request
                .iter()
                .any(|message| matches!(message, Msg::User(text) if text.is_empty())),
            "只有图片、没有正文的旧消息在摘要转录中不应变成空 User：{request:?}"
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
            let outcome = compactor
                .compact_on_overflow_with_diagnostic(&ledger, &CancelToken::default())
                .await;
            assert!(
                outcome.checkpoint.is_none(),
                "{name} 不得产生可替换旧历史的摘要检查点"
            );
            assert!(
                outcome.error.is_some(),
                "{name} 必须保留未采用摘要的诊断原因"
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

    #[test]
    fn text_message_bytes_round_up_to_tokens() {
        // User / Tool / Summary / Context 都按各自文本的 UTF-8 字节计数，字节数向上取整为 token。
        let messages = vec![
            Msg::User("a".into()),
            Msg::Tool {
                call_id: String::new(),
                is_error: false,
                content: "bb".into(),
            },
            Msg::Summary("ccc".into()),
            Msg::Context("dddd".into()),
        ];
        // 1 + 2 + 3 + 4 = 10 字节，ceil(10/4) = 3。
        assert_eq!(estimate_context_tokens(&messages), 3);

        let one = vec![Msg::User("abcdefgh".into())];
        // 8 字节，ceil(8/4) = 2。
        assert_eq!(estimate_context_tokens(&one), 2);
    }

    #[test]
    fn user_parts_count_text_and_fixed_bytes_per_image() {
        let one_image = vec![Msg::UserParts {
            text: "ab".into(),
            images: vec![ImagePart::new("", "image/png")],
        }];
        // 2 文本字节 + 4800/图 = 4802 字节，ceil(4802/4) = 1201。
        assert_eq!(estimate_context_tokens(&one_image), 1201);

        let two_images = vec![Msg::UserParts {
            text: String::new(),
            images: vec![
                ImagePart::new("", "image/png"),
                ImagePart::new("", "image/jpeg"),
            ],
        }];
        // 2 * 4800 = 9600 字节，ceil(9600/4) = 2400。
        assert_eq!(estimate_context_tokens(&two_images), 2400);
    }

    #[test]
    fn assistant_sums_text_call_arguments_and_reasoning_bytes() {
        let call = ToolCall {
            id: String::new(),
            name: "cd".into(),
            arguments: "{}".into(),
            thought_signature: None,
        };
        let messages = vec![Msg::Assistant {
            text: Some("ab".into()),
            calls: vec![call],
            reasoning: vec![ReasoningBlock::text("ef")],
        }];
        // 文本 2 + 调用名 2 + 参数 2 + 思考文本 2 = 8 字节，ceil(8/4) = 2。
        assert_eq!(estimate_context_tokens(&messages), 2);

        // 不透明回放块没有通用文本字段时，按 payload 序列化字符串长度计入。
        let opaque = ReasoningBlock {
            kind: "opaque".into(),
            payload: serde_json::json!({"sig": "ab"}),
        };
        let opaque_bytes = opaque.payload.to_string().len() as u64;
        let opaque_messages = vec![Msg::Assistant {
            text: None,
            calls: Vec::new(),
            reasoning: vec![opaque],
        }];
        assert_eq!(
            estimate_context_tokens(&opaque_messages),
            opaque_bytes.div_ceil(4)
        );
    }

    #[test]
    fn ledger_event_bytes_counts_only_visible_dialogue() {
        // Event 侧估算（usage 之后的尾随消息）：可见对话与上下文按 UTF-8 字节计入，
        // 中止回复与控制 / 计量 / 边界事件不计入上下文体量。
        let visible: &[(Event, u64)] = &[
            (Event::User("ab".into()), 2),
            (
                Event::UserParts {
                    text: "ab".into(),
                    images: vec![ImagePart::new("", "image/png")],
                },
                2 + ESTIMATED_IMAGE_BYTES,
            ),
            (
                Event::Assistant {
                    text: Some("ab".into()),
                    calls: Vec::new(),
                    stop: Stop::Completed,
                    reasoning: Vec::new(),
                },
                2,
            ),
            (
                Event::ToolResult {
                    call_id: String::new(),
                    is_error: false,
                    content: "ccc".into(),
                },
                3,
            ),
            (
                Event::RuntimeContext {
                    turn: 1,
                    text: "d".into(),
                },
                1,
            ),
            (
                Event::InjectedContext {
                    turn: 1,
                    text: "e".into(),
                },
                1,
            ),
        ];
        for (event, expected) in visible {
            assert_eq!(
                ledger_event_bytes(event),
                *expected,
                "可见事件 {event:?} 应计入尾随字节"
            );
        }

        let control: &[Event] = &[
            Event::Assistant {
                text: Some("ab".into()),
                calls: Vec::new(),
                stop: Stop::Aborted,
                reasoning: Vec::new(),
            },
            Event::ToolStarted {
                call_id: "c1".into(),
            },
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            Event::ModelUsage {
                assistant_seq: 1,
                usage: Usage::default(),
            },
            Event::Compaction {
                up_to_seq: 3,
                summary: "旧历史".into(),
            },
            Event::ToolCatalogChanged {
                turn: 1,
                step: 1,
                added: vec![],
                removed: vec![],
            },
            Event::RetryScheduled {
                attempt: 1,
                delay_ms: 0,
                code: crate::contracts::ErrorCode::Server,
            },
        ];
        for event in control {
            assert_eq!(
                ledger_event_bytes(event),
                0,
                "控制 / 中止事件 {event:?} 不应计入尾随字节"
            );
        }
    }
}
