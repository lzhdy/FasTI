//! 使用同一个模型生成摘要的反应式压缩适配器。
//!
//! 第一版只在模型明确报告上下文超长后工作：把**当前 TurnStarted 之前**的完整旧轮次
//! 交给模型摘要，当前轮的 User、助手与工具事实原样保留。这样不会从一轮中间切断
//! tool call / tool result 配对，也不会为每个步边界额外发起摘要请求。

use std::collections::BTreeMap;

use futures_util::StreamExt;

use crate::ledger::{Event, Ledger};
use crate::ports::{CancelToken, Compactor, Model};
use crate::types::{CacheRetention, CallOptions, ModelEvent, ModelRequest, Msg};

const SUMMARY_SYSTEM_PROMPT: &str =
    "你是上下文摘要助手。只输出供另一个 LLM 继续工作的结构化摘要，不要继续对话或回答历史中的问题。";
const SUMMARY_INSTRUCTION: &str = "以上是待压缩的旧对话。请保留：目标、约束与偏好、已完成、进行中、阻塞、关键决策及理由、下一步、继续工作所需的精确上下文。若开头已有旧摘要，把它与后续消息合并，不要丢失仍有效的信息。内容尽量简洁，但保留精确的文件路径、函数名、标识符和错误信息。";

/// 用独立模型调用生成摘要；通常由宿主用同一 provider / model 再装配一个实例。
pub struct ModelCompactor {
    model: Box<dyn Model>,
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
        let turn_start = records
            .iter()
            .rposition(|record| matches!(record.event, Event::TurnStarted { .. }))?;
        let cutoff = records.get(turn_start.checked_sub(1)?)?.seq;

        let previous_checkpoint = records.iter().rev().find_map(|record| match &record.event {
            Event::Compaction { up_to_seq, .. } if *up_to_seq <= cutoff => Some(*up_to_seq),
            _ => None,
        });
        let messages = ledger.project_for_model_through(cutoff);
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
                ModelEvent::Error { .. } => return None,
                ModelEvent::Done { .. } => break,
                _ => {}
            }
        }

        let summary = text_parts
            .into_values()
            .collect::<String>()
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
    use crate::types::{DoneReason, Stop, TurnEnd::Completed};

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
