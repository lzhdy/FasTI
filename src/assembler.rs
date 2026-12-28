//! 统一事件流 → 完整助手消息的唯一聚合算法。
//!
//! 对齐 pi agent loop 里用 `partial` 累积消息、以及 DSH 的 `BlockAssembler`：
//! loop 每读到一个 [`ModelEvent`] 就喂给本聚合器，同时把事件外发界面；
//! 收到 `Done` 后一次性得到完整 [`AssistantReply`]。
//!
//! 聚合器不发起请求、不决定重试，也不把半截内容写进对话账本——半截只用于
//! 界面刷新和取消时保留残文。`*_end` 携带厂商给出的权威全文 / 完整工具调用，
//! 直接覆盖前面的增量拼接，避免分片误差累积。

use std::collections::BTreeMap;

use crate::contracts::{
    AssistantReply, DoneReason, ErrorCode, ModelError, ModelEvent, Stop, ToolCall, Usage,
};

#[derive(Default)]
struct CallBuffer {
    id: String,
    name: String,
    arguments: String,
    thought_signature: Option<String>,
}

/// 统一事件 → 完整助手消息。按内容块 `index` 保序，工具参数按分片拼接。
#[derive(Default)]
pub struct Assembler {
    text: String,
    reasoning: String,
    calls: BTreeMap<u32, CallBuffer>,
    usage: Option<Usage>,
    done: Option<DoneReason>,
    /// Done 携带的厂商块级回放数据（签名 / 加密 reasoning item）。
    replay: Vec<crate::contracts::ReasoningBlock>,
}

impl Assembler {
    /// 喂入一个统一事件。错误终态不参与聚合，由恢复层单独处理。
    pub fn push(&mut self, event: ModelEvent) {
        match event {
            ModelEvent::Start | ModelEvent::TextStart { .. } | ModelEvent::ThinkingStart { .. } => {
            }

            ModelEvent::TextDelta { delta, .. } => self.text.push_str(&delta),
            ModelEvent::TextEnd { content, .. } => self.text = content,

            ModelEvent::ThinkingDelta { delta, .. } => self.reasoning.push_str(&delta),
            ModelEvent::ThinkingEnd { content, .. } => self.reasoning = content,

            ModelEvent::ToolCallStart { index, id, name } => {
                let slot = self.calls.entry(index).or_default();
                if let Some(id) = id.filter(|s| !s.is_empty()) {
                    slot.id = id;
                }
                if let Some(name) = name.filter(|s| !s.is_empty()) {
                    slot.name = name;
                }
            }
            ModelEvent::ToolCallDelta {
                index,
                arguments_delta,
            } => {
                self.calls
                    .entry(index)
                    .or_default()
                    .arguments
                    .push_str(&arguments_delta);
            }
            ModelEvent::ToolCallEnd { index, call } => {
                self.calls.insert(
                    index,
                    CallBuffer {
                        id: call.id,
                        name: call.name,
                        arguments: call.arguments,
                        thought_signature: call.thought_signature,
                    },
                );
            }

            ModelEvent::Done {
                reason,
                usage,
                replay,
            } => {
                self.done = Some(reason);
                if let Some(usage) = usage {
                    self.usage = Some(usage);
                }
                if !replay.is_empty() {
                    self.replay = replay;
                }
            }
            ModelEvent::Error { .. } => {}
        }
    }

    /// 已聚合的可见正文；为空返回 `None`（与账本“无文本”口径一致）。
    pub fn text(&self) -> Option<String> {
        (!self.text.is_empty()).then(|| self.text.clone())
    }

    /// 已聚合的推理内容；只供观察口，不进对话投影。
    pub fn reasoning(&self) -> &str {
        &self.reasoning
    }

    pub fn usage(&self) -> Option<&Usage> {
        self.usage.as_ref()
    }

    /// 用户在流中取消：不要求 Done，直接把已收到的半截按 `Aborted` 收口。
    /// 残参工具调用原样保留（可能 JSON 不完整），由 loop 标记为不执行。
    pub fn aborted(self) -> AssistantReply {
        AssistantReply {
            text: self.text(),
            calls: self.tool_calls(),
            stop: Stop::Aborted,
            reasoning: self.reasoning_blocks(),
        }
    }

    /// 收到 `Done` 后产出完整回复。
    ///
    /// 没有收到 `Done` 时：一个内容块都没收到按“空响应”（可重试）处理；
    /// 已收到部分内容却断掉，按服务端流错误处理（已出字，外层不应盲目重发）。
    pub fn finish(self) -> Result<AssistantReply, ModelError> {
        let had_content = !self.text.is_empty() || !self.calls.is_empty();
        let Some(reason) = self.done else {
            return if had_content {
                Err(ModelError::new(
                    ErrorCode::Server,
                    "模型流在 Done 事件前中断",
                ))
            } else {
                Err(ModelError::new(
                    ErrorCode::EmptyResponse,
                    "模型未返回任何内容",
                ))
            };
        };

        let calls = self.tool_calls();
        // 个别厂商在有工具调用时仍给 Stop；以调用事实修正结束态。
        let stop = match reason {
            DoneReason::Length => Stop::MaxTokens,
            DoneReason::ToolUse => Stop::ToolCalls,
            DoneReason::Stop => {
                if calls.is_empty() {
                    Stop::Completed
                } else {
                    Stop::ToolCalls
                }
            }
        };

        Ok(AssistantReply {
            text: self.text(),
            calls,
            stop,
            reasoning: self.reasoning_blocks(),
        })
    }

    /// 思考全文块 + 厂商在 Done 给出的不透明回放块；没有则为空。
    fn reasoning_blocks(&self) -> Vec<crate::contracts::ReasoningBlock> {
        let mut blocks = Vec::new();
        if !self.reasoning.is_empty() {
            blocks.push(crate::contracts::ReasoningBlock::text(
                self.reasoning.clone(),
            ));
        }
        blocks.extend(self.replay.iter().cloned());
        blocks
    }

    fn tool_calls(&self) -> Vec<ToolCall> {
        // BTreeMap 按内容块 index 保序，与工具出现顺序一致。
        self.calls
            .values()
            .map(|c| ToolCall {
                id: c.id.clone(),
                name: c.name.clone(),
                arguments: c.arguments.clone(),
                thought_signature: c.thought_signature.clone(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn done(reason: DoneReason) -> ModelEvent {
        ModelEvent::Done {
            reason,
            usage: None,
            replay: vec![],
        }
    }

    #[test]
    fn concatenates_text_and_tool_argument_fragments_by_index() {
        let mut asm = Assembler::default();
        for event in [
            ModelEvent::Start,
            ModelEvent::TextStart { index: 0 },
            ModelEvent::TextDelta {
                index: 0,
                delta: "你".into(),
            },
            ModelEvent::TextDelta {
                index: 0,
                delta: "好".into(),
            },
            ModelEvent::TextEnd {
                index: 0,
                content: "你好".into(),
            },
            ModelEvent::ToolCallStart {
                index: 1,
                id: Some("c1".into()),
                name: Some("count".into()),
            },
            ModelEvent::ToolCallDelta {
                index: 1,
                arguments_delta: r#"{"path":"#.into(),
            },
            ModelEvent::ToolCallDelta {
                index: 1,
                arguments_delta: r#""a.txt"}"#.into(),
            },
            done(DoneReason::ToolUse),
        ] {
            asm.push(event);
        }

        let reply = asm.finish().unwrap();
        assert_eq!(reply.text.as_deref(), Some("你好"));
        assert_eq!(reply.calls.len(), 1);
        assert_eq!(reply.calls[0].id, "c1");
        assert_eq!(reply.calls[0].name, "count");
        assert_eq!(reply.calls[0].arguments, r#"{"path":"a.txt"}"#);
        assert_eq!(reply.stop, Stop::ToolCalls);
    }

    #[test]
    fn tool_end_overrides_accumulated_fragments_with_authoritative_call() {
        let mut asm = Assembler::default();
        asm.push(ModelEvent::ToolCallStart {
            index: 0,
            id: Some("old".into()),
            name: None,
        });
        asm.push(ModelEvent::ToolCallDelta {
            index: 0,
            arguments_delta: "残".into(),
        });
        asm.push(ModelEvent::ToolCallEnd {
            index: 0,
            call: ToolCall {
                id: "final".into(),
                name: "t".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
        });
        asm.push(done(DoneReason::ToolUse));

        let reply = asm.finish().unwrap();
        assert_eq!(reply.calls[0].id, "final");
        assert_eq!(reply.calls[0].arguments, "{}");
    }

    #[test]
    fn keeps_parallel_tool_indices_in_order() {
        let mut asm = Assembler::default();
        asm.push(ModelEvent::ToolCallStart {
            index: 1,
            id: Some("b".into()),
            name: Some("t".into()),
        });
        asm.push(ModelEvent::ToolCallEnd {
            index: 1,
            call: ToolCall {
                id: "b".into(),
                name: "t".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
        });
        asm.push(ModelEvent::ToolCallStart {
            index: 0,
            id: Some("a".into()),
            name: Some("t".into()),
        });
        asm.push(ModelEvent::ToolCallEnd {
            index: 0,
            call: ToolCall {
                id: "a".into(),
                name: "t".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
        });
        asm.push(done(DoneReason::ToolUse));

        let reply = asm.finish().unwrap();
        assert_eq!(reply.calls[0].id, "a");
        assert_eq!(reply.calls[1].id, "b");
    }

    #[test]
    fn missing_done_is_empty_response_when_nothing_arrived() {
        let err = Assembler::default().finish().unwrap_err();
        assert_eq!(err.code, ErrorCode::EmptyResponse);
    }

    #[test]
    fn missing_done_after_partial_text_is_server_error() {
        let mut asm = Assembler::default();
        asm.push(ModelEvent::TextDelta {
            index: 0,
            delta: "半截".into(),
        });
        let err = asm.finish().unwrap_err();
        assert_eq!(err.code, ErrorCode::Server);
    }

    #[test]
    fn aborted_keeps_partial_text_and_incomplete_arguments() {
        let mut asm = Assembler::default();
        asm.push(ModelEvent::TextDelta {
            index: 0,
            delta: "说到一半".into(),
        });
        asm.push(ModelEvent::ToolCallStart {
            index: 1,
            id: Some("c".into()),
            name: Some("t".into()),
        });
        asm.push(ModelEvent::ToolCallDelta {
            index: 1,
            arguments_delta: "{残".into(),
        });

        let reply = asm.aborted();
        assert_eq!(reply.stop, Stop::Aborted);
        assert_eq!(reply.text.as_deref(), Some("说到一半"));
        assert_eq!(reply.calls[0].arguments, "{残");
    }

    #[test]
    fn reasoning_and_usage_do_not_become_visible_text() {
        let mut asm = Assembler::default();
        asm.push(ModelEvent::ThinkingDelta {
            index: 0,
            delta: "想一想".into(),
        });
        asm.push(ModelEvent::TextDelta {
            index: 1,
            delta: "答案".into(),
        });
        asm.push(ModelEvent::Done {
            reason: DoneReason::Stop,
            usage: Some(Usage {
                input_tokens: 10,
                output_tokens: 2,
                ..Usage::default()
            }),
            replay: vec![],
        });

        assert_eq!(asm.reasoning(), "想一想");
        assert_eq!(asm.usage().unwrap().input_tokens, 10);
        let reply = asm.finish().unwrap();
        assert_eq!(reply.text.as_deref(), Some("答案"));
        assert_eq!(reply.reasoning.len(), 1);
        assert_eq!(reply.reasoning[0].as_text(), Some("想一想"));
    }

    #[test]
    fn length_done_maps_to_max_tokens() {
        let mut asm = Assembler::default();
        asm.push(ModelEvent::TextDelta {
            index: 0,
            delta: "长".into(),
        });
        asm.push(done(DoneReason::Length));
        assert_eq!(asm.finish().unwrap().stop, Stop::MaxTokens);
    }

    #[test]
    fn stop_reason_with_existing_calls_corrects_to_tool_calls() {
        // 个别厂商在已有工具调用时仍给 Stop；按消息内容事实修正结束态（对齐 pi 以
        // content 里 toolCall 块判定还有工具，而非只看 stopReason）。
        let mut asm = Assembler::default();
        asm.push(ModelEvent::ToolCallStart {
            index: 0,
            id: Some("c1".into()),
            name: Some("count".into()),
        });
        asm.push(ModelEvent::ToolCallDelta {
            index: 0,
            arguments_delta: "{}".into(),
        });
        asm.push(ModelEvent::ToolCallEnd {
            index: 0,
            call: ToolCall {
                id: "c1".into(),
                name: "count".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
        });
        asm.push(done(DoneReason::Stop));

        let reply = asm.finish().unwrap();
        assert_eq!(reply.stop, Stop::ToolCalls);
        assert_eq!(reply.calls.len(), 1);
        assert_eq!(reply.calls[0].id, "c1");
    }

    #[test]
    fn done_replay_blocks_are_attached_after_thinking() {
        // Done 携带的厂商不透明回放块排在思考文本块之后进入 reply.reasoning；
        // 内核只存取落账，不解释块内容。
        let mut asm = Assembler::default();
        asm.push(ModelEvent::ThinkingDelta {
            index: 0,
            delta: "先想".into(),
        });
        let replay = vec![crate::contracts::ReasoningBlock {
            kind: "responses.item".into(),
            payload: serde_json::json!({"id": "fc_1"}),
        }];
        asm.push(ModelEvent::Done {
            reason: DoneReason::Stop,
            usage: None,
            replay,
        });

        let reply = asm.finish().unwrap();
        assert_eq!(reply.reasoning.len(), 2);
        assert_eq!(reply.reasoning[0].as_text(), Some("先想"));
        assert_eq!(reply.reasoning[1].kind, "responses.item");
    }
}
