use std::io;

use fasthi_loop::contracts::{Event, Msg, Record, Stop};
use fasthi_loop::inbox_flow::InboxFlow;
use fasthi_loop::session_state::Session;

/// 只存当前消息和收件箱。批次确认后不保留任何事件记录。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct MemorySession {
    pub(crate) messages: Vec<Msg>,
    pub(crate) inbox: InboxFlow,
}

impl Session for MemorySession {
    fn messages(&self) -> Vec<Msg> {
        self.messages.clone()
    }

    fn inbox_projection(&self) -> &InboxFlow {
        &self.inbox
    }

    fn apply(&mut self, changes: &[Record]) -> io::Result<()> {
        let mut inbox = self.inbox.clone();
        let mut messages = Vec::new();
        for change in changes {
            match &change.event {
                Event::Inbox(event) => inbox
                    .apply_at(event, Some(change.ts_ms))
                    .map_err(io::Error::other)?,
                Event::User(text) => messages.push(Msg::User(text.clone())),
                Event::Assistant {
                    text,
                    calls,
                    reasoning,
                    stop,
                } if *stop != Stop::Aborted => {
                    messages.push(Msg::Assistant {
                        text: text.clone(),
                        calls: calls.clone(),
                        reasoning: reasoning.clone(),
                    });
                }
                Event::ToolResult {
                    call_id,
                    is_error,
                    content,
                } => {
                    messages.push(Msg::Tool {
                        call_id: call_id.clone(),
                        is_error: *is_error,
                        content: content.clone(),
                    });
                }
                _ => {}
            }
        }
        self.inbox = inbox;
        self.messages.extend(messages);
        Ok(())
    }
}
