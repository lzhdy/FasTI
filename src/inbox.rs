//! 两个进程内队列。
//!
//! - next_turn：本轮彻底停后再处理的后续任务；
//! - next_step：模型干活期间插入的消息，在下一个步边界并入上下文。
//!
//! 说明：跨崩溃的认领 / 退回 / 持久化，要和账本落盘、消息幂等 id 一起实现
//! （见问题清单 004）。当前是内存队列：没轮到的 next-turn 消息留在队里不丢，
//! 正在处理的一条到顶失败即结束，失败事实已在账本中。

use std::collections::VecDeque;

#[derive(Debug, Default)]
pub struct Inbox {
    next_turn: VecDeque<String>,
    next_step: VecDeque<String>,
}

impl Inbox {
    pub fn push_turn(&mut self, text: impl Into<String>) {
        self.next_turn.push_back(text.into());
    }

    pub fn push_step(&mut self, text: impl Into<String>) {
        self.next_step.push_back(text.into());
    }

    pub fn pop_turn(&mut self) -> Option<String> {
        self.next_turn.pop_front()
    }

    /// 取出步边界上的全部插队消息。
    pub fn drain_steps(&mut self) -> Vec<String> {
        self.next_step.drain(..).collect()
    }
}
