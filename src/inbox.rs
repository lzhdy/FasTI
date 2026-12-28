//! 进程内 step 插队队列。
//!
//! turn（后续任务）的持久队列与认领 / 退回 / 结算由 [`crate::inbox_flow`]
//! 事件投影权威管理（问题 004，对齐 DSH 的 inbox fold）：重启后从账本重建，
//! 运行期认领 / 退回也只改投影，不再在本类型保留另一份 `next_turn`。
//!
//! 内部派生的 step 消息留在内存队列。带提交身份的外部插队由收件箱投影管理。

use std::collections::VecDeque;

pub use crate::contracts::UserInput;

/// 步边界插队消息的内存队列；turn 队列见 [`crate::inbox_flow::InboxFlow`]。
#[derive(Debug, Default)]
pub struct Inbox {
    next_step: VecDeque<UserInput>,
}

impl Inbox {
    pub fn push_step(&mut self, text: impl Into<String>) {
        self.next_step.push_back(UserInput::text(text));
    }

    /// 取出步边界上的全部插队消息。
    pub fn drain_steps(&mut self) -> Vec<UserInput> {
        self.next_step.drain(..).collect()
    }

    /// 把一批已认领但尚未入账的 step 按原顺序退回队首。
    pub fn return_steps_front(&mut self, inputs: Vec<UserInput>) {
        for input in inputs.into_iter().rev() {
            self.next_step.push_front(input);
        }
    }
}
