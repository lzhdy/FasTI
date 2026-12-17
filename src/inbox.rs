//! 进程内 step 插队队列。
//!
//! turn（后续任务）的持久队列与认领 / 退回 / 结算由 [`crate::inbox_flow`]
//! 事件投影权威管理（问题 004，对齐 DSH 的 inbox fold）：重启后从账本重建，
//! 运行期认领 / 退回也只改投影，不再在本类型保留另一份 `next_turn`。
//!
//! 这里只保存模型干活期间插入、随打开轮次执行态存在的 step 消息（工具附加
//! 上下文、判官注入等内部派生项）。step 当前不产生跨重启提交：内部派生项随
//! 打开轮执行态或账本重建；外部插话 / 举手（steer）入口落地后，再按提交
//! 持久化（见问题 004、007）。

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::types::ImagePart;

/// 一条用户输入：文本加可选内联图片。纯文本路径用 [`UserInput::text`] / `From<String>`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserInput {
    pub text: String,
    pub images: Vec<ImagePart>,
    /// 事件溯源收件箱（004）中对应 turn 提交的内部 id，由投影里的提交草稿携带；
    /// 内部派生的 step 消息为 `None`。旧数据缺省。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<u64>,
}

impl UserInput {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: Vec::new(),
            flow_id: None,
        }
    }

    pub fn with_images(text: impl Into<String>, images: Vec<ImagePart>) -> Self {
        Self {
            text: text.into(),
            images,
            flow_id: None,
        }
    }
}

impl From<String> for UserInput {
    fn from(text: String) -> Self {
        Self::text(text)
    }
}

impl From<&str> for UserInput {
    fn from(text: &str) -> Self {
        Self::text(text)
    }
}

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
