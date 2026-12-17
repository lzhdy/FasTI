//! 两个进程内队列。
//!
//! - next_turn：本轮彻底停后再处理的后续任务；
//! - next_step：模型干活期间插入的消息，在下一个步边界并入上下文。
//!
//! 说明：跨崩溃的认领 / 退回 / 持久化，要和账本落盘、消息幂等 id 一起实现
//! （见问题清单 004）。当前是内存队列：没轮到的 next-turn 消息留在队里不丢，
//! 正在处理的一条到顶失败即结束，失败事实已在账本中。

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::types::ImagePart;

/// 一条用户输入：文本加可选内联图片。纯文本路径用 [`UserInput::text`] / `From<String>`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserInput {
    pub text: String,
    pub images: Vec<ImagePart>,
    /// 事件溯源收件箱（004）中对应提交的内部 id。只有经 `Agent::run` 持久化
    /// 接线的外部 turn 携带；测试直灌队列与内部派生消息为 `None`。旧数据缺省。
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

#[derive(Debug, Default)]
pub struct Inbox {
    next_turn: VecDeque<UserInput>,
    next_step: VecDeque<UserInput>,
}

impl Inbox {
    pub fn push_turn(&mut self, text: impl Into<String>) {
        self.next_turn.push_back(UserInput::text(text));
    }

    pub fn push_turn_parts(&mut self, input: UserInput) {
        self.next_turn.push_back(input);
    }

    pub fn push_step(&mut self, text: impl Into<String>) {
        self.next_step.push_back(UserInput::text(text));
    }

    pub fn push_step_parts(&mut self, input: UserInput) {
        self.next_step.push_back(input);
    }

    pub fn pop_turn(&mut self) -> Option<UserInput> {
        self.next_turn.pop_front()
    }

    /// 取出步边界上的全部插队消息。
    pub fn drain_steps(&mut self) -> Vec<UserInput> {
        self.next_step.drain(..).collect()
    }

    /// 把一条已认领但尚未入账的 turn 退回队首（步前取消 / 准入拒绝时不丢任务）。
    pub fn return_turn_front(&mut self, input: UserInput) {
        self.next_turn.push_front(input);
    }

    /// 把一批已认领但尚未入账的 step 按原顺序退回队首。
    pub fn return_steps_front(&mut self, inputs: Vec<UserInput>) {
        for input in inputs.into_iter().rev() {
            self.next_step.push_front(input);
        }
    }

    /// 两队列中是否已存在携带指定提交 id 的消息。
    ///
    /// 启动重建按 `flow_id` 去重：真实重启内存为空，全量灌入即可；同一进程内
    /// 失败 break 后再次 `run` 时，未消费的 Queued 消息可能仍留在内存，调用方
    /// 据此跳过重复项，避免二次认领被事件 fold 拒绝。
    pub fn contains_flow_id(&self, id: u64) -> bool {
        let hit = |q: &VecDeque<UserInput>| q.iter().any(|m| m.flow_id == Some(id));
        hit(&self.next_step) || hit(&self.next_turn)
    }

    /// 清空两队列（如会话被废弃）；先清插队，再清 turn。
    pub fn clear(&mut self) {
        self.next_step.clear();
        self.next_turn.clear();
    }
}
