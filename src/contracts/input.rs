//! 用户输入、身份、定向与提交值。

use serde::{Deserialize, Serialize};

use super::types::ImagePart;

/// 一条用户输入：文本加可选内联图片。纯文本路径用 [`UserInput::text`] / `From<String>`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserInput {
    pub text: String,
    pub images: Vec<ImagePart>,
    /// 事件溯源收件箱（004）中对应 turn 提交的内部 id，由投影里的提交草稿携带；
    /// 内部派生的 step 消息为 `None`。旧数据缺省。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<u64>,
    /// 外部接入层传入的因果操作身份；仅透传和持久化关联，不进入模型消息。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caused_by: Option<String>,
    /// 外部因果父操作身份；与 caused_by 一起在首次提交时固定，重放不覆盖。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
}

impl UserInput {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: Vec::new(),
            flow_id: None,
            caused_by: None,
            parent_id: None,
        }
    }

    pub fn with_images(text: impl Into<String>, images: Vec<ImagePart>) -> Self {
        Self {
            text: text.into(),
            images,
            flow_id: None,
            caused_by: None,
            parent_id: None,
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

/// 一条事实的产生者（问题 007）。单角色旧数据为 `None`；圆桌 / 多模型时区分
/// 人格与实际 provider/model。内核只存取，不据此改变投影算法。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Actor {
    /// 人格 / 角色 id；未配置人格时为 `None`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persona_id: Option<String>,
    /// 实际服务提供方（如 `openai` / `deepseek`）。
    pub provider: String,
    /// 实际模型 id。
    pub model: String,
}

/// 输入进入哪条队列（对齐 pi steer / followUp）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueueMode {
    /// 模型干活期间的插队，在下一个步边界并入（next-step）。
    Steer,
    /// 本轮彻底停后再处理的后续任务（next-turn）。
    FollowUp,
}

/// 由调用方定义的来源标签。内核只透传，不据此选择队列或改变执行顺序。
pub type InputSource = String;

/// 调用方定义的目标标签或定向字段。字段名和路由规则由外层解释。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Audience {
    Label(String),
    Attributes(std::collections::BTreeMap<String, String>),
}

impl From<String> for Audience {
    fn from(label: String) -> Self {
        Self::Label(label)
    }
}

impl From<&str> for Audience {
    fn from(label: &str) -> Self {
        Self::Label(label.into())
    }
}

/// 提交的结算结果（对齐 pi submission 终态）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SettleOutcome {
    /// 已处理并产生答复。
    Answered,
    /// 已直接结算（如直接写入 / 无需模型答复）。
    Done,
    /// 未答复即终结；`reason` 说明中止 / 失败 / 丢弃原因。
    Unanswered { reason: String },
}

/// 新建提交的入参（幂等键、内容、队列与来源定向）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewSubmission {
    pub request_id: String,
    pub input: UserInput,
    pub mode: QueueMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<InputSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<Audience>,
}

impl NewSubmission {
    /// 普通文本默认进入 follow-up 队列，省略来源与定向。
    pub fn user_text(request_id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            request_id: request_id.into(),
            input: UserInput::text(text),
            mode: QueueMode::FollowUp,
            source: None,
            audience: None,
        }
    }

    /// 构造收件箱提交，并把提交 id 同步写入用户输入。
    /// Agent 后续据此把 User 与 EntryLinked 同批落账；id 必须与 Submitted 相同。
    pub fn user_text_for_submission(
        id: u64,
        request_id: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        let mut draft = Self::user_text(request_id, text);
        draft.input.flow_id = Some(id);
        draft
    }
}
