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

/// 输入来源（问题 007）。语音 / 定时 / 主动搭话等外层触发在提交时标明，
/// 与用户手输区分；当前内核只存取，不改变循环顺序。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputSource {
    /// 界面文本 / 键盘输入。
    UserText,
    /// 语音转写后提交。
    Voice,
    /// 定时提醒 / 例行程序触发。
    Scheduled,
    /// 主动搭话产生。
    Proactive,
    /// 系统注入（运行时上下文、钩子说明等非用户原话）。
    System,
}

impl InputSource {
    /// HTTP / 任务输入共用的线格式；持久化枚举本身仍由 Serde 表示。
    pub fn parse_wire(value: &str) -> Result<Self, String> {
        Ok(match value {
            "user_text" => Self::UserText,
            "voice" => Self::Voice,
            "scheduled" => Self::Scheduled,
            "proactive" => Self::Proactive,
            "system" => Self::System,
            other => return Err(format!("未知 source：{other}")),
        })
    }
}

/// 输入的目标角色（问题 007）：默认当前角色、指定某角色，或全体广播。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Audience {
    /// 未指定定向，交给当前 / 默认会话。
    Default,
    /// 定向到某个角色 id（名字定向）。
    Persona(String),
    /// 全体广播。
    All,
}

impl Audience {
    /// 字符串形式只接受 default / all；角色定向由 [`Self::persona`] 构造。
    pub fn parse_wire_flag(value: &str) -> Result<Self, String> {
        Ok(match value {
            "default" => Self::Default,
            "all" => Self::All,
            other => return Err(format!("未知 audience：{other}")),
        })
    }

    pub fn persona(value: &str) -> Result<Self, String> {
        if value.trim().is_empty() {
            return Err("audience.persona 不能为空".to_string());
        }
        if value.contains('\0') {
            return Err("audience.persona 不能包含 NUL".to_string());
        }
        Ok(Self::Persona(value.to_string()))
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
    pub source: InputSource,
    pub audience: Audience,
}

impl NewSubmission {
    /// 一条默认用户文本：follow-up 队列、文本来源、默认定向。
    pub fn user_text(request_id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            request_id: request_id.into(),
            input: UserInput::text(text),
            mode: QueueMode::FollowUp,
            source: InputSource::UserText,
            audience: Audience::Default,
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
