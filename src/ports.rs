//! 内核对外的稳定插口：模型、工具、压缩、等待、轮末裁决。
//! 真实 API、子进程 / WASM 插件、磁盘存储都只是这些插口的不同实现。

use std::collections::BTreeMap;
use std::time::Duration;

use crate::ledger::Ledger;
use crate::types::{
    AssistantReply, ModelError, ModelRequest, ToolCall, ToolOutput, ToolSpec,
};

/// 一个工具。参数与结果都是 JSON 字符串；Err 会被内核转成错误工具结果。
pub trait Tool {
    fn name(&self) -> &str;
    fn description(&self) -> &str {
        ""
    }
    fn json_schema(&self) -> &str {
        "{}"
    }
    fn run(&self, arguments: &str) -> Result<ToolOutput, String>;
}

/// 工具注册表：按模型给出的名字查找并执行，未知工具 / 抛错都不炸循环。
#[derive(Default)]
pub struct Registry {
    tools: BTreeMap<String, Box<dyn Tool>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, tool: Box<dyn Tool>) -> &mut Self {
        self.tools.insert(tool.name().to_string(), tool);
        self
    }

    pub fn specs(&self) -> Vec<ToolSpec> {
        self.tools
            .values()
            .map(|t| ToolSpec {
                name: t.name().to_string(),
                description: t.description().to_string(),
                json_schema: t.json_schema().to_string(),
            })
            .collect()
    }

    pub fn execute(&self, call: &ToolCall) -> ToolOutput {
        let Some(tool) = self.tools.get(&call.name) else {
            return ToolOutput::error(format!("未知工具：{}", call.name));
        };

        // 工具 panic 也转成错误结果，而不是让整个进程崩掉。
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tool.run(&call.arguments)
        }));

        match ran {
            Ok(Ok(output)) => output,
            Ok(Err(message)) => ToolOutput::error(message),
            Err(_) => ToolOutput::error(format!("工具 {} 内部异常，未得到结果", call.name)),
        }
    }
}

/// 模型网关：一次请求换一次回复；传输 / 限流错误以 ModelError 返回。
pub trait Model {
    fn complete(&self, request: &ModelRequest) -> Result<AssistantReply, ModelError>;
}

/// 压缩策略：在任务轮开始前决定是否落一个压缩检查点。默认不压缩。
pub trait Compactor {
    fn maybe_compact(&self, ledger: &Ledger) -> Option<(u64, String)>;
}

pub struct NoCompaction;

impl Compactor for NoCompaction {
    fn maybe_compact(&self, _ledger: &Ledger) -> Option<(u64, String)> {
        None
    }
}

/// 等待口：生产用真实 sleep，测试用空实现避免拖慢用例。
pub trait Sleeper {
    fn sleep(&self, duration: Duration);
}

pub struct StdSleeper;

impl Sleeper for StdSleeper {
    fn sleep(&self, duration: Duration) {
        std::thread::sleep(duration);
    }
}

pub struct NoSleep;

impl Sleeper for NoSleep {
    fn sleep(&self, _duration: Duration) {}
}

/// 轮末裁决。默认规则由内核给出（有工具调用 / 有插队就继续）；
/// 实现它可在“模型没调工具”时要求继续或注入下一步上下文（对应 pi 的续停判官）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decision {
    pub inject_steps: Vec<String>,
    pub force_continue: bool,
}

pub trait Decider {
    /// 模型没有调用工具时的轮末裁决：默认返回空决策即停止；
    /// 可要求继续，或注入下一步消息（对应 pi 的续停判官）。
    fn decide(&self, last: &AssistantReply) -> Decision;
}

pub struct DefaultDecider;

impl Decider for DefaultDecider {
    fn decide(&self, _last: &AssistantReply) -> Decision {
        Decision::default()
    }
}
