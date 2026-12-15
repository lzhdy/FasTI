//! 内核对外的稳定插口：模型、工具、压缩、等待、轮末裁决。
//! 真实 API、子进程 / WASM 插件、磁盘存储都只是这些插口的不同实现。

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::ledger::Ledger;
use crate::types::{
    AssistantReply, CancelSource, ModelError, ModelRequest, ToolCall, ToolOutput, ToolSpec,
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

    pub fn has(&self, name: &str) -> bool {
        self.tools.contains_key(name)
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
        let ran =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tool.run(&call.arguments)));

        match ran {
            Ok(Ok(output)) => output,
            Ok(Err(message)) => ToolOutput::error(message),
            Err(_) => ToolOutput::error(format!("工具 {} 内部异常，未得到结果", call.name)),
        }
    }
}

/// 工具执行前后的统一钩子（对应 pi 的 beforeToolCall / afterToolCall）。
/// 这是循环编排的一部分；权限、审计、改写结果都挂这里，工具后端本身不感知。
pub trait ToolHook {
    /// 真正执行前调用。返回 `Err(output)` 表示拦截：不启动工具，直接把该结果回灌。
    fn before(&mut self, call: &ToolCall) -> Result<(), ToolOutput> {
        let _ = call;
        Ok(())
    }

    /// 执行（或被拦截得到结果）后调用，可改写最终回灌内容、错误标记与终止标记。
    fn after(&mut self, call: &ToolCall, output: ToolOutput) -> ToolOutput {
        let _ = call;
        output
    }
}

/// 默认空钩子：不拦截、不改写。
pub struct NoHook;

impl ToolHook for NoHook {}

/// 步前准入：一批已认领、尚未入账的用户输入在进入模型前接受检查。
/// 返回 `Err(reason)` 表示拒绝本步：输入退回队列，本轮以 `Blocked` 结束，不调用模型。
pub trait Admission {
    fn check(&mut self, inputs: &[String]) -> Result<(), String> {
        let _ = inputs;
        Ok(())
    }
}

/// 默认准入：全部放行。
pub struct AllowAll;

impl Admission for AllowAll {}

/// 模型网关：一次请求换一次回复；传输 / 限流错误以 ModelError 返回。
pub trait Model {
    fn complete(&self, request: &ModelRequest) -> Result<AssistantReply, ModelError>;
}

/// 压缩策略：正常在步前决定是否落压缩检查点；上下文超长时可被强制触发一次反应式压缩。
pub trait Compactor {
    /// 步前主动压缩（如达到阈值）。
    fn maybe_compact(&self, ledger: &Ledger) -> Option<(u64, String)>;

    /// 模型返回“上下文过长”后的反应式压缩。返回新检查点则内核用更小上下文重试一次；
    /// 默认不支持，直接把超长错误结束本轮。
    fn compact_on_overflow(&self, _ledger: &Ledger) -> Option<(u64, String)> {
        None
    }
}

pub struct NoCompaction;

impl Compactor for NoCompaction {
    fn maybe_compact(&self, _ledger: &Ledger) -> Option<(u64, String)> {
        None
    }
}

/// 协作式取消信号。内核在步边界、重试前和退避等待中检查它。
/// 注意：已经在飞行中的同步模型调用 / 工具不会被它强杀，只能等其返回；
/// 请求级即时中断要等接入层改成可取消的异步流，工具超时归插件隔离（问题 002）。
#[derive(Clone)]
pub struct CancelToken {
    /// `u8::MAX` 表示未取消；其余取值的数值与 [`CancelSource`] 对应。
    state: Arc<AtomicU8>,
}

const NOT_CANCELLED: u8 = u8::MAX;

impl Default for CancelToken {
    fn default() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(NOT_CANCELLED)),
        }
    }
}

impl CancelToken {
    /// 以“用户停止”为来源取消。
    pub fn cancel(&self) {
        self.cancel_by(CancelSource::User);
    }

    /// 以指定来源取消（父任务 / 宿主销毁 / 钩子）。
    pub fn cancel_by(&self, source: CancelSource) {
        self.state.store(source as u8, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::SeqCst) != NOT_CANCELLED
    }

    /// 取消来源；尚未取消时为 `None`。
    pub fn source(&self) -> Option<CancelSource> {
        match self.state.load(Ordering::SeqCst) {
            NOT_CANCELLED => None,
            0 => Some(CancelSource::User),
            1 => Some(CancelSource::Parent),
            2 => Some(CancelSource::Disposed),
            _ => Some(CancelSource::Hook),
        }
    }
}

/// 等待口：睡满返回 `true`；等待期间被取消返回 `false`。
pub trait Sleeper {
    fn sleep(&self, duration: Duration, cancel: &CancelToken) -> bool;
}

pub struct StdSleeper;

impl StdSleeper {
    /// 分片睡眠的粒度：取消信号最迟在这个间隔内被看到。
    const STEP: Duration = Duration::from_millis(25);
}

impl Sleeper for StdSleeper {
    fn sleep(&self, duration: Duration, cancel: &CancelToken) -> bool {
        let mut remaining = duration;
        while remaining > Duration::ZERO {
            if cancel.is_cancelled() {
                return false;
            }
            let step = Self::STEP.min(remaining);
            std::thread::sleep(step);
            remaining = remaining.saturating_sub(step);
        }
        !cancel.is_cancelled()
    }
}

pub struct NoSleep;

impl Sleeper for NoSleep {
    fn sleep(&self, _duration: Duration, cancel: &CancelToken) -> bool {
        !cancel.is_cancelled()
    }
}

/// 轮末裁决（仅在模型这一次没有调用工具时询问）。
///
/// 继续的真实来源是“有东西要给模型”：注入下一步消息，或一次性的裸续步。
/// 工具结果、队列插队会自然驱动下一步，不经过这里。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decision {
    /// 作为下一步插队消息注入的上下文（对应 DSH additionalContexts / steering）。
    pub inject_steps: Vec<String>,
    /// 不新增用户消息、仅凭已有上下文再走一步；内核保证每个 turn 最多兑现一次，
    /// 避免无状态判官每步都要求继续而无限空转。
    pub continue_once: bool,
}

impl Decision {
    /// 停止本轮（默认）。
    pub fn stop() -> Self {
        Self::default()
    }

    /// 注入若干下一步消息并继续。
    pub fn inject(steps: Vec<String>) -> Self {
        Self {
            inject_steps: steps,
            continue_once: false,
        }
    }

    /// 仅凭已有上下文再续一步（每轮一次）。
    pub fn continue_once() -> Self {
        Self {
            inject_steps: Vec::new(),
            continue_once: true,
        }
    }
}

pub trait Decider {
    /// 模型没有调用工具时的轮末裁决：默认停止；可注入下一步上下文或要求一次性续步。
    fn decide(&self, last: &AssistantReply) -> Decision;
}

pub struct DefaultDecider;

impl Decider for DefaultDecider {
    fn decide(&self, _last: &AssistantReply) -> Decision {
        Decision::default()
    }
}
