//! Shared single-call execution. Callers own scheduling, session writes and model feedback.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

pub use crate::contracts::{ExecutionEvent, ToolIdentity};
use crate::contracts::{
    HookRequest, Runtime, Tool, ToolCall, ToolCtx, ToolExecutionEnd, ToolOutput, ToolOutputLimits,
    ToolRunner,
};
use crate::ports::{InProcessRunner, NoHook, ToolHook};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStage {
    Resolution,
    Validation,
    BeforeHook,
    Execution,
    AfterHook,
    Result,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStatus {
    Ok,
    Error,
    Skipped,
    Unknown,
}

impl ToolIdentity {
    pub(crate) fn new(call: &ToolCall, tool: Option<&dyn Tool>, parent: Option<&str>) -> Self {
        Self {
            call_id: call.id.clone(),
            parent_call_id: parent.map(str::to_owned),
            tool: call.name.clone(),
            version: tool.and_then(Tool::version),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolFailure {
    pub stage: ToolStage,
    pub code: &'static str,
    pub message: String,
    /// Names only. Never echo arbitrary payloads such as file contents or secrets.
    pub parameters: Vec<String>,
    pub outcome_unknown: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolResult {
    #[serde(flatten)]
    pub identity: ToolIdentity,
    pub status: ToolStatus,
    pub data: Option<serde_json::Value>,
    pub error: Option<ToolFailure>,
    #[serde(skip)]
    pub output: ToolOutput,
}

impl ToolResult {
    pub(crate) fn failed(
        identity: ToolIdentity,
        call: &ToolCall,
        stage: ToolStage,
        code: &'static str,
        status: ToolStatus,
        output: ToolOutput,
    ) -> Self {
        let parameters = serde_json::from_str::<serde_json::Value>(&call.arguments)
            .ok()
            .and_then(|v| {
                v.as_object().map(|obj| {
                    obj.keys()
                        .take(32)
                        .map(|key| key.chars().take(96).collect())
                        .collect()
                })
            })
            .unwrap_or_default();
        let error = ToolFailure {
            stage,
            code,
            message: output.content.clone(),
            parameters,
            outcome_unknown: status == ToolStatus::Unknown,
        };
        let mut output = output;
        output.is_error = true;
        Self {
            identity,
            status,
            data: None,
            error: Some(error),
            output,
        }
    }

    pub(crate) fn bounded_model_content(&self, limits: ToolOutputLimits) -> String {
        let mut result = self.clone();
        if let Some(error) = &mut result.error {
            error.message = crate::ports::bound_tool_output(&error.message, limits);
        }
        if let Some(data) = &result.data {
            let text = data
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| data.to_string());
            let bounded = crate::ports::bound_tool_output(&text, limits);
            if bounded != text {
                result.data = Some(serde_json::Value::String(bounded));
            }
        }
        result.model_content()
    }

    /// The common envelope for model feedback, with the tool payload in data.
    pub fn model_content(&self) -> String {
        serde_json::to_string(self).expect("tool result serializes")
    }
}

pub(crate) fn prepare(
    tool: Option<&dyn Tool>,
    identity: &ToolIdentity,
    call: &ToolCall,
    ctx: &ToolCtx,
    truncated: bool,
    hook: &mut dyn ToolHook,
) -> Result<(), Box<ToolResult>> {
    let skip = |stage, code, message: String| {
        Box::new(ToolResult::failed(
            identity.clone(),
            call,
            stage,
            code,
            ToolStatus::Skipped,
            ToolOutput::error(message),
        ))
    };
    if truncated {
        return Err(skip(
            ToolStage::Validation,
            "truncated_arguments",
            "输出被长度截断，参数不完整，该调用未执行".into(),
        ));
    }
    if ctx.is_cancelled() {
        return Err(skip(
            ToolStage::BeforeHook,
            "cancelled",
            "操作已取消，该工具调用未执行".into(),
        ));
    }
    let tool = tool
        .filter(|tool| tool.name() == call.name)
        .ok_or_else(|| {
            skip(
                ToolStage::Resolution,
                "unknown_tool",
                format!("未知工具：{}，或宿主未授权", call.name),
            )
        })?;
    tool.validate_arguments(&call.arguments, ctx)
        .map_err(|message| {
            let mut result = skip(ToolStage::Validation, "invalid_arguments", message);
            if let Ok(schema) = serde_json::from_str::<serde_json::Value>(tool.json_schema()) {
                if let Some(required) = schema.get("required").and_then(serde_json::Value::as_array)
                {
                    let fields = &mut result
                        .error
                        .as_mut()
                        .expect("validation failure")
                        .parameters;
                    for name in required.iter().filter_map(serde_json::Value::as_str) {
                        let name: String = name.chars().take(96).collect();
                        if fields.len() >= 32 {
                            break;
                        }
                        if !fields.contains(&name) {
                            fields.push(name);
                        }
                    }
                }
            }
            result
        })?;
    hook.before(call).map_err(|output| {
        Box::new(ToolResult::failed(
            identity.clone(),
            call,
            ToolStage::BeforeHook,
            "before_hook_rejected",
            ToolStatus::Skipped,
            output,
        ))
    })
}

struct ForwardHook(Arc<dyn Fn(HookRequest) + Send + Sync>);

impl ToolHook for ForwardHook {
    fn before(&mut self, call: &ToolCall) -> Result<(), ToolOutput> {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        (self.0)(HookRequest::Before(call.clone(), tx));
        rx.recv()
            .unwrap_or_else(|_| Err(ToolOutput::error("工具前置钩子已断开")))
    }

    fn after(&mut self, call: &ToolCall, output: ToolOutput) -> ToolOutput {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        (self.0)(HookRequest::After(call.clone(), output, tx));
        rx.recv()
            .unwrap_or_else(|_| ToolOutput::error("工具后置钩子已断开"))
    }
}

/// Execute a previously prepared call. Observations describe the runner, before
/// any changes to the output by the application's after hook.
pub(crate) fn execute(
    tool: &dyn Tool,
    call: &ToolCall,
    ctx: &ToolCtx,
    identity: ToolIdentity,
    runner: &dyn ToolRunner,
    observe: &dyn Fn(ExecutionEvent),
) -> ToolResult {
    observe(ExecutionEvent::Started(identity.clone()));
    let start = Instant::now();
    let raw = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runner.execute_report(tool, call, ctx)
    }));
    let (output, unknown) =
        raw.unwrap_or_else(|_| (ToolOutput::error("工具执行器异常，未得到结果"), true));
    let unknown = unknown || tool.outcome_unknown(&output);
    let error_message = (output.is_error || unknown).then(|| tool.failure_message(&output));
    observe(ExecutionEvent::Ended(
        identity.clone(),
        ToolExecutionEnd {
            duration_ms: start.elapsed().as_millis() as u64,
            is_error: output.is_error || unknown,
            terminate: output.terminate,
            output_bytes: output.content.len(),
            context_bytes: output.context.as_ref().map_or(0, String::len),
            error: error_message.clone(),
            outcome_unknown: unknown,
        },
    ));
    if unknown || output.is_error {
        let (status, code) = if unknown {
            (ToolStatus::Unknown, "outcome_unknown")
        } else {
            (ToolStatus::Error, "execution_failed")
        };
        let data = tool.result_data(&output);
        let mut result =
            ToolResult::failed(identity, call, ToolStage::Execution, code, status, output);
        result.data = data;
        result.error.as_mut().unwrap().message = error_message.unwrap();
        result
    } else {
        ToolResult {
            identity,
            status: ToolStatus::Ok,
            data: tool
                .result_data(&output)
                .or_else(|| Some(serde_json::Value::String(output.content.clone()))),
            error: None,
            output,
        }
    }
}

pub(crate) fn finish(
    call: &ToolCall,
    mut result: ToolResult,
    hook: &mut dyn ToolHook,
) -> ToolResult {
    let content = result.output.content.clone();
    let mut output = hook.after(call, result.output);
    if result.error.is_some() {
        output.is_error = true;
    } else if output.is_error {
        let mut failed = ToolResult::failed(
            result.identity,
            call,
            ToolStage::AfterHook,
            "after_hook_failed",
            ToolStatus::Error,
            output,
        );
        failed.data = result.data;
        return failed;
    } else if content != output.content {
        result.data = Some(serde_json::Value::String(output.content.clone()));
    }
    result.output = output;
    result
}

impl ToolCtx {
    /// Execute a child tool from the caller's authorized snapshot. Children share
    /// cancellation and use the same runner, hooks and observation sink as the parent.
    pub fn invoke(
        &self,
        name: &str,
        tool: Option<&dyn Tool>,
        arguments: String,
        deadline: Option<Instant>,
    ) -> ToolResult {
        let (call, child, identity) = self.child_call(name, tool, arguments, deadline);
        if let Some(runtime) = &self.runtime {
            let mut hook = ForwardHook(runtime.hook.clone());
            invoke(
                tool,
                &call,
                &child,
                identity,
                runtime.runner.as_ref(),
                &mut hook,
                runtime.observe.as_ref(),
            )
        } else {
            invoke(
                tool,
                &call,
                &child,
                identity,
                &InProcessRunner,
                &mut NoHook,
                &|_| {},
            )
        }
    }

    #[cfg(feature = "codemode")]
    pub(crate) fn reject_child(
        &self,
        name: &str,
        tool: Option<&dyn Tool>,
        message: String,
    ) -> ToolResult {
        let (call, _, identity) = self.child_call(name, tool, String::new(), None);
        if let Some(runtime) = &self.runtime {
            (runtime.observe)(ExecutionEvent::Skipped(
                identity.clone(),
                "invalid_arguments",
            ));
        }
        ToolResult::failed(
            identity,
            &call,
            ToolStage::Validation,
            "invalid_arguments",
            ToolStatus::Skipped,
            ToolOutput::error(message),
        )
    }

    fn child_call(
        &self,
        name: &str,
        tool: Option<&dyn Tool>,
        arguments: String,
        deadline: Option<Instant>,
    ) -> (ToolCall, ToolCtx, ToolIdentity) {
        let index = self.child_sequence.fetch_add(1, Ordering::Relaxed);
        let call = ToolCall {
            id: format!("{}:internal:{index}", self.call_id()),
            name: name.into(),
            arguments,
            thought_signature: None,
        };
        let identity = ToolIdentity::new(&call, tool, Some(self.call_id()));
        let mut ctx = self.clone();
        ctx.call_id.clone_from(&call.id);
        ctx.child_sequence = Arc::new(AtomicUsize::new(0));
        ctx.deadline = self.deadline.into_iter().chain(deadline).min();
        (call, ctx, identity)
    }

    #[cfg(feature = "codemode")]
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn remaining_time(&self) -> Option<Duration> {
        self.deadline
            .map(|time| time.saturating_duration_since(Instant::now()))
    }
}

/// Shared synchronous entry point for callers that already own their hook and
/// runner. The resolved tool comes from the caller's authorized registry. The
/// observer runs on the caller thread for skipped calls and on the worker for execution.
pub fn invoke_tool(
    tool: Option<&dyn Tool>,
    call: &ToolCall,
    ctx: &ToolCtx,
    runner: Arc<dyn ToolRunner>,
    hook: &mut dyn ToolHook,
    observe: Arc<dyn Fn(ExecutionEvent) + Send + Sync>,
) -> ToolResult {
    let identity = ToolIdentity::new(call, tool, None);
    if let Err(result) = prepare(tool, &identity, call, ctx, false, hook) {
        observe(ExecutionEvent::Skipped(
            identity,
            result.error.as_ref().unwrap().code,
        ));
        return *result;
    }
    let tool = tool.expect("prepared tool");
    let (tx, rx) = std::sync::mpsc::channel();
    let mut ctx = ctx.clone();
    ctx.call_id.clone_from(&call.id);
    ctx.child_sequence = Default::default();
    ctx.runtime = Some(Runtime {
        runner: runner.clone(),
        hook: Arc::new(move |request| {
            let _ = tx.send(request);
        }),
        observe: observe.clone(),
    });
    let result = std::thread::scope(|scope| {
        let worker = scope.spawn(move || {
            execute(
                tool,
                call,
                &ctx,
                identity,
                runner.as_ref(),
                observe.as_ref(),
            )
        });
        for request in rx {
            request.respond(hook);
        }
        worker.join().expect("tool panics are caught by execute")
    });
    finish(call, result, hook)
}

impl HookRequest {
    pub(crate) fn respond(self, hook: &mut dyn ToolHook) {
        match self {
            Self::Before(call, reply) => {
                let _ = reply.send(hook.before(&call));
            }
            Self::After(call, output, reply) => {
                let _ = reply.send(hook.after(&call, output));
            }
        }
    }
}

fn invoke(
    tool: Option<&dyn Tool>,
    call: &ToolCall,
    ctx: &ToolCtx,
    identity: ToolIdentity,
    runner: &dyn ToolRunner,
    hook: &mut dyn ToolHook,
    observe: &dyn Fn(ExecutionEvent),
) -> ToolResult {
    match prepare(tool, &identity, call, ctx, false, hook) {
        Ok(()) if ctx.remaining_time().is_some_and(|left| left.is_zero()) => {
            observe(ExecutionEvent::Skipped(
                identity.clone(),
                "deadline_exceeded",
            ));
            ToolResult::failed(
                identity,
                call,
                ToolStage::Execution,
                "deadline_exceeded",
                ToolStatus::Skipped,
                ToolOutput::error("执行预算已用尽，该工具调用未执行"),
            )
        }
        Ok(()) => finish(
            call,
            execute(
                tool.expect("prepared tool"),
                call,
                ctx,
                identity,
                runner,
                observe,
            ),
            hook,
        ),
        Err(result) => {
            observe(ExecutionEvent::Skipped(
                identity,
                result.error.as_ref().expect("prepare failure").code,
            ));
            *result
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::CancelToken;
    use std::rc::Rc;
    use std::{cell::RefCell, sync::Mutex};

    struct Child;
    impl Tool for Child {
        fn name(&self) -> &str {
            "child"
        }
        fn run(&self, _: &str, _: &ToolCtx) -> Result<ToolOutput, String> {
            Ok(ToolOutput::ok("finished"))
        }
    }
    struct Parent;
    impl Tool for Parent {
        fn name(&self) -> &str {
            "parent"
        }
        fn run(&self, _: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
            let child = ctx.invoke("child", Some(&Child), "{}".into(), None);
            assert_eq!(child.identity.parent_call_id.as_deref(), Some("outer"));
            Ok(child.output)
        }
    }

    #[test]
    fn standalone_caller_propagates_the_hook_and_child_observation() {
        struct Hooks(Rc<RefCell<Vec<String>>>);
        impl ToolHook for Hooks {
            fn before(&mut self, call: &ToolCall) -> Result<(), ToolOutput> {
                self.0.borrow_mut().push(format!("{}:before", call.id));
                Ok(())
            }
            fn after(&mut self, call: &ToolCall, output: ToolOutput) -> ToolOutput {
                self.0.borrow_mut().push(format!("{}:after", call.id));
                output
            }
        }
        let calls = Rc::new(RefCell::new(Vec::new()));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let events = observed.clone();
        let call = ToolCall {
            id: "outer".into(),
            name: "parent".into(),
            arguments: "{}".into(),
            thought_signature: None,
        };
        let result = invoke_tool(
            Some(&Parent),
            &call,
            &ToolCtx::new("outer".into(), CancelToken::default(), Arc::new(|_| {})),
            Arc::new(InProcessRunner),
            &mut Hooks(calls.clone()),
            Arc::new(move |event| events.lock().unwrap().push(event)),
        );
        assert_eq!(result.status, ToolStatus::Ok);
        assert_eq!(result.data.unwrap(), "finished");
        assert_eq!(
            *calls.borrow(),
            [
                "outer:before",
                "outer:internal:0:before",
                "outer:internal:0:after",
                "outer:after"
            ]
        );
        let events = observed.lock().unwrap();
        assert!(matches!(&events[..], [
            ExecutionEvent::Started(parent), ExecutionEvent::Started(child),
            ExecutionEvent::Ended(ended_child,_), ExecutionEvent::Ended(ended_parent,_)
        ] if &child.call_id=="outer:internal:0" && child==ended_child && parent==ended_parent));
    }
}
