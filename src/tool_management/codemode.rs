//! Read-only composition over a single authorized registry snapshot.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use crate::tool_execution::{ToolFailure, ToolResult, ToolStage, ToolStatus};
use crate::{Tool, ToolCtx, ToolExecutionMode, ToolOutput};
use rquickjs::{function::MutFn, Ctx, Exception, Function, Value as JsValue};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::quickjs::{eval_source, js_error, model_output, output_json, with_context, Budget};
use super::Revision;

const MAX_CALLS: usize = 8;
const MAX_INPUT: usize = 16 * 1024;

#[derive(Clone, Copy)]
pub struct DataLimits {
    pub per_value_bytes: usize,
    pub total_bytes: usize,
}

impl Default for DataLimits {
    fn default() -> Self {
        Self {
            per_value_bytes: 128 * 1024,
            total_bytes: 512 * 1024,
        }
    }
}

struct DataBudget {
    limits: DataLimits,
    used: usize,
}

impl DataBudget {
    fn charge(&mut self, kind: &str, bytes: usize) -> Result<(), String> {
        if bytes > self.limits.per_value_bytes {
            return Err(format!(
                "CodeMode 内部{kind}为 {bytes} 字节，超过单项预算 {} 字节",
                self.limits.per_value_bytes
            ));
        }
        if bytes > self.limits.total_bytes - self.used {
            return Err(format!(
                "CodeMode 内部{kind}超过累计预算 {} 字节（已用 {} 字节，本次 {bytes} 字节）",
                self.limits.total_bytes, self.used
            ));
        }
        self.used += bytes;
        Ok(())
    }
}

pub(super) struct Codemode {
    tools: Arc<BTreeMap<String, Target>>,
    limits: DataLimits,
    description: String,
}

enum Target {
    ReadFile(Arc<dyn Tool>),
    Compute(Revision),
}

impl Target {
    fn tool(&self) -> &dyn Tool {
        match self {
            Target::ReadFile(tool) => tool.as_ref(),
            Target::Compute(revision) => revision,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Script {
    script: String,
}

#[derive(Serialize)]
struct Call {
    #[serde(flatten)]
    result: ToolResult,
    #[serde(skip_serializing_if = "Option::is_none")]
    transfer_error: Option<ToolFailure>,
}

impl Codemode {
    pub(super) fn new<'a>(
        read: Option<Arc<dyn Tool>>,
        published: impl IntoIterator<Item = (&'a String, &'a Revision)>,
        limits: DataLimits,
    ) -> Self {
        // Only the host's own read_file and published QuickJS revisions can enter this registry.
        let mut tools = BTreeMap::new();
        if let Some(read) = read {
            tools.insert("read_file".into(), Target::ReadFile(read));
        }
        for (name, revision) in published {
            if revision.definition.executor == "quickjs"
                && !matches!(
                    name.as_str(),
                    "read_file" | "write_file" | "edit_file" | "shell" | "codemode"
                )
            {
                tools.insert(name.clone(), Target::Compute(revision.clone()));
            }
        }
        Self {
            tools: Arc::new(tools),
            limits,
            description: format!("script 是同步 QuickJS 函数体，使用 return 返回 JSON 值。运行环境不是 Python 或 Node.js，不支持 require/import。callTool(真实工具名, 参数对象) 只允许调用宿主已授权的 read_file（返回文本）和当前已发布的 QuickJS 计算工具（返回 JSON 值）。示例：const data = JSON.parse(callTool('read_file', {{path:'data.json'}})); return data; 每个脚本最多调用 8 次工具，共用 200 ms 执行预算和取消信号。每个运行时限制为 8 MiB 堆和 256 KiB 栈。外部参数上限 16 KiB，脚本最终结果上限 4 KiB。内部工具参数、读取文本和计算结果每项最多 {} 字节，每个脚本累计最多 {} 字节。result 是脚本返回值，calls 依次记录内部调用身份、版本、执行状态和结构化错误。组合失败时检查 calls，避免重做已完成的操作。", limits.per_value_bytes, limits.total_bytes),
        }
    }
}

impl Tool for Codemode {
    fn name(&self) -> &str {
        "codemode"
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{"script":{"type":"string","minLength":1,"description":"同步 QuickJS 函数体，用 return 返回 JSON 值。用 callTool(真实工具名, 参数对象) 调用工具，无需加载模块。"}},"required":["script"],"additionalProperties":false}"#
    }

    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        Some(ToolExecutionMode::Sequential)
    }

    fn validate_arguments(&self, arguments: &str, _: &ToolCtx) -> Result<(), String> {
        script_arguments(arguments).map(|_| ())
    }

    fn failure_message(&self, output: &ToolOutput) -> String {
        self.result_data(output)
            .and_then(|data| data["error"].as_str().map(str::to_owned))
            .unwrap_or_else(|| output.content.clone())
    }

    fn result_data(&self, output: &ToolOutput) -> Option<serde_json::Value> {
        serde_json::from_str(&output.content).ok()
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let args = script_arguments(arguments)?;
        let calls = Rc::new(RefCell::new(Vec::new()));
        let budget = Budget::new(Some(ctx.clone()));
        let result = with_context(&budget, |js| {
            bind_tools(
                &js,
                self.tools.clone(),
                calls.clone(),
                budget.clone(),
                ctx.clone(),
                self.limits,
            )
            .map_err(|e| format!("初始化 callTool 失败：{}", js_error(&js, e)))?;
            let program = format!("(function () {{{}\n}})()", args.script);
            let output = eval_source::<JsValue>(&js, "codemode.js", &program)
                .map_err(|e| format!("脚本执行失败：{}", js_error(&js, e)))?;
            model_output(output_json(&js, output)?)
        });
        // The outer ToolResult carries the ordered trace on both success and failure.
        let calls = calls.borrow();
        Ok(match result {
            Ok(result) if calls.iter().any(|call: &Call| call.result.status != ToolStatus::Ok || call.transfer_error.is_some()) =>
                ToolOutput::error(json!({"result": result, "error": "部分内部调用失败，请查看 calls", "calls": *calls}).to_string()),
            Ok(result) => ToolOutput::ok(json!({"result": result, "calls": *calls}).to_string()),
            Err(error) => ToolOutput::error(json!({"error": error, "calls": *calls}).to_string()),
        })
    }
}

fn script_arguments(arguments: &str) -> Result<Script, String> {
    if arguments.len() > MAX_INPUT {
        return Err("codemode 参数超过 16 KiB".into());
    }
    let args: Script = serde_json::from_str(arguments).map_err(|e| format!("脚本参数无效：{e}"))?;
    if args.script.is_empty() || args.script.len() > MAX_INPUT {
        return Err("脚本须为 1–16384 字节".into());
    }
    Ok(args)
}

fn bind_tools<'js>(
    js: &Ctx<'js>,
    tools: Arc<BTreeMap<String, Target>>,
    calls: Rc<RefCell<Vec<Call>>>,
    budget: Budget,
    outer: ToolCtx,
    limits: DataLimits,
) -> rquickjs::Result<()> {
    let mut data = DataBudget { limits, used: 0 };
    // A mutable callback rejects re-entry, including from an argument's toJSON method.
    let invoke = MutFn::new(move |js: Ctx<'js>, name: String, args: JsValue<'js>| {
        budget
            .check()
            .map_err(|e| Exception::throw_message(&js, &e))?;
        if calls.borrow().len() >= MAX_CALLS {
            return Err(Exception::throw_message(&js, "每次脚本最多调用 8 个工具"));
        }
        let name: String = name.chars().take(65).collect();
        let target = tools.get(&name);
        let args = script_call_arguments(&js, args, &mut data);
        let index = calls.borrow().len();
        let mut result = match args {
            Ok(args) => outer.invoke(
                &name,
                target.map(Target::tool),
                args,
                Some(budget.deadline()),
            ),
            Err(error) => outer.reject_child(&name, target.map(Target::tool), error),
        };
        // The trace keeps outcome and diagnostics. Payloads take the internal
        // transfer path and may be much larger than the final model response.
        result.data = None;
        let payload = std::mem::take(&mut result.output.content);
        let error_bytes = result.error.as_ref().map(|error| error.message.len());
        let transfer = if let Some(error) = &mut result.error {
            if error.message.chars().count() > 300 {
                error.message = error.message.chars().take(300).chain(['…']).collect();
            }
            Err(error.message.clone())
        } else {
            match target {
                Some(Target::ReadFile(_)) => data
                    .charge("读取结果", payload.len())
                    .map_err(|e| format!("{e}，请分页读取"))
                    .and_then(|_| serde_json::to_string(&payload).map_err(|e| e.to_string())),
                Some(Target::Compute(_)) => data.charge("计算结果", payload.len()).map(|_| payload),
                None => unreachable!("unresolved call cannot succeed"),
            }
        };
        let status = match result.status {
            ToolStatus::Ok => "ok",
            ToolStatus::Error => "error",
            ToolStatus::Skipped if target.is_none() => "denied",
            ToolStatus::Skipped => "skipped",
            ToolStatus::Unknown => "unknown",
        };
        let mut fact = crate::contracts::ToolFact::new("codemode.internal_call", status)
            .data("index", index)
            .data("error_bytes", error_bytes)
            .data("call_id", result.identity.call_id.as_str())
            .data("parent_call_id", outer.call_id())
            .data("tool", name.as_str())
            .data("version", result.identity.version.clone());
        fact.error = result.error.as_ref().map(|error| error.message.clone());
        outer.report_fact(fact);
        let transfer = transfer.and_then(|payload| {
            budget.check()?;
            js.json_parse(payload)
                .map_err(|e| format!("工具结果无法传给脚本：{}", js_error(&js, e)))
        });
        let transfer_error = if result.status == ToolStatus::Ok {
            transfer.as_ref().err().map(|message| ToolFailure {
                stage: ToolStage::Result,
                code: "transfer_failed",
                message: message.clone(),
                parameters: Vec::new(),
                outcome_unknown: false,
            })
        } else {
            None
        };
        calls.borrow_mut().push(Call {
            result,
            transfer_error,
        });
        transfer.map_err(|e| Exception::throw_message(&js, &e))
    });
    js.globals()
        .set("callTool", Function::new(js.clone(), invoke)?)
}

fn script_call_arguments<'js>(
    js: &Ctx<'js>,
    args: JsValue<'js>,
    data: &mut DataBudget,
) -> Result<String, String> {
    let args = js
        .json_stringify(args)
        .map_err(|e| format!("工具参数序列化失败：{}", js_error(js, e)))?
        .ok_or("工具参数须为 JSON 对象")?
        .to_string()
        .map_err(|_| "工具参数须为 JSON 对象")?;
    if !args.starts_with('{') {
        return Err("工具参数须为 JSON 对象".into());
    }
    data.charge("工具参数", args.len())?;
    Ok(args)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_management::Executors;
    use crate::tool_management::QuickJs;
    use crate::CancelToken;
    use serde_json::Value;

    fn run(tool: &Codemode, script: &str, cancel: CancelToken, expect_error: bool) -> Value {
        let ctx = ToolCtx::new("test".into(), cancel, Arc::new(|_| {}));
        let output = tool
            .run(&json!({"script": script}).to_string(), &ctx)
            .unwrap();
        assert_eq!(output.is_error, expect_error, "{}", output.content);
        serde_json::from_str(&output.content).unwrap()
    }

    fn error(tool: &Codemode, script: &str, cancel: CancelToken) -> Value {
        run(tool, script, cancel, true)
    }

    #[cfg(feature = "file-tools")]
    #[test]
    fn reads_real_shell_source_but_returns_only_statistics() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let read = Arc::new(crate::tools::ReadFile::with_root(root).unwrap());
        let source = std::fs::read_to_string(root.join("src/shell.rs")).unwrap();
        assert!(source.len() > 4096);
        let tool = Codemode::new(Some(read.clone()), &BTreeMap::new(), DataLimits::default());
        let reply = run(
            &tool,
            r#"
            const text = callTool("read_file", {path:"src/shell.rs"});
            return {bytes: encodeURIComponent(text).replace(/%../g, "x").length,
                    lines: text.split("\n").length};
        "#,
            CancelToken::default(),
            false,
        );
        assert_eq!(
            reply["result"],
            json!({"bytes": source.len(), "lines": source.split('\n').count()})
        );
        assert_eq!(reply["calls"][0]["tool"], "read_file");
        assert_eq!(reply["calls"][0]["status"], "ok");
        let oversized = error(
            &tool,
            "return callTool('read_file', {path:'src/shell.rs'});",
            CancelToken::default(),
        );
        assert!(oversized["error"].as_str().unwrap().contains("4 KiB"));
        assert_eq!(oversized["calls"], reply["calls"]);

        let limited = Codemode::new(
            Some(read),
            &BTreeMap::new(),
            DataLimits {
                per_value_bytes: 4096,
                ..DataLimits::default()
            },
        );
        let denied = error(
            &limited,
            "return callTool('read_file', {path:'src/shell.rs'}).length;",
            CancelToken::default(),
        );
        let message = denied["error"].as_str().unwrap();
        assert!(
            message.contains("读取结果") && message.contains("单项预算 4096"),
            "{message}"
        );
        assert_eq!(denied["calls"][0]["status"], "ok");
        assert!(denied["calls"][0]["transfer_error"]["stage"] == "result");
    }

    fn echo() -> Revision {
        let mut executors = Executors::default();
        executors.register("quickjs", QuickJs);
        let definition = serde_json::from_value(json!({
            "name": "echo",
            "description": "测试内部数据传递",
            "input_schema": {"type":"object", "required":["text"]},
            "executor": "quickjs",
            "implementation": {"source": "({text, repeat = 1}) => text.repeat(repeat)"}
        }))
        .unwrap();
        Revision::assemble(definition, &executors).unwrap()
    }

    struct FailingReadTool;

    impl Tool for FailingReadTool {
        fn name(&self) -> &str {
            "read_file"
        }

        fn version(&self) -> Option<String> {
            Some("read-file-test-v7".into())
        }

        fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
            Err(format!("simulated read failure: {}", "x".repeat(5_000)))
        }
    }

    #[test]
    fn failed_internal_call_reports_identity_version_and_bounded_error() {
        let tool = Codemode::new(
            Some(Arc::new(FailingReadTool)),
            &BTreeMap::new(),
            DataLimits::default(),
        );
        let recorded = Arc::new(std::sync::Mutex::new(Vec::new()));
        let reporter = recorded.clone();
        let ctx = ToolCtx::new(
            "outer-call".into(),
            CancelToken::default(),
            Arc::new(|_| {}),
        )
        .with_fact_reporter(Arc::new(move |fact| {
            reporter.lock().unwrap().push(fact);
        }));
        let output = tool
            .run(
                &json!({"script": "return callTool('read_file', {path:'x'});"}).to_string(),
                &ctx,
            )
            .unwrap();
        assert!(output.is_error);

        let recorded = recorded.lock().unwrap();
        let fact = recorded
            .iter()
            .find(|fact| fact.kind == "codemode.internal_call")
            .expect("缺少内部调用事实");
        assert_eq!(fact.status, "error");
        assert_eq!(fact.data["call_id"], "outer-call:internal:0");
        assert_eq!(fact.data["parent_call_id"], "outer-call");
        assert_eq!(fact.data["version"], "read-file-test-v7");
        assert_eq!(fact.data["index"], 0);
        assert!(fact.data["error_bytes"].as_u64().unwrap() > 5_000);
        let error = fact.error.as_ref().expect("缺少安全错误摘要");
        assert!(error.chars().count() <= 301);
        assert!(error.starts_with("simulated read failure:"));
    }

    #[test]
    fn larger_arguments_and_results_are_only_allowed_inside_the_script() {
        let revision = echo();
        let ctx = ToolCtx::new("test".into(), CancelToken::default(), Arc::new(|_| {}));
        let external = revision.run(&json!({"text":"x".repeat(20000)}).to_string(), &ctx);
        assert!(external.err().unwrap().contains("16 KiB"));
        let external = revision.run(r#"{"text":"x","repeat":20000}"#, &ctx);
        assert!(external.err().unwrap().contains("4 KiB"));
        let tool = Codemode::new(
            None,
            &BTreeMap::from([("echo".into(), revision)]),
            DataLimits::default(),
        );
        let reply = run(
            &tool,
            r#"
            const text = callTool("echo", {text:"x".repeat(20000)});
            return callTool("echo", {text}).length;
        "#,
            CancelToken::default(),
            false,
        );
        assert_eq!(reply["result"], 20000);
        assert_eq!(reply["calls"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn meters_each_transfer_and_their_sum_per_script() {
        let tool = Codemode::new(
            None,
            &BTreeMap::from([("echo".into(), echo())]),
            DataLimits {
                per_value_bytes: 64,
                total_bytes: 100,
            },
        );
        for (script, detail) in [
            (
                "return callTool('echo', {text:'x'.repeat(64)});",
                "工具参数",
            ),
            (
                "return callTool('echo', {text:'x', repeat:64});",
                "计算结果",
            ),
        ] {
            let reply = error(&tool, script, CancelToken::default());
            let message = reply["error"].as_str().unwrap();
            assert!(
                message.contains(detail) && message.contains("单项预算 64"),
                "{message}"
            );
        }
        // Each invocation transfers 31 bytes of JSON arguments and 22 bytes of JSON result.
        let script = "callTool('echo', {text:'x'.repeat(20)});";
        let reply = error(&tool, &script.repeat(2), CancelToken::default());
        assert!(
            reply["error"].as_str().unwrap().contains("累计预算 100"),
            "{reply}"
        );
        assert_eq!(reply["calls"][0]["status"], "ok");
        assert_eq!(reply["calls"][1]["status"], "ok");
        assert!(reply["calls"][1]["transfer_error"]["stage"] == "result");
        let fresh = run(
            &tool,
            &format!("{script} return 1;"),
            CancelToken::default(),
            false,
        );
        assert_eq!(fresh["result"], 1);
    }

    #[test]
    fn nested_computation_shares_the_script_deadline_and_retains_its_record() {
        let mut executors = Executors::default();
        executors.register("quickjs", QuickJs);
        let definition = serde_json::from_value(json!({
            "name": "slow",
            "description": "测试执行预算",
            "input_schema": {"type": "object"},
            "executor": "quickjs",
            "implementation": {"source": "() => { while (true) {} }"}
        }))
        .unwrap();
        let revision = Revision::assemble(definition, &executors).unwrap();
        let tool = Codemode::new(
            None,
            &BTreeMap::from([("slow".into(), revision)]),
            DataLimits::default(),
        );
        let reply = error(
            &tool,
            "return callTool('slow', {});",
            CancelToken::default(),
        );
        assert!(
            reply["error"].as_str().unwrap().contains("200 ms"),
            "{reply}"
        );
        assert_eq!(reply["calls"][0]["status"], "error");
        assert_eq!(reply["calls"][0]["error"]["stage"], "execution");
    }

    #[test]
    fn cancellation_and_limits_apply_without_a_model() {
        let tool = Codemode::new(None, &BTreeMap::new(), DataLimits::default());
        let cancelled = CancelToken::default();
        cancelled.cancel();
        let stopped = error(&tool, "return callTool('read_file', {});", cancelled);
        assert!(stopped["error"].as_str().unwrap().contains("已取消"));
        assert_eq!(stopped["calls"], json!([]));

        let large = error(&tool, "return 'x'.repeat(4097);", CancelToken::default());
        assert!(large["error"].as_str().unwrap().contains("4 KiB"));

        let limited = error(
            &tool,
            r#"
            for (let i = 0; i < 8; i++) {
                try { callTool("missing", {}); } catch (_) {}
            }
            return callTool("missing", {});
        "#,
            CancelToken::default(),
        );
        assert!(limited["error"].as_str().unwrap().contains("最多调用 8"));
        assert_eq!(limited["calls"].as_array().unwrap().len(), 8);
    }

    #[test]
    fn node_environment_mistake_reports_reference_error_with_guidance() {
        let tool = Codemode::new(None, &BTreeMap::new(), DataLimits::default());
        let reply = error(
            &tool,
            "const ready = true;\nreturn require('fs');",
            CancelToken::default(),
        );
        let message = reply["error"].as_str().unwrap();
        for detail in [
            "ReferenceError",
            "is not defined",
            "codemode.js:2",
            "Node.js",
        ] {
            assert!(message.contains(detail), "{message}");
        }
        assert_eq!(reply["calls"], json!([]));
    }
}
