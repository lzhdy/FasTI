//! Read-only composition in the interactive example.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use fasthi_loop::{Tool, ToolCtx, ToolExecutionMode, ToolOutput};
use rquickjs::{function::MutFn, Ctx, Exception, Function, Value as JsValue};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::super::quickjs::{
    eval_source, js_error, output_json, with_context, Budget, OUTPUT_LIMIT,
};
use super::Revision;

const MAX_CALLS: usize = 8;
const MAX_INPUT: usize = 16 * 1024;

pub(super) struct Codemode {
    tools: Arc<BTreeMap<String, Target>>,
}

enum Target {
    ReadFile(Arc<dyn Tool>),
    Compute(Revision),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Script {
    script: String,
}

#[derive(Serialize)]
struct Call {
    tool: String,
    status: &'static str,
}

impl Codemode {
    pub(super) fn new(read: Option<Arc<dyn Tool>>, published: &BTreeMap<String, Revision>) -> Self {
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
        }
    }
}

impl Tool for Codemode {
    fn name(&self) -> &str {
        "codemode"
    }

    fn description(&self) -> &str {
        "script 是同步 QuickJS 函数体，使用 return 返回 JSON 值。运行环境不是 Python 或 Node.js，不支持 require/import。callTool(真实工具名, 参数对象) 只允许调用宿主已授权的 read_file（返回文本）和当前已发布的 QuickJS 计算工具（返回 JSON 值）。示例：const data = JSON.parse(callTool('read_file', {path:'data.json'})); return data; 每个脚本最多调用 8 次工具，共用 200 ms 执行预算和取消信号。每个运行时限制为 8 MiB 堆和 256 KiB 栈，参数上限 16 KiB，脚本结果和单次读取结果上限均为 4 KiB。result 是脚本返回值，calls 是按顺序记录的内部工具名及状态。执行失败时返回 error 和已有 calls。"
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{"script":{"type":"string","minLength":1,"description":"同步 QuickJS 函数体，用 return 返回 JSON 值。用 callTool(真实工具名, 参数对象) 调用工具，无需加载模块。"}},"required":["script"],"additionalProperties":false}"#
    }

    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        Some(ToolExecutionMode::Sequential)
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if arguments.len() > MAX_INPUT {
            return Err("codemode 参数超过 16 KiB".into());
        }
        let args: Script =
            serde_json::from_str(arguments).map_err(|e| format!("脚本参数无效：{e}"))?;
        if args.script.is_empty() || args.script.len() > MAX_INPUT {
            return Err("脚本须为 1–16384 字节".into());
        }

        let calls = Rc::new(RefCell::new(Vec::new()));
        let budget = Budget::new(Some(ctx.clone()));
        let result = with_context(&budget, |js| {
            bind_tools(
                &js,
                self.tools.clone(),
                calls.clone(),
                budget.clone(),
                ctx.clone(),
            )
            .map_err(|e| format!("初始化 callTool 失败：{}", js_error(&js, e)))?;
            let program = format!("(function () {{{}\n}})()", args.script);
            let output = eval_source::<JsValue>(&js, "codemode.js", &program)
                .map_err(|e| format!("脚本执行失败：{}", js_error(&js, e)))?;
            output_json(&js, output)
        });
        // The outer ToolResult carries the ordered trace on both success and failure.
        let calls = calls.borrow();
        Ok(match result {
            Ok(result) => ToolOutput::ok(json!({"result": result, "calls": *calls}).to_string()),
            Err(error) => ToolOutput::error(json!({"error": error, "calls": *calls}).to_string()),
        })
    }
}

fn bind_tools<'js>(
    js: &Ctx<'js>,
    tools: Arc<BTreeMap<String, Target>>,
    calls: Rc<RefCell<Vec<Call>>>,
    budget: Budget,
    outer: ToolCtx,
) -> rquickjs::Result<()> {
    // A mutable callback rejects re-entry, including from an argument's toJSON method.
    let invoke = MutFn::new(move |js: Ctx<'js>, name: String, args: JsValue<'js>| {
        budget
            .check()
            .map_err(|e| Exception::throw_message(&js, &e))?;
        if calls.borrow().len() >= MAX_CALLS {
            return Err(Exception::throw_message(&js, "每次脚本最多调用 8 个工具"));
        }
        let target = tools.get(&name);
        let result = match target {
            Some(target) => invoke_tool(target, &js, args, &budget, &outer),
            None => Err("此工具不在脚本可调用范围内".into()),
        };
        calls.borrow_mut().push(Call {
            tool: name.chars().take(64).collect(),
            status: match (&target, &result) {
                (None, _) => "denied",
                (_, Ok(_)) => "ok",
                (_, Err(_)) => "error",
            },
        });
        let value = result.map_err(|e| Exception::throw_message(&js, &e))?;
        js.json_parse(value.to_string())
    });
    js.globals()
        .set("callTool", Function::new(js.clone(), invoke)?)
}

fn invoke_tool<'js>(
    target: &Target,
    js: &Ctx<'js>,
    args: JsValue<'js>,
    budget: &Budget,
    outer: &ToolCtx,
) -> Result<Value, String> {
    let args = js
        .json_stringify(args)
        .map_err(|e| format!("工具参数序列化失败：{}", js_error(js, e)))?
        .ok_or("工具参数须为 JSON 对象")?
        .to_string()
        .map_err(|_| "工具参数须为 JSON 对象")?;
    if args.len() > MAX_INPUT || !args.starts_with('{') {
        return Err("工具参数须为最多 16 KiB 的 JSON 对象".into());
    }
    budget.check()?;
    let result = match target {
        Target::ReadFile(read) => {
            let output = read.run(&args, outer)?;
            if output.is_error {
                return Err(output.content);
            }
            if output.content.len() > OUTPUT_LIMIT {
                return Err("单次脚本内读取结果超过 4 KiB，请分页读取".into());
            }
            Value::String(output.content)
        }
        Target::Compute(revision) => {
            let input = revision.parse_arguments(&args)?;
            revision
                .executable
                .run_in_script(&input, budget.deadline(), outer)?
        }
    };
    budget.check()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::growth::Executors;
    use crate::quickjs::QuickJs;
    use fasthi_loop::CancelToken;

    fn error(tool: &Codemode, script: &str, cancel: CancelToken) -> Value {
        let ctx = ToolCtx::new("test".into(), cancel, Arc::new(|_| {}));
        let output = tool
            .run(&json!({"script": script}).to_string(), &ctx)
            .unwrap();
        assert!(output.is_error, "{}", output.content);
        serde_json::from_str(&output.content).unwrap()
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
        let tool = Codemode::new(None, &BTreeMap::from([("slow".into(), revision)]));
        let reply = error(
            &tool,
            "return callTool('slow', {});",
            CancelToken::default(),
        );
        assert!(
            reply["error"].as_str().unwrap().contains("200 ms"),
            "{reply}"
        );
        assert_eq!(reply["calls"], json!([{"tool": "slow", "status": "error"}]));
    }

    #[test]
    fn cancellation_and_limits_apply_without_a_model() {
        let tool = Codemode::new(None, &BTreeMap::new());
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
        let tool = Codemode::new(None, &BTreeMap::new());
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
