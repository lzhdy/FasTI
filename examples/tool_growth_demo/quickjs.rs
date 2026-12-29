use std::time::{Duration, Instant};

use rquickjs::{context::EvalOptions, Context, Ctx, FromJs, Function, Runtime};
use serde::Deserialize;
use serde_json::Value;

use super::growth::{Executable, Executor};

const HEAP_LIMIT: usize = 8 * 1024 * 1024;
const STACK_LIMIT: usize = 256 * 1024;
const TIME_LIMIT: Duration = Duration::from_millis(200);
const OUTPUT_LIMIT: usize = 4 * 1024;

pub struct QuickJs;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Implementation {
    /// 同步函数表达式。唯一的参数是完整的 JSON 工具参数对象，例如 `({n}) => n * 2`。
    source: String,
}

impl Executor for QuickJs {
    fn implementation_help(&self) -> &str {
        r#"implementation 示例 {"source":"({n}) => n * 2"}。source 是完整的同步 JavaScript 函数表达式，接收一个 JSON 参数对象（例如 {"n":7}），同步返回 JSON 值（例如 14）。使用 QuickJS 内置功能，不能使用 Node.js 的 require 或模块导入。"#
    }

    fn assemble(&self, implementation: &Value) -> Result<Box<dyn Executable>, String> {
        let implementation: Implementation = serde_json::from_value(implementation.clone())
            .map_err(|e| format!("QuickJS 实现须提供 source 字符串：{e}"))?;
        let program = Program(format!("({}\n)", implementation.source));
        program.with_function(&Budget::new(None), |_, _| Ok(()))?;
        Ok(Box::new(program))
    }
}

#[derive(Clone)]
pub(super) struct Budget {
    deadline: Instant,
    cancel: Option<fasthi_loop::ToolCtx>,
}

impl Budget {
    pub(super) fn new(cancel: Option<fasthi_loop::ToolCtx>) -> Self {
        Self {
            deadline: Instant::now() + TIME_LIMIT,
            cancel,
        }
    }

    #[cfg(feature = "codemode-demo")]
    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(super) fn check(&self) -> Result<(), String> {
        if self.cancel.as_ref().is_some_and(|ctx| ctx.is_cancelled()) {
            return Err("QuickJS 执行已取消".into());
        }
        if Instant::now() >= self.deadline {
            return Err("QuickJS 超过 200 ms 执行预算".into());
        }
        Ok(())
    }
}

pub(super) fn with_context<T>(
    budget: &Budget,
    run: impl for<'js> FnOnce(Ctx<'js>) -> Result<T, String>,
) -> Result<T, String> {
    budget.check()?;
    let runtime = Runtime::new().map_err(|e| format!("创建 QuickJS 运行时失败：{e}"))?;
    runtime.set_memory_limit(HEAP_LIMIT);
    runtime.set_max_stack_size(STACK_LIMIT);
    let interrupt = budget.clone();
    runtime.set_interrupt_handler(Some(Box::new(move || interrupt.check().is_err())));
    // Language built-ins only. A host callback must be added explicitly to this context.
    let context = Context::full(&runtime).map_err(|e| format!("创建 QuickJS 上下文失败：{e}"))?;
    let result = context.with(|ctx| {
        ctx.eval::<(), _>("delete globalThis.Date; delete Math.random;")
            .map_err(|e| format!("初始化 QuickJS 上下文失败：{}", js_error(&ctx, e)))?;
        run(ctx)
    });
    budget.check()?;
    result
}

pub(super) fn eval_source<'js, T: FromJs<'js>>(
    ctx: &Ctx<'js>,
    filename: &str,
    source: &str,
) -> rquickjs::Result<T> {
    let mut options = EvalOptions::default();
    options.filename = Some(filename.into());
    ctx.eval_with_options(source.as_bytes(), options)
}

pub(super) fn js_error(ctx: &Ctx<'_>, error: rquickjs::Error) -> String {
    if error.is_exception() {
        describe_exception(ctx.catch())
    } else if matches!(error, rquickjs::Error::Allocation) {
        "QuickJS 内存分配失败".into()
    } else {
        error.to_string()
    }
}

fn describe_exception(thrown: rquickjs::Value<'_>) -> String {
    if let Some(exception) = thrown.as_exception() {
        let name = exception
            .as_object()
            .get::<_, String>("name")
            .unwrap_or_else(|_| "JavaScript 异常".into());
        let message = exception.message().unwrap_or_default();
        let mut summary = format!(
            "{}: {}",
            name.chars().take(80).collect::<String>(),
            message.chars().take(400).collect::<String>(),
        );
        if let Some(stack) = exception.stack() {
            for frame in stack
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .take(3)
            {
                summary.push('\n');
                summary.extend(frame.chars().take(180));
            }
        }
        if name == "ReferenceError"
            && matches!(
                message.as_str(),
                "'require' is not defined"
                    | "require is not defined"
                    | "\"require\" is not defined"
            )
        {
            summary.push_str("\nQuickJS 未提供 Node.js 的 require。请使用 JavaScript 内置方法。");
        }
        return summary;
    }
    if let Some(message) = thrown.as_string().and_then(|s| s.to_string().ok()) {
        return format!(
            "JavaScript 抛出的字符串：{}",
            message.chars().take(400).collect::<String>()
        );
    }
    if let Some(value) = thrown.as_number() {
        return format!("JavaScript 抛出的数字：{value}");
    }
    if let Some(value) = thrown.as_bool() {
        return format!("JavaScript 抛出的布尔值：{value}");
    }
    format!(
        "JavaScript 抛出了 {:?} 值，未提供错误消息",
        thrown.type_of()
    )
}

struct Program(String);

impl Program {
    fn with_function<T>(
        &self,
        budget: &Budget,
        use_function: impl for<'js> FnOnce(&Ctx<'js>, Function<'js>) -> Result<T, String>,
    ) -> Result<T, String> {
        with_context(budget, |ctx| {
            let function = eval_source::<Function>(&ctx, "source.js", &self.0)
                .map_err(|e| format!("source 须为有效的 JS 函数表达式：{}", js_error(&ctx, e)))?;
            use_function(&ctx, function)
        })
    }

    fn evaluate(&self, input: &Value, budget: &Budget) -> Result<String, String> {
        self.with_function(budget, |ctx, function| {
            let args = ctx
                .json_parse(input.to_string())
                .map_err(|e| format!("QuickJS 参数解析失败：{}", js_error(ctx, e)))?;
            let result: rquickjs::Value = function
                .call((args,))
                .map_err(|e| format!("QuickJS 调用失败：{}", js_error(ctx, e)))?;
            output_json(ctx, result)
        })
    }
}

impl Executable for Program {
    fn run(&self, input: &Value) -> Result<Value, String> {
        model_output(self.evaluate(input, &Budget::new(None))?)
    }

    #[cfg(feature = "codemode-demo")]
    fn run_in_script(
        &self,
        input: &Value,
        deadline: Instant,
        ctx: &fasthi_loop::ToolCtx,
    ) -> Result<String, String> {
        self.evaluate(
            input,
            &Budget {
                deadline,
                cancel: Some(ctx.clone()),
            },
        )
    }
}

pub(super) fn output_json<'js>(
    ctx: &Ctx<'js>,
    result: rquickjs::Value<'js>,
) -> Result<String, String> {
    if result.is_promise() {
        return Err("QuickJS 工具须同步返回 JSON 值".into());
    }
    // JSON.stringify otherwise converts non-finite numbers to null, including nested values.
    let check_numbers: Function = ctx
        .eval(
            r#"(_key, value) => {
            if (typeof value === "number") {
                const nonFinite = value !== value ? "NaN"
                    : value === 1 / 0 ? "Infinity"
                    : value === -1 / 0 ? "-Infinity" : "";
                if (nonFinite) {
                    throw "QuickJS 返回非有限数字 " + nonFinite
                        + "。请检查计算输入与返回值。动态工具的 source 接收一个 JSON 对象，可用 ({n}) => n * 2 读取字段。";
                }
            }
            return value;
        }"#,
        )
        .map_err(|e| format!("初始化 QuickJS 数值检查失败：{}", js_error(ctx, e)))?;
    ctx.json_stringify_replacer(result, check_numbers)
        .map_err(|e| format!("QuickJS 结果序列化失败：{}", js_error(ctx, e)))?
        .ok_or("QuickJS 工具须返回 JSON 值")?
        .to_string()
        .map_err(|e| format!("读取 QuickJS 结果失败：{e}"))
}

pub(super) fn model_output(text: String) -> Result<Value, String> {
    if text.len() > OUTPUT_LIMIT {
        return Err("QuickJS JSON 输出超过 4 KiB".into());
    }
    serde_json::from_str(&text).map_err(|e| format!("QuickJS 结果不是有效 JSON：{e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(source: &str) -> Result<Value, String> {
        QuickJs
            .assemble(&json!({"source": source}))?
            .run(&json!({"n": 7}))
    }

    #[test]
    fn wrong_argument_type_reports_actual_exception_and_location() {
        let error = QuickJs
            .assemble(&json!({"source": "({stages}) => stages.map(stage => stage.name)"}))
            .unwrap()
            .run(&json!({"stages": 7}))
            .unwrap_err();
        assert!(error.contains("TypeError"), "{error}");
        assert!(error.contains("source.js:1"), "{error}");
        assert!(error.contains("not a function"), "{error}");
        assert!(!error.contains("堆"), "{error}");
    }

    #[test]
    fn malformed_source_reports_syntax_error_and_location() {
        let error = QuickJs
            .assemble(&json!({"source": "({n}) => {\n  return n + ;\n}"}))
            .err()
            .expect("非法 source 应在装配时被拒绝");
        assert!(error.contains("SyntaxError"), "{error}");
        assert!(error.contains("source.js:2"), "{error}");
        assert!(error.contains("unexpected token"), "{error}");
    }

    #[test]
    fn object_argument_multiplied_as_a_number_reports_nan() {
        let error = run("(n) => n * 2").unwrap_err();
        assert!(error.contains("NaN"), "{error}");
        assert!(error.contains("JSON 对象"), "{error}");
        assert_eq!(run("({n}) => n * 2").unwrap(), json!(14));
    }

    #[test]
    fn rejects_non_finite_json_numbers_and_preserves_null() {
        for (source, expected) in [
            ("() => 1 / 0", "Infinity"),
            ("() => ({values: [null, -1 / 0]})", "-Infinity"),
            ("() => [0 / 0]", "NaN"),
        ] {
            let error = run(source).unwrap_err();
            assert!(error.contains(&format!("非有限数字 {expected}")), "{error}");
        }
        assert_eq!(run("() => null").unwrap(), Value::Null);
        assert_eq!(
            run("() => ({values: [null, 1]})").unwrap(),
            json!({"values": [null, 1]})
        );
    }
}
