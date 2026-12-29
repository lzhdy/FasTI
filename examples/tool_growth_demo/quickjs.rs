use std::time::{Duration, Instant};

use rquickjs::{Context, Ctx, Function, Runtime};
use serde::Deserialize;
use serde_json::Value;

use super::growth::{Executable, Executor};

const HEAP_LIMIT: usize = 8 * 1024 * 1024;
const STACK_LIMIT: usize = 256 * 1024;
const TIME_LIMIT: Duration = Duration::from_millis(200);
pub(super) const OUTPUT_LIMIT: usize = 4 * 1024;

pub struct QuickJs;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Implementation {
    /// 同步函数表达式。唯一的参数是完整的 JSON 工具参数对象，例如 `({n}) => n * 2`。
    source: String,
}

impl Executor for QuickJs {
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
            .map_err(|e| format!("初始化 QuickJS 上下文失败：{e}"))?;
        run(ctx)
    });
    budget.check()?;
    result
}

struct Program(String);

impl Program {
    fn with_function<T>(
        &self,
        budget: &Budget,
        use_function: impl for<'js> FnOnce(&Ctx<'js>, Function<'js>) -> Result<T, String>,
    ) -> Result<T, String> {
        with_context(budget, |ctx| {
            let function = ctx
                .eval::<Function, _>(self.0.as_bytes())
                .map_err(|e| format!("source 须为有效的 JS 函数表达式：{e}"))?;
            use_function(&ctx, function)
        })
    }

    fn evaluate(&self, input: &Value, budget: &Budget) -> Result<Value, String> {
        self.with_function(budget, |ctx, function| {
            let args = ctx
                .json_parse(input.to_string())
                .map_err(|e| format!("QuickJS 参数解析失败：{e}"))?;
            let result: rquickjs::Value = function.call((args,)).map_err(|e| {
                format!("QuickJS 调用失败（请检查异常、8 MiB 堆或 256 KiB 栈上限）：{e}")
            })?;
            output_json(ctx, result)
        })
    }
}

impl Executable for Program {
    fn run(&self, input: &Value) -> Result<Value, String> {
        self.evaluate(input, &Budget::new(None))
    }

    #[cfg(feature = "codemode-demo")]
    fn run_in_script(
        &self,
        input: &Value,
        deadline: Instant,
        ctx: &fasthi_loop::ToolCtx,
    ) -> Result<Value, String> {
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
) -> Result<Value, String> {
    if result.is_promise() {
        return Err("QuickJS 工具须同步返回 JSON 值".into());
    }
    // JSON.stringify otherwise converts non-finite numbers to null, including nested values.
    let check_numbers: Function = ctx
        .eval(
            r#"(_key, value) => {
            if (typeof value === "number") {
                if (value !== value) throw "NaN";
                if (value === 1 / 0) throw "Infinity";
                if (value === -1 / 0) throw "-Infinity";
            }
            return value;
        }"#,
        )
        .map_err(|e| format!("初始化 QuickJS 数值检查失败：{e}"))?;
    let text = ctx
        .json_stringify_replacer(result, check_numbers)
        .map_err(|e| {
            if e.is_exception() {
                let thrown = ctx.catch();
                let number = thrown.as_string().and_then(|s| s.to_string().ok());
                if let Some(number @ ("NaN" | "Infinity" | "-Infinity")) = number.as_deref() {
                    return format!(
                        "QuickJS 返回非有限数字 {number}。source 实际收到的是一个 JSON 对象（如 {{\"n\":7}}），可用 `({{n}}) => n * 2` 或 `(input) => input.n * 2` 读取字段。"
                    );
                }
            }
            format!("QuickJS 结果序列化失败：{e}")
        })?
        .ok_or("QuickJS 工具须返回 JSON 值")?
        .to_string()
        .map_err(|e| format!("读取 QuickJS 结果失败：{e}"))?;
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
