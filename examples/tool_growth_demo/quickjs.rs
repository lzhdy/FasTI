use std::time::{Duration, Instant};

use rquickjs::{Context, Ctx, Function, Runtime};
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
    source: String,
}

impl Executor for QuickJs {
    fn assemble(&self, implementation: &Value) -> Result<Box<dyn Executable>, String> {
        let implementation: Implementation = serde_json::from_value(implementation.clone())
            .map_err(|e| format!("QuickJS 实现须提供 source 字符串：{e}"))?;
        let program = Program(format!("({}\n)", implementation.source));
        program.with_function(|_, _| Ok(()))?;
        Ok(Box::new(program))
    }
}

struct Program(String);

impl Program {
    fn with_function<T>(
        &self,
        use_function: impl for<'js> FnOnce(&Ctx<'js>, Function<'js>) -> Result<T, String>,
    ) -> Result<T, String> {
        let runtime = Runtime::new().map_err(|e| format!("创建 QuickJS 运行时失败：{e}"))?;
        runtime.set_memory_limit(HEAP_LIMIT);
        runtime.set_max_stack_size(STACK_LIMIT);
        let deadline = Instant::now() + TIME_LIMIT;
        runtime.set_interrupt_handler(Some(Box::new(move || Instant::now() >= deadline)));
        // Embed only the language built-ins. No module loader or host callbacks are registered.
        let context =
            Context::full(&runtime).map_err(|e| format!("创建 QuickJS 上下文失败：{e}"))?;
        let result = context.with(|ctx| {
            ctx.eval::<(), _>("delete globalThis.Date; delete Math.random;")
                .map_err(|e| format!("初始化 QuickJS 上下文失败：{e}"))?;
            let function = ctx
                .eval::<Function, _>(self.0.as_bytes())
                .map_err(|e| format!("source 须为有效的 JS 函数表达式：{e}"))?;
            use_function(&ctx, function)
        });
        if Instant::now() >= deadline {
            return Err("QuickJS 超过 200 ms 执行预算".into());
        }
        result
    }
}

impl Executable for Program {
    fn run(&self, input: &Value) -> Result<Value, String> {
        self.with_function(|ctx, function| {
            let args = ctx
                .json_parse(input.to_string())
                .map_err(|e| format!("QuickJS 参数解析失败：{e}"))?;
            let result: rquickjs::Value = function.call((args,)).map_err(|e| {
                format!("QuickJS 调用失败（请检查异常、8 MiB 堆或 256 KiB 栈上限）：{e}")
            })?;
            if result.is_promise() {
                return Err("QuickJS 工具须同步返回 JSON 值".into());
            }
            let text = ctx
                .json_stringify(result)
                .map_err(|e| format!("QuickJS 结果序列化失败：{e}"))?
                .ok_or("QuickJS 工具须返回 JSON 值")?
                .to_string()
                .map_err(|e| format!("读取 QuickJS 结果失败：{e}"))?;
            if text.len() > OUTPUT_LIMIT {
                return Err("QuickJS JSON 输出超过 4 KiB".into());
            }
            serde_json::from_str(&text).map_err(|e| format!("QuickJS 结果不是有效 JSON：{e}"))
        })
    }
}
