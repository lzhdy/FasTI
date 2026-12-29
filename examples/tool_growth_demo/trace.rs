use std::cell::RefCell;
use std::rc::Rc;

use fasthi_loop::{ToolCall, ToolHook, ToolOutput};

#[derive(Clone, Default)]
pub struct ExecutionTrace(Rc<RefCell<Vec<(ToolCall, ToolOutput)>>>);

impl ToolHook for ExecutionTrace {
    fn after(&mut self, call: &ToolCall, output: ToolOutput) -> ToolOutput {
        let status = if output.is_error { "错误" } else { "返回" };
        eprintln!(
            "\n[实际工具执行 {} {}] 参数 {:?}，{status} {:?}",
            call.name, call.id, call.arguments, output.content
        );
        self.0.borrow_mut().push((call.clone(), output.clone()));
        output
    }
}

impl ExecutionTrace {
    pub fn executions(&self) -> Vec<(ToolCall, ToolOutput)> {
        self.0.borrow().clone()
    }
}

pub fn verify_live_growth(executions: &[(ToolCall, ToolOutput)]) -> Result<(), String> {
    use serde_json::{json, Value};
    let expected = [
        ("create_tool", "name", json!("sample_scale"), None),
        ("sample_scale", "n", json!(7), Some("14")),
        ("update_tool", "name", json!("sample_scale"), None),
        ("sample_scale", "n", json!(7), Some("21")),
    ];
    if executions.len() != expected.len() {
        return Err(format!(
            "预期实际执行 4 次工具，记录到 {} 次",
            executions.len()
        ));
    }
    for (index, ((call, output), (name, field, value, result))) in
        executions.iter().zip(expected).enumerate()
    {
        let number = index + 1;
        if call.name != name {
            return Err(format!("第 {number} 次执行预期 {name}，实际 {}", call.name));
        }
        let arguments: Value = serde_json::from_str(&call.arguments)
            .map_err(|e| format!("第 {number} 次执行参数不是合法 JSON：{e}"))?;
        if arguments.get(field) != Some(&value) {
            return Err(format!("第 {number} 次执行的参数 {field} 应为 {value}"));
        }
        if output.is_error {
            return Err(format!(
                "第 {number} 次执行 {name} 返回错误：{}",
                output.content
            ));
        }
        if let Some(result) = result {
            if output.content != result {
                return Err(format!(
                    "第 {number} 次执行 {name} 应返回 {result}，实际 {}",
                    output.content
                ));
            }
        }
    }
    Ok(())
}
