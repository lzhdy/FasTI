# 会话内工具成长示例

示例用 `create_tool` 和 `update_tool` 接收模型提交的完整工具定义。在同一轮中，成功的变更随工具结果回灌，随后由 `TurnHooks::after_step` 通过 `HookUpdate.tools` 发布给下一次模型请求。变更批次仍使用原注册表，已开始的调用持有原实现。每个 Agent 有独立的注册表，退出即丢弃新增工具。[成长逻辑](../examples/tool_growth_demo/growth.rs)

## 工具定义与执行器

工具定义由名称、描述、参数 JSON Schema、执行器标识和执行器自己的实现内容组成。以下是传给 `create_tool` 的参数示例。

```json
{
  "name": "sample_scale",
  "description": "将合成数字乘以 2",
  "input_schema": {
    "type": "object",
    "properties": { "n": { "type": "integer" } },
    "required": ["n"]
  },
  "executor": "quickjs",
  "implementation": { "source": "({n}) => n * 2" }
}
```

外部装配用 `Executors::register(id, executor)` 注册实现。执行器验证 `implementation`，装配成不可变的 `Executable`，并以 JSON 值接收输入和返回输出。成长模块校验名称、入参对象和变更条件，并在调用时检查顶层 `required` 字段是否存在。缺少字段会把字段名作为工具错误回灌。完整 schema 供模型生成调用，工具函数负责字段类型和值的语义。JSON `null` 可以作为成功的返回值。测试里用一个只接受整数 `factor` 的执行器走同一套成长逻辑。

QuickJS 每次调用使用新上下文，只接收合成 JSON 数据并同步返回 JSON。装配时验证 source 可求值为函数。缺少执行器、定义错误、执行异常和超限都会作为工具错误回灌。QuickJS 示例设有每次验证或调用 200 ms 的协作式中断预算、8 MiB 堆上限、256 KiB 栈上限和 4 KiB JSON 输出上限。它只装配 JS 语言内建函数，无文件、网络、命令、模块加载器或宿主回调。这些限制适用于受控实验，不能作为运行不可信代码的通用安全沙箱。[QuickJS 适配](../examples/tool_growth_demo/quickjs.rs)

## 可重复的离线验证

在仓库根目录运行，使用独立可选特性。

```powershell
cargo test --locked --no-default-features --features tool-growth-demo --example tool_growth_demo -- --nocapture --test-threads=1
```

离线脚本从只有管理工具开始，在同一轮创建 `sample_scale`，下一步调用得到 `14`，提交完整更新后，更新批次里的调用仍得到 `14`，下一步调用新版得到 `21`。日志用「实际工具执行」标记名称、调用 ID、原始参数和结果。测试按执行记录校验顺序和值，也核对缺少必填参数与合法 `null` 的回灌。其他用例覆盖替换执行器、超时、内存和输出上限。[离线脚本](../examples/tool_growth_demo/tests.rs)

## 真实模型运行

在 PowerShell 中使用有权访问且支持流式工具调用的 OpenAI 兼容模型。脚本会发送一条任务，要求模型依次完成创建、调用、更新和再次调用。模型文本标为「模型文本」。入口按实际执行记录检查创建、调用、更新、再调用的顺序，并确认两次调用参数都是 `n=7`，返回 `14` 与 `21`。

```powershell
$env:FASTI_MODEL = 'gpt-4.1-mini'
$env:FASTI_BASE_URL = 'https://api.openai.com/v1'
$env:FASTI_API_KEY = [System.Net.NetworkCredential]::new(
    '', (Read-Host 'FASTI_API_KEY' -AsSecureString)
).Password
try {
    cargo run --locked --no-default-features --features tool-growth-demo,llm --example tool_growth_demo
} finally {
    Remove-Item Env:FASTI_API_KEY -ErrorAction SilentlyContinue
}
```

## 独立实测结果

在提交 `8037219` 上，Xing4.0-29B-A4B 在同一轮完成了四次实际工具执行。顺序为 `create_tool` → `sample_scale(n=7)` 返回 `14` → `update_tool` → `sample_scale(n=7)` 返回 `21`。严格验收通过，依据是实际执行记录中的调用顺序、参数和返回值。[实测代码版本](https://github.com/lzhdy/FasTI/commit/8037219ffd69a6f057469e3b097121a7bc73fc84)

主动修复与跨会话持久化尚未验证。
