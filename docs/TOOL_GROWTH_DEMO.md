# 会话内工具成长示例

示例用 `create_tool` 和 `update_tool` 接收模型提交的完整工具定义。在同一轮中，成功的变更随工具结果回灌，随后由 `TurnHooks::after_step` 通过 `HookUpdate.tools` 发布给下一次模型请求。变更批次仍使用原注册表，已开始的调用持有原实现。每个 Agent 有独立的注册表，退出即丢弃新增工具。[成长逻辑](../src/tool_management/growth.rs)

## 可选工具管理模块

[公开接口](../src/tool_management/mod.rs) 位于 `fasthi_loop::tool_management`。启用 `tool-management` 即可注入执行器，使用工具目录、成长钩子和固化接口。`quickjs` 增加可选执行器，`codemode` 进一步提供脚本组合；`script-executor` 增加默认禁用、须由可信宿主配置解释器绝对路径并显式开启的外部脚本执行器（首版为 PowerShell），其他语言可通过 `ScriptLanguage` 扩展。原有 `tool-growth-demo` 和 `codemode-demo` 命令仍可用。文件工具、Shell、模型适配器与 L3 均独立选择。

下图箭头表示使用方指向它依赖的接口或实现。虚线表示可选装配。

```mermaid
flowchart TD
    CLI[interactive_agent] --> G[Growth]
    Demo[tool_growth_demo] --> G
    CLI -.-> F[file-tools / shell-tool]
    CLI -.-> J[JsonToolStore]
    CLI --> Q[QuickJs]
    Demo --> Q
    G --> C[ToolCatalog]
    G --> P[Registry / TurnHooks / HookUpdate]
    G -.-> M[CodeMode]
    C --> S[ToolStore]
    J --> S
    C --> E[ToolDefinition / Revision / Executor / Executable]
    Q --> E
    M --> E
    M --> Q
    M --> T[L0 Tool / ToolCtx / ToolOutput]
    F --> T
    E --> T
    P --> T
    CLI --> A[L2 Agent]
    Demo --> A
    A --> P
    A --> L[L1 Session]
```

- 应用向 `Growth::new` 传入执行器表。通过 `with_host_tools` 注册并授权选定实例，或用 `catalog.register_host` 先注册，再用 `set_active` 授权。管理工具默认激活，CodeMode 需要应用显式启用。
- [ToolCatalog](../src/tool_management/catalog.rs) 按名称管理工具。`entries()` 返回全部注册项，`get(name)` 返回来源、激活状态、当前动态版本与定义，以及独立的固化定义。未授权的宿主名称仍受保护。只有动态工具有会话内版本号，在注册期间每次发布递增，重启恢复从 1 开始。版本号不写入 JSON。
- 应用在轮次之间调用 `create`、`update`、`pin`、`unpin`、`unload`。模型的创建与更新沿用相同校验和发布逻辑，只有成功的工具结果才触发发布。静态工具的激活权限归应用。
- `Growth::restore` 绑定一个 [ToolStore](../src/tool_management/store.rs)，整批装配成功才恢复。更新后需再次固化才会改变重启定义。卸载会释放当前实现，仍固化的名称保留为未激活项。最后一份定义移除后，该名称退出目录。
- 将 `growth.registry()` 和 `Box::new(growth)` 分别传给 `Agent::tools` 和 `Agent::turn_hooks`。Registry 只包含当前激活的工具。[CodeMode](../src/tool_management/codemode.rs) 从同一次目录快照取得已授权的宿主读取工具和已发布的 QuickJS 计算工具。下一次请求应用新快照，已开始的批次继续使用原实现。

[交互示例](../examples/interactive_agent/main.rs) 负责读取环境变量和解释 CLI 命令。[成长示例](../examples/tool_growth_demo/main.rs) 只装配执行器和成长钩子，无需固化或文件访问。

## 共享工具执行管线

Agent 根据当前 Registry 快照解析工具与版本，校验参数，调用 `ToolHook::before`，再把调用交给 `ToolRunner`。`ToolHook::after` 接收执行结果，可改写回复或终止提示，执行失败仍保留错误状态。准备阶段失败的调用不会进入执行器。外部模块可调用 [`tool_execution::invoke_tool`](../src/tool_execution.rs)，由调用方从自己的授权快照传入工具和执行契约。工具可通过 `ToolCtx::invoke` 发起子调用，沿用父调用的执行器、钩子和观察出口。

`ToolResult` 提供调用 ID、父调用 ID、工具名、实际版本、状态、数据和错误。错误包含阶段、原因、参数名，以及结果是否未知。状态为 `ok`、`error`、`skipped` 或 `unknown`。例如后端中断且拿不到结果时返回 `unknown`，调用方可据此避免盲目重试。工具和原有执行器继续使用 `ToolOutput`。Agent 以同一 JSON 结构回灌成功和失败。原始文本或 JSON 值放在 `data` 中，错误详情放在 `error` 中。无数据或无错误时，相应字段为 `null`。旧账本仍可读取。

CodeMode 的 `calls` 按原顺序保留子调用状态和错误。若工具已成功但结果超出脚本预算，子调用仍为 `ok`，另有 `transfer_error`，组合调用标记失败。观察记录区分跳过与实际开始、结束，并通过父调用 ID 关联嵌套执行。只有调用方负责写入会话、回灌模型和继续循环。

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

外部装配用 `Executors::register(id, executor)` 注册实现。执行器验证 `implementation`，装配成不可变的 `Executable`，并以 JSON 值接收输入和返回输出。成长模块校验名称和变更条件，并在发布工具版本时编译其 JSON Schema。普通调用与 CodeMode 都在前置钩子和工具执行前验证输入，错误包含字段路径及违反的约束。Schema 可使用文档内部引用，远程与文件引用关闭。JSON `null` 可以作为成功的返回值。测试里用一个只接受整数 `factor` 的执行器走同一套成长逻辑。

QuickJS 每次调用使用新上下文，接收 JSON 参数对象并同步返回 JSON。装配时验证 source 可求值为函数。缺少执行器、定义错误、执行异常和超限都会作为工具错误回灌。QuickJS 示例设有每次验证或调用 200 ms 的协作式中断预算、8 MiB 堆上限、256 KiB 栈上限和 4 KiB JSON 输出上限。它只装配 JS 语言内建函数，无文件、网络、命令、模块加载器或宿主回调。这些限制适用于受控实验，不能作为运行不可信代码的通用安全沙箱。[QuickJS 适配](../src/tool_management/quickjs.rs)

可选外部脚本执行器通过 `ScriptExecutorConfig::new(解释器绝对路径).enable()` 与 `ScriptExecutor::new(config, PowerShell)` 显式装配，默认禁用，路径只来自宿主可信配置，模型不能自行开启或提供解释器。成长申请的脚本实现必须绑定 `script`、`version`、`digest` 与 `output_schema`（可选 `timeout_ms`），不含可替换的 `path` 字段；获批执行只使用申请记录中的原始内容与摘要快照，不读取工作区文件。外部脚本的创建、更新和试用还须由决策策略中带 `"executor": "powershell"` 的规则显式授权，未写 `executor` 的旧规则只匹配 QuickJS 或不带执行器的变更。脚本通过标准输入/输出交换 JSON，错误、非零退出、超时、取消、无效 JSON、schema 不符和输出超限返回结构化错误并标记结果是否未知。[脚本执行器](../src/tool_management/script.rs) 会清空并仅按白名单传递子进程环境，不继承模型密钥；脚本仍按宿主账户权限运行，具有完整文件系统和网络权限，工作目录、快照目录和临时目录都不是安全沙箱，不构成 OS 隔离。受管理目录还可通过 `ToolCatalog::trial_growth_candidate` 经既有决策与执行授权对候选脚本做隔离试用，试用走既有工具执行管线，要求宿主安装观察出口并记录 `tool.trial.*` 事实（申请 ID、决策 ID、脚本摘要、实际调用结果与错误），未安装时拒绝运行；试用不会注册、固化或改变候选状态、工具存储或目录，且与正式发布分别授权。详细边界与离线验收见[决策权与执行权](DECISION_AUTHORITY.md#可选脚本执行器)。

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
