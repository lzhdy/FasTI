# FasTI 交互式模型示例

示例在一个 Agent 实例中保留多轮消息，通过 OpenAI 兼容的 Chat Completions 接口流式显示答案。会话只保存在内存中。退出后，本次会话结束。示例和特性配置见 [live_chat.rs](../examples/live_chat.rs) 和 [Cargo.toml](../Cargo.toml)。

## Windows PowerShell 启动

在仓库根目录运行。使用你有权访问且支持流式输出和工具调用的模型。将下面的模型 ID 和服务根 URL 换成对应配置。服务根 URL 应包含服务所需的路径前缀，例如 `/v1`，程序会追加 `/chat/completions`。`FASTI_BASE_URL` 未设置时使用 `https://api.openai.com/v1`。

```powershell
$env:FASTI_MODEL = 'gpt-4.1-mini'
$env:FASTI_BASE_URL = 'https://api.openai.com/v1'
$env:FASTI_API_KEY = [System.Net.NetworkCredential]::new(
    '', (Read-Host 'FASTI_API_KEY' -AsSecureString)
).Password

try {
    cargo run --locked --no-default-features --features llm --example live_chat
} finally {
    Remove-Item Env:FASTI_API_KEY -ErrorAction SilentlyContinue
}
```

在 `你>` 后一次输入一行。输入 `/exit` 退出。

## 待人工验证

- **两轮上下文**。先输入「请记住我给这次对话起的代号是松针蓝舟。」等回复结束后，再输入「刚才的代号是什么？只回答代号。」预期第二轮流式显示「松针蓝舟」。
- **工具回灌**。输入「请调用 demo_code 工具查询演示码，再告诉我结果。」预期先看到 `[调用工具 demo_code，ID …]`，再看到同一 ID 的 `[工具结果 …] 73941`，最后看到模型根据工具结果给出答案。

只编译示例时运行下列命令。

```powershell
cargo build --locked --no-default-features --features llm --example live_chat
```

## 带工具成长的交互式 Agent

沿用上面的 PowerShell 环境变量，把启动命令换成下面这一条。

```powershell
cargo run --locked --no-default-features --features llm,tool-growth-demo --example interactive_agent
```

每行输入一个任务。对话与动态工具保存在同一个 Agent 实例中。对话和未固化的工具随进程结束。QuickJS 工具接收 JSON 对象并同步返回 JSON 值。执行器沿用工具成长示例的时间、内存与输出限制，宿主文件、网络和命令能力均未开放。[执行器与边界](TOOL_GROWTH_DEMO.md)

可以依次输入以下任务，观察工具是否跨轮次保留。

1. 请创建工具 `scale`，将合成数字 `n` 乘以 2，并用它计算 `n=7`。预期工具返回 `14`。
2. 用已有的 `scale` 计算 `n=8`。预期工具返回 `16`。
3. 请将同一工具更新为乘以 3，并计算 `n=7`。预期工具返回 `21`。
4. 用更新后的 `scale` 计算 `n=8`。预期工具返回 `24`。输入 `/exit` 退出。

用离线脚本检查跨轮次工具保留与结果回灌时运行下列命令。

```powershell
cargo test --locked --no-default-features --features llm,tool-growth-demo --example interactive_agent
```

### 真实模型实测

在提交 `05016ff` 上，Xing4.0-29B-A4B 完成了上述四轮交互。实际工具返回顺序为 `14` → `16` → `16` → `21` → `24`，其中第二轮额外重复调用了一次，同样返回 `16`。第四轮结束后，程序正常退出。[实测版本](https://github.com/lzhdy/FasTI/commit/05016ffff3fc794f23049a83b13c2bb6c8136a01)

### 可选的本地工具固化

在启动交互式 Agent 前设置 `FASTI_TOOL_STORE`，指向你管理的本地 JSON 文件。首次固化时会创建文件，父目录需已存在。该文件供一个运行实例写入。

```powershell
$env:FASTI_TOOL_STORE = Join-Path $PWD 'fasti-tools.json'
cargo run --locked --no-default-features --features llm,tool-growth-demo --example interactive_agent
```

工具成功创建或更新后，在 `你>` 提示符输入 `/pin scale`，即可固化名为 `scale` 的当前定义。保存的 JSON 包含名称、描述、输入 schema、执行器标识和实现内容。更新后再次执行 `/pin scale` 才会覆盖上一次保存的定义。

输入 `/exit` 后用同一文件重新启动。已固化工具会通过现有执行器重新装配，可以直接调用。请使用你信任的工具定义文件。删除环境变量可关闭本地工具固化。

### 取消固化与卸载

在 `你>` 提示符输入以下命令。

| 命令 | 当前会话 | 固化文件与下次启动 |
| --- | --- | --- |
| `/unpin scale` | 已加载的 `scale` 仍可调用 | 删除固化定义，下次启动不恢复 |
| `/unload scale` | 从下一次模型请求的工具列表中移除 `scale` | 保留固化文件，曾固化的 `scale` 会在下次启动时恢复 |

彻底移除某个工具时，依次执行 `/unpin scale` 和 `/unload scale`。`/unpin` 需要设置 `FASTI_TOOL_STORE`，也可删除已卸载工具的固化定义。`/unload` 可独立使用，只接受当前会话中的动态工具名。

### 进程重启复验

用本地脚本模型运行独立的 CLI 进程，退出后以同一个 JSON 文件启动新进程。工具实际由 QuickJS 执行。

- 复验 `453c230` 引入的固化流程。首次将二倍版 `scale` 固化，然后在会话中把它更新为三倍版。重启只恢复固化的二倍版，输入 `n=7` 得到 `14`。未固化的 `scratch` 和上一进程的对话都未恢复。
- 复验反向操作。执行 `/unpin scale` 后，本进程仍能调用 `scale`。另一个工具 `other` 固化后执行 `/unload other`，下一次请求的工具列表已移除 `other`。重启后恢复了 `other`，用它计算 `n=7` 得到 `35`，`scale` 未恢复。

### 可选基础工具

沿用上面的模型环境变量。以下 PowerShell 示例将文件工具放在新建的临时目录，并显式授权 shell。只需要文件工具时，省略 `FASTI_ENABLE_SHELL` 和 `shell-tool`。

```powershell
$workspace = Join-Path ([IO.Path]::GetTempPath()) ("fasti-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $workspace
$env:FASTI_FILE_ROOT = $workspace
$env:FASTI_SHELL_CWD = $workspace
$env:FASTI_ENABLE_SHELL = '1'
cargo run --locked --no-default-features --features llm,tool-growth-demo,file-tools,shell-tool --example interactive_agent
```

| 工具 | 参数与行为 |
| --- | --- |
| `read_file` | `{"path":"note.txt"}`。读取 UTF-8 原文，单次上限 1 MiB。`offset` 从 1 开始，`limit` 是最多读取的行数。分页末尾的 `offset=N` 提示不属于原文。 |
| `write_file` | `{"path":"note.txt","content":"hello"}`。创建文件或完整替换内容，父目录须已存在。成功返回请求路径 `path` 和 `status: "written"`。 |
| `edit_file` | `{"path":"note.txt","old_text":"hello","new_text":"hi"}`。只替换唯一一处精确匹配，区分大小写与换行。成功返回请求路径 `path` 和 `replacements: 1`。 |
| `shell` | `{"command":"echo hello"}`。返回 JSON 字段 `exit_code`、`stdout`、`stderr`、`truncated` 和 `error`。 |

文件工具以 `FASTI_FILE_ROOT` 为基准，路径必须位于该目录内。路径检查与文件操作之间存在竞态。宿主基础工具与会话成长工具可以同时使用，后者无法创建同名工具、覆盖或卸载基础工具。

shell 默认关闭。设置 `FASTI_ENABLE_SHELL=1` 后，当前会话可以用宿主账户的权限执行命令。Windows 使用 Windows PowerShell，Linux 和 macOS 使用 `/bin/sh`。未指定 `FASTI_SHELL_CWD` 时，从启动目录执行。**工作目录并非安全沙箱**，命令可以按宿主账户权限访问其他路径和网络。子进程环境按系统变量白名单传入，模型 API Key 不在白名单中。

默认超时 30 秒。可传入正整数 `timeout_seconds`，例如 `{"command":"git status","timeout_seconds":60}`。交互示例将上限设为 120 秒，超限会在执行前报错。取消或超时时会终止工具管理的子进程组。库调用者通过 [ShellLimits.timeout](../src/shell.rs) 设置上限（库默认 30 秒），未指定时限时取 30 秒和上限中的较小值。可通过 `ShellBackend` 注入执行后端。

标准输出和标准错误各保留最多 4 KiB 原文。任一路超限时，`truncated` 为 `true`，该路保留首尾两段，中间标注省略的原始字节数。标注本身不计入原文额度。

### 实验性 codemode

使用 `codemode-demo` 特性启动示例，并设置 `FASTI_ENABLE_CODEMODE=1`。需要在脚本内读取文件时，沿用上节的 `FASTI_FILE_ROOT` 和 `file-tools`。保留同一启动配置，把 `FASTI_ENABLE_CODEMODE` 改为 `0` 即可对比普通逐次工具调用。

```powershell
$env:FASTI_ENABLE_CODEMODE = '1'
cargo run --locked --no-default-features --features llm,codemode-demo,file-tools --example interactive_agent
```

`codemode` 接收 `{"script":"…"}`。脚本写成同步函数体，用 `return` 返回 JSON 值。`callTool(name, args)` 只允许宿主已授权的 `read_file` 和当前已发布的 QuickJS 计算工具，失败时抛出异常。例如，先用普通 `create_tool` 创建倍增工具 `scale`，再用脚本处理工作目录下的 `numbers.json`。

```javascript
const values = JSON.parse(callTool("read_file", { path: "numbers.json" }));
const doubled = values.map(n => callTool("scale", { n }));
return { doubled, sum: doubled.reduce((a, b) => a + b, 0) };
```

脚本结果和按执行顺序排列的 `calls` 一起保存在外层工具结果中。`calls` 记录工具名及 `ok`、`error` 或 `denied` 状态，脚本报错时也保留已有记录。单次最多尝试 8 次调用，脚本和内层计算共用 200 ms 执行预算及取消信号。每个 QuickJS 运行时沿用 8 MiB 堆和 256 KiB 栈限制。计算工具在单独的 QuickJS 上下文运行。文件操作沿用现有读取工具的路径检查与协作取消。

模型直接调用 CodeMode 或动态计算工具时，参数上限为 16 KiB，最终 JSON 结果上限为 4 KiB。脚本内部每份工具参数、读取文本和计算结果默认各限 128 KiB，每个脚本累计最多 512 KiB。文本按 UTF-8 原文字节计，参数和计算结果按序列化的 JSON 字节计。把读取结果传给计算工具时，读取文本和后续参数分别计入累计量。宿主在启用 CodeMode 时通过 [DataLimits](../src/tool_management/codemode.rs) 配置这两项上限。

### 模型视角实操记录

据本轮提供的实操记录，一次流程共发生 24 次外部调用，含刻意触发的失败。流程完成了四阶段 Git 记录统计、动态工具创建与更新、CodeMode 组合、报告写入与编辑，以及 shell 核对。核对的实际变更量为新增 2,098 行、删除 214 行。

| 29B 试跑方式 | 已记录 token | 结果 |
| --- | ---: | --- |
| 普通调用 | 5,229 | 最终超时 |
| 自由 CodeMode 调用 | 12,163 | 两次脚本错误，退回普通调用后超时 |
| 用精确示例引导 CodeMode | 3,400 | 一次 CodeMode 实际执行 5 次内部调用，21.3 秒完整正确 |

在 `f382989` 的实测中，TeleChat3-438B-A24B 自主调用一次 CodeMode，内部 4 次 `read_file` 和 1 次 `git_stats` 均成功。共 2 次模型请求，耗时 38.8 秒，使用 5,352 token。最终统计为新增 2,098 行、删除 214 行，与独立统计一致。本次记录未提供具体脚本。

这些是实操观察。各次的引导方式、完成状态和 token 记录条件有差别，无法据此得出严格同条件的性能结论。

## 独立三权装配与重启

启用 `governed-runtime`，并设置 `FASTI_GOVERNED_DIR`，即可用现有 `interactive_agent` 启动独立观察、决策和执行服务。应用通过现有 IPC 接入，执行进程由 `HandoverController` 启动和恢复。退出交互程序时关闭本次启动的服务；服务状态和授权记录保留在状态目录中，供下次启动核对和恢复。

在仓库根目录构建并运行。先按上文设置 `FASTI_API_KEY`、`FASTI_MODEL`，需要自定义模型服务时再设置 `FASTI_BASE_URL`。

```powershell
cargo build --locked --no-default-features --features governed-runtime --bin fasti-observer --bin fasti-decision --bin fasti-executor --example interactive_agent
$env:FASTI_SERVICE_BIN_DIR = Join-Path $PWD 'target/debug'
$env:FASTI_DECISION_POLICY = Join-Path $PWD 'examples/interactive_agent/policy.example.json'
$env:FASTI_GOVERNED_DIR = Join-Path $HOME '.fasti-local'
$env:FASTI_PERSIST_SESSION = '1'
& (Join-Path $env:FASTI_SERVICE_BIN_DIR 'examples/interactive_agent.exe')
```

Linux 使用同一构建命令，导出同名环境变量并运行 `target/debug/examples/interactive_agent`。状态目录请选用户专用、路径较短的本地目录，Unix 域套接字路径受平台长度限制。使用自定义 Cargo 目标目录时，相应调整 `FASTI_SERVICE_BIN_DIR`。

[策略示例](../examples/interactive_agent/policy.example.json)显式授权初始执行实例激活、模型创建和更新 `scale`，以及用户对该工具执行 `/pin scale`、`/unpin scale`、`/unload scale`。根据需要编辑策略副本。系统在首次启动时申请激活，之后用同一状态目录恢复持久实例和原代次。

`/exit` 后用相同配置再次运行即可恢复已固化工具和治理记录。`FASTI_PERSIST_SESSION=1` 将对话写入 `session.jsonl` 并在重启时恢复对话和关闭遗留调用。省略此设置时每次使用内存会话。持久会话包含历史正文和工具回灌，请按本地会话数据管理。有效工具只从 `tools.json` 恢复，未固化定义即使出现在历史消息里也不会注册。

授权或服务故障时成长暂停，普通对话和已有工具继续工作。已消费且结果不明时沿用执行权冻结和核对流程。观察文件是事实记录，服务异常终止时可能存在缺口。通过决策 ID 关联决策和执行事实，模型提案还带有运行 ID 和工具调用引用。模型密钥只用于交互进程。

当前这组入口提供的是**受授权约束、可审计的有限成长链路**：工具变更由模型或用户命令发起，失败证据更新需要显式 `/check`，恢复策略更替需要显式 `/recovery`，并非后台持续运行的通用全自动自成长。尚未支持任意模块自动发现、任意代码变更自动发布或无人值守的全系统自我修复。

构建后可用标准库模拟 OpenAI 流式接口的端到端验收，无需真实模型密钥。

```sh
python tests/governed_runtime.py target/debug
```

### 显式启用 PowerShell 外部脚本执行器

`governed-runtime` 已包含 `script-executor`，但外部脚本执行器默认关闭，模型不能打开或替换解释器。仅当宿主在启动交互式 Agent 前显式设置 `FASTI_ENABLE_POWERSHELL=1`，并用 `FASTI_POWERSHELL_PATH` 指定可信解释器的绝对路径时，交互进程才注册 `powershell` 执行器；未设置或为 `0` 时不注册。交互进程启动的独立决策子进程会同步收到 `FASTI_DECISION_SCRIPT_EXECUTOR=1/0`，决策端据此装配相同的外部脚本初筛契约。关闭时，脚本申请会在初筛被拒绝，已保存的脚本候选也不能试用或加载。

```powershell
$env:FASTI_ENABLE_POWERSHELL = '1'
$env:FASTI_POWERSHELL_PATH = (Get-Command pwsh).Source
cargo build --locked --no-default-features --features governed-runtime --bin fasti-observer --bin fasti-decision --bin fasti-executor --bin fasti-script-fixture --example interactive_agent
```

决策策略还必须用 `"executor": "powershell"` 显式授权脚本变更和试用。未写 `executor` 的旧规则只匹配 QuickJS 或不带执行器的变更，不会隐式允许外部脚本；同名 QuickJS 规则也不能复用于脚本。

```json
{
  "proposer": {"kind": "model", "id": "agent-model"},
  "target_kind": "tool",
  "target_id": "ps_tool",
  "operations": ["create_tool", "update_tool"],
  "executor": "powershell",
  "implementation_version": "approve",
  "acceptance": {"status": "applied"}
}
```

在 `你>` 提示符输入 `/growth-trial <申请 ID 或工具名> <JSON 输入>`，会对指定候选申请提交一次 `trial_tool` 决策，获批后按原脚本快照执行并输出试用结果。试用与正式发布分别授权：试用不注册工具、不固化定义、不改变候选状态、工具存储或目录；`/growth-load` 仍需单独获批。试用经既有工具执行管线运行，并写入 `tool.trial.started`、`tool.trial.ended`、`tool.trial.skipped`、`tool.trial.fact` 事实，包含申请 ID、决策 ID、脚本摘要、实际调用结果与错误；未配置观察出口时拒绝运行试用。

脚本按宿主账户权限执行，具有访问文件系统和网络的完整宿主权限。试用只在独立 `Revision` 上运行，**不是 OS 安全沙箱**；临时目录、快照目录和工作目录都不构成隔离。

### 显式证据检查

在独立三权模式下设置 `FASTI_EVIDENCE_RULE` 为[参考规则](../examples/interactive_agent/evidence-rule.example.json)的路径。将以下两条规则加入用户决策策略的 `rules`。第一条允许模型创建参考工具，第二条允许决策进程依据证据提出的更新。

```json
[
  {
    "proposer": {"kind": "model", "id": "agent-model"},
    "target_kind": "tool",
    "target_id": "sum_values",
    "operations": ["create_tool"]
  },
  {
    "proposer": {"kind": "system", "id": "evidence_growth"},
    "target_kind": "tool",
    "target_id": "sum_values",
    "operations": ["update_tool"]
  }
]
```

创建名称为 `sum_values` 的 QuickJS 工具，将 `implementation` 设为参考规则的 `before`，参数为含 `values` 数组的 JSON 对象。让模型调用 `{"values":[2,null,5]}`，收到失败结果后输入 `/check sum_values`。获准更新后，用同一参数再调用会得到 `7`。离线端到端测试自动执行这些步骤，并核对合法整数输入和拒绝路径。

每次检查只处理当前运行实例中过去五分钟内的真实失败，要求工具发布版本、当前实现和错误摘要匹配。决策服务每条事实最多生成一次提案，拒绝也记为已处理。重启后的检查使用新观察会话。观察继续记录事实，实际更新沿用决策授权与独立执行，未固化的新版定义按原工具恢复规则处理。

### 受治理的模型恢复策略

首次启动时设置 `FASTI_GOVERN_RECOVERY=1`，独立三权入口会装配 `no-retry` 作为初始策略。授权更替时，将下列规则加入决策策略的 `rules`。

```json
{
  "proposer": {"kind": "user", "id": "local_cli"},
  "target_kind": "module",
  "target_id": "recovery_policy",
  "operations": ["replace"]
}
```

在对话轮次之间输入 `/recovery bounded-retry`。获准后，可恢复的瞬时错误最多重试一次，退避从 50 毫秒起，等待上限为 500 毫秒。要切回，输入 `/recovery no-retry`。两种操作都经过决策与独立执行。

选定策略、模块版本和决策 ID 保存在状态目录的 `recovery-policy.json`。重启用同一状态目录恢复，执行代次沿用原记录。命令结果与后续策略动作均包含模块版本及决策 ID。已消费且结果未确认时沿用交接控制器的冻结规则。
