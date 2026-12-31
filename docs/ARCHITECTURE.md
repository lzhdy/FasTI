# FasTI 当前架构交接

`master` 是后续开发主线。本文按当前实现描述内核边界与已落地能力；历史交接提交和旧方案仅用于追溯。协作范围见[根目录约定](../AGENTS.md)。

## 最小内核与依赖方向

箭头表示依赖方向。**L2 → L1 → L0**，L2 也直接使用 L0 契约。外层按需调用内层，L0–L2 可在关闭所有默认特性时独立编译。

| 层级 | 职责与代码入口 |
| --- | --- |
| L0 通用契约 | [contracts](../src/contracts/mod.rs) 定义消息、事件、输入、模型、工具和取消契约。普通文本可省略来源和定向。 |
| L1 会话状态 | [Session](../src/session_state.rs) 提供当前消息、收件箱投影和批量原子更新。自定义实现无需保存历史事件、维护序号检查点或接入数据库。 |
| L2 单 Agent 循环 | [Agent](../src/agent.rs) 处理输入、模型请求、工具执行与结果回灌，负责中止、错误和插队。策略通过[扩展接口](../src/ports.rs)接入。 |
| L3 可选运行时 | [task_runtime](../src/task_runtime.rs) 提供任务执行与调度能力。[agent_task](../src/agent_task.rs) 把任务接到 Agent。 |
| L4 可选连接与编排 | [Host](../src/host.rs) 提供 HTTP 等外部接入。Host 与任务适配器共同解释[来源和定向](../src/agent_task/input_metadata.rs)，保留旧输入协议。 |

层级描述职责，Cargo 特性决定实际装配。[Cargo.toml](../Cargo.toml) 默认开启完整装配。`task-runtime` 启用 L3，当前 `host` 和 `sqlite` 都会带入它。`jsonl`、`llm`、`file-tools`、`observability` 也可按需启用。L4 是外层职责的称呼，没有同名特性。

## 三个独立治理域

**观察、决策、执行是平级的独立治理域，不是 L0–L2 的新层级，不是 L5，也不是第四种宿主权柄。** 它们横向服务于内核、L3/L4 和彼此，可分别安装、替换、退出；普通 Agent Loop 不依赖治理域才能运行。

| 治理域 | 当前职责与边界 |
| --- | --- |
| 观察 | [统一观察系统](OBSERVABILITY.md)通过公开 sink 接收模块主动暴露的事实，提供 JSONL/内存存储、查询、订阅和缺口健康状态；支持进程内和独立 `fasti-observer`。只记录身份、状态、消耗与脱敏诊断，不保存会话正文，不做证据整理、评分、分析或决策。 |
| 决策 | [决策权](DECISION_AUTHORITY.md)接收可信提案，按可替换 `Policy` 和证据规则审核，持久化决策并签发一次性授权。正式入口为 `fasti-decision`，支持进程内 `Authority`、Unix 域套接字和 Windows 命名管道；未匹配策略的提案默认拒绝。 |
| 执行 | [执行权](DECISION_AUTHORITY.md#独立执行进程)通过唯一匹配的 `Capability` 核对现场、消费授权并实施获批变更。支持进程内执行和独立 `fasti-executor`，以及当前执行实例的受控交接、恢复和获批回滚；不得绕过授权直接修改被治理模块。 |

观察故障不阻断 Agent；决策或执行不可用时，受治理的成长暂停，普通对话与已有工具仍可继续。授权、回执和通信凭据不进入决策记录、模型上下文或观察事实。

## 当前已验证的成长链路

- **工具目录**：模型或受信任用户发起创建、更新、固化、取消固化和卸载；决策授权后，由执行端核对目标、版本、范围和确切内容，再调用 QuickJS 工具管理能力。异步模型编辑还会在步边界复核目录代数。
- **失败证据辅助更新**：交互示例的 `/check <工具名>` 显式触发当前工具失败证据检查；证据匹配后形成更新提案，仍须经过决策和独立执行。这不是观察器自行分析，也不是后台无条件自动修复。
- **模型恢复策略**：启用 `FASTI_GOVERN_RECOVERY=1` 后，`/recovery no-retry|bounded-retry` 可申请替换现有恢复策略；获批后由模块能力持久化并热切换，当前支持无重试和一次有界重试。
- **执行实例生命周期**：首个实例激活、受控代次交接、故障后的显式恢复及获批回滚已有独立流程；它们保证执行入口与授权代次一致，不等于通用软件升级或任意模块更替平台。

除上述链路外，普通工具调用、可信初始装配和会话恢复仍走原路径；尚未实现任意模块的自动发现、通用代码生成后自动发布、无人值守的全系统自我修复或跨模块自主成长。

## 已完成的接入方式

从 [minimal_core.rs](../tests/minimal_core.rs) 和 [MemorySession](../tests/support/memory_session.rs) 开始。用 `Agent::with_session(Box::new(model), state)` 注入模型与会话，调用 `agent.run("你好").await` 即可对话。需要工具时用 `.tool(...)` 注册。`Agent::new` 仍提供默认内存 Ledger 装配。

| 需要调整的行为 | 现有扩展点 |
| --- | --- |
| 会话读写 | 实现 `Session::messages`、`inbox_projection`、`apply`。更新失败时保留原状态。 |
| 模型和工具 | 实现 `Model::stream`、`Tool::run`。可用 `Registry` 装配工具集，用 `ToolHook` 和 `ToolRunner` 控制调用前后处理与执行。 |
| 请求准备 | 通过 `Agent::turn_hooks` 注入 `TurnHooks`。`prepare_request` 可更新系统提示、调用选项、模型和工具集。 |
| 临时上下文 | `transform_messages` 接收 `MessagePhase::BeforeRequest` 或 `Overflow`，只替换出站消息。默认不压缩。持久摘要可选用 [Ledger 压缩适配](../src/agent/session_adapter.rs) 和 `Compactor`。两条路径每步共用一次超长恢复机会。 |
| 步末裁决 | `after_step` 一次返回 `(StepDecision, Option<HookUpdate>)`。确认继续并记录 `StepEnded` 后，先写入 `notes`，再应用配置。更新本身不触发续步。 |
| 准入、恢复与观察 | `Admission` 控制步前准入，[RecoveryPolicy](../src/recovery.rs) 控制请求错误恢复。`StreamSink` 和 `LoopSink` 分别观察模型流和循环事件。 |

账本保留模型原始回复。L1 按步骤投影已配对的工具调用与结果，过滤空白或重复 ID 以及未闭合的调用组，并通过上下文提供结构化诊断。模型返回非法 ID 时拒绝整批执行。恢复只闭合可唯一关联的调用，已启动但缺少结果的调用标记为 `unknown`，由模型或用户确认，恢复流程不重放工具。不同步骤可复用同一个 ID。

默认无工具调用时结束。有工具调用时，先执行并记录结果，再回灌模型。若全部工具要求终止，默认收尾。策略可用 `End` 结束、`Inject` 追加输入，或用 `ContinueOnce` 在原本会结束时额外请求一次，每轮最多一次。中止、失败和输出截断保留各自的结果。

运行中可用 `SteerHandle` 提交 `Turn::new(...).steer()`，由循环在步边界接收。普通后续输入在轮边界处理。`CancelToken` 提供协作式取消。

## 已通过的三个最小核心场景

以下三个公开 API 测试在 `6eba644` 上通过。测试使用本地无状态模型和自定义内存会话，无需服务密钥、数据库或 Host。在仓库根目录使用[指定的 Rust 工具链](../rust-toolchain.toml)运行。

```sh
cargo test --locked --no-default-features --test minimal_core
```

| 测试名 | 已验证的行为 |
| --- | --- |
| `conversation_keeps_history_without_tools` | 不注册工具，三轮输入依次得到完整路线“杭州 → 苏州 → 南京”。 |
| `model_uses_the_injected_tool_result` | 注入工具后，调用与结果的 ID 匹配，模型根据回灌结果回答“杭州 → 绍兴”。 |
| `two_agents_continue_independently_from_a_settled_session` | 从已结束且无未结算输入的“杭州”会话复制两份状态，各自装配 Agent。两边使用同一请求键分别续到宁波和黄山，消息和收件箱相互独立，原会话保持不变。 |

只验证一个场景时，在上述命令末尾追加 `-- --exact 测试名`。只检查最小库编译时运行 `cargo check --locked --no-default-features --lib`。

## 启动与重启

普通 OpenAI 兼容对话使用 `live_chat`；需要本地工具固化时使用 `tool-growth-demo`，具体模型环境变量和 PowerShell 命令见[交互式示例](LIVE_CHAT.md)。

独立三权的已装配入口是 `interactive_agent`，不是新增的 `fasti-governor` 或宿主权柄。配置好 `FASTI_API_KEY`、`FASTI_MODEL`（以及可选的 `FASTI_BASE_URL`）后，Linux/macOS 可使用：

```sh
cargo build --locked --no-default-features --features governed-runtime \
  --bin fasti-observer --bin fasti-decision --bin fasti-executor \
  --example interactive_agent
export FASTI_SERVICE_BIN_DIR="$PWD/target/debug"
export FASTI_DECISION_POLICY="$PWD/examples/interactive_agent/policy.example.json"
export FASTI_GOVERNED_DIR="$HOME/.fasti-local"
export FASTI_PERSIST_SESSION=1
target/debug/examples/interactive_agent
```

Windows PowerShell 的对应命令、可选证据检查和恢复策略配置见[独立三权装配与重启](LIVE_CHAT.md#独立三权装配与重启)。程序启动时会拉起本次使用的观察、决策和执行进程，退出时关闭它们；再次使用**同一个 `FASTI_GOVERNED_DIR`** 启动，即可恢复决策 SQLite、工具 JSON、交接状态和所选恢复策略。`FASTI_PERSIST_SESSION=1` 还会恢复 `session.jsonl` 的对话正文；不设置时仍使用内存会话。已固化工具从 `tools.json` 恢复，未固化定义不会仅因出现在历史消息中而注册。

`HandoverController::start` 在交互程序启动时显式核对并恢复执行实例；其他宿主也必须显式调用，不存在后台自动恢复服务。若存在未知消费结果、持久记录与决策不一致或授权冻结，系统保持暂停并等待核对，不自动重放。单独启动观察和决策进程的方式分别见[观察系统](OBSERVABILITY.md#独立观察进程)与[决策服务](DECISION_AUTHORITY.md#独立服务启动)。

## 暂缓事项与工作方式

当前暂停架构重构。复制示例依赖具体会话可独立复制，且只覆盖已结算状态。运行中快照、分支树、子代理框架和多任务编排均不在本次内核交接范围内。现有可选运行时与持久化适配继续保留。

后续一次只处理一个已确认任务，按需验证，报告后停止。历史 [BACKLOG](BACKLOG.md) 和[自动推进主线记录](MAINLINE.md) 供追溯既有决策，不自动恢复或晋级任务。无需在接手时重做全仓审查。
