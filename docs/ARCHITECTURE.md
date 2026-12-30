# FasTI 当前架构交接

`master` 是后续开发主线，已纳入 `refactor/core-layering` 的验收提交 `de406b6`。目标是开放、简洁、可组合的单 Agent 内核。协作范围见[根目录约定](../AGENTS.md)。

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

[统一观察系统](OBSERVABILITY.md)是独立于 L0–L2 与会话账本的横向设施：模块通过公开 sink 主动暴露事实，观察器提供 JSONL/内存存储、查询、订阅和缺口健康状态；同一套契约既可进程内使用，也可通过可替换传输发送给独立 `fasti-observer` 进程。它只记录身份、状态、消耗与诊断，不保存会话正文，不做分析或决策；未安装观察器时不改变 Agent 运行。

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

## 暂缓事项与工作方式

当前暂停架构重构。复制示例依赖具体会话可独立复制，且只覆盖已结算状态。运行中快照、分支树、子代理框架和多任务编排均不在本次内核交接范围内。现有可选运行时与持久化适配继续保留。

后续一次只处理一个已确认任务，按需验证，报告后停止。历史 [BACKLOG](BACKLOG.md) 和[自动推进主线记录](MAINLINE.md) 供追溯既有决策，不自动恢复或晋级任务。无需在接手时重做全仓审查。
