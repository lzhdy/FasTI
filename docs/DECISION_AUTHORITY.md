# 决策权与执行权

`decision-authority` 和 `execution-authority` 是两个默认关闭、独立于 L0–L3 的横向特性。决策端审核目标、范围和验收条件。执行端选择能力、实施变更并反馈结果。观察系统记录事实。单独编译执行权无需 SQLite、工具管理或观察系统。

## 契约与装配

- `Authority::decide` 接收即时提案。`ProposalSource` 供观察事件或定期分析接入。提案包含发起者、目标类别与标识、当前版本、操作、范围、确切 JSON 内容及证据引用。发起者由可信适配器提供。
- `Policy::evaluate` 给出许可或拒绝及理由。`Policy::acceptance` 为批准的变更指定验收条件。决策记录和授权同时绑定这些条件。旧记录仍可查询。
- [交付契约](../src/authority_contracts.rs)包含可序列化的 `Authorization`、`Receipt` 和 `ExecutionReport`。授权和回执携带不同的一次性随机凭据。决策记录、模型消息和观察事实均不保存凭据。
- [执行权](../src/execution_authority.rs)通过 `ExecutionAuthority::execute` 在传入的 `Capability` 集合中选择唯一匹配项。`supports` 和 `current` 只读。执行端将现场变更与授权比对，再通过 `DecisionPort::consume` 申请消费。没有匹配能力、匹配不唯一或现场不符时不实施变更。
- 决策端核对凭据、持久记录、目标、版本、操作、范围、内容、验收条件和时效。存储原子地把 `Ready` 改为 `Consumed` 后，决策端复核时效并交付回执。执行端只对获准变更调用一次 `apply`。可信能力必须拒绝无法满足的条件，按实际效果返回结果。
- `DecisionPort::report` 使用回执关联执行结果。决策端记录 `Succeeded` 或 `Failed`，重复报告无法改写终态。`Execution.result` 与 `record_error` 分开返回。终态写入故障会暂停后续成长，已消费授权不会重放。
- `DecisionStore` 可替换。SQLite 后端独立持久化，支持 `Authority::get` 与 `recent` 查询。安装观察出口时，`decision.proposed`、`decision.decided`、`decision.execution` 和记录异常 `decision.recording` 共用决策 ID。观察信息只用于关联。

## 工具目录接入

受治理工具需要同时启用 `decision-authority`、`execution-authority` 和 `tool-management`。缺少执行特性时，`Growth::managed` 暂停所有变更，普通对话和已恢复工具仍可用。`Growth::new` 仍供显式选择非治理模式的应用使用。受管理目录没有回退到该模式的路径。

[工具适配器](../src/tool_management/managed.rs)接受默认条件 `{"status":"applied"}` 或指定变更后目录代数的 `{"generation":2}`。代数按工具名计数，涵盖固化和卸载等变更，与动态工具的发布版本分开。其余条件在装配或写入前拒绝。

`Growth::managed` 在首次发布工具列表后封闭可信初始化。已固化工具在初始化期间从受信任的应用工具存储恢复。运行期的模型创建、更新、直接目录 API、固化、取消固化和卸载共用决策入口。工具目录的代数在每次获准的成功变更后递增。异步模型编辑先获得绑定到当前请求快照的授权，后续在步边界重新核验当前代数和定义，持久化消费授权后才装配并发布。拒绝会作为工具错误回灌。步边界执行失败会作为下一步上下文出现。若工具已发布但决策终态写入失败，下一步仍会收到已发布的工具和明确的记录异常说明，后续工具变更暂停。

交互示例启用两项特性后采用一个确定性策略，允许模型创建 QuickJS 工具，允许本地用户用 CLI 执行固化、取消固化和卸载。模型更新由该示例策略拒绝。其他应用可以注入自己的策略。缺少决策数据库或写入失败时，受管理的变更暂停。普通对话和已有工具调用继续使用当前目录。

在配置好模型环境变量后，可用以下命令启动。观察目录为可选项。

```powershell
$env:FASTI_DECISION_DB = Join-Path $PWD 'fasti-decisions.sqlite'
$env:FASTI_OBSERVATION_DIR = Join-Path $PWD 'fasti-facts'
cargo run --locked --no-default-features --features llm,quickjs,decision-authority,execution-authority,observability --example interactive_agent
```

## 离线验收

```powershell
cargo test --locked --no-default-features --features decision-authority,execution-authority,quickjs,observability --test decision_authority
cargo test --locked --no-default-features --features decision-authority,quickjs --lib tool_management::tests
cargo test --locked --no-default-features --test minimal_core
```

## 本次边界

本轮只迁移工具目录的创建、更新、固化、取消固化和卸载。普通工具调用、可信初始装配和恢复保持原路径。其他成长域尚未接入。

当前使用进程内 `DecisionPort`，离线测试对授权、消费请求、回执和报告做 JSON 往返。未实现 IPC、远程身份认证或跨进程时钟协调。传输端须保护凭据并认证双方。凭据及单调时钟期限只在签发服务内存中有效，重启后失效。

工具存储与授权消费分属不同事务。消费后崩溃或终态写入失败可能留下 `Consumed` 记录，需要宿主核实实际状态。没有自动恢复、重试或补偿。SQLite 文件权限与已授权恢复文件由宿主管理。
