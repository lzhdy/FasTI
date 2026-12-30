# 决策权

`decision-authority` 是默认关闭的横向特性。它独立于 L0–L3。观察系统保存运行事实，决策模块评估提案并保存决定，工具目录验证并消费授权后执行变更。

## 契约与装配

- **提案**包含发起者、目标类别与标识、当前版本、操作、范围、确切 JSON 变更内容及证据引用。目标和操作名是开放字符串。发起者身份由可信宿主或接入适配器提供。模型工具参数不提供发起者或授权字段。
- **策略**通过 `Policy` 注入。策略声明决策者和版本，返回许可或拒绝及理由。`Authority::decide` 处理即时请求。`ProposalSource` 留给宿主接入观察事件或定期分析。
- **授权**只绑定单个提案的确切变更。执行适配器传入当前版本和实际内容。`Authority::execute` 校验实例、有效期、范围、操作和内容，先持久化消费，再执行。授权由当前决策实例签发，不从磁盘记录重建。策略和能力范围由可信宿主装配。决策权自身的配置变更不通过本入口批准。
- **存储**通过 `DecisionStore` 替换。本地 SQLite 后端使用独立数据库和同步提交，提供 `Authority::get` 与 `recent` 查询。决策记录含提案、策略、状态和执行错误。适配器只存变更定义及运行、操作和证据引用。对话正文仍归原会话系统。
- **观察**在启用 `observability` 并安装观察出口时记录 `decision.proposed`、`decision.decided` 与 `decision.execution`，使用相同的决策 ID。观察侧的关联信息只补充记录。策略不读取这些自动补充的信息。

## 工具目录接入

`Growth::managed` 在首次发布工具列表后封闭可信初始化。已固化工具在初始化期间从受信任的应用工具存储恢复。运行期的模型创建、更新、直接目录 API、固化、取消固化和卸载共用决策入口。工具目录的代数在每次获准的成功变更后递增。异步模型编辑先获得绑定到当前请求快照的授权，后续在步边界重新核验当前代数和定义，持久化消费授权后才装配并发布。拒绝会作为工具错误回灌。步边界执行失败会作为下一步上下文出现。若工具已发布但决策终态写入失败，下一步仍会收到已发布的工具和明确的记录异常说明，后续工具变更暂停。

交互示例启用该特性后采用一个确定性策略，允许模型创建 QuickJS 工具，允许本地用户用 CLI 执行固化、取消固化和卸载。模型更新由该示例策略拒绝。其他应用可以注入自己的策略。缺少决策数据库或写入失败时，受管理的变更暂停。普通对话和已有工具调用继续使用当前目录。

在配置好模型环境变量后，可用以下命令启动。观察目录为可选项。

```powershell
$env:FASTI_DECISION_DB = Join-Path $PWD 'fasti-decisions.sqlite'
$env:FASTI_OBSERVATION_DIR = Join-Path $PWD 'fasti-facts'
cargo run --locked --no-default-features --features llm,quickjs,decision-authority,observability --example interactive_agent
```

## 离线验收

```powershell
cargo test --locked --no-default-features --features decision-authority,quickjs,observability --test decision_authority
cargo test --locked --no-default-features --test minimal_core
```

## 本次边界

身份认证、SQLite 文件权限及已授权恢复文件由宿主管理。授权消费与工具存储分属不同事务。如果在两者之间崩溃，决定可能保持已消费且无终态。重启后查询记录并由宿主核对实际状态，系统不会自动重放。已发出但未消费的授权随决策实例结束失效。首版仅接入工具成长，不包括后台分析、评分、跨进程授权交接或其他成长域的执行器。
