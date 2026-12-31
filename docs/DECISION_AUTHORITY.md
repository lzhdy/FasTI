# 决策权与执行权

`decision-authority`、`execution-authority` 和 `decision-ipc` 是默认关闭、独立于 L0–L3 的横向特性。观察、决策、执行是三个平级、可替换的治理域，不是内核新增层级或第四种宿主权柄。决策端审核目标、范围和验收条件，执行端选择能力、实施变更并反馈结果，观察系统只记录原始事实。单独编译执行权无需 SQLite、工具管理或观察系统。

## 契约与装配

- 稳定契约位于 [authority_contracts](../src/authority_contracts.rs)。保留 `Authorization`、`Receipt`、`ExecutionReport` 和 `DecisionPort` 语义，并提供 `DecisionService` 提交提案（`decide`）及只读查询（`get`、`recent`）。`Authority` 与本地 IPC 客户端实现同一组契约，工具管理只依赖契约而不依赖具体 `Authority`。
- `Authority::decide` 接收即时提案。`ProposalSource` 供观察事件或定期分析接入。提案包含发起者、目标类别与标识、当前版本、操作、范围、确切 JSON 内容及证据引用。发起者由可信适配器提供。
- `Policy::evaluate` 给出许可或拒绝及理由。`Policy::acceptance` 为批准的变更指定验收条件。决策记录和授权同时绑定这些条件。旧记录仍可查询。
- [交付契约](../src/authority_contracts.rs)包含可序列化的 `Authorization`、`Receipt` 和 `ExecutionReport`。授权和回执携带不同的一次性随机凭据。决策记录、模型消息和观察事实均不保存凭据。
- [执行权](../src/execution_authority.rs)通过 `ExecutionAuthority::execute` 在传入的 `Capability` 集合中选择唯一匹配项。`supports` 和 `current` 只读。执行端将现场变更与授权比对，再通过 `DecisionPort::consume` 申请消费。没有匹配能力、匹配不唯一或现场不符时不实施变更。
- 决策端核对凭据、持久记录、目标、版本、操作、范围、内容、验收条件和时效。存储原子地把 `Ready` 改为 `Consumed` 后，决策端复核时效并交付回执。执行端只对获准变更调用一次 `apply`。可信能力必须拒绝无法满足的条件，按实际效果返回结果。
- `DecisionPort::report` 使用回执关联执行结果。决策端记录 `Succeeded` 或 `Failed`，重复报告无法改写终态。`Execution.result` 与 `record_error` 分开返回。终态写入故障会暂停后续成长，已消费授权不会重放。
- `DecisionStore` 可替换。SQLite 后端独立持久化，支持 `Authority::get` 与 `recent` 查询。安装观察出口时，`decision.proposed`、`decision.decided`、`decision.execution` 和记录异常 `decision.recording` 共用决策 ID。观察信息只用于关联。

## 有效执行实例契约

- `Authority` 通过 `DecisionService::execution_instance` 读取持久化的当前执行实例 `ExecutionInstance { identity, version, generation }`。SQLite 存储使用单行 `execution_instance` 表保存该记录，重启不会重置单调递增的 `generation`。
- 执行实例切换必须提交受治理的 `ExecutionActivation { identity, version, expected_generation }` 变更决策（目标 `execution_domain` / `executor`，操作 `activate_instance`，目标版本等于 `expected_generation`）。经策略批准后，调用 `DecisionService::activate_execution_instance`（进程内为 `Authority::activate_execution_instance`）原子地标记决策 `Succeeded` 并按 `expected_generation` 比较更新实例记录，新代次严格加一。存在当前实例时，必须通过 `pause_execution_admission_for` 将准入暂停绑定到同一次获批交接决策及当前代次，激活事务内再次核对绑定、无未到终态的 `Consumed` 变更及决策状态；普通无参 `pause_execution_admission` 只产生未绑定暂停，不能用于激活。不满足时拒绝且不覆盖当前实例。代次不匹配、授权重复或并发冲突时拒绝；多个并发切换只有一个成功。
- 批准的授权与决策记录绑定签发时的有效实例。绑定授权只能通过独立执行会话的 `DecisionPort::consume_for_instance` 消费；决策存储在同一原子事务内核对决策 `Ready` 状态、有效实例与准入暂停状态后再转为 `Consumed`，暂停或实例切换与消费检查交错时旧代次不会被消费。普通 `consume` 拒绝绑定授权，避免进程内执行或旧入口绕过。独立消费要求授权已绑定实例。实例失效或绑定不符时返回明确错误，不消费授权、不调用能力也不自动重放；即使回滚到相同的身份和版本，新代次也拒绝旧代次签发的凭据。切换决策只能通过激活入口实施，不能走普通变更消费。
- 交接恢复准入使用 `resume_execution_admission_for` 并只能释放同一获批交接的绑定暂停：决策仍为 `Ready` 且当前实例等于暂停时的期望代次（激活未生效回退），或决策已 `Succeeded` 且当前实例等于该交接的目标代次时才允许；普通 `resume_execution_admission` 遇到绑定暂停会被拒绝。绑定暂停与恢复入口同样核验授权凭据和有效期，伪造或过期授权被拒绝且不改变准入。旧代次授权、旧交接或普通暂停均不能绕过当前代次释放准入。接管失败遗留的旧绑定仅在绑定期望代次已不等于当前实例时允许被新的获批回滚交接重绑；获批激活成功后，该交接凭据在有效期内仍可用于释放绑定暂停。
- 没有执行实例记录的存储或旧决策记录保持原有未绑定行为，现有独立执行和普通 Agent 流程兼容。绑定模式下受管理工具目录若未装配独立执行进程，直接拒绝进程内执行。进程启动、更替编排、接管核对与获批回滚由 `execution_authority::handover` 提供，见下文。

## 本地进程间适配器

`decision-ipc` 特性在 [decision_authority::ipc](../src/decision_authority/ipc.rs) 提供一个可替换的本地适配器，用于把决策权放到独立进程：

- 决策进程通过 `DecisionServer::bind` 持有 `Authority`、策略和 SQLite 决策库；客户端通过 `DecisionClient::new` 仅配置本地套接字路径、客户端标识和通信凭据，不持有数据库句柄，不能直接修改决策记录。
- Unix 只监听本地域套接字，套接字文件权限设为 `0600`，宿主应放在仅当前用户可访问的目录中；Windows 使用 `\\.\pipe\...` 本机命名管道，并通过安全描述符限制为所有者和 SYSTEM。两种传输均使用长度前缀 JSON 帧，大小上限为 16 MiB，不提供 TCP 或远程网络回退。
- 每个 `ServerCredential` 绑定客户端标识、32 字节通信凭据和允许提交的发起者列表。连接时双方用随机挑战和 HMAC-SHA256 相互认证，不在传输中发送通信凭据原文。服务端在处理提案前核对提案发起者属于该客户端允许的列表；伪造发起者在写入决策记录前被拒绝。
- 客户端在连接、认证、协议或 IO 异常时将自身置为暂停并返回不含凭据的固定错误。暂停状态保持到宿主替换客户端为止，不自动重连、重试、重放消费或报告。服务端正常返回的策略拒绝和存储错误不改变连接状态；存储错误仍由决策权暂停后续变更。
- 客户端通过 `DecisionService` 与 `DecisionPort` 接入执行权和工具管理。决策权仍只在服务端签发授权、保存一次性凭据并核验消费。独立决策进程可持有并查询记录，不依赖运行域生命周期。
- 成长申请走同一 IPC 与身份边界，协议版本仍为 `2`，成长请求/响应为兼容新增操作。`SubmitGrowthApplication` 与 `SubmitGrowthApplicationDocument` 在落库前核对申请发起者（文档提交先提取 `applicant.kind/id`）必须属于该客户端 `ServerCredential.proposers`，且拒绝空身份与 `system:evidence_growth`；不可信提交返回固定错误且不产生记录。评审、待评审扫描与授权取用按记录中的申请发起者执行同一校验，伪造记录不能触发评审或签发授权；其余成长查询与标记操作同样要求已认证连接。
- 客户端可调用 `set_growth_feedback_delivery` 配置本地活跃会话路由。`DecisionClient::deliver_pending_growth_feedback` 通过 IPC 读取待处理反馈，先在本地经 `SessionFeedbackRouter` 投递到仍活跃的会话，再调用 `MarkGrowthFeedbackDelivered` 由服务端以 `Pending -> Delivered` 条件写入幂等确认；未投递或会话已结束的反馈保持待处理。进程内 `Authority` 直接投递时同样以条件写入确认。反馈状态、投递时间与决定记录持久化，重复投递不会重复确认或唤醒模型。

`tests/fixtures/decision_service.rs` 是仅用于离线验证的进程夹具，不是产品入口。集成测试通过真实子进程验证工具创建、更新、拒绝、执行结果回传、运行域退出后的只读查询、重启、断开与结果不明、伪造凭据与重复消费。

当前边界：Unix 域套接字在 Linux 离线治理测试中验证；Windows 命名管道由 `decision_windows` 真实进程测试覆盖。Windows 读写超时仍未与 Unix 的 10 秒超时完全对齐；断线、认证和请求错误已有测试，对端长期停滞需另行处理。其他平台编译为明确返回不可用的占位实现，没有网络回退。进程内 `Authority` 装配方式不受影响。

## 独立服务启动

`fasti-decision` 是正式独立入口，复用 `Authority`、`DecisionService` 与 `SqliteDecisionStore`，不包含测试用策略或崩溃注入。启动必须提供 `FASTI_DECISION_POLICY` 指向的 JSON 策略文件；`rules` 为空即全部拒绝，未匹配任何规则的提案也一律拒绝。策略仍是实现 `Policy` 的可替换组件，JSON 规则只是内置的一种宿主配置。

```json
{
  "decider": {"kind": "policy", "id": "local-json"},
  "version": "local-json-1",
  "rules": [{
    "proposer": {"kind": "model", "id": "agent-model"},
    "target_kind": "tool",
    "target_id": "scale",
    "operations": ["create_tool"],
    "acceptance": {"status": "applied"}
  }]
}
```

必填环境变量：`FASTI_DECISION_DB`、`FASTI_DECISION_SOCKET`、`FASTI_DECISION_CLIENT_ID`、`FASTI_DECISION_PROPOSERS`、`FASTI_DECISION_POLICY`，以及 `FASTI_DECISION_TOKEN_FILE` 或 `FASTI_DECISION_TOKEN`。令牌为 32 字节的 64 位十六进制；推荐使用仅当前用户可读的令牌文件，避免出现在命令行。`FASTI_DECISION_PROPOSERS` 使用逗号分隔的 `kind:id` 白名单。可选 `FASTI_DECISION_TTL_SECS`（默认 30）、`FASTI_DECISION_READY_FILE` 和 `FASTI_DECISION_OBSERVER`；观察地址指向独立 `fasti-observer` 的监听地址，故障不会阻断决策服务。

`fasti-decision` 启动时注册 `tool_growth_screening()` 并允许申请 `tool:create` 与 `tool:update` 权限。外部脚本执行器默认关闭；仅当宿主为决策进程设置 `FASTI_DECISION_SCRIPT_EXECUTOR=1` 时，才装配允许外部脚本的初筛契约，并在缺少 `script-executor` 特性或平台不支持时拒绝启动。交互式示例会随 `FASTI_ENABLE_POWERSHELL` 同步该变量，模型不能自行开启或指定解释器路径。

策略规则可带 `implementation_version` 字段限定成长申请评审：带该字段的规则只匹配同实现版本的成长申请，普通提案匹配会跳过这类规则；未匹配的成长申请按拒绝记录。可用不同实现版本分别绑定批准或拒绝的显式规则，从而保持评审为确定性模拟策略，不引入真实大模型评审。规则还可带 `executor` 字段精确匹配工具变更的实际执行器（工具定义的 `executor`，试用变更取嵌套 `definition.executor`）；未写 `executor` 的旧规则只匹配 QuickJS 或不带执行器的变更，不会隐式允许外部脚本，同名 QuickJS 规则也不能复用于脚本。外部脚本的创建、更新和试用都须由带 `"executor": "powershell"` 的显式规则授权。`FASTI_DECISION_PROPOSERS` 须包含实际成长申请发起者（如 `model:agent-model`）；`system:evidence_growth` 即使列入白名单也不能作为成长申请发起者。

启用失败证据提案时还必须设置 `FASTI_EVIDENCE_RULE`、`FASTI_EVIDENCE_SESSION` 和 `FASTI_DECISION_OBSERVER`，并把 `system:evidence_growth` 加入发起者白名单。交互运行时会自动传递这些值；手工启动独立服务时需自行配置。

```powershell
$env:FASTI_DECISION_DB = 'D:\fasti\decisions.sqlite'
$env:FASTI_DECISION_SOCKET = '\\.\pipe\fasti-decision'
$env:FASTI_DECISION_CLIENT_ID = 'fasthi-runtime'
$env:FASTI_DECISION_PROPOSERS = 'model:agent-model,system:tool_catalog,user:test-operator'
$env:FASTI_DECISION_POLICY = 'D:\fasti\decision-policy.json'
$env:FASTI_DECISION_TOKEN_FILE = 'D:\fasti\decision-token.hex'
cargo run --locked --no-default-features --features decision-ipc,tool-management,observability --bin fasti-decision
```

Unix 将 `FASTI_DECISION_SOCKET` 设为 `0600` 权限的域套接字路径；Windows 使用完整的 `\\.\pipe\...` 名称。当前正式入口配置一个客户端凭据；`DecisionServer` 本身仍支持多个 `ServerCredential`。

使用同一决策数据库、策略和客户端配置重启服务后，历史决策记录仍可查询，新策略在重启后生效。授权票据和单调期限只保存在原服务内存中，因此旧授权重启后不能直接消费；记录中的 `Ready` 状态也不等于旧凭据仍可使用，需要重新提案或按宿主恢复流程核对，禁止自动重放。

## 工具目录接入

受治理工具需要同时启用 `decision-authority`、`execution-authority` 和 `tool-management`。缺少执行特性时，`Growth::managed` 暂停所有变更，普通对话和已恢复工具仍可用。`Growth::managed` 接受 `Option<Arc<dyn DecisionService>>`，可传入进程内 `Authority` 或本地 IPC 客户端。`Growth::new` 仍供显式选择非治理模式的应用使用。受管理目录没有回退到该模式的路径。

[工具适配器](../src/tool_management/managed.rs)接受默认条件 `{"status":"applied"}` 或指定变更后目录代数的 `{"generation":2}`。代数按工具名计数，涵盖固化和卸载等变更，与动态工具的发布版本分开。其余条件在装配或写入前拒绝。

`Growth::managed` 在首次发布工具列表后封闭可信初始化。已固化工具在初始化期间从受信任的应用工具存储恢复。运行期的模型创建、更新、直接目录 API、固化、取消固化和卸载共用决策入口。工具目录的代数在每次获准的成功变更后递增。异步模型编辑先获得绑定到当前请求快照的授权，后续在步边界重新核验当前代数和定义，持久化消费授权后才装配并发布。拒绝会作为工具错误回灌。步边界执行失败会作为下一步上下文出现。若工具已发布但决策终态写入失败，下一步仍会收到已发布的工具和明确的记录异常说明，后续工具变更暂停。

下面的进程内示例采用确定性策略，允许模型创建 QuickJS 工具，允许本地用户用 CLI 执行固化、取消固化和卸载；模型更新由该示例策略拒绝。其他应用可以注入自己的策略。缺少决策数据库或写入失败时，受管理的变更暂停，普通对话和已有工具调用继续使用当前目录。需要独立观察、决策和执行进程时，使用 `governed-runtime` 装配，完整步骤见[交互式示例](LIVE_CHAT.md#独立三权装配与重启)。

在配置好模型环境变量后，可用以下命令启动。观察目录为可选项。

```powershell
$env:FASTI_DECISION_DB = Join-Path $PWD 'fasti-decisions.sqlite'
$env:FASTI_OBSERVATION_DIR = Join-Path $PWD 'fasti-facts'
cargo run --locked --no-default-features --features llm,quickjs,decision-authority,execution-authority,observability --example interactive_agent
```

## 独立执行进程

默认装配沿用进程内执行。启用 `execution-ipc` 后，应用可以在首次发布目录前调用 `catalog.set_execution_client(Arc::new(ExecutionClient::new(address, key)))`。一经选择，断线时不会切回本地执行。装配示例见[联合测试](../tests/support/execution_process.rs)。

- **执行进程**。单独构建 `fasti-executor`，通过私有标准输入管道交付 32 字节随机密钥，读取标准输出首行的回环监听地址。每次部署使用新密钥，勿通过命令行、日志或模型消息传递。双方以随机挑战和 HKDF-SHA256 派生双向密钥，用 ChaCha20-Poly1305 认证和加密每帧。每个连接只处理一次请求，单帧上限 1 MiB，读写超时 15 秒。
- **实例绑定**。未配置执行实例的客户端与执行进程保持原有未绑定模式。绑定模式下，客户端通过 `ExecutionClient::with_instance` 指定期望实例，执行进程通过 `FASTI_EXECUTION_INSTANCE`（JSON 编码的 `ExecutionInstance`）或 `ipc::serve_with_instance` 配置自身身份、版本与代次；认证通道建立后双方在发送作业前核对实例一致。授权绑定的实例必须同时匹配客户端和执行进程，执行进程在消费和实施前拒绝不符的授权；消费后实施前运行端再次确认该实例仍有效。
- **能力与决策**。运行进程通过 `CapabilityRegistry` 注册借用的 `Capability`，只公布当前请求的匹配名称。执行进程选择唯一能力、核验现场并驱动消费、实施和回报。运行端只允许本次请求的顺序回调，复核目标、版本、范围、内容和验收条件。工具目录、QuickJS 和会话始终留在运行端。运行端转接已有 `DecisionService`，执行进程没有提案接口或决策数据库。
- **观察**。构建执行进程时加上 `observability`，将 `FASTI_EXECUTION_OBSERVER` 设为独立 `fasti-observer` 的本机监听地址。执行进程主动发送 `execution.*` 事实，使用决策 ID 关联，来源会话为 `executor-<PID>`。观察故障不决定变更结果。运行端可通过 `ExecutionClient::with_observer` 或 `ToolCatalog::set_execution_observer` 安装同一观察出口；后者会把出口传给已装配或随后装配的 IPC 客户端。仅在 IPC 中断时，运行端补充 `execution.delivery` / `execution.unknown`：未确认消费时为 `status=not_executed`，已消费或实施结果无法确认时为 `status=unknown`，已有真实结果时保留原结果并记 `status=interrupted`，若 apply 回复未送出则补一条真实的 `execution.apply`。正常执行路径不重复记录 apply，所有新增诊断均为固定文本，不包含授权、回执、凭据或原始传输错误。
- **恢复**。每个独立暂停的成长域使用一个客户端。传输或认证故障、结果不明时客户端暂停。对话和已有工具仍可用。应用显式调用 `reconnect` 查询中断决策并认证新地址。若状态为 `Ready`，仍有效的授权可由持有者显式重新提交，目录不会自动重放排队的编辑。若状态为 `Consumed` 且没有终态，客户端拒绝恢复，需核对实际效果。已有终态的授权不可复用。若运行端已实施但回报丢失，保留实际结果并独立返回记录异常。
- **平台**。执行、观察和独立决策进程均支持 Windows 与 Unix。Windows 联合测试可启动独立决策进程；Unix 联合测试另启决策进程。执行服务只监听回环地址，串行处理请求，进程监督、密钥分发和故障后的人工核对由应用负责。
- **自我更替与回滚**。`execution_authority::handover::HandoverController` 由当前有效的独立执行进程（V1）驱动获批的 `HandoverPlan`：运行端只提供控制通道、进程操作、路由与状态原语，V1 按顺序请求校验决策记录与计划匹配、启动并认证目标代次执行进程、按交接授权绑定暂停准入并按配置超时排空在途变更、持久化下一交接记录、原子激活有效实例、查询决策端持久记录确认实际代次，以及切换并按同一交接授权恢复准入。激活回应丢失但目标代次已生效时按实际记录对账继续；仅当旧实例仍生效时才恢复记录并保持旧实例。入口切换到新绑定进程并再次确认可用后才回收旧进程；接管失败保留失败代次、暂停域并等待获批回滚。暂停期间所有消费入口（包括直接持有的 `ExecutionClient`、绑定授权和独立激活入口）均被拒绝，活跃旧实例的在途变更未排空前不得激活新代次或产生消费重叠。旧句柄、旧代次授权和暂停域均被实际入口拒绝，不退回进程内执行。正常更替事件携带发起进程的 `driver_pid`。
- **重启恢复**。正常退出或异常中断后，宿主可显式再次调用 `HandoverController::start` 读取并核对持久 `HandoverState` 与决策端有效 `ExecutionInstance`。记录与有效实例一致且对应已获批并成功的交接目标时，恢复绑定同一身份、版本与代次的执行入口，仅更新 `active_pid`，不重置或递增 `generation`；`FileHandoverStore` 通过同目录 `.owner` 文件的 OS 跨进程排他锁拒绝活动控制器重复启动，锁由文件句柄持有并随进程退出自动释放，锁文件本身不依赖删除交接。若持久记录指向获批但尚未激活的下一交接而决策端仍为旧实例，则按已确认未激活状态回退到旧实例并重建历史交接元数据；若存在未到终态的 `Consumed` 变更，恢复后的控制器保持暂停并为客户端标记中断，禁止重放、新消费和切换，直到授权决策完成对账。持久记录无法与决策端有效实例及获批决策相互印证时拒绝自动恢复。重复启动或旧执行进程仍存活时拒绝创建第二个有效实例。恢复事件为 `handover.recovered`，不包含凭据。控制器通过弱引用向执行客户端提供准入门控，避免客户端句柄与控制器形成强引用环，确保正常释放时能停止旧执行进程并释放所有权锁。
- **获批回滚**。`RollbackPlan` 必须匹配原更替决策 ID，且目标版本位于原计划批准的 `rollback_scope` 内，并作为新代次重新激活；回滚授权绑定当前实际实例。当前执行进程仍可用时拒绝恢复入口；故障后无法由已死亡的活跃实例驱动时，只能通过显式 `execute_recovery` 恢复入口执行获批回滚，事件标明 `driver: "recovery"`，不伪装成已死亡实例仍在驱动。恢复入口只接受获批回滚。回滚失败时恢复原持久记录并保持既有暂停状态，禁止通过重放旧授权绕过。
- **观察与边界**。`handover.*`（含暂停、排空、激活、对账、切换、完成、阻塞、失败、恢复与 `handover.rollback.*`）写入独立观察系统，不含授权、回执或凭据。只支持当前执行域的受控代次更替，不实现通用软件升级平台或其他模块更新，不引入常驻宿主。持久记录写入半途、无法确认实际代次或结果未知时保持暂停并禁止自动重放；进程配置、密钥分发与故障后的人工核对仍由应用负责，不提供后台常驻的自动恢复；跨重启恢复需宿主显式调用 `HandoverController::start`。

## 成长申请与异步评审

成长申请复用现有 `Proposal`、`Change`、`References`、决策记录与执行边界，不引入第四权柄或独立工具管理系统。统一契约位于 [authority_contracts](../src/authority_contracts.rs)：

- `GrowthApplication` 固定通用字段：契约版本 `schema_version`（当前为 `1`）、申请来源与身份 `applicant`、成长目标 `goal`、变更对象与当前版本 `change.target`、操作与影响范围/具体实现 `change.operation/scope/payload`、实现版本 `implementation_version`、观察证据引用 `references.evidence_ids`、依赖 `dependencies`、所需权限 `permissions`、验收条件 `acceptance`，以及可选 `session_id` 与关联原申请的 `relation`。成长对象专属内容统一放入 JSON 对象 `extension`，由宿主注册的 `GrowthApplicationValidator` 校验。`GrowthApplication::proposal()` 直接投影为既有 `Proposal`。
- `ScreeningIssue { code, field, message }` 使用稳定字段路径，代码为 `missing_field`、`invalid_contract`、`permission_not_requestable`、`invalid_relation`、`unsupported_schema`。`ApplicationReceipt { application_id, status, screening_issues }` 为提交返回。`ApplicationStatus` 为 `screening_rejected`、`pending_review`、`rejected`、`approved`。
- `GrowthApplicationRecord` 持久化原始提交文档、可解析契约、筛查问题、评审结果与决策 ID；`GrowthCandidate` 由已通过初筛的记录派生，筛查失败不会成为候选。`ReviewResult` 记录批准/退回、决策 ID、理由、退回证据与时间。`GrowthFeedback` 记录关联申请、会话、决策、批准状态、理由、证据与 `pending/delivered` 状态，消息文本不含凭据。

`Authority` 新增与 `DecisionService` 同名的异步成长申请入口：`submit_growth_application`、`submit_growth_application_document`、`get_growth_application`、`growth_applications`、`growth_candidates`、`review_growth_application`、`review_next_growth_application`、`review_pending_growth_applications`、`growth_feedback`、`pending_growth_feedback`、`deliver_pending_growth_feedback`、`growth_application_grant`。默认策略方法 `evaluate_growth_application` / `acceptance_growth_application` 回退到既有 `evaluate` / `acceptance`，不覆盖时保持兼容。SQLite 决策库在同一文件新增 `growth_applications` 与 `growth_feedback` 表；未实现这些方法的旧存储或 IPC 客户端保持原有拒绝行为。

提交阶段程序初筛由 `GrowthScreening` 执行：公共必填字段、契约版本、JSON 对象形态、证据引用、验收条件、权限 allowlist（`with_permission` 注册可申请权限）、关联原申请是否存在，以及按 `change.target.kind` 注册的目标校验器。未注册目标契约与 `decision_authority` 目标直接退回。初筛不通过时同步持久化 `screening_rejected` 审计记录并返回结构化原因，不进入评审；通过只表示受理为 `pending_review`，不产生决策记录也不表示批准。修正或申诉通过 `relation { application_id, kind: correction|appeal }` 关联原申请。

异步评审调用 `review_growth_application` 或批量入口时生成既有 `DecisionRecord` 与一次性 `Authorization`，并由存储层在单次原子提交中同时写入决策记录、申请终态（`review` / `decision_id`）和待投递 `GrowthFeedback`。申请状态条件更新失败或任一写入出错时三者统一回滚；中断后重启不会重复审批或丢失待投递反馈。一次性授权票据与内存授权仅在原子提交成功后生效，反馈投递也在提交之后执行。`rejected` 候选保留原实现与退回证据并可被新任务发现后重新提交；`approved` 的授权仅保存在内存中，重启后与旧授权一样失效，不写入记录或消息。工具目录通过 `tool_growth_screening()` 注册 `ToolApplicationContract`（仅允许 `create_tool`/`update_tool`、目标版本与操作匹配、payload 为合法 `ToolDefinition`）；`ToolCatalog::submit_growth_application` 快照当前范围、目标代数与实现后提交，`load_approved_growth_candidate` 仅对已批准候选取出授权并走既有执行边界复核目标、版本、范围、内容与验收条件后消费。未获准、被退回、已消费、版本变化或缺少授权的候选始终不能加载，也不进入目录或模型工具表。

在默认确定性模式下，受管理目录向模型提供两个实际可调用的入口：`submit_growth_application`（仅接受 `create_tool`/`update_tool`、完整工具定义、目标、实现版本、证据与验收条件，拒绝未知字段）和 `growth_candidates`（查询已持久化候选，包含待评审、已退回及退回证据、已获准但未加载）。模型参数不能提交或覆盖 `applicant` 与 `session_id`，二者由宿主通过 `Growth::with_growth_context` 注入；非受管理目录不暴露这两个工具。提交在初筛通过后立即返回 `pending_review` 回执，并在后台线程执行确定性评审与反馈投递，不阻塞当前 Loop；批准也不会自动把候选加入目录或工具表。模型仅能通过 `growth_candidates` 发现候选，加载仍须显式走宿主入口 `load_approved_growth_candidate` / `load_approved_growth_candidate_by_tool` 或交互命令 `/growth-load <申请 ID 或工具名>`，并经过既有执行边界。交互示例启动治理客户端时装配 `SessionFeedbackRouter`，先执行 `review_pending_growth_applications` 与 `deliver_pending_growth_feedback` 恢复遗留待评审与待投递反馈；重启不会重复评审已终态申请，未消费的内存授权失效，已批准候选不能直接加载，需按现有授权模型重新申请。`SessionFeedbackRouter` 实现 `GrowthFeedbackDelivery`：在评审完成时若关联会话仍活跃，通过该会话已有的 `SteerHandle::send(Turn::steer().request_id(...))` 投递固定反馈文本；若会话已结束或未绑定，反馈保持 `pending`，`deliver_pending_growth_feedback` 仅在会话重新活跃时显式投递。路由只入队消息，不调用 `Agent::run` / `run_pending`，不会自动重启对话或唤醒模型。决策反馈沿用既有消息/插队与幂等键机制；候选发现不自动发布工具。

## 可选模型成长评审

`governed-runtime` 含可选的 `model-growth-review` 装配。默认继续使用原有确定性评审。可信宿主设置 `FASTI_MODEL_GROWTH_REVIEW=1`，并提供独立评审端点 `FASTI_GROWTH_REVIEW_BASE_URL`、模型 `FASTI_GROWTH_REVIEW_MODEL` 和进程环境凭据 `FASTI_GROWTH_REVIEW_API_KEY`。交互宿主只把这些参数转交给决策进程，同时绑定当前观察会话。独立启动决策服务时还须提供该会话的 `FASTI_GROWTH_REVIEW_SESSION` 和 `FASTI_DECISION_OBSERVER`。

- 每次评审请求只携带当前申请、实现快照与摘要、核验过的观察事实，以及已有试用结果。申请、脚本和试用输出均作为数据。评审请求没有工具声明，试用和最终发布仍要消费独立的授权。
- 应用的固定策略须允许申请人对该工具执行 `create_tool` 或 `update_tool`。试用还须有授予 `system:growth_review` 的 `trial_tool` 规则，外部脚本须写明 `executor`。该身份由决策进程内部使用。应用可按工具名收窄范围。
- 每份申请最多安排一次评审试用。执行权运行确切快照，观察事实关联申请 ID、实现摘要、试用决策 ID 与输出摘要。决策进程核对执行决策和观察事实后，将已确认的输出交给评审模型。批准必须引用本次申请、本次实现摘要和本次试用决策对应的已核实成功事实；旧版本或同一工具的历史成功记录不能替代当前实现的实际试用。裁决理由和核验过的引用与申请终态、反馈一起原子写入。申请可用 `fact:<id>` 引用当前观察会话中的相关真实事实。
- 模型 HTTP 评审与候选试用在独立评审工作线程执行，不在 `after_step` 等待慢模型或试用结果，因此不会阻塞同一 Agent 的后续普通模型请求和其他任务；需要裁决结果的调用方可通过候选与反馈显式等待。工作线程只做评审和试用，不直接修改工具目录。
- 交互宿主在下一次 `prepare_request` 或步边界取出已完成裁决，并通过原有执行边界发布已批准申请，随后刷新模型工具表。固化继续单独授权。退回与补证要求保留在候选和反馈中，可修正后重新申请。反馈只投递到原会话，活跃会话以 steer 插队，结束会话保持待投递，不会新开对话、唤醒模型或重放试用。

独立三权和离线模拟评审可在 Windows 与 Linux 使用同一组命令复验。

```sh
cargo build --offline --locked --no-default-features --features governed-runtime --bin fasti-observer --bin fasti-decision --bin fasti-executor --example interactive_agent
python -B tests/model_growth_review.py target/debug
python -B tests/model_growth_review_script.py target/debug
```

第二个脚本在 Windows 使用真实 Windows PowerShell，在 Linux 使用 `fasti-script-fixture` 走相同执行协议；覆盖成功试用、试用失败、授权拒绝、未获准候选不可加载和批准后的模型调用。

## 可选脚本执行器

`script-executor` 是默认关闭的独立可选特性，不进入最小内核，也不改变默认工具装配。宿主必须用可信配置指定解释器绝对路径并显式启用后才能注册：

```rust
let config = ScriptExecutorConfig::new(absolute_interpreter_path)
    .enable()
    .with_timeout(Duration::from_secs(10))
    .with_output_limit(64 * 1024);
executors.register("powershell", ScriptExecutor::new(config, PowerShell)?);
```

- **默认禁用与可信配置**。未显式启用、解释器路径不是绝对路径或文件不存在、超时/输出上限为零、指定工作目录不是目录时，`ScriptExecutor::new` 拒绝构造。解释器只来自宿主可信配置，模型不能提供路径或替换解释器。首版提供 `PowerShell` 语言实现；其他语言可通过 `ScriptLanguage` 扩展，不在内核中写死。语言扩展只配置可信解释器命令行，不能改变环境清理、进程树清理、输出与超时边界。
- **实现契约与快照**。脚本实现的 `implementation` 必须且只能包含 `script`、`version`、`digest`（`sha256:` 加 64 位小写十六进制摘要）、`output_schema`，可选 `timeout_ms`；`path` 等未知字段被拒绝。`version` 必须等于成长申请的 `implementation_version`，脚本有大小上限，超时不得超过宿主配置上限。成长申请初筛在 `executor == "powershell"` 时校验该契约。获批执行只使用持久化申请记录中的原始脚本内容与摘要，装配时重新核对摘要；不会读取或替换为工作区文件。每次执行把脚本写入私有临时目录快照（Unix `0700`/`0600`），执行后删除。
- **JSON 协议与错误**。脚本从标准输入接收已通过 `input_schema` 校验的 JSON 对象；成功退出时标准输出必须恰好是一个符合 `output_schema` 的 JSON 值。失败返回结构化错误 `{kind, error, exit_code, stderr, outcome_unknown, duration_ms}`，`kind` 为 `cancelled`、`serialize_failed`、`setup_failed`、`spawn_failed`、`io_failed`、`output_limit`、`timeout`、`nonzero_exit`、`invalid_json` 或 `output_schema`。超时、执行中取消、输出超限和 IO 失败标记 `outcome_unknown=true`；预取消、非零退出、无效 JSON 与 schema 不符是已确认失败。超时、取消或超出输出上限时终止整个子进程组（Unix）或 Job Object（Windows），不只结束直接子进程。
- **环境与权限边界**。子进程环境先清空，只按白名单传入 `PATH`、`SystemRoot`、`WINDIR`、`TEMP`、`TMP`、`TMPDIR`、`PATHEXT`，不继承模型密钥等宿主凭据。环境清理不会限制脚本权限：脚本按解释器和宿主账户权限运行，具有访问文件系统和网络的完整宿主权限，执行器不会隐式扩大或缩小该权限。宿主可通过 `with_working_directory` 指定启动目录，默认是私有临时快照目录。**工作目录、快照目录和临时目录都不是安全沙箱**；在没有真正 OS 隔离的情况下，不得将目录隔离宣称为安全沙箱。未经显式授权（初筛开关、解释器注册和决策策略中的精确 `executor` 规则）不得运行具有完整宿主权限的脚本；模型不能自行开启执行器或提供解释器路径。
- **观察**。通用 `tool.execution.started` / `tool.execution.ended` 记录具体工具名称、目录版本、耗时、错误与 `outcome_unknown`；脚本执行另记录 `tool.script.execution` 事实，包含 `language`、`implementation_version`、`digest`、`script_bytes`、`duration_ms`、`exit_code`、`outcome_unknown`、`output_bytes` 和 `error_kind`，不包含脚本正文、调用参数或输出正文。
- **受授权隔离试用**。`ToolCatalog::trial_growth_candidate(application_id, input, proposer)` 只用于受管理目录，拒绝初筛未通过的记录。它通过既有决策边界提交 `operation = "trial_tool"` 提案，由同一 `Policy::evaluate` 与 `DecisionService` 授权；获批后在隔离的 `Revision` 上按原快照执行，不写目录、固化定义、工具存储或成长申请状态，试用不等于固化。试用经既有工具执行管线（本地或独立执行进程能力 `tool_trial`）与观察出口运行；宿主必须通过 `ToolCatalog::set_trial_observer` 安装观察出口，未安装时拒绝运行试用，禁止空观察回调。观察事实为 `tool.trial.started`、`tool.trial.ended`、`tool.trial.skipped` 与 `tool.trial.fact`，包含申请 ID、决策 ID、工具名、执行器、实现版本、脚本摘要、实际调用结果、耗时与错误；`AgentObservation` 已实现该出口。工具自身错误按普通工具输出返回且仍不固化，授权、装配或边界失败返回错误。待评审、已退回及已批准候选都可试用，正式发布仍须另行显式调用 `load_approved_growth_candidate` 并取得独立授权；试用授权不能复用于发布，发布授权也不能替代试用。创建、更新、固化和重启恢复继续使用原快照与版本绑定。交互式受治理 CLI 通过可信配置 `FASTI_ENABLE_POWERSHELL=1` 与 `FASTI_POWERSHELL_PATH` 显式注册解释器，并向独立决策进程同步 `FASTI_DECISION_SCRIPT_EXECUTOR`，详见[交互式示例](LIVE_CHAT.md#显式启用-powershell-外部脚本执行器)。

## 离线验收

```powershell
cargo test --locked --no-default-features --features decision-authority,execution-authority,quickjs,observability --test decision_authority
cargo test --locked --no-default-features --features decision-authority,execution-authority,quickjs,observability --test growth_application
cargo test --locked --no-default-features --features script-executor,decision-authority,execution-authority,quickjs,observability --test script_executor
cargo check --locked --no-default-features --features script-executor
cargo test --locked --no-default-features --features decision-authority,execution-authority --test execution_instance
cargo build --locked --no-default-features --features execution-ipc --bin fasti-executor
cargo test --locked --no-default-features --features decision-ipc,observability --test decision_windows
cargo test --locked --no-default-features --features decision-ipc,execution-ipc,quickjs,observability --test decision_ipc --test governance_integration
cargo test --locked --no-default-features --features decision-ipc,execution-ipc,quickjs,observability --test execution_handover
cargo test --locked --no-default-features --features decision-authority,quickjs --lib tool_management::tests
cargo test --locked --no-default-features --test minimal_core
```

`script_executor` 集成测试在离线环境使用确定性夹具解释器；Windows CI 的 `decision-windows` 任务同时运行该测试，其中 `#[cfg(windows)]` 用例调用真实 Windows PowerShell 验证 JSON 协议、环境清理、超时和完整成长流程，Linux 治理任务以夹具覆盖同一流程与协议。

## 当前范围

当前已接入工具目录的创建、更新、固化、取消固化和卸载，以及交互示例中的模型恢复策略替换。统一成长申请与异步评审已覆盖提交初筛、修正/申诉关联、候选发现、确定性模拟评审、模型工具异步提交与反馈、活跃会话插队反馈、结束会话待处理反馈、独立决策进程 IPC 与重启恢复，以及审批后经既有执行边界加载。可选 `script-executor` 已提供默认禁用的 PowerShell 外部解释器执行器、可信配置、JSON 协议、快照绑定、结构化错误、观察事实与受授权隔离试用；其他脚本语言通过扩展接口接入。可选模型评审已接入独立决策进程，可在现有执行授权下安排候选试用并公布已批准版本。普通工具调用、可信初始装配和会话恢复保持原路径；证据辅助更新仍需显式检查并经过授权，其他成长域和任意模块的通用自动更替尚未接入。

当前提供进程内 `DecisionPort`、Unix 域套接字和 Windows 命名管道适配器。未实现远程网络接口、远程身份认证或跨进程时钟协调。传输端保护凭据并相互认证；凭据及单调时钟期限只在签发服务内存中有效，重启后失效。其他平台没有本地 IPC 传输。

工具存储与授权消费分属不同事务。消费后崩溃或终态写入失败可能留下 `Consumed` 记录，需要宿主核实实际状态。没有后台自动恢复、重试或补偿。本地适配器的客户端在连接异常后保持暂停，直到宿主确认并替换客户端。交接域可由宿主显式调用 `HandoverController::start` 核对并恢复已确认的执行实例，未知状态保持暂停并等待人工核对。SQLite 文件权限、套接字所在目录与已授权恢复文件由宿主管理。
