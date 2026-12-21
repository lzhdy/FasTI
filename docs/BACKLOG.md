# BACKLOG：有序主线队列与阻塞记录

> 本文件保存**候选顺序**，不是 `CURRENT_TASK`。自动推进 Agent 仍不得在起步时读取、自行认领、跳项或调用晋级脚本；唯一任务来源仍是 `docs/MAINLINE.md`。
>
> 只有人或循环外的外部调度器可以在非运行期执行 `scripts/promote_task.sh`，把下一张 `QUEUE_STATUS: READY` 的任务卡复制进 `MAINLINE.md`。默认晋级遇到首个未完成且非 `READY` 的项必须停止，不得跳过待拆解或阻塞项。显式指定 ID 属于人工跳项决定，同样只能由人或外部调度器作出。
>
> `docs/问题清单.md` 继续保存缺陷与技术事实；每张任务卡的“依据”限定允许阅读的小节，不得借任务卡重读全部历史刀次。

## 晋级脚本

在仓库根执行：

```bash
scripts/promote_task.sh --dry-run       # 只显示将晋级的任务，不写文件
scripts/promote_task.sh --next          # 按顺序晋级首个未完成的 READY 项
scripts/promote_task.sh A1-A3-ATOMIC    # 人工显式选择一张 READY 卡
scripts/promote_task.sh --next --push   # 同时提交并推送 MAINLINE 与清零后的 STALL_COUNT
```

脚本只修改 `MAINLINE.md` 的当前阶段和唯一任务区，并把新任务的 `STALL_COUNT` 清零；不会运行测试、写 `DONE`、修改队列顺序或自动解决 `AUTO_STOP`。当前任务尚未完成、当前任务已有 DONE 之外的活动状态、存在 `AUTO_STOP`、新鲜锁或在跑 cargo 时，脚本拒绝写入。`--push` 只提交这两个协议文件，不夹带其他工作区改动。

`QUEUE_STATUS` 取值：

- `READY`：任务边界、允许文件和验收命令完整，可晋级。
- `NEEDS_SPEC`：仍有语义、仓库路径或故障范围需要外部拆解；脚本停止。
- `BLOCKED`：受 key、环境或外部依赖限制；脚本停止，`BLOCKED_REASON` 写明事实。

## 有序任务队列

### 01. A1/A3：收件箱与跨对象存储进入同一事务

TASK_ID: A1-A3-ATOMIC
PHASE: A — L2 单会话循环内核收尾
QUEUE_STATUS: READY
描述: 把 Agent 的外部提交、认领/退回/结算以及 entries/submissions/queue/meta 接入 DurableStore 的同一事务边界；至少一条真实 Agent 生产路径使用 SQLite 完成写入、故障回滚和重开恢复，不得只保留存储端口自测或内存/磁盘双写分裂。
依据: 问题清单 004-A、005 中 A1/A3 与 DurableStore 未接线段；程序设计文档“持久化模型”“存储端口与界面”相关小节。
允许修改: src/agent.rs, src/agent_task.rs, src/inbox_flow.rs, src/ledger.rs, src/store.rs, src/sqlite_store.rs, src/ports.rs, src/host.rs, src/lib.rs, tests/loop_test.rs, tests/host_bin.rs, tests/host_http.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_a1_a3_ -- --nocapture
完成定义: 新增覆盖提交、认领/退回或结算的故障注入回归，先见旧实现失败；事务提交成功后内存与 SQLite 投影一致，提交失败时二者都不前进，重开不丢已确认记录且不把未确认写入当成成功；明确仍未换接的入口和 at-least-once 边界；全量离线测试、Clippy、fmt 与 diff check 绿；问题清单和设计文档按本 TASK_ID 更新。
REFERENCE: 无

### 02. A2：所有真实入口统一 RunState、中止分类与 resume

TASK_ID: A2-RUNSTATE-RESUME
PHASE: A — L2 单会话循环内核收尾
QUEUE_STATUS: READY
描述: 让普通 enqueue/run_pending、宿主命令和 task 执行入口共享持久 RunState 与恢复分类，区分用户普通 abort、Restart 和无 abort 的崩溃中断；未开步、已开步、打开轮及 Queued 归属在重开后按同一语义处理，不再只有 agent-drain 窄路径正确。
依据: 问题清单 004 中 RunState、abort、resume 及第 560 刀遗留边界；程序设计文档“中断、中止与重启恢复”。
允许修改: src/agent.rs, src/agent_task.rs, src/inbox_flow.rs, src/recovery.rs, src/types.rs, src/ledger.rs, src/scheduler.rs, src/task_runtime.rs, src/host.rs, tests/loop_test.rs, tests/host_bin.rs, tests/host_http.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_a2_resume_ -- --nocapture
完成定义: 至少覆盖普通入队后 abort、执行中崩溃重开、Restart 重开和多个 Queued 提交归属四类故障；旧实现上能复现错误分类或重复/遗漏结算，修复后通过；resume 从持久检查点继续，不声称未实现的完整对话分支或 exactly-once；列出仍未覆盖的入口；全量基线绿并更新文档。
REFERENCE: 无

### 03. A4：step 派生项与检查点恢复闭合

TASK_ID: A4-DERIVED-RESUME
PHASE: A — L2 单会话循环内核收尾
QUEUE_STATUS: READY
描述: 将 step 内派生的 entries、submissions、queue/meta 与恢复检查点纳入同一持久边界；崩溃后从已提交检查点重入，已闭合工具调用不重复执行，未闭合调用按既有两类恢复语义处理。
依据: 问题清单 004 中 A4、step 派生项与恢复边界；程序设计文档“持久化模型”“两队列与双层循环”“中断、中止与重启恢复”。
允许修改: src/agent.rs, src/inbox_flow.rs, src/ledger.rs, src/recovery.rs, src/store.rs, src/sqlite_store.rs, src/task_runtime.rs, src/types.rs, tests/loop_test.rs, tests/host_bin.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_a4_derived_ -- --nocapture
完成定义: 在派生项已写、检查点未写及检查点已写、派生项未写两个故障边界验证原子恢复；重开后的队列、提交状态和工具配对一致，重复恢复幂等；明确工具副作用未知时只保守闭合、不自动重放；全量基线绿并更新文档。
REFERENCE: 无

### 04. B5：真实 request/poll/retry phase 与持久失败上限

TASK_ID: B5-RETRY-PHASE
PHASE: B — L3 持久调度内核
QUEUE_STATUS: READY
描述: 在真实 agent-drain 执行路径中持久化模型请求的 request/poll/retry phase、attempt 和下次可重试时间；请求中、等待重试及轮询后发生重启时，由同一 task 的恢复执行者依据持久状态继续，失败上限与终态结算进入真实调度入口，而不是只存在于 L2 内存恢复或通用 checkpoint 字符串。
依据: 问题清单 005、006 中真实 request/poll/retry phase、失败上限和未接线边界；程序设计文档“核心 Agent Loop”“中断、中止与重启恢复”。
允许修改: src/agent.rs, src/agent_task.rs, src/recovery.rs, src/scheduler.rs, src/task_runtime.rs, src/host.rs, src/types.rs, tests/loop_test.rs, tests/host_http.rs, tests/host_bin.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_b5_retry_ -- --nocapture
完成定义: 用离线脚本模型覆盖请求已发出但响应未知、可重试错误等待中、重试到期重认领和达到上限终态四条路径；重启不重复追加用户消息或已完成 assistant 结果，未知请求结果不被宣称为可安全重放；phase/attempt 有真实消费者，不新增无人读取字段；全量基线绿并更新文档。
REFERENCE: 无

### 05. B5：多执行者持久 fencing、租约、心跳与失效接管

TASK_ID: B5-FENCING-LEASE
PHASE: B — L3 持久调度内核
QUEUE_STATUS: READY
描述: 允许多个真实执行者并发 claim 同一任务库，并为 checkpoint、提交、完成和终态结算提供持久 execution fencing；租约、心跳与失效接管必须保证旧执行者失联恢复后不能覆盖新执行者的进展，kind/version fit 不得冒充执行代际 fencing。
依据: 问题清单 005 中多写者、fencing、租约、心跳和自动接管未做段；程序设计文档“持久化模型”“存储端口与界面”。
允许修改: src/scheduler.rs, src/task_runtime.rs, src/store.rs, src/sqlite_store.rs, src/host.rs, src/agent_task.rs, tests/loop_test.rs, tests/host_bin.rs, tests/host_http.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_b5_lease_ -- --nocapture
完成定义: 两个独立存储运行时并发认领不会取得同一有效执行代际；心跳续租、租约过期、接管和旧执行者延迟提交均有确定性故障测试，旧代际的 checkpoint/complete 被拒绝且不改变新状态；至少一条真实 Host/执行器路径接线，不只测纯状态机；明确时钟与 at-least-once 边界；全量基线绿并更新文档。
REFERENCE: 无

### 06. B5：跨进程取消与 invocation 代际隔离

TASK_ID: B5-CROSS-PROCESS-CANCEL
PHASE: B — L3 持久调度内核
QUEUE_STATUS: READY
描述: 将跨进程 abort 请求传到正在执行该 task 的另一执行者，并让 invocation 结束、取消句柄注销和新代际注册遵守同一身份边界；单进程 Arc 指针 guard 只作为其中一层，不得宣称已经完成跨进程取消或持久 invocation 历史。
依据: 问题清单 005 中 invocation、跨进程取消及第 563 刀边界；程序设计文档“中断、中止与重启恢复”。
允许修改: src/scheduler.rs, src/task_runtime.rs, src/agent_task.rs, src/host.rs, src/store.rs, src/sqlite_store.rs, tests/loop_test.rs, tests/host_bin.rs, tests/host_http.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_b5_cancel_ -- --nocapture
完成定义: 两个执行者或两个独立存储上下文覆盖旧 invocation 延迟退出、取消后新代际启动、跨进程 abort 被观察三类交错；旧 guard 不得删除或取消新代际句柄，持久 abort 状态与实际协作式停止边界分别记录；不声称能强杀忽略取消的工具；全量基线绿并更新文档。
REFERENCE: 无

### 07. B6：跨进程状态变化与外部写者实时唤醒

TASK_ID: B6-REALTIME-WATCH
PHASE: B — L3 持久调度内核
QUEUE_STATUS: READY
描述: 外部 SQLite 写者新增任务、提交终态或释放等待依赖后，常驻 Host 通过可持续的跨进程 watch/通知机制及时重读图集合并驱动排空；不得把缩短低频 discovery 轮询间隔或单次手动 kick 冒充实时语义。
依据: 问题清单 005、007 中跨进程 watch、外部写者唤醒和 SSE 边界；程序设计文档“两队列与双层循环”“存储端口与界面”。
允许修改: src/host.rs, src/task_runtime.rs, src/scheduler.rs, src/store.rs, src/sqlite_store.rs, src/bin/fasti-host.rs, tests/host_http.rs, tests/host_bin.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_b6_watch_ -- --nocapture
完成定义: 真实双进程或双独立连接测试中，写者提交后无需调用接收方 HTTP kick，接收方在声明预算内完成一次可观察调度；终态释放 Waiting 与新任务唤醒各覆盖一次，通知丢失后仍可由现有低频对账收敛，但不得把对账轮询当唯一实时机制；记录实际延迟预算和未覆盖平台；全量基线绿并更新文档。
REFERENCE: 无

### 08. C1：actor 身份与实际 provider/model 落账

TASK_ID: C1-ACTOR
PHASE: C — L4 会话身份、房间编排与前端入口
QUEUE_STATUS: READY
描述: 将 actor 的人格 id 与实际 provider/model 随提交、执行和投影持久化，旧账本缺省为单角色；字段必须来自真实模型装配或明确的提交者，不得先写恒空占位。
依据: 问题清单 007 中 actor、source/audience、provider/model 与房间分流边界；程序设计文档“核心 Agent Loop”“外层端口契约”。
允许修改: src/agent.rs, src/types.rs, src/host.rs, src/llm/mod.rs, tests/loop_test.rs, tests/host_http.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_c1_actor_ -- --nocapture
完成定义: 离线脚本模型验证不同 actor 的提交与实际模型选择可从账本和状态投影区分，旧数据重开保持单角色兼容；request_id 幂等不覆盖首次身份；未实现的人格记忆隔离和房间路由明确标为未做；全量基线绿并更新文档。
REFERENCE: 无

### 09. C2：多角色房间编排与发言策略

TASK_ID: C2-ROOM-ORCHESTRATOR
PHASE: C — L4 会话身份、房间编排与前端入口
QUEUE_STATUS: NEEDS_SPEC
描述: 在独立房间编排层实现圆桌举手、指定和广播策略，驱动多个角色 loop，并明确共享时间线与私有记忆边界；不得把群聊状态机塞进单个 Agent loop。
依据: 问题清单 007 中房间编排、举手、指定、广播与记忆隔离待办。
允许修改: 待外部拆解器确定房间状态、多 Agent 存储归属、允许文件和离线验收夹具。
验收命令: 待外部拆解器填写；必须实际覆盖多角色定向、举手/指定顺序和记忆隔离。
完成定义: 待外部拆解器填写可观察出口。
REFERENCE: 无
BLOCKED_REASON: NEEDS_SPEC

### 10. C3：三模式前端入口接线

TASK_ID: C3-FRONTEND-MODES
PHASE: C — L4 会话身份、房间编排与前端入口
QUEUE_STATUS: BLOCKED
描述: 休闲桌宠、正常圆桌·举手·指定、工作三屏共用同一内核，并按 turn/step/call_id 展示工具批次。
依据: 问题清单 007 与既有前端入口资料。
允许修改: 待人工提供前端仓库、目录和允许修改文件；本仓库后端任务不得自行扩大成前端改版。
验收命令: 待人工提供前端安装、测试和构建命令。
完成定义: 待人工明确三模式验收脚本与截图/交互证据要求。
REFERENCE: 无
BLOCKED_REASON: 需要前端仓库与人工确认的入口范围

### 11. C4：首次响应结构化重放

TASK_ID: C4-RESPONSE-REPLAY
PHASE: C — L4 会话身份、房间编排与前端入口
QUEUE_STATUS: NEEDS_SPEC
描述: 为断线重连补齐首次响应的结构化重放，区分易失流式增量与已持久 Assistant/工具事实，明确哪些事件可重放、哪些必须以最终账本对齐。
依据: 问题清单 007 中首次响应重放、SSE 与 after_seq 游标边界。
允许修改: 待外部拆解器确定重放数据来源、保留上限和允许文件。
验收命令: 待外部拆解器填写；必须覆盖断线、重连和最终账本对齐。
完成定义: 待外部拆解器填写。
REFERENCE: 无
BLOCKED_REASON: NEEDS_SPEC

### 12. C5：跨重启持久 steer 与外部命令表

TASK_ID: C5-PERSISTENT-COMMANDS
PHASE: C — L4 会话身份、房间编排与前端入口
QUEUE_STATUS: NEEDS_SPEC
描述: 将 steer、撤回等外部命令从易失句柄推进到持久命令通道，保证消费前崩溃不丢命令意图，并保持 request_id 幂等和提交状态一致。
依据: 问题清单 007 中跨重启持久 steer/命令表及第 005 阶段取消、撤回边界。
允许修改: 待外部拆解器确定命令表与 Submission 的事务边界。
验收命令: 待外部拆解器填写；必须覆盖命令已接受未消费、消费中崩溃和重复投递。
完成定义: 待外部拆解器填写。
REFERENCE: 无
BLOCKED_REASON: NEEDS_SPEC

### 13. D1：全部内置工具的 JSON Schema 与参数封闭

TASK_ID: D1-TOOL-SCHEMA
PHASE: D — 002 插件、工具与隔离后端
QUEUE_STATUS: READY
描述: 将 read_file 已有的唯一 JSON 对象、未知字段拒绝和参数校验口径推广到全部正式内置工具，模型声明的 schema 与实际反序列化约束保持一致。
依据: 问题清单 002 中工具 schema、参数校验和 read_file 先行实现的相关记录。
允许修改: src/tools.rs, src/ports.rs, src/agent.rs, tests/loop_test.rs, docs/问题清单.md, docs/程序设计文档.md
验收命令: cargo test --offline mainline_d1_schema_ -- --nocapture
完成定义: 每个内置工具都有缺字段、类型错误、未知字段和重复键的离线回归；合法既有调用不被误伤，schema 与执行器一致；不引入插件运行时或沙箱；全量基线绿并更新文档。
REFERENCE: 无

### 14. D2：插件后端稳定契约与首个隔离实现

TASK_ID: D2-PLUGIN-BACKEND
PHASE: D — 002 插件、工具与隔离后端
QUEUE_STATUS: NEEDS_SPEC
描述: 按能力代办选择子进程 JSON-RPC over stdio 或 WASM 内嵌，落地稳定工具契约、清单槽位和一个真实消费者，插件崩溃不得拖垮内核。
依据: 问题清单 002 中热重载、子进程/WASM 选型与契约设计。
允许修改: 待人工或外部拆解器先确定后端选型、协议和首个插件。
验收命令: 待选型后填写；必须覆盖插件发现、调用、错误、崩溃和协议版本。
完成定义: 待外部拆解器填写。
REFERENCE: 无
BLOCKED_REASON: 子进程与 WASM 的选型及首个真实插件尚未指定

### 15. D3：工具超时强杀、目录授权与副作用边界

TASK_ID: D3-TOOL-ISOLATION
PHASE: D — 002 插件、工具与隔离后端
QUEUE_STATUS: NEEDS_SPEC
描述: 在选定的隔离后端上实现每工具超时、进程/插件终止、目录授权和沙箱边界，并诚实记录不可回滚副作用与 exactly-once 限制。
依据: 问题清单 002 中工具超时、强杀、沙箱、副作用回滚和 exactly-once 边界。
允许修改: 待 D2 完成后按实际后端拆解。
验收命令: 待外部拆解器填写；必须包含忽略取消、超时和崩溃后的真实进程测试。
完成定义: 待外部拆解器填写。
REFERENCE: 无
BLOCKED_REASON: 依赖 D2 后端与威胁模型

### 16. E1：结构化运维状态、故障退出与监督重开

TASK_ID: E1-OPS-LIFECYCLE
PHASE: E — 横向加固
QUEUE_STATUS: NEEDS_SPEC
描述: 建立结构化日志/指标、独立 liveness 和存储毒化后的宿主退出或重开策略，使运维系统能区分尚未观察到故障与真实健康。
依据: 问题清单 005 中 ready、存储故障、告警、自动退出和重开未做段。
允许修改: 待外部拆解器确定日志字段、退出码和监督策略。
验收命令: 待外部拆解器填写；必须覆盖故障注入后的进程退出/重开和健康检查。
完成定义: 待外部拆解器填写。
REFERENCE: 无
BLOCKED_REASON: NEEDS_SPEC

### 17. E2：真实存储耐用性与跨平台恢复验收

TASK_ID: E2-STORAGE-DURABILITY
PHASE: E — 横向加固
QUEUE_STATUS: BLOCKED
描述: 覆盖 ENOSPC、fsync EIO、NFS、部分写和真实崩溃后的恢复，并补齐 Windows/macOS 实机验证；进一步实现存储层范围读取与真正断点 resume。
依据: 问题清单 004/005 中 flush/fsync 故障、部分写、只读快照和跨平台未验证边界。
允许修改: 待外部拆解器按可注入故障与真实 OS 测试分别拆分。
验收命令: 待具备对应操作系统、故障注入和存储环境后填写。
完成定义: 每种故障明确“未确认写入可能已可见”与已持久确认的区别，不得把进程内故障注入称为掉电测试。
REFERENCE: 无
BLOCKED_REASON: 需要真实操作系统、磁盘故障或 NFS 环境

### 18. E3：完整解码与流式增量持久重放

TASK_ID: E3-DECODE-REPLAY
PHASE: E — 横向加固
QUEUE_STATUS: NEEDS_SPEC
描述: 将图片从头部准入推进到完整解码，并明确思考块、图片字节和工具调用增量的持久化、重放及保留策略；不得把前缀校验称为完整图片验证。
依据: 问题清单 006/007 中图片解码、思考块与流式增量重放边界。
允许修改: 待外部拆解器确定支持格式、存储位置和增量事件契约。
验收命令: 待外部拆解器填写；必须覆盖损坏图片、重开重放和增量缺失后的最终对齐。
完成定义: 待外部拆解器填写。
REFERENCE: 无
BLOCKED_REASON: NEEDS_SPEC

### 19. F1：真实 provider 流式、工具调用与多模态联调

TASK_ID: F1-PROVIDER-LIVE
PHASE: F — 真实联调验收
QUEUE_STATUS: BLOCKED
描述: 在人工提供合规测试账号和 key 的环境中验证各 provider 的真实流式、工具调用、取消、重试和多模态行为。
依据: 问题清单 006 与各 provider 适配记录中的“未真实 key 联调”边界。
允许修改: 待人工提供联调环境并指定 provider；任何提交不得包含密钥。
验收命令: 待人工提供不含密钥的环境变量注入方式和联调命令。
完成定义: 留存脱敏请求结果、失败分类和差异清单；不得把离线脚本模型结果冒充真实 provider 验收。
REFERENCE: 无
BLOCKED_REASON: KEY_BAN

### 20. F2：真实网络与多模态往返验收

TASK_ID: F2-NETWORK-LIVE
PHASE: F — 真实联调验收
QUEUE_STATUS: BLOCKED
描述: 在真实代理、慢网和移动网络条件下验证流式空闲超时、断线恢复、重试与图片往返。
依据: 问题清单 006/007 中真实网络与多模态未联调边界。
允许修改: 待人工提供网络环境和测试端点后确定。
验收命令: 待人工提供。
完成定义: 待人工明确网络剖面和通过阈值。
REFERENCE: 无
BLOCKED_REASON: KEY_BAN

### 21. F3：真实工具副作用与恢复验证

TASK_ID: F3-SIDEEFFECT-LIVE
PHASE: F — 真实联调验收
QUEUE_STATUS: BLOCKED
描述: 用可核对的测试副作用验证工具执行、未知结果、崩溃恢复和人工补偿流程，不宣称分布式副作用可以自动 exactly-once 回滚。
依据: 问题清单 001/002/004 中工具副作用、未知结果和 exactly-once 边界。
允许修改: 待人工指定安全的测试工具、副作用接收端和故障方式。
验收命令: 待人工提供隔离测试环境后填写。
完成定义: 每个副作用有唯一调用标识、可查询执行记录和明确补偿结论。
REFERENCE: 无
BLOCKED_REASON: 需要人工提供安全的真实副作用测试环境

## 范围变更记录（Agent 唯一可追加的内容）

当且仅当当前任务无法在授权范围内继续，或发现必须扩大/替换范围时，Agent 在此追加一条记录，然后停止。不得自行改做另一项，也不得修改上方队列顺序或状态。

格式：

```text
SCOPE_CHANGE <TASK_ID>: 已验证的阻塞事实（文件:行/命令/错误）；需要外部拆解的决定；建议的新验收边界。
```

## 加固待命记录

只有 `MAINLINE.md` 的 `BLOCKED_REASON` 已由外部填写为 `AUTO_STOP`、`ACTIVE_LOCK`、`RUNNING_CARGO`、`KEY_BAN` 之一时，才允许进入受限待命；默认仍不得主动做加固。确有授权允许的收尾时，在此记录触发原因和预计解除条件。

格式：

```text
HARDENING_WAIT <TASK_ID>: 四类阻塞之一；检测证据；预计解除条件；本轮允许的文件与验收命令。
```
