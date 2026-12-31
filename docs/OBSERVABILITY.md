# 统一观察系统

观察系统是 L0–L2 内核和 L3/L4 可选模块之外的横向设施，只负责接收、保存和提供**原始运行事实**。它不是会话账本，不保存对话正文，也不做证据整理、评分、归因、统计、异常判断或成长决策。

`observability` 是可选 Cargo feature，默认开启。关闭它不影响 L0–L2；即使编译进二进制，未创建 `Observation`、未安装对应 sink 时也不会记录。观察写入失败不会向 Agent Loop 抛回错误。

## 接入

```rust,no_run
use fasthi_loop::Agent;
use fasthi_loop::observability::{FactQuery, Observation};

# fn build(model: Box<dyn fasthi_loop::Model>) -> Result<(), String> {
let observation = Observation::open_dir("var/fasti-observability")?;
let agent_observation = observation.agent("session-1");

let agent = Agent::new(model)
    .add_loop_sink(agent_observation.into_sink());

// 实时消费；after_id 是排他游标，0 表示从当前最早可读记录开始。
let mut subscription = observation.subscribe(0);

// 历史查询。
let page = observation.query(
    &FactQuery::new()
        .run_id("run-id")
        .after_id(0)
        .limit(200),
)?;
for fact in page.facts {
    println!("{} {} {}", fact.id, fact.kind, fact.status);
}
# Ok(())
# }
```

`Observation` 可 Clone，并在多个模块间共享。自定义存储实现 `FactStore` 后可通过 `Observation::with_store` 注入；`MemoryFactStore` 用于测试或临时嵌入。

- `AgentObservation` 实现 `LoopSink`，一个 Agent 使用一份独立运行轨迹。
- `HostObservation` 通过 `Host::set_event_sink` 接入。
- `ObservedTaskStore<S>`、`ObservedTaskExecutor<E>` 是 L3 装饰器；`passthrough` 可在关闭记录时保留同一类型。
- 工具目录执行 `catalog.set_lifecycle_sink(Arc::new(agent_observation.clone()))` 后记录生命周期。
- 未来模块用 `Observation::source(module, instance)` 和 `Source::emit(FactEvent)` 主动暴露任意字符串 `kind` 与 JSON `data`，无需修改封闭事件枚举。

`fasti-host` 在设置 `FASTI_OBSERVABILITY_DIR` 时启用 Agent、HTTP Host 和 SQLite 任务存储观察；未设置时不创建观察器。日志固定为该目录下的 `facts.jsonl`。观察目录打开失败时，Host 会打印告警并以降级观察器继续启动：健康状态和进程内缺口仍可见，但不会伪装成已持久化。通用任务执行器和工具目录是否启用，取决于应用是否安装上述装饰器或 sink。

## 独立观察进程

进程内方式仍然是默认兼容路径：`Source` / `AgentObservation` 负责产生事实，`Observation` 的后台写线程负责传输或落盘，`FactStore` 负责存储，`query` / `subscribe` 负责只读访问。跨进程时这些职责拆到两侧：

- 运行域：`Observation::connect(addr, config)` 或 `Observation::with_transport` 把同一批 `Fact` 交给 `FactTransport`；原有 sink、`Source`、`run/turn/step/call` 和 `source_seq` 不变。
- 观察域：`fasti-observer` 接收 `TransportBatch`，通过 `Observation::ingest` 校验、去重并交给原有 `FactStore`；运行域退出后观察进程和历史日志仍独立存在。
- 查询：`FactQueryTransport` 与写入传输分离。`fasti-observer query`、`TcpFactTransport::query` 和远程 `Observation::query` 都使用同一套 `FactQuery` / `FactPage` 契约。

启动独立观察进程并查询：

```sh
fasti-observer serve --dir var/fasti-observability --listen 127.0.0.1:4317 --sync-each
fasti-observer query --addr 127.0.0.1:4317 --run-id run-1 --limit 200
```

让 Host 把事实发送到该进程：

```sh
FASTI_OBSERVABILITY_ADDR=127.0.0.1:4317 fasti-host
```

`FASTI_OBSERVABILITY_ADDR` 优先于 `FASTI_OBSERVABILITY_DIR`。地址未监听时 Host 仍会启动；事实发送失败进入既有缺口与健康计数，不会回灌 Agent Loop。

线协议版本为 `FACT_TRANSPORT_PROTOCOL = 1`。`ObservationRequest` / `ObservationResponse` 使用带 `type` 标签的 JSON 枚举，TCP 适配在 JSON 外使用 4 字节大端长度帧，单帧上限 64 MiB。TCP 只是首版适配器：自定义传输实现 `FactTransport`，可选查询实现 `FactQueryTransport`，即可替换为 Unix socket 或其他通道，不影响事实信封和存储格式。

接收端忽略发送方填写的 `Fact.id`，由存储侧统一分配稳定游标，并保存 `producer_id`。幂等键是 `(producer_id, module, instance, source_seq)`：同一批在确认丢失后重试、同一来源重复发送以及观察进程重启后的重放都不会重复写入。启动时从仍保留的历史记录重建去重索引；若旧记录已被保留期清理，极旧批次的重启后重放不在去重保证范围内。

远程写入沿用有界队列。`transport_attempts`（默认 3）和 `transport_retry_delay_ms`（默认 100ms）控制单批重试。队列满等尚未进入网络发布的丢弃标记为 `confirmed_missing`；发布调用返回错误只表示交付状态未知（包括连接失败、超时和确认丢失），不计入确定丢弃数。下一次成功发送会携带待调和区间，接收端依据该生产者、模块和实例已经持久化的 `source_seq` 剔除已落盘序号，只给剩余区间生成记录。

未配置保留期清理且已有更晚来源事实时，接收端完整历史可确认剩余序号缺失，仍写入 `observation.gap`；因此观察进程停止期间形成的真实断线缺口会保留。若可能发生保留期清理，或尚无更晚事实作为续接证据，则不能把未知结果断言为丢失，改写 `observation.delivery_unknown`、`status=unknown` 和 `data.delivery=unknown`。调和拆分出的多条区间分别记录，不会把已持久化序号包进缺口；观察记录另按稳定 `operation_id` 去重。`flush` 和查询会等待此前队列处理完成；正常 `emit` 不在 Agent 线程做网络 I/O，最后一个句柄关闭时的优雅 flush 可能等待有限重试。

远程模式的 `prune_before` 不由运行域执行；请在观察域使用保留期配置。远程 `subscribe` 通过定期查询历史实现续读，进程内 `SubscriptionItem::Gap` 不会作为独立实时消息跨进程转发；持久缺口仍可通过 `observation.gap` 查询。TCP 适配器没有认证和加密，默认只应用于回环或受信网络；不要直接暴露到不可信网络。

## 身份与因果

`Step` 沿用现有语义：一次模型请求及其工具批次；一个 `Turn` 可包含多个 `Step`。模型重试属于同一逻辑 `request_id` 下的不同 `attempt`。

每条 `Fact` 包含：

| 字段 | 含义 |
| --- | --- |
| `id` | 存储内单调递增的稳定记录编号，用作分页和断线续读游标；跨进程时由接收端分配 |
| `producer_id` | 运行进程级生产者身份；同一进程重连保持不变，接收端据此结合来源序号幂等去重 |
| `run_id` | 一次用户输入到结果交付的驱动运行；独立 Host/任务操作可以没有 run |
| `operation_id` / `parent_id` | 当前操作及父操作，如 run → turn → step → request/tool |
| `caused_by` | 外部来源，如 HTTP 请求操作或任务 invocation |
| `session_id`、`turn`、`step` | 已有的会话与轮步身份 |
| `request_id`、`attempt` | 逻辑模型请求及真实尝试序号 |
| `call_id` | 模型或工具调用的既有身份 |
| `module`、`instance`、`source_seq` | 事实来源、来源实例及实例内顺序 |
| `kind`、`status`、`ts_ms` | 开放事件类型、状态和 Unix 毫秒时间；时间不用于推断因果 |
| `error` | 可选错误分类与脱敏、截断后的消息 |
| `data` | 模块定义的扩展字段，只允许身份、状态、消耗、计数、耗时和诊断信息 |

并发工具使用各自 `call_id`，操作身份还包含 run、turn、step，不读取全局“当前 Step”。后台任务通过 `RunOrigin` 显式传入 invocation 因果；跨会话运行保留自己的 `run_id`。

HTTP 每个连接有独立 connection operation，每个请求另有 `connection:<id>:request:<n>` operation。首次提交把该 operation 作为 `caused_by`、connection operation 作为 `parent_id`，随 `UserInput` 的 `caused_by` / `parent_id` 一起持久化；后续 turn、step、模型和工具事实沿用这一来源。相同 `request_id` 的幂等重放只记录当前 HTTP operation 的 `http.submission.replayed`，不会再次提交，也不会覆盖首次来源。GET 事件流等路径会把解码后的提交 `request_id` 关联到当前响应 operation。这里不再使用裸 `request_id` 的进程内事后因果表，重启后已提交来源仍可从账本输入恢复。

## 查询、订阅与缺口

`FactQuery` 支持 `run_id`、`session_id`、`operation_id`、`call_id`、`module`、`kind`、`turn`、`step`、`since_ms`、`until_ms`、`event_id`、`after_id` 和 `limit`。`limit` 会限制在 1–1000。

分页时使用本页最后一条事实的 `id`，或直接使用返回的 `next_after_id`，并继续设置 `after_id`。`has_more` 表示还有匹配记录。`invalid_records` 报告坏行、行号、原因及是否为未闭合尾行；查询不会猜测或补齐损坏内容。

`subscribe(after_id)` 通过与历史查询相同的存储路径读取事实，因此正常 `Fact` 的编号和内容一致。`SubscriptionItem::Gap` 是当前进程内的临时写入失败通知；恢复后落盘的 `observation.gap` 是可查询事实，两者可能都被订阅者看到，不表示两条丢失记录。断线后用最后收到的 `Fact.id` 重新订阅；持久缺口可通过历史查询获得。

写入失败时：

- 同一 `Observation` 内重复调用 `source(module, instance)` 会复用同一来源序号；不同 instance 独立计数。`instance` 应标识一个真实来源实例，进程重启后的新实例应使用新的唯一标识。
- 写入和清理在单一后台线程执行，生产端只做有界队列入袋，不在 Agent Loop 中做磁盘 I/O。默认队列容量为 4096，可用 `queue_capacity` 调整；队列满或写线程断开时丢弃当前事实并记录缺口。
- `query` 会先等待此前入队的写入完成，再读取存储，因此实时订阅、立即查询和重启前关闭具有一致的历史语义；等待只阻塞查询调用者，不阻塞事实生产端。最后一个 `Observation` 句柄关闭时会刷新并停止写线程、释放文件锁。
- `ObservationHealth` 提供失败次数、丢弃事实数、待恢复缺口、最近错误和打开时发现的坏行。
- 每个来源的待处理缺口由多个互不重叠的闭区间组成，只有真正连续丢失的序号才合并。丢失 4、成功写入 5、再丢失 6 会形成 `[4,4]` 与 `[6,6]` 两条记录，不会用 `[4,6]` 把成功事实包进缺口；成功写入的 `source_seq` 也会从待报告区间中剔除。对应 `observation.gap` 批次成功落盘后才清除这些区间，若该批次自身写失败则继续保留。
- 全局 `id` 可能因失败的批次分配而出现空洞；它是稳定游标，不承诺连续。

## JSONL 与保留策略

首版存储每行一个 JSON 对象，使用进程内存储锁和文件排他锁。锁文件为 `facts.jsonl.lock`，**不支持两个观察进程同时追加同一文件**；重开时对短暂锁竞争最多等待 200ms，持续占用仍会明确报错。多个运行进程可以把事实发送给同一个 `fasti-observer`，由该观察进程串行写入。查询会读取并扫描整个文件，适合首版简单部署，不是高吞吐索引或多进程日志服务。

- 启动时恢复最大有效 `id`，并读取独立的 `facts.highwater`；高水位与现存最大 `id` 取最大值。清理前先持久化最高编号，因此清理、重启以及清理过程中的步骤间崩溃不会重用旧游标。
- 未闭合尾行和坏行保留并报告，下次追加前先补换行，避免粘连。
- `sync_each=false` 时不逐条 `fsync`；掉电、系统崩溃或存储故障可能丢失尚未同步的写入。高水位文件采用临时文件替换，但目录项的掉电持久化和 Windows 替换语义未作专门验证。
- `Retention` 按 `ts_ms` 清理旧记录；`keep_errors_and_gaps=true` 时保留所有 `error` 字段非空的事实（包括 `failed`、`blocked` 等状态）、`status=error` 和 `observation.gap`，不只看状态字符串。打开观察器时执行一次清理，也可手动调用 `prune_before`。
- 存在坏行或未闭合尾部时拒绝清理，避免销毁损坏证据。

`ObservationConfig` 还可关闭每次会话投影读取或任务快照读取等高频正常事实；错误仍记录。`max_error_chars` 限制错误摘要长度。

## 隐私边界

已接入的正常事实不记录用户文本、模型回复、思考、工具参数、成功工具输出、文本/参数增量或任务 input/checkpoint/outcome 正文，只记录字节数、数量、名称、编号、状态、用量、耗时和错误诊断。Host 不记录原始查询值，路径中的提交 id 会归一化。

错误消息会做保守的疑似凭证片段移除和长度截断，但这不是任意正文的通用 DLP。第三方模块的 `data` 必须遵守同一数据边界；不得把凭证、请求头、完整输入输出或会话正文放入扩展字段。

## 当前覆盖与边界

| 层 | 已接入事实 |
| --- | --- |
| L1 会话与存储 | 已提交记录的序号/类型、用户输入和收件箱摘要、投影读取计数、恢复完成、提交/恢复异常、压缩检查点提交 |
| L2 Agent Loop | run/turn/step 起止与结束原因、模型请求和 attempt、重试、工具准备/执行、中止、插队提交、步检查点 |
| 模型适配器 | 主循环边界的实际模型 id（适配器提供时）、尝试耗时、是否已有输出、停止原因、usage 和错误；各真实 HTTP/Bedrock 协议已暴露配置的模型 id |
| 上下文处理 | 投影提交、压缩开始/完成、committed/no_checkpoint/cancelled/error、未采用摘要的原因；压缩器内部摘要模型调用尚未逐条计为 request/attempt |
| 工具与执行器 | 统一执行出口覆盖文件、Shell、动态工具等真实注册工具；记录名称、版本、call id、耗时、状态、输出字节和错误。CodeMode 内部 `callTool` 上报扁平的子调用事实，含 `<outer-call>:internal:<index>`、父 call id、实际工具版本（工具提供时）、错误字节数和截断错误摘要 |
| 工具管理 | 注册、启停、创建/更新失败、发布、pin/unpin、unload、restore 等公开生命周期事件；需应用安装 sink |
| L3 | 任务存储提交、读取失败、事务失败、状态/等待/唤醒/重启摘要；通用执行器装饰器记录 invocation、耗时、Complete/Sleep/Wait 类别及失败。`fasti-host` 实际自动装配的是任务存储装饰器；其 `AgentDrainExecutor` 直接由生命周期驱动，未额外安装 `ObservedTaskExecutor`，因此不能声称 Host 已有独立任务执行耗时事实 |
| L4 Host | 连接接受/关闭、逐请求接收、响应头写出、输出关闭字节数和连接/请求异常；请求、首次提交、运行链和输出通过显式 operation 关联。`fasti-host` 可通过环境变量启用 |
| 治理域与交互示例 | 决策提案、决定、执行回报和记录异常；独立执行的 `execution.*`、交接的 `handover.*`；恢复策略加载、替换和动作，以及证据更新和治理启动失败等 `runtime.*` / `module.recovery.*`。这些事实由对应模块主动暴露，应用未安装出口时不记录 |

首版不提供专用前端、通用评分/归因系统、自动决策器或 HTTP 查询 API；独立决策权和执行权已作为平级治理域提供，见[决策权与执行权](DECISION_AUTHORITY.md)。真实模型、真实凭证、macOS 平台差异、跨主机不可信网络传输、观察进程崩溃时未落盘的 OS 缓冲、掉电 / 系统崩溃和超大规模日志扫描未在本次本地模拟测试中验证。已验证的是本机两个独立进程通过 TCP 发送、接收、落盘和查询，以及观察进程停止 / 重启、运行域退出后的历史查询、断线缺口和确认丢失重试；不把这些结果表述为真实模型或跨主机验证。Windows/Linux 上的三权端到端流程另由 `tests/governed_runtime.py` 验证。
