# FasTI 最小可替换宿主实验（experiment/minimal-host）

本目录是 FasTI 的独立实验原型，基于 master `211bed6`，主线源码未修改。目标只是验证“宿主提供生存基础设施、自身可被更新替换，且不是第四项权力”，不发展成完整宿主产品。

## 1. 原型边界

- 零第三方依赖，仅使用 Rust std；不引入运行时/服务管理框架。
- 宿主只做：进程监督、已准备版本产物的校验/切换/回滚、生命周期与版本事实记录、单写者锁、自身交接编排。
- 宿主不做：成长决策、授权判断或扩大授权、观察/决策/执行三权的具体实现、具体工具或模块实现。
- 不强制一模块一进程：受管对象是配置中声明的不透明进程（原型中使用 worker 模拟业务进程）。
- 仅操作实验目录内的进程和文件；不安装后台服务、不修改系统配置。

## 2. 构建与运行

```bash
cd experiment/minimal-host
cargo build --release
cargo test --release -- --test-threads=1
```

实验目录自带 `rust-toolchain.toml`（`channel = "stable"`）：仓库根的 `rust-toolchain.toml` 固定 `1.100.1`，沙箱只有 `1.99.1` 且无法下载 `1.100.1`，该文件未修改。

主要二进制（`target/release/`）：

- `host-v1`（版本 1.0.0）、`host-v2`（2.0.0）、`host-bad`（启动即失败，版本由准备时指定）
- `worker-v1`（1.0.0）、`worker-v2`（2.0.0）、`worker-bad`（启动约 80ms 后以 42 退出）
- `handoff`：独立临时交接进程
- `minimal-host`：控制与事实 CLI

入口：

```bash
host-v1 run --root <dir> [--start-token <token>]
minimal-host ctl --root <dir> <op> [key=value...]
minimal-host facts --root <dir> [--kind <prefix>] [--summary]
handoff --plan <plan.conf>
```

控制操作：`status`、`start`、`stop`、`restart`、`prepare_version`、`prepare_host_version`、`switch_version`、`rollback`、`handoff_host`（测试用 `crash_after_spawn=1`）、`shutdown`。

## 3. 目录布局与契约

实验 root 目录：

```text
config/instances.conf          实例声明（version/command/arg.N/restart/max_restarts/心跳与超时参数）
config/host.conf               handoff_command（交接进程路径）
state/desired/<instance>.conf  version/command/previous_version/previous_command（唯一期望状态）
versions/<instance>/<ver>/     program + manifest.conf（FNV-1a 64 与 size，原子写入）
host-versions/<ver>/           program + manifest.conf
run/instances/<id>/            heartbeat.conf、stop（运行期契约文件）
control/                       req-*.conf / res-*.conf（文件控制通道）
handoff/plan-*.conf            持久交接计划
host.lock                      宿主单写者文件锁
host/status.conf               当前宿主状态（state/version/pid/start_token/exe/instances/...）
facts.jsonl + facts.lock       追加式事实出口
logs/                          进程日志
```

受管进程契约（不绑定三权实现）：

- 启动参数由宿主注入 `--root <dir> --instance-id <id> --heartbeat-ms <ms>`。
- 进程周期性原子写 `run/instances/<id>/heartbeat.conf`：`pid, version, state, ts_ms, seq`。
- 宿主通过 stop marker（`run/instances/<id>/stop`）请求优雅退出；超时后强制终止。
- 进程以独立会话/进程组方式启动；Unix 使用 `setsid(2)`，宿主异常退出后进程仍存活。
- 新宿主只凭“仍在超时内的 heartbeat，且 version 等于期望版本”接管（adopt）已有进程，不依赖旧宿主完成交接。

事实出口（`facts.jsonl`）每行一条 JSON，跨进程通过 `facts.lock` 追加：

```json
{"ts_ms":176...,"module":"host","instance":"host-1.0.0-...","source_seq":1,"kind":"host.started","status":"ok","data":{"version":"1.0.0","pid":1234}}
```

`kind` 覆盖 `host.*`（started/stopping/stopped/version.prepared/handoff.*）、`instance.*`（starting/ready/failed/restarting/gave_up/stopped/adopted/version.*）、`instance.version.switch.*`、`instance.version.rollback.*` 等；`source_seq` 仅表示单进程内顺序，跨进程顺序以 `ts_ms` 与文件追加顺序为准。该出口只记录事实，不做成长或授权判断，未来可由观察权消费。

## 4. 版本与宿主交接流程

实例版本：

1. `prepare_version`：把指定可执行文件复制进不可变版本目录，写 `manifest.conf`（hash/size），不触碰运行中进程。
2. `switch_version`：先校验目标产物完整性；通过后停止旧进程并等待退出，再启动新进程，等待符合目标版本的新鲜 heartbeat；成功后才原子更新 `state/desired`。
3. 失败处理：目标启动失败时杀掉目标并恢复旧版本进程，事实记录 `switch.failed` 与 `rollback.completed`；产物校验失败则完全不触碰旧进程。
4. `rollback`：使用 desired 中的 `previous_version/previous_command` 回到上一版本。

宿主自身交接：

1. 当前宿主校验目标宿主版本产物，写持久化 `handoff/plan-*.conf`（root、新旧版本/可执行文件/哈希、旧 PID、超时）。
2. 当前宿主 detached 启动独立 `handoff` 进程，记录计划 ID 后正常退出（测试可用 `crash_after_spawn=1` 模拟响应后硬退出，退出码 9）。
3. `handoff` 等待 `host.lock` 释放，再以新 `--start-token` 启动目标宿主，校验 `status.conf` 中的 `state=ready/version/pid/start_token` 均匹配。
4. 成功则写 `host.handoff.completed`；失败则写 `host.handoff.failed`，并由 handoff 进程启动旧宿主版本完成回滚（`host.handoff.rollback.*`）。
5. 新旧宿主交替期间受管进程继续运行；新宿主启动时根据 heartbeat 接管实例。

## 5. 实际测试结果

执行环境：Linux x86_64（内核 5.10.134），`rustc 1.99.1`，`cargo 1.99.1`，release 构建。

`cargo test --release -- --test-threads=1`：**6 passed, 0 failed**（约 7.8s），完整日志见 `evidence/test-output.txt`。

| 测试 | 验证内容 | 结果 |
| --- | --- | --- |
| `multi_instance_failure_isolation_stop_start` | 多实例启动；flaky 进程耗尽重启预算后 `failed`，其他实例 PID 不变；杀健康实例后仅它重启；单实例 stop/start 不影响其他实例；facts summary 可读 | 通过 |
| `version_prepare_switch_rollback_and_failed_switch` | 准备/切换 v2 后旧 PID 退出、新 PID 运行 v2 且 `instance.stopped` 先于 `instance.starting`；显式回滚 v1；坏产物切换失败自动回滚；损坏产物哈希校验拒绝且不停止旧进程；缺失产物拒绝 | 通过 |
| `host_handoff_rollback_preserves_instances` | 宿主 1.0.0→2.0.0 交接，旧宿主 PID 消失；实例 PID 不变并 adopted；新宿主继续控制实例；坏宿主 9.9.9 交接失败后回滚到 2.0.0，实例仍保留 | 通过 |
| `host_handoff_survives_old_host_hard_exit` | 旧宿主响应后硬退出（无 `host.stopped`），handoff 等锁释放后仍成功启动新宿主并接管 worker；记录 `old_lock_released` 与 `completed` | 通过 |
| `host_crash_manual_recovery_and_single_writer_lock` | 第二宿主同 root 启动被 `host.lock` 拒绝（退出码 2，stderr 含 `another host holds`）；kill -9 宿主后 worker 存活；手工重启宿主凭新鲜 heartbeat 接管 | 通过 |
| `stale_heartbeat_detects_hung_instance_and_restarts`（Unix） | SIGSTOP 挂起实例后心跳超时，宿主终止并重启该实例，其他实例 PID 不变 | 通过 |

## 6. 失败场景汇总

| 失败注入 | 观察结果 |
| --- | --- |
| worker 启动后 350ms 崩溃（`max_restarts=2`） | 2 次重启后 `instance.gave_up`，该实例 `failed`；其他实例不受影响 |
| 运行中 kill 健康实例 | 宿主按策略重启新 PID；其他实例 PID 不变 |
| 切换到启动即失败的 worker 9.9.9 | 切换失败（退出码 1、`rolled_back=true`），旧版本以新 PID 恢复；事实含 `switch.failed` 与 `rollback.completed` |
| 篡改已准备产物（追加 1 字节） | 哈希校验失败，切换在停止旧进程之前被拒绝（`rolled_back=false`，旧 PID 不变） |
| 切换到未准备版本 7.7.7 | 被拒绝，旧进程不变 |
| 交接目标宿主 9.9.9 启动失败 | handoff 写 `handoff.failed` 并回滚到旧宿主 2.0.0（`rollback.completed`），实例 PID 保留 |
| 旧宿主响应交接请求后硬退出 | 独立 handoff 进程等锁释放后启动新宿主并接管实例；旧宿主没有优雅停止事实，验证不依赖旧宿主完成交接 |
| 宿主被 kill -9 | worker 存活；单一写者锁阻止重复宿主；手工重启宿主可接管 |
| 实例被 SIGSTOP 挂起 | 心跳超时检测到并终止/重启该实例；其他实例不受影响 |
| 同一 root 启动第二个宿主 | 立刻退出码 2，stderr 含 `another host holds` |

## 7. 资源开销（单次实测，非统计平均）

测量记录见 `evidence/measurement.txt`：2 个 worker（心跳 100ms）、一次 worker 版本准备/切换、一次宿主 2.0.0 交接。

| 项目 | 实测值 |
| --- | --- |
| release 二进制（strip） | host 625,400 B（~611 KiB）；worker 383,960 B（~375 KiB）；handoff 447,800 B（~437 KiB）；CLI 672,184 B（~656 KiB）；host-bad 335,040 B |
| 常驻 RSS | host ~1,052 KiB；每个 worker ~1,048–1,052 KiB |
| 启动到宿主 ready | 10.4 ms |
| prepare_version | 28.7 ms |
| switch_version（含停旧、起新、等心跳） | 79.0 ms |
| prepare_host_version | 28.9 ms |
| 宿主交接（发起至新宿主 ready） | 53.9 ms |
| 优雅 shutdown | 104.2 ms |
| 稳态运行数据（不含版本副本） | ~7.5 KiB（config 552 B + facts 5,877 B + 状态/运行文件约 1.1 KiB）；23 条事实 5,877 B |
| 已准备版本产物磁盘 | 单个 worker 产物目录 384,128 B；单个 host 产物目录 625,566 B；含两份准备产物的 root 共 1,017,204 B（~993 KiB） |

全部事实行均通过 JSON 解析校验，字段齐全（23 条、17 类 kind）。

## 8. 平台差异与未验证项

本次只在 Linux 上编译和运行验证，**未在 Windows 上验证**。原型代码包含部分条件编译，但不构成 Windows 支持承诺：

- 已做平台适配：`EXE_SUFFIX`（产物文件名 `program.exe`）；`detach_command` 在 Windows 使用 `DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP`；路径/文件锁使用 std 跨平台 API。
- 明确缺失/未验证的 Windows 部分：`util::pid_alive` 在非 Unix 恒返回 true，`util::kill_pid` 在非 Unix 为空操作；因此 Windows 上无法探测被接管进程是否存活、无法强杀挂起/超时的被接管实例（`Child::kill` 只对宿主自己的子进程有效）。若要支持 Windows，需要用 OpenProcess/GetExitCodeProcess/TerminateProcess 或 Job Object 实现，并验证文件锁、原子 rename、进程句柄继承/脱离控制台语义。
- Unix 专属验证：`setsid(2)`、`kill(pid, 0)`/`SIGKILL`、SIGSTOP 心跳超时测试；Windows 无等价 SIGSTOP 测试。
- 文件锁依赖 `std::fs::File::try_lock/lock`（本实验环境为 Rust 1.99.1）；Windows 上的锁语义与跨进程行为未实测。

## 9. 建议的最小宿主职责与契约

职责（只做生存与事实，不碰权力内容）：

1. **监督**：按声明启动/停止/监控不透明进程；按配置做有限重启与退避；故障隔离，单个实例失败不拖垮其他实例。
2. **版本**：保存不可变版本产物与 manifest 校验；执行准备、显式切换、显式回滚；切换前校验、失败恢复；记录 desired/previous。
3. **事实出口**：追加式记录进程生命周期、版本切换/回滚、宿主启停与交接事实；提供只读查询/导出；不解释事实做成长决策。
4. **自身可替换性**：单写者锁；持久交接计划；独立临时 handoff 进程完成“旧宿主退出锁释放→验证并启动新宿主→失败回滚”；新宿主凭心跳接管实例。
5. **最小契约**：`host run --root`、文件控制通道、heartbeat/stop marker、`config/instances.conf`、版本目录、`host/status.conf`、`facts.jsonl`、`host.lock`。

非职责：不决定是否升级/成长，不扩大自身或任何主体的授权，不实现观察/决策/执行的具体逻辑或工具，不强制一模块一进程，不替代操作系统服务管理器，不安装后台服务或修改系统配置。

## 10. 已知限制

- 交接计划已持久化，但若旧宿主在 spawn handoff 之前崩溃，或 handoff 进程本身崩溃，没有自动补做/守护机制；需要外部再次启动宿主。
- 宿主不自动作为系统服务启动；宿主被 kill -9 后实例存活但需手工启动宿主接管（本次测试验证了该手工恢复路径）。
- 版本切换采用“停旧→起新”，不是并行双跑/零停机切换；符合最小原型目标。
- 只验证单机单 root；未实现跨机器、权限隔离、签名验证（当前仅 FNV-1a 64 完整性校验，不是密码学签名）。
- 未在 Windows 运行验证（见第 8 节）。
