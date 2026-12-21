# MAINLINE：唯一主线任务

> 本文件是自动推进会话的**唯一任务来源**。Agent 不得新增、删除、改写或替换 `CURRENT_TASK`，不得从 `BACKLOG.md`、`问题清单.md`、`ARCHIVE.md` 或历史对话自行选题。只有人或外部拆解器可以修改本文件；循环外可由 `scripts/promote_task.sh` 按 `BACKLOG.md` 顺序执行晋升，自动 Agent 不得调用该脚本。

## 当前阶段

B — L3 持久调度内核

## 当前唯一任务

TASK_ID: UNASSIGNED

STATUS: WAITING_EXTERNAL_TASK

描述: 尚未由人或外部拆解器分配唯一任务。此字段不是可执行任务；Agent 必须停止并等待 MAINLINE 更新，不得自行挑选下一刀。

依据: 无

允许修改: 无

验收命令: 无

完成定义: 不适用

REFERENCE: 无

BLOCKED_REASON:

## 阶段出口 checklist

- [ ] 任务在创建、认领、执行、重试、睡眠、中止和恢复后不丢状态；崩溃边界符合已声明的交付语义，不把 at-least-once 谎称为 exactly-once。
- [ ] 重试、失败上限、取消级联、Completing 与终态结算在真实调度入口闭合。
- [ ] 多个执行者的 claim、checkpoint、提交和完成具有持久 fencing；租约、心跳与失效接管经过故障测试。
- [ ] 排空循环可被真实常驻 Host 驱动，跨进程状态变化与唤醒达到声明的实时语义。
- [ ] 恢复后的派生条目、提交、队列和 RunState 接入同一持久事务边界。
- [ ] `cargo fmt --all -- --check`、`cargo clippy --offline --all-targets -- -D warnings`、`cargo test --offline` 全绿。

## 外部拆解器填写格式

```text
TASK_ID: <阶段-唯一编号>
STATUS: READY
描述: <可观察的主线行为；不得写成“第 N 切片第 M 小步”>
依据: <允许阅读的问题清单/设计文档具体小节；无则填“无”>
允许修改: <逗号分隔的精确文件或目录>
验收命令: <可直接执行的命令；必须实际覆盖目标测试，0 个测试执行不算通过>
完成定义: <全部验收命令变绿 + 必测故障边界 + 对应文档更新>
REFERENCE: <仅在必须核对成熟实现时填写仓库、文件:行；否则填“无”>
BLOCKED_REASON: <空；仅 AUTO_STOP / ACTIVE_LOCK / RUNNING_CARGO / KEY_BAN 四者之一>
```

规则：

1. 一个 `TASK_ID` 只对应一个可独立验收的主线结果，不允许并列候选或“或”。
2. 没有可执行验收命令、只有“补一补 / 看一看 / 加固一下”的条目不得进入本文件。
3. 任务完成后，Agent 只向 `COMPLETED` 追加 `DONE: <TASK_ID>`，不得填写下一任务。
4. 若 `COMPLETED` 已存在当前 `TASK_ID` 的 DONE 记录，本轮只报告“等待外部更新 CURRENT_TASK”，不得重复执行或另开任务。
5. `BLOCKED_REASON` 非空时，只有守则允许的四种真实阻塞才可进入受限待命；不得借此改做加固或边角。
6. `scripts/promote_task.sh` 只供人或循环外调度器使用；自动 Agent 不得自行晋级、跳项或修改队列。
