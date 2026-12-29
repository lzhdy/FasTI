# FasTI 协作约定

- 当前工作分支是 `refactor/core-layering`。保持 `master` 不动，未经明确要求不合并。
- 一次只做一个用户已确认的任务。架构重构已暂停。完成后报告并停止，等待下一项确认。
- 从[当前架构交接](docs/ARCHITECTURE.md)了解边界，按任务定位相关代码。历史 BACKLOG、问题清单和自动推进记录仅供查证，不自行选题、晋级或恢复旧主线。
- L0 定义通用契约，L1 维护当前会话，L2 驱动单 Agent 循环。保持三层可独立使用。L3 运行时和 L4 连接与编排按需装配，产品规则留在外层。
- 按改动范围验证。文档改动检查内容和链接，代码改动优先跑直接相关测试。避免反复全仓审查或追加全面验收。

涉及最小内核时，可在仓库根目录按需选择以下命令。

```sh
cargo check --locked --no-default-features --lib
cargo test --locked --no-default-features --test minimal_core
```
