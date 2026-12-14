# Pi Agent 源码解析

![pi 的 8 个核心包分层](./img/pi-8核心包分层.png)

分层规则：第 N 层 = 它依赖的最深一层 + 1，谁都不依赖的就是第 1 层。

| 层 | 包 |
|-|-|
| 第 4 层 | coding-agent |
| 第 3 层 | agent-core |
| 第 2 层 | ai、mcp |
| 第 1 层 | schema、telemetry、codemode、tui |

箭头 A → B 表示 A 依赖 B。层和箭头都从每个包 `package.json` 的 `dependencies` 算出来。
