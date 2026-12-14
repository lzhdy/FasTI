# DSH 源码解析

![DSH 核心包 12 个分层 · 线按依赖类型上色](./img/dsh-核心包分层.png)

## 核心包口径

文档原文：core 子系统就是 `packages/core`。这一组目录里 12 个包。

`packages/core/README.md` 的表只列了 9 个，差 3 个没写：`session-data`、`tool-registry-native`、`tool-registry-ptc`。

## 分层

规则：第 N 层 = 它依赖的最深一层 + 1，谁都不依赖的就是第 1 层。

| 层 | 包 |
|-|-|
| 第 6 层 | agent-tool-presentation（已废弃） |
| 第 5 层 | agent-loop、tool-registry-native、tool-registry-ptc |
| 第 4 层 | agent-default-model、tools |
| 第 3 层 | agent、session-store |
| 第 2 层 | session-data、system-prompt |
| 第 1 层 | scope、session |

## 其中主干是 6 个

文档原文：一个轮次按同一条循环流经六个包。这 6 个是上面 12 个里的子集，层号不变。

| 层 | 包 | 文档写的职责 |
|-|-|-|
| 第 5 层 | agent-loop | 实现 Agent 契约的具体驱动（`ctx.agentLoop`） |
| 第 4 层 | tools | 作用域工具注册表与受控执行管线（`ctx.tools`） |
| 第 3 层 | agent | Agent 接口、注册表、`agent/*` 事件词汇（`ctx.agents`） |
| 第 2 层 | system-prompt | 提示词分段与工具 schema 组装（`ctx.systemPrompt`） |
| 第 1 层 | scope、session | 作用域注册原语 / 只追加事件日志，唯一事实来源（`ctx.sessions`） |

## 边是怎么算的

30 条边，取自每个包 `package.json` 的 `dependencies` + `peerDependencies`。

只看 `dependencies` 的话 core 内部只有 2 条边，因为 DSH 是 Cordis 插件架构，包之间靠 `peerDependencies` 接线。

图上线的颜色：蓝线是 peerDependencies，28 条，包自己不装、由宿主提供；红线是 dependencies，2 条，包自带——两条红线都从已废弃的 agent-tool-presentation 出去。
