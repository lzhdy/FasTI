# Claude Code 源码解析

![Claude Code 核心流：query.ts 的 while(true) 循环、两个分支、17 种出口](./img/cc-核心流.png)

## 核心流

Claude Code 没有包边界，1908 个 `.ts/.tsx` 全在一个 `src/` 下，按目录剥会剥出一整个环。核心只能按「谁在跑循环」剥，剥出来是 **7 个文件、3,099 行**。

| # | 文件 | 行数 | 字节 | 干什么 |
|-|-|-|-|-|
| 1 | `src/query.ts` | 1,729 | 68,683 | `query()` 入口 + `queryLoop()` + `while(true)` 本体 |
| 2 | `src/services/tools/StreamingToolExecutor.ts` | 530 | 17,196 | 流式工具执行 |
| 3 | `src/query/stopHooks.ts` | 473 | 17,290 | 循环收尾前的停钩子 |
| 4 | `src/services/tools/toolOrchestration.ts` | 188 | 5,501 | `runTools()` |
| 5 | `src/query/tokenBudget.ts` | 93 | 2,320 | 预算闸 |
| 6 | `src/query/config.ts` | 46 | 1,808 | 进循环前快照的不可变配置 |
| 7 | `src/query/deps.ts` | 40 | 1,445 | 循环的注入接缝 |
| — | **合计** | **3,099** | **114,243** | 约 111 KB |

表 9 行（含表头）：7 个文件加 1 行合计。`query.ts` 一家占 1,729 行，占整条骨架的 56%。没算进来的两块：模型 API 客户端 `services/api/claude.ts` 125,779 字节；上下文压缩 `services/compact/` 13 个文件 149,560 字节。

**循环本体就在 `src/query.ts` 里**，形状是「模型回复送进来，判断有没有工具调用，有就继续，没有就结束」：

| 行号 | 代码 | 干什么 |
|-|-|-|
| 219 | `export async function* query(` | 入口 |
| 241 | `async function* queryLoop(` | 循环体 |
| 307 | `while (true) {` | 循环顶 |
| 659 | `for await (const message of deps.callModel({` | 调模型 |
| 829 | `toolUseBlocks.push(...msgToolUseBlocks)` | 攒 `tool_use` 块 |
| 1357 | `return { reason: 'completed' }` | 没有工具块 → 结束 |
| 1382 | `runTools(toolUseBlocks, ...)` | 有工具块 → 执行 |
| 1711 | `return { reason: 'max_turns', turnCount }` | 轮次闸 |
| 1725 | `transition: { reason: 'next_turn' }` | 回到循环顶 |

表 10 行（含表头）。分岔只有一条：`toolUseBlocks` 空不空。空 → 走停钩子 → `completed`；不空 → `runTools()` → `state = next; continue`。

**出口不止一个，一共 17 种 reason**，按性质分六类：

| 类别 | reason | 几个 |
|-|-|-|
| 正常 | `completed`、`next_turn` | 2 |
| 闸门 | `max_turns`、`blocking_limit`、`token_budget_continuation` | 3 |
| 模型出错 | `model_error`、`prompt_too_long`、`image_error`、`max_output_tokens_escalate`、`max_output_tokens_recovery` | 5 |
| 上下文 | `reactive_compact_retry`、`collapse_drain_retry` | 2 |
| 钩子 | `stop_hook_prevented`、`stop_hook_blocking`、`hook_stopped` | 3 |
| 中断 | `aborted_streaming`、`aborted_tools` | 2 |

表 7 行（含表头）。跑不停靠 `max_turns` 兜底。

**接缝是 `src/query/deps.ts`，40 行**，循环对外面要的全部东西就这 4 样：

```ts
export type QueryDeps = {
  // -- model
  callModel: typeof queryModelWithStreaming

  // -- compaction
  microcompact: typeof microcompactMessages
  autocompact: typeof autoCompactIfNeeded

  // -- platform
  uuid: () => string
}
```

这跟 DSH 拿 `peerDependencies` 接线是同一层意思。文件自己的注释写着范围是故意收窄的：**「Scope is intentionally narrow (4 deps) to prove the pattern. Followup PRs can add runTools, handleStopHooks, logEvent, queue ops, etc.」**

`config.ts` 的注释还说明循环正在往纯 reducer 改：**「Separating these from the per-iteration State struct and the mutable ToolUseContext makes future step() extraction tractable — a pure reducer can take (state, event, config) where config is plain data.」** 现在 `queryLoop` 已经是 `state = next; continue` 的写法。

## 跟 pi 比，加了什么料

先纠一个前提：整体没大很多倍，大的是循环。

| # | 比什么 | pi | Claude Code | 倍数 |
|-|-|-|-|-|
| 1 | 源码总行（不含测试） | 304,713 | 512,721 | 1.7× |
| 2 | 源码文件数 | 1,363 | 1,908 | 1.4× |
| 3 | **循环本体行数** | **952** | **3,099** | **3.3×** |

表 4 行（含表头）。pi 的循环是 `packages/agent/src/agent-loop.ts` 一个文件 952 行。pi 另有 416,228 行测试，比它源码还多；CC 的快照里一个测试文件都没有，source map 不带测试，所以只能拿源码比。

多出来的料，按在 `query.ts` 里出现的次数排：

| # | 料 | Claude Code | pi |
|-|-|-|-|
| 1 | 上下文压缩 `compact` | 81 | 1 |
| 2 | 工具调用摘要 `summary` | 42 | 0 |
| 3 | 输出截断恢复 `maxOutputTokens` | 25 | 0 |
| 4 | 停钩子 `stopHook` | 19 | 0 |
| 5 | `feature()` 开关 | 19 | 0 |
| 6 | 中断 `abort` | 17 | 10 |
| 7 | 埋点 `queryCheckpoint` | 15 | 0 |
| 8 | `logEvent` | 11 | 0 |
| 9 | `maxTurns` 闸 | 7 | 0 |
| 10 | 图片校验 / 缩放 | 7 | 0 |
| 11 | `tokenBudget` 预算闸 | 5 | 0 |

表 12 行（含表头）。多出来的几乎全是「出错之后怎么救回来」。主流程两边一样短，CC 贵在它假设模型会截断、会超长、会拒图、会连不上、会跑不停，并且每一种都写了一条不崩的退路。pi 的循环只有正常的下一步和 `break`。
