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

---

## 核心循环

出处：`src/query.ts`，全文 **1,729 行**，循环本体第 **307–1728 行**（1,422 行）。
版本：`isboyjc/claude-code` 最新提交 `154d42e`（2026-04-01），**是第三方对 Claude Code v2.1.88 的源码重建，不是 Anthropic 官方仓库**——官方没开源。

**一句话：也是记事本，但每轮重新拼一个；压缩就发生在循环里。**

```ts
async function* queryLoop(params) {
  let state: State = { messages: params.messages, turnCount: 1, ... }   // 9 个字段，循环外

  while (true) {                                                        // 第 307 行
    const { messages, turnCount } = state

    // ── 1. 把消息数组过 7 道 ──
    let messagesForQuery = [...getMessagesAfterCompactBoundary(messages)]         // ① 切
    messagesForQuery = await applyToolResultBudget(messagesForQuery)             // ② 裁
    messagesForQuery = snip(messagesForQuery).messages                           // ③ 剪（空壳）
    messagesForQuery = (await microcompact(messagesForQuery)).messages           // ④ 微压缩
    messagesForQuery = (await applyCollapsesIfNeeded(messagesForQuery)).messages // ⑤ 折叠
    const { compactionResult } = await autocompact(messagesForQuery)
    if (compactionResult) messagesForQuery = postCompactMessages                  // ⑥ 整本压
    // 换备用模型时：messagesForQuery = stripSignatureBlocks(...)                 // ⑦ 剥签名

    const assistantMessages = []          // 本轮的筐：模型说的话
    const toolResults = []                // 本轮的筐：工具结果
    let needsFollowUp = false             // 第 558 行

    // ── 2. 调模型 ──
    for await (const message of deps.callModel({
      messages: prependUserContext(messagesForQuery, userContext),
      systemPrompt: fullSystemPrompt, tools, signal,
    })) {
      assistantMessages.push(message)
      if (msgToolUseBlocks.length) { needsFollowUp = true; toolUseBlocks.push(...) }   // 第 834 行
    }

    // ── 3. 没要工具 → 收工 ──
    if (!needsFollowUp) {                              // 第 1062 行
      ...
      return { reason: 'completed' }                   // 第 1357 行
    }

    // ── 4. 跑工具 ──
    const toolUpdates = streamingToolExecutor?.getRemainingResults()
      ?? runTools(toolUseBlocks, assistantMessages, canUseTool, toolUseContext)
    for await (const update of toolUpdates) toolResults.push(...)

    // ── 5. 轮次闸（pi 和 DSH 都没有）──
    const nextTurnCount = turnCount + 1
    if (maxTurns && nextTurnCount > maxTurns) {        // 第 1705 行
      return { reason: 'max_turns', turnCount: nextTurnCount }
    }

    // ── 6. 回循环顶：拼一个全新的 state ──
    state = {                                          // 第 1715 行
      messages: [...messagesForQuery, ...assistantMessages, ...toolResults],
      turnCount: nextTurnCount,
      transition: { reason: 'next_turn' },
      ...
    }
  }
}
```

三句话：

- **也是记事本，但每轮重新拼。** 第 1716 行 `[...messagesForQuery, ...assistantMessages, ...toolResults]` 拼一个全新的数组，不是原地 push。
- **压缩发生在循环里。** `messagesForQuery` 每轮从 `state.messages` 重新切出来，再被**重新赋值 7 次**。pi 一个都没有，DSH 是在日志层做的。
- **有轮次闸。** 第 1705 行 `max_turns`——pi 和 DSH 都没有。

## 例子：用户说「把 README 里的版本号改成 1.10.0，改完告诉我」

| 轮 | 发生了什么 | 过完 7 道之后 | 拼出来的新 `state.messages` |
|---|---|---|---|
| 开局 | 你的话在 `state.messages` 里 | — | 1 条 |
| 第 1 轮 | 过 7 道 → 调模型 → 模型要 2 个工具 → 跑完 | 1 条 | 1+1+2 = **4 条** |
| 第 2 轮 | **重新过 7 道** → 模型要 1 个工具 → 跑完 | 4 条 | **6 条** |
| 第 3 轮 | **再重新过 7 道** → 模型说「改好了」，没要工具 | 6 条 | — |
| 收工 | 第 1062 行 `if (!needsFollowUp)` → 第 1357 行 `completed` | | |

关键：**每一轮开头，`messagesForQuery` 都从 `state.messages` 重新切出来，再过一遍 7 道。** pi 是同一本一直加厚；DSH 是从账本现抄一张冻住的便签；CC 是每轮把上一轮拼好的数组重新过一遍压缩。

## 7 道里只有 5 道真在压缩

| # | 行号 | 大白话 | 具体 |
|---|---|---|---|
| ① | 365 | **切** | 上次压缩边界之前的东西全不要，只拿边界之后的 |
| ② | 379 | **裁** | 单份工具结果太长（比如读了个大文件），砍掉一部分 |
| ③ | 404 | **剪** | ⚠️ **空壳** |
| ④ | 419 | **微压缩** | 把**老工具结果的内容**换成 `[Old tool result content cleared]`，结构留着 |
| ⑤ | 446 | **折叠** | 一段对话折成摘要，**摘要存在别处、不占消息数组** |
| ⑥ | 535 | **整本压** | 还是太长 → 整本历史换成一坨摘要 |
| ⑦ | 928 | **剥签名** | ⚠️ **不是压缩** |

**③ 是空壳。** `services/compact/snipCompact.ts` 全文 2 行：`isSnipRuntimeEnabled()` 永远返回 `false`，`snipCompactIfNeeded()` 函数体是空的。所以第 404 行这道在这份重建源码里什么都不做。

**④ 只动 8 种工具。** `microCompact.ts` 写死白名单：读文件、跑命令、搜索、Glob、Web 搜索、Web 抓取、编辑文件、写文件。别的工具的结果不动。

**⑦ 跟压缩无关。** 换备用模型时跑——思考签名绑模型，带签名块发给不支持的模型会直接 400。不减字数，是防报错。

**顺序从轻到重**，原文注释给了三条硬理由：② 必须在 ④ 前（④ 只认工具调用 ID、不看内容）；⑤ 必须在 ⑥ 前（折叠够短的话整本压就跳过，保留细粒度上下文）；③ 和 ④ 不互斥。

## 12 处出口

`return { reason: ... }` 一共 **12 处、10 种 reason**。上一节那张「17 种」的表是把这 12 处出口和 7 种 `transition`（继续原因）加在一起算的，两边不重叠。

| # | 行号 | reason | 什么时候 |
|---|---|---|---|
| 1 | 646 | `blocking_limit` | 调模型**之前**上下文就撞了硬墙 |
| 2 | 977 | `image_error` | 图片太大或缩放失败 |
| 3 | 996 | `model_error` | 模型调用抛了别的异常（注释说这本不该发生） |
| 4 | 1051 | `aborted_streaming` | 流式读模型时用户按了取消 |
| 5 | 1175 | `image_error` **或** `prompt_too_long` | 恢复手段用尽，看是不是媒体错误 |
| 6 | 1182 | `prompt_too_long` | 折叠也救不回来 |
| 7 | 1264 | `completed` | 最后一条是 API 错误消息，模型没产出真回复 |
| 8 | 1279 | `stop_hook_prevented` | 停钩子说「别继续」 |
| 9 | **1357** | `completed` | **正常出口**：模型没要工具 |
| 10 | 1515 | `aborted_tools` | 跑工具时用户按了取消 |
| 11 | 1520 | `hook_stopped` | 工具执行中的钩子说「别继续」 |
| 12 | 1711 | `max_turns` | 轮次超了，唯一的硬上限 |

**真正算「干完了」的只有第 9 条。** 第 7 条虽然也叫 `completed`，那是「模型没产出有效回复」的收场。

**5、6、7 三条都刻意跳过停钩子。** 原文注释（1168–1172、1258–1261）给的理由是死亡螺旋：模型没产出有效回复时还让钩子评判，会变成 `error → 钩子拦下 → 重试 → error → …`，钩子每轮还往上下文塞更多 token。

## 三家对比

| | pi | DSH | Claude Code |
|---|---|---|---|
| 消息怎么来 | 原地 `push`，只增 | 每步从日志现抄，冻住 | **每轮重新拼** |
| 压缩在哪 | 循环外（钩子） | 日志层 | **循环里，7 道（5 道真压）** |
| 轮次闸 | 无 | 无 | **有** |
| 出口 | 3 处 | 3 处 | **12 处** |
| 循环本体 | 159 行 | 340 行 | **1,422 行** |
