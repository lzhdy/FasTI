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

---

## 核心循环

出处：`packages/agent/src/agent-loop.ts` 的 `runLoop()`，第 172–330 行，全文 952 行。
版本：v1.10.0，与 GitHub 最新提交 `73180a2` 的该文件逐字节相同。

**一句话：一本只增不减的记事本，来回递给模型看；模型不要工具了，就停。**

```ts
async function runLoop(context, newMessages, config) {
  let pending = await config.getSteeringMessages()          // ① 插队：用户提前说的话

  while (true) {                                            // ② 续命：本来该停了，外面又派活
    let hasMoreToolCalls = true

    while (hasMoreToolCalls || pending.length > 0) {         // ③ 转不转：还有工具，或者有插队
      const nextTurn = await config.prepareNextTurn()        // ④ 换模型：每轮开头问外面
      for (const m of [...nextTurn.messages, ...pending])
        context.messages.push(m)                             // ★ 记事本加厚
      pending = []

      const message = await streamAssistantResponse(context) // 调模型
      if (message.stopReason === "error" || "aborted") return  // 出错 → 收工

      const toolCalls = message.content.filter(c => c.type === "toolCall")
      hasMoreToolCalls = false
      if (toolCalls.length > 0) {
        const batch = message.stopReason === "length"
          ? failToolCallsFromTruncatedMessage(toolCalls)     // 话被掐断了 → 全判失败，一个不跑
          : executeToolCalls(context, message)               // 跑工具
        hasMoreToolCalls = !batch.terminate                  // ★ 工具批次说还有没有下一轮
        for (const r of batch.messages) context.messages.push(r)
      }

      const decision = await config.finishTurn()             // ⑤ 安全阀：外面说停就停
      if (decision?.action === "end") return
      pending = await config.getSteeringMessages()           // ① 插队
    }

    const followUp = await config.getFollowUpMessages()      // ② 续命
    if (followUp.length > 0) { pending = followUp; continue }
    break
  }
}
```

三处要紧的：

- **`context.messages` 就是那本记事本**，全程原地 `push`，从不新建、从不撕页。模型每一轮都要把整本读完。
- **标 ③ 的循环条件就是整个循环的油门**：工具批次说还有、或者用户插了话，就再转一圈；俩都没有，转出去。
- **没有轮次上限。** 全文搜不到 `maxTurns` 这类闸门——不喊停、模型一直要工具，它就一直跑。

## 例子：用户说「把 README 里的版本号改成 1.10.0，改完告诉我」

| 轮 | 发生了什么 | 记事本 |
|---|---|---|
| 开局 | 你的话记进去 | 1 页 |
| 第 1 轮 | 模型说「我先看看」，要了 2 个工具（读文件、搜索）。两个**同时**跑，结果记进去 | 4 页 |
| 第 2 轮 | 模型看到这 4 页，说「找到了，改」，要了 1 个工具。结果记进去 | 6 页 |
| 第 3 轮 | 模型看到这 6 页，说「改好了」——**这次没要工具**，`hasMoreToolCalls` 停在 false | 7 页 |
| 收工 | 标 ③ 的循环条件不成立，主循环退出；外面也没派新活，`break` | 7 页 |

一共调了 3 次模型，记事本从 1 页长到 7 页。

**换三个情况，同一段代码走法不同：**

- **你中途插话**（「顺便把 LICENSE 也改了」）→ 标 ① 的 `getSteeringMessages` 捞到 → 标 ③ 的循环条件靠 `pending.length > 0` 照样成立 → 下一轮开头塞进记事本，模型就看见了。
- **工具说停** → `terminate` 为 true → `hasMoreToolCalls = false` → 主循环退出，模型连总结都没机会说。但**这批工具得全都这么说才算数**，两个里一个说停照常继续。
- **模型话被掐断** → 走 `failToolCallsFromTruncatedMessage`，这批工具全判失败、一个不执行。循环继续，模型下一轮看到一堆失败，自己决定怎么办。
