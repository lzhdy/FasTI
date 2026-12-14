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
|-|-|
| 第 5 层 | agent-loop | 实现 Agent 契约的具体驱动（`ctx.agentLoop`） |
| 第 4 层 | tools | 作用域工具注册表与受控执行管线（`ctx.tools`） |
| 第 3 层 | agent | Agent 接口、注册表、`agent/*` 事件词汇（`ctx.agents`） |
| 第 2 层 | system-prompt | 提示词分段与工具 schema 组装（`ctx.systemPrompt`） |
| 第 1 层 | scope、session | 作用域注册原语 / 只追加事件日志，唯一事实来源（`ctx.sessions`） |

## 边是怎么算的

30 条边，取自每个包 `package.json` 的 `dependencies` + `peerDependencies`。

只看 `dependencies` 的话 core 内部只有 2 条边，因为 DSH 是 Cordis 插件架构，包之间靠 `peerDependencies` 接线。

图上线的颜色：蓝线是 peerDependencies，28 条，包自己不装、由宿主提供；红线是 dependencies，2 条，包自带——两条红线都从已废弃的 agent-tool-presentation 出去。

---

## 核心循环

出处：`packages/core/agent-loop/src/agent.ts`，全文 **727 行**。
版本：**dsh-v0.3.0-rc.1**，即 GitHub 最新提交 `bb6cdc3`（2026-12-12）。

**一句话：没有消息数组，只有一本只追加的账本；每一步从账本现抄一张便签给模型，抄完就扔。**

```ts
private async kick() {
  while (await this.turn()) {}                        // 轮：还有活就再来一轮
}

private async turn(): Promise<boolean> {
  session.append('turn/start', { turn })               // 账本记一笔：这一轮开始
  while (true) {                                       // 步：一步一步走
    const decision = await this.preStep()              //   现领消息、现拼系统提示词
    session.append('step/start', { turn, step })
    const stepEnd = await this.step(decision)          //   走一步
    session.append('step/end', { turn, step })
    if (stepEnd && inbox.nextStep.length === 0) break  //   有结论了、没新活 → 收
    target = 'next-step'
  }
  session.append('turn/end', { turn, reason: turnEnds })
  return inbox.hasPending                              // 收件箱还有活 → 再来一轮
}

private async step(decision) {
  while (true) {                                       // 这层只为「重试」
    session.append('user/message', ...)                // ★ 记进账本
    const request = buildRequest(...)                  // ★ 从账本现抄一份
    const stream = llm.stream(request)                 // 调模型
    ...
    session.append('assistant/message', ...)           // 模型说的话也记进账本
    if (finish.kind === 'max-tokens') return { kind: 'max-tokens' }   // 出口① 撞字数上限
    const toolCalls = message.content.filter(b => b.type === 'tool-call')
    if (toolCalls.length === 0) return { kind: 'completed' }          // 出口② 没要工具
    const result = await tools.execute({ calls: toolCalls })
    return result.concluded ? { kind: 'completed' } : null            // 出口③ 工具说有结论了
  }
}

private buildRequest(...) {
  const boundaryMessages = session.deriveMessages()   // ★★ 从账本现算
  Object.freeze(boundaryMessages)                     //    算完冻住
  return { ...config, messages: boundaryMessages }
}
```

三句话：

- **三层循环**：`kick`（轮）→ `turn`（步）→ `step`（重试）。最外层就一行。
- **只有账本，没有消息数组。** 要发给模型的消息是每步用 `deriveMessages()` 现抄的，抄完 `Object.freeze` 冻住。全文 **0 个 `messages.push`**，19 处 `session.append`。
- **一步三个出口**：撞字数上限、模型没要工具、工具说有结论了。

## 例子：用户说「把 README 里的版本号改成 1.10.0，改完告诉我」

账本是只往后记的，记了什么就是什么，永不涂改。

| 步 | 发生了什么 | 账本 | 这次抄给模型的便签 |
|---|---|---|---|
| 开局 | 你的话记进账本 | 1 条 | — |
| 第 1 步 | 现抄一张便签给模型 → 模型要 2 个工具 → 跑完，结果记进账本 | 4 条 | **1 条** |
| 第 2 步 | **重新抄一张** → 模型要 1 个工具 → 结果记账本 | 6 条 | **4 条** |
| 第 3 步 | **再重新抄一张** → 模型说「改好了」，没要工具 → 出口② | 7 条 | **6 条** |
| 收工 | 这步有结论了，收件箱也没新活 | 7 条 | — |

## 关键在最后一列

**账本**和**便签**是两个东西：

- **账本**一直在长：1 → 4 → 6 → 7 条
- **便签**是每步从账本现抄的，抄完就扔，下一步再抄一张新的

pi 没有便签这回事——pi 递给模型的就是那本记事本本身，一直在加厚。

DSH 每步都重新抄。好处是：**账本那边要是做了压缩，下一步抄出来的便签自然就变短了，不用回头去改任何东西。**

## 一句话记住

**DSH：账本只管记，模型看的是每步现抄的便签。**
