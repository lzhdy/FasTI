# FasTI 交互式模型示例

示例在一个 Agent 实例中保留多轮消息，通过 OpenAI 兼容的 Chat Completions 接口流式显示答案。会话只保存在内存中。退出后，本次会话结束。示例和特性配置见 [live_chat.rs](../examples/live_chat.rs) 和 [Cargo.toml](../Cargo.toml)。

## Windows PowerShell 启动

在仓库根目录运行。使用你有权访问且支持流式输出和工具调用的模型。将下面的模型 ID 和服务根 URL 换成对应配置。服务根 URL 应包含服务所需的路径前缀，例如 `/v1`，程序会追加 `/chat/completions`。`FASTI_BASE_URL` 未设置时使用 `https://api.openai.com/v1`。

```powershell
$env:FASTI_MODEL = 'gpt-4.1-mini'
$env:FASTI_BASE_URL = 'https://api.openai.com/v1'
$env:FASTI_API_KEY = [System.Net.NetworkCredential]::new(
    '', (Read-Host 'FASTI_API_KEY' -AsSecureString)
).Password

try {
    cargo run --locked --no-default-features --features llm --example live_chat
} finally {
    Remove-Item Env:FASTI_API_KEY -ErrorAction SilentlyContinue
}
```

在 `你>` 后一次输入一行。输入 `/exit` 退出。

## 待人工验证

- **两轮上下文**。先输入「请记住我给这次对话起的代号是松针蓝舟。」等回复结束后，再输入「刚才的代号是什么？只回答代号。」预期第二轮流式显示「松针蓝舟」。
- **工具回灌**。输入「请调用 demo_code 工具查询演示码，再告诉我结果。」预期先看到 `[调用工具 demo_code，ID …]`，再看到同一 ID 的 `[工具结果 …] 73941`，最后看到模型根据工具结果给出答案。

只编译示例时运行下列命令。

```powershell
cargo build --locked --no-default-features --features llm --example live_chat
```
