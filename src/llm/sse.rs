//! Server-Sent Events 分帧（OpenAI / Anthropic / Google 流式共用的传输编码）。
//!
//! 只按 SSE 的行规则从任意字节块里切出完整 `data:` 负载，不解析 JSON、不懂厂商字段。
//! 网络字节可能在一个多字节 UTF-8 字符中间断开，因此按字节缓存到整行后再解码。

/// 剥一行 SSE 的 `data:` 前缀，返回负载；空行 / 注释行 / 非 data 字段返回 `None`。
pub fn data_payload(line: &str) -> Option<&str> {
    let payload = line.strip_prefix("data:").map(str::trim)?;
    if payload.is_empty() || payload.starts_with(':') {
        return None;
    }
    Some(payload)
}

/// OpenAI 系流结束哨兵 `data: [DONE]`。
pub fn is_done_sentinel(payload: &str) -> bool {
    payload.trim() == "[DONE]"
}

/// 跨网络块保留不完整行的 SSE 分帧器。
#[derive(Default)]
pub struct SseFramer {
    buffer: Vec<u8>,
}

impl SseFramer {
    pub fn new() -> Self {
        Self::default()
    }

    /// 喂入一块原始字节，返回本次新凑齐的 data 负载（保持到达顺序）。
    pub fn push(&mut self, chunk: &[u8]) -> Vec<String> {
        self.buffer.extend_from_slice(chunk);
        let mut payloads = Vec::new();

        while let Some(pos) = self.buffer.iter().position(|&b| b == b'\n') {
            // drain 到并包含换行，再去掉行尾的 \n 与可选 \r。
            let mut line: Vec<u8> = self.buffer.drain(..=pos).collect();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if let Ok(text) = String::from_utf8(line) {
                if let Some(payload) = data_payload(&text) {
                    payloads.push(payload.to_string());
                }
            }
            // 非 UTF-8 的完整行只可能是损坏的 SSE 头；忽略该行，不拖垮整条流。
        }

        payloads
    }

    /// 连接关闭时取出最后一个没有换行结尾的 data 负载（若有）。
    pub fn finish(&mut self) -> Option<String> {
        if self.buffer.is_empty() {
            return None;
        }
        let mut line = std::mem::take(&mut self.buffer);
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        let text = String::from_utf8(line).ok()?;
        data_payload(&text).map(str::to_string)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_data_lines_and_ignores_comments() {
        assert_eq!(data_payload("data: {\"a\":1}\r"), Some("{\"a\":1}"));
        assert_eq!(data_payload(": heartbeat"), None);
        assert_eq!(data_payload("event: x"), None);
        assert!(is_done_sentinel("[DONE]"));
    }

    #[test]
    fn reassembles_lines_split_across_chunks_inside_utf8() {
        let full = "data: {\"t\":\"你好\"}\n\n";
        let bytes = full.as_bytes();
        let mut framer = SseFramer::new();
        let mut got = Vec::new();
        // 每 2 字节一切，必然切穿“你/好”的三字节编码。
        for piece in bytes.chunks(2) {
            got.extend(framer.push(piece));
        }
        assert_eq!(got, vec![r#"{"t":"你好"}"#.to_string()]);
    }

    #[test]
    fn finish_returns_unterminated_last_line() {
        let mut framer = SseFramer::new();
        assert!(framer.push(b"data: {\"a\":1}").is_empty());
        assert_eq!(framer.finish().as_deref(), Some("{\"a\":1}"));
    }
}
