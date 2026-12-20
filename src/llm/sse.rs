//! Server-Sent Events 分帧（OpenAI / Anthropic / Google 流式共用的传输编码）。
//!
//! 只按 SSE 的行规则从任意字节块里切出完整 `data:` 负载，不解析 JSON、不懂厂商字段。
//! 网络字节可能在一个多字节 UTF-8 字符中间断开，因此按字节缓存到整行后再解码。
//!
//! 事件边界对齐 WHATWG HTML Standard「Interpreting an event stream」：一条事件可由多行
//! `data:` 组成，同一事件内多行负载用单个 LF 拼接；空行触发该事件派发。`event:` / `id:` /
//! `retry:` / 注释行不进入数据缓冲，也不触发派发。
//! 出处：<https://html.spec.whatwg.org/multipage/server-sent-events.html#server-sent-events>
//!
//! 既有取舍：连接关闭时若最后一行未以空行收尾，仍把累积负载放行（`finish`）；规范要求
//! 此类未完整收尾的事件丢弃，本仓为兼容既有无换行收尾流保留放行，不在此处收紧。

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
    /// 当前事件尚未派发的多行 `data:` 负载（按到达顺序）。
    pending: Vec<String>,
}

impl SseFramer {
    pub fn new() -> Self {
        Self::default()
    }

    /// 把当前累积的多行 `data:` 用 LF 拼接后派发，清空缓冲。
    fn flush_pending(&mut self, out: &mut Vec<String>) {
        if !self.pending.is_empty() {
            out.push(std::mem::take(&mut self.pending).join("\n"));
        }
    }

    /// 喂入一块原始字节，返回本次新凑齐的事件负载（保持到达顺序）。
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
            // 空行是事件边界：派发当前事件。
            if line.is_empty() {
                self.flush_pending(&mut payloads);
                continue;
            }
            if let Ok(text) = String::from_utf8(line) {
                if let Some(payload) = data_payload(&text) {
                    self.pending.push(payload.to_string());
                }
                // event: / id: / retry: / 注释行既不入缓冲也不触发派发。
            }
            // 非 UTF-8 的完整行只可能是损坏的 SSE 头；忽略该行，不拖垮整条流。
        }

        payloads
    }

    /// 连接关闭时取出累积的未收尾 data 负载（若有）。
    pub fn finish(&mut self) -> Option<String> {
        if self.buffer.is_empty() && self.pending.is_empty() {
            return None;
        }
        let mut line = std::mem::take(&mut self.buffer);
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        if let Ok(text) = String::from_utf8(line) {
            if let Some(payload) = data_payload(&text) {
                self.pending.push(payload.to_string());
            }
        }
        if self.pending.is_empty() {
            return None;
        }
        Some(std::mem::take(&mut self.pending).join("\n"))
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

    #[test]
    fn joins_multiple_data_lines_of_one_event() {
        // 同一事件两行 data，空行收尾后用单个 LF 拼成一条负载。
        let stream = "data: {\"a\":\ndata: 1}\n\n";
        let mut framer = SseFramer::new();
        let got = framer.push(stream.as_bytes());
        assert_eq!(
            got,
            vec![r#"{"a":
1}"#
            .to_string()]
        );
    }

    #[test]
    fn blank_line_separates_independent_events() {
        let stream = "data: A\n\ndata: B\n\n";
        let mut framer = SseFramer::new();
        let got = framer.push(stream.as_bytes());
        assert_eq!(got, vec!["A".to_string(), "B".to_string()]);
    }

    #[test]
    fn crlf_terminates_lines_and_strips_carriage_return() {
        // WHATWG 行结束符允许 CRLF；分帧器已在每行剥可选 `\r`，此处锁定该路径。
        let stream = "data: {\"a\":1}\r\n\r\n";
        let mut framer = SseFramer::new();
        assert_eq!(
            framer.push(stream.as_bytes()),
            vec![r#"{"a":1}"#.to_string()]
        );
    }

    #[test]
    fn crlf_joins_multiple_data_lines_and_separates_events() {
        let stream = "data: A\r\ndata: B\r\n\r\ndata: C\r\n\r\n";
        let mut framer = SseFramer::new();
        assert_eq!(
            framer.push(stream.as_bytes()),
            vec!["A\nB".to_string(), "C".to_string()]
        );
    }

    #[test]
    fn crlf_split_across_chunks_is_reassembled() {
        // 网络块切在 `\r` 与 `\n` 之间时，仍应剥掉残留在行尾的 `\r`。
        let stream = "data: {\"t\":\"你好\"}\r\n\r\n";
        let bytes = stream.as_bytes();
        let mut framer = SseFramer::new();
        let mut got = Vec::new();
        for piece in bytes.chunks(3) {
            got.extend(framer.push(piece));
        }
        assert_eq!(got, vec![r#"{"t":"你好"}"#.to_string()]);
    }

    #[test]
    fn non_data_fields_do_not_flush_or_pollute_buffer() {
        // event:/id: 行不触发派发，也不进入数据缓冲；随后 data 行仍与下一条 data 归为同一事件。
        let stream = "event: message\nid: 42\ndata: first line\ndata: second line\n\n";
        let mut framer = SseFramer::new();
        let got = framer.push(stream.as_bytes());
        assert_eq!(got, vec!["first line\nsecond line".to_string()]);
    }
}
