//! 进程内内置工具（002 工具运行时之前的最小真实适配器）。
//!
//! 这里的工具直接在宿主进程执行，由 [`crate::ports::InProcessRunner`] 兜底 panic；
//! 尚无沙箱、路径授权、超时强杀与子进程 / WASM 隔离——那些是问题 002 的工具运行时
//! 与问题 007④ 的授权代办，不能把当前的直接文件访问当成安全边界。

use std::io::Read;

use crate::ports::{Tool, ToolCtx};
use crate::types::ToolOutput;

/// 单次读入的最大字节数，避免误读超大文件把上下文撑爆（1 MiB）。
const MAX_READ_BYTES: u64 = 1024 * 1024;

/// 读取一个 UTF-8 文本文件的全文。
///
/// 参数：`{"path": "<文件路径>"}`。文件不存在、过大或不是普通文件时返回错误结果，
/// 由内核作为 `is_error` 工具消息回灌给模型自行修正，而不是炸掉循环。
pub struct ReadFile;

impl Tool for ReadFile {
    fn name(&self) -> &str {
        "read_file"
    }

    fn description(&self) -> &str {
        "读取本地文本文件全文（UTF-8）。参数 path 为文件路径。"
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{"path":{"type":"string","description":"要读取的文件路径"}},"required":["path"],"additionalProperties":false}"#
    }

    fn run(&self, arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let params: serde_json::Value =
            serde_json::from_str(arguments).map_err(|e| format!("参数不是合法 JSON：{e}"))?;
        let path = params
            .get("path")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "缺少字符串参数 path".to_string())?;

        let metadata = std::fs::metadata(path).map_err(|e| format!("无法访问 {path}：{e}"))?;
        if !metadata.is_file() {
            return Err(format!("{path} 不是普通文件"));
        }
        if metadata.len() > MAX_READ_BYTES {
            return Err(format!(
                "{path} 大小 {} 字节，超过单次读取上限 {MAX_READ_BYTES} 字节",
                metadata.len()
            ));
        }

        let file = std::fs::File::open(path).map_err(|e| format!("读取失败 {path}：{e}"))?;
        read_bounded_utf8(file, path)
    }
}

/// 以实际读到的字节为准执行上限，而不是只相信 `metadata.len()`：
/// 普通文件可能在检查后继续增长，procfs 等文件也可能报告大小 0。
/// 最多读取上限加一字节用于识别超限，不会把整个大文件读入内存。
fn read_bounded_utf8(reader: impl Read, path: &str) -> Result<ToolOutput, String> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_READ_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("读取失败 {path}：{e}"))?;
    if bytes.len() as u64 > MAX_READ_BYTES {
        return Err(format!(
            "{path} 实际内容超过单次读取上限 {MAX_READ_BYTES} 字节"
        ));
    }
    let text = String::from_utf8(bytes).map_err(|e| format!("读取失败 {path}：{e}"))?;
    Ok(ToolOutput::ok(text))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::io::{self, Cursor};

    use super::*;

    struct CountingReader<'a> {
        inner: Cursor<Vec<u8>>,
        delivered: &'a Cell<usize>,
    }

    impl Read for CountingReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.inner.read(buf)?;
            self.delivered.set(self.delivered.get().saturating_add(n));
            Ok(n)
        }
    }

    #[test]
    fn bounded_read_accepts_exact_limit_and_stops_after_one_extra_byte() {
        let exact = vec![b'a'; MAX_READ_BYTES as usize];
        let output = read_bounded_utf8(Cursor::new(exact), "exact.txt").unwrap();
        assert_eq!(output.content.len(), MAX_READ_BYTES as usize);

        // 模拟 metadata 小、实际内容更大的文件；读取器若绕过 Take 会多交付字节。
        let delivered = Cell::new(0);
        let oversized = vec![b'a'; MAX_READ_BYTES as usize + 2];
        let reader = CountingReader {
            inner: Cursor::new(oversized),
            delivered: &delivered,
        };
        let error = read_bounded_utf8(reader, "growing.txt").unwrap_err();
        assert!(error.contains("实际内容超过"), "{error}");
        assert_eq!(delivered.get(), MAX_READ_BYTES as usize + 1);
    }
}
