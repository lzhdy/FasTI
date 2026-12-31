//! 进程内内置工具（002 工具运行时之前的最小真实适配器）。
//!
//! 这里的工具直接在宿主进程执行，由 [`crate::ports::InProcessRunner`] 兜底 panic；
//! 可选目录根只做路径包含检查，不是完整沙箱。尚无超时强杀与子进程 / WASM 隔离——
//! 那些是问题 002 的工具运行时与问题 007④ 的授权代办，不能把当前直接文件访问当成
//! 对抗并发文件系统篡改的安全边界。

use std::io::Read;
use std::path::{Path, PathBuf};

use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

use crate::ports::{Tool, ToolCtx};
use crate::types::ToolOutput;

mod write_edit;
pub use write_edit::{EditFile, WriteFile};

/// 单次读入的最大字节数，避免误读超大文件把上下文撑爆（1 MiB）。
const MAX_READ_BYTES: u64 = 1024 * 1024;
const READ_CHUNK_BYTES: usize = 8 * 1024;

/// 读取一个 UTF-8 文本文件，可按 1 起始的行号分页。
///
/// 参数：`{"path": "<文件路径>", "offset"?: 1, "limit"?: 100}`。未指定分页参数时
/// 保持整文件读取与 1 MiB 上限；指定任一分页参数后允许读取更大的文件。分页区间
/// 达到 1 MiB 时保留此前的完整行并给出下一行 offset；若第一条选中行自身超限则返回
/// 错误。文件不存在、不是普通文件或参数非法时返回错误结果，由内核作为 `is_error`
/// 工具消息回灌给模型自行修正，而不是炸掉循环。
pub struct ReadFile;

const READ_FORMAT: &str = "全文与每次分页的文件内容上限均为 1 MiB。offset 是从 1 开始的行号，默认为 1。limit 是本次最多返回的行数。返回 UTF-8 原文。分页末尾如有 offset=N 续读提示，提示不属于文件内容，下次传 offset=N 继续。";

impl Tool for ReadFile {
    fn name(&self) -> &str {
        "read_file"
    }

    fn description(&self) -> &str {
        "读取本地 UTF-8 文本文件。相对路径以宿主进程工作目录为基准。全文和每页的文件内容上限为 1 MiB。offset 从 1 开始，默认为 1。limit 为本次最多返回的行数。分页末尾如有 offset=N 续读提示，提示不属于文件原文，下次传 offset=N 继续。"
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{"path":{"type":"string","description":"UTF-8 文件路径，相对路径按工具描述中的目录解析"},"offset":{"type":"integer","minimum":1,"description":"从 1 开始的起始行，省略时从第 1 行读；续读时使用上次提示的 offset"},"limit":{"type":"integer","minimum":1,"description":"本页最多返回的行数，仍受 1 MiB 字节限制"}},"required":["path"],"additionalProperties":false}"#
    }

    fn validate_arguments(&self, arguments: &str, _: &ToolCtx) -> Result<(), String> {
        read_arguments(arguments).map(|_| ())
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        run_read_file(arguments, ctx, None)
    }

    fn output_limits(&self) -> crate::ports::ToolOutputLimits {
        crate::ports::ToolOutputLimits {
            // 本工具已在读取时按 1 MiB 原始文本限流；不额外套用默认 2000 行，
            // 以免悄悄改变既有 offset/limit 契约。
            max_bytes: MAX_READ_BYTES as usize,
            max_lines: usize::MAX,
        }
    }
}

/// 将读取限制在一个已规范化目录内的 `read_file`。
///
/// 相对路径以该目录为基准，绝对路径也必须落在目录内；每次读取都会重新规范化目标，
/// 因而能拒绝 `..` 和当时已经存在的符号链接逃逸。检查与打开之间仍存在竞态，不能
/// 抵御能够并发替换目录项的本机攻击者，也不等同于容器 / WASM 沙箱。
pub struct RootedReadFile {
    root: PathBuf,
    description: String,
}

impl ReadFile {
    pub fn with_root(root: impl Into<PathBuf>) -> std::io::Result<RootedReadFile> {
        let root = root.into().canonicalize()?;
        if !root.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "read_file 根目录不是目录",
            ));
        }
        let description = format!(
            "读取 UTF-8 文本文件。工作目录为 {}，相对路径从此处解析，绝对路径也须在该目录内。{READ_FORMAT}",
            root.display()
        );
        Ok(RootedReadFile { root, description })
    }
}

impl Tool for RootedReadFile {
    fn name(&self) -> &str {
        Tool::name(&ReadFile)
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn json_schema(&self) -> &str {
        Tool::json_schema(&ReadFile)
    }

    fn validate_arguments(&self, arguments: &str, ctx: &ToolCtx) -> Result<(), String> {
        ReadFile.validate_arguments(arguments, ctx)
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        run_read_file(arguments, ctx, Some(&self.root))
    }

    fn output_limits(&self) -> crate::ports::ToolOutputLimits {
        Tool::output_limits(&ReadFile)
    }
}

fn resolve_read_path(path: &str, root: Option<&Path>) -> Result<PathBuf, String> {
    let Some(root) = root else {
        return Ok(PathBuf::from(path));
    };
    let requested = Path::new(path);
    let candidate = if requested.is_absolute() {
        requested.to_path_buf()
    } else {
        root.join(requested)
    };
    let canonical = candidate
        .canonicalize()
        .map_err(|error| format!("无法访问 {path}：{error}"))?;
    if !canonical.starts_with(root) {
        return Err(format!("{path} 超出 read_file 允许目录"));
    }
    Ok(canonical)
}

struct UniqueJsonObject(Map<String, Value>);

impl<'de> Deserialize<'de> for UniqueJsonObject {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ObjectVisitor;

        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = UniqueJsonObject;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a JSON object without duplicate member names")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut object = Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if object.contains_key(&key) {
                        return Err(serde::de::Error::custom(
                            "read_file 参数不能包含重复的顶层字段",
                        ));
                    }
                    let value = map.next_value::<Value>()?;
                    object.insert(key, value);
                }
                Ok(UniqueJsonObject(object))
            }
        }

        deserializer.deserialize_map(ObjectVisitor)
    }
}

fn parse_read_params(arguments: &str) -> Result<Value, String> {
    // 非对象仍走普通 Value 解析，以保留原有“参数必须是 JSON 对象”和语法错误口径。
    if !arguments.trim_start().starts_with('{') {
        return serde_json::from_str(arguments)
            .map_err(|error| format!("参数不是合法 JSON：{error}"));
    }
    serde_json::from_str::<UniqueJsonObject>(arguments)
        .map(|UniqueJsonObject(object)| Value::Object(object))
        .map_err(|error| {
            use serde_json::error::Category;
            match error.classify() {
                Category::Syntax | Category::Eof => {
                    format!("参数不是合法 JSON：{error}")
                }
                _ => format!("read_file 参数无效：{error}"),
            }
        })
}

fn read_arguments(arguments: &str) -> Result<(String, Option<u64>, Option<u64>), String> {
    let params = parse_read_params(arguments)?;
    let Some(object) = params.as_object() else {
        return Err("read_file 参数必须是 JSON 对象".into());
    };
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "path" | "offset" | "limit"))
    {
        return Err("read_file 包含未知参数；仅支持 path、offset、limit".into());
    }
    let path = params
        .get("path")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "缺少字符串参数 path".to_string())?;
    if path.trim().is_empty() {
        return Err("path 不能为空".into());
    }
    if path.contains('\0') {
        return Err("path 不能包含 NUL".into());
    }
    let offset = positive_u64_param(&params, "offset")?;
    let limit = positive_u64_param(&params, "limit")?;
    Ok((path.to_owned(), offset, limit))
}

fn run_read_file(
    arguments: &str,
    ctx: &ToolCtx,
    root: Option<&Path>,
) -> Result<ToolOutput, String> {
    let (path, offset, limit) = read_arguments(arguments)?;
    let path = path.as_str();
    let ranged = offset.is_some() || limit.is_some();
    if ctx.is_cancelled() {
        return Err("读取已取消".into());
    }

    let resolved = resolve_read_path(path, root)?;
    let metadata = std::fs::metadata(&resolved).map_err(|e| format!("无法访问 {path}：{e}"))?;
    if !metadata.is_file() {
        return Err(format!("{path} 不是普通文件"));
    }
    if !ranged && metadata.len() > MAX_READ_BYTES {
        return Err(format!(
            "{path} 大小 {} 字节，超过单次读取上限 {MAX_READ_BYTES} 字节；可用 offset/limit 按行读取",
            metadata.len()
        ));
    }

    let file = std::fs::File::open(&resolved).map_err(|e| format!("读取失败 {path}：{e}"))?;
    if ranged {
        read_lines_bounded(file, path, offset.unwrap_or(1), limit, ctx)
    } else {
        let output = read_bounded_utf8(file, path)?;
        if ctx.is_cancelled() {
            Err("读取已取消".into())
        } else {
            Ok(output)
        }
    }
}

fn positive_u64_param(params: &serde_json::Value, name: &str) -> Result<Option<u64>, String> {
    let Some(value) = params.get(name) else {
        return Ok(None);
    };
    value
        .as_u64()
        .filter(|number| *number > 0)
        .map(Some)
        .ok_or_else(|| format!("{name} 必须是正整数"))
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

/// 按行选择区间，跳过区间外的内容时不分配整行。换行符保留在输出中；
/// 因此与全文读取一样，`\r\n` 和文件末尾换行不会被悄悄规范化。
fn read_lines_bounded(
    mut reader: impl Read,
    path: &str,
    offset: u64,
    limit: Option<u64>,
    ctx: &ToolCtx,
) -> Result<ToolOutput, String> {
    let start = offset - 1;
    let end = limit.map_or(u64::MAX, |lines| start.saturating_add(lines));
    let mut line_index = 0_u64;
    let mut output = Vec::new();
    let mut buffer = [0_u8; READ_CHUNK_BYTES];
    let mut more = false;
    let mut continuation_offset = None;
    let mut current_line_output_start = None;

    // 长行会跨多个读取块。记录当前行开始前的输出长度，超限时撤掉该行已读的
    // 半截字节，只保留此前完整行；当前行是第一条选中行时仍返回可操作的错误。
    let mut append_selected = |segment: &[u8],
                               current_line: u64,
                               ends_line: bool|
     -> Result<bool, String> {
        if current_line < start || current_line >= end {
            if ends_line {
                current_line_output_start = None;
            }
            return Ok(true);
        }
        if current_line_output_start.is_none() {
            current_line_output_start = Some(output.len());
        }
        let line_start = current_line_output_start.unwrap_or(0);
        if output.len() as u64 + segment.len() as u64 > MAX_READ_BYTES {
            output.truncate(line_start);
            if output.is_empty() {
                return Err(format!(
                        "{path} 选中的内容超过单次读取上限 {MAX_READ_BYTES} 字节；请减小 limit 或增大 offset"
                    ));
            }
            return Ok(false);
        }
        output.extend_from_slice(segment);
        if ends_line {
            current_line_output_start = None;
        }
        Ok(true)
    };

    'read: loop {
        if ctx.is_cancelled() {
            return Err("读取已取消".into());
        }
        let read = reader
            .read(&mut buffer)
            .map_err(|e| format!("读取失败 {path}：{e}"))?;
        if read == 0 {
            break;
        }

        let mut line_start = 0;
        for (index, byte) in buffer[..read].iter().enumerate() {
            if *byte != b'\n' {
                continue;
            }
            let segment = &buffer[line_start..=index];
            if !append_selected(segment, line_index, true)? {
                more = true;
                continuation_offset = Some(line_index.saturating_add(1));
                break 'read;
            }
            line_index = line_index.saturating_add(1);
            line_start = index + 1;

            // 第 end-1 行已以换行结束，后面至少还有 pi 所定义的末尾空行或下一行。
            if limit.is_some() && line_index >= end {
                more = true;
                break;
            }
        }

        if more {
            break;
        }
        if line_start < read {
            let segment = &buffer[line_start..read];
            if !append_selected(segment, line_index, false)? {
                more = true;
                continuation_offset = Some(line_index.saturating_add(1));
                break;
            }
        }
    }

    if ctx.is_cancelled() {
        return Err("读取已取消".into());
    }
    if !more && start > line_index {
        return Err(format!(
            "offset {offset} 超出文件末尾（共 {} 行）",
            line_index.saturating_add(1)
        ));
    }

    let mut text = String::from_utf8(output)
        .map_err(|e| format!("读取失败 {path}：选中的内容不是合法 UTF-8：{e}"))?;
    if more {
        if let Some(next_offset) = continuation_offset {
            text.push_str(&format!(
                "\n[已达到单次读取字节上限，仅保留前面的完整行；使用 offset={next_offset} 继续读取。]"
            ));
        } else {
            let next_offset = offset.saturating_add(limit.unwrap_or(0));
            text.push_str(&format!(
                "\n[还有更多行；使用 offset={next_offset} 继续读取。]"
            ));
        }
    }
    Ok(ToolOutput::ok(text))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::io::{self, Cursor};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    use crate::ports::CancelToken;

    use super::*;

    static NEXT_TEMP_FILE: AtomicU64 = AtomicU64::new(0);

    fn temp_text_file(contents: &[u8]) -> PathBuf {
        let seq = NEXT_TEMP_FILE.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("fasti-read-file-{}-{seq}.txt", std::process::id()));
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn tool_ctx() -> ToolCtx {
        ToolCtx::new(
            "test-call".into(),
            Default::default(),
            Arc::new(|_progress| {}),
        )
    }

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

    struct CancelAfterFirstRead<'a> {
        inner: Cursor<Vec<u8>>,
        cancel: &'a CancelToken,
        reads: &'a Cell<usize>,
    }

    impl Read for CancelAfterFirstRead<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.inner.read(buf)?;
            self.reads.set(self.reads.get() + 1);
            self.cancel.cancel();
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

    #[test]
    fn read_file_rejects_unknown_and_non_object_arguments_before_file_access() {
        let unknown = serde_json::json!({
            "path": "this-path-must-not-be-accessed",
            "limt": 1
        })
        .to_string();
        let error = ReadFile.run(&unknown, &tool_ctx()).unwrap_err();
        assert!(error.contains("未知参数"), "{error}");
        assert!(error.contains("path、offset、limit"), "{error}");

        let error = ReadFile.run("[]", &tool_ctx()).unwrap_err();
        assert!(error.contains("JSON 对象"), "{error}");
    }

    #[test]
    fn read_file_rejects_duplicate_top_level_keys_before_file_access() {
        let arguments = r#"{"path":"first-path","p\u0061th":"second-path"}"#;
        let error = ReadFile.run(arguments, &tool_ctx()).unwrap_err();
        assert!(error.contains("重复"), "{error}");
        assert!(!error.contains("无法访问"), "必须先拒绝歧义参数：{error}");
    }

    #[test]
    fn read_file_rejects_blank_path_before_file_access() {
        for path in ["", "   "] {
            let arguments = serde_json::json!({"path": path}).to_string();
            let error = ReadFile.run(&arguments, &tool_ctx()).unwrap_err();
            assert!(error.contains("path 不能为空"), "{error}");
            assert!(
                !error.contains("无法访问"),
                "空白路径不应进入文件系统：{error}"
            );
        }
    }

    #[test]
    fn read_file_rejects_nul_path_before_file_access() {
        let arguments = r#"{"path":"a\u0000.txt"}"#;
        let error = ReadFile.run(arguments, &tool_ctx()).unwrap_err();
        assert!(error.contains("NUL"), "{error}");
        assert!(
            !error.contains("无法访问"),
            "含 NUL 的路径不应进入文件系统：{error}"
        );
    }

    #[test]
    fn cancelled_read_stops_before_opening_the_file() {
        let path = temp_text_file(b"one\ntwo\n");
        let cancel = CancelToken::default();
        cancel.cancel();
        let ctx = ToolCtx::new("test-call".into(), cancel, Arc::new(|_progress| {}));
        let arguments = serde_json::json!({"path": path.to_string_lossy()}).to_string();

        let error = ReadFile.run(&arguments, &ctx).unwrap_err();
        assert!(error.contains("取消"), "{error}");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn ranged_read_stops_before_the_next_chunk_after_cancel() {
        let cancel = CancelToken::default();
        let reads = Cell::new(0);
        let reader = CancelAfterFirstRead {
            inner: Cursor::new(vec![b'x'; 100_000]),
            cancel: &cancel,
            reads: &reads,
        };
        let ctx = ToolCtx::new("test-call".into(), cancel.clone(), Arc::new(|_progress| {}));

        let error = read_lines_bounded(reader, "large.txt", 2, None, &ctx).unwrap_err();
        assert!(error.contains("取消"), "{error}");
        assert_eq!(reads.get(), 1, "取消后不应继续读取下一块");
    }

    #[test]
    fn read_file_paginates_a_large_file_by_one_based_line_offset() {
        let contents = (1..=100_000)
            .map(|line| format!("line-{line:06}\n"))
            .collect::<String>();
        assert!(contents.len() as u64 > MAX_READ_BYTES);
        let path = temp_text_file(contents.as_bytes());
        let arguments = serde_json::json!({
            "path": path.to_string_lossy(),
            "offset": 2,
            "limit": 2
        })
        .to_string();

        let output = ReadFile.run(&arguments, &tool_ctx()).unwrap();
        assert!(
            output.content.starts_with("line-000002\nline-000003\n"),
            "{}",
            output.content
        );
        assert!(!output.content.contains("line-000001"));
        assert!(!output.content.contains("line-000004"));
        assert!(output.content.contains("offset=4"), "{}", output.content);

        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn line_selection_handles_eof_and_positive_integer_arguments() {
        let ctx = tool_ctx();
        let output = read_lines_bounded(Cursor::new("a\nb"), "lines.txt", 2, None, &ctx).unwrap();
        assert_eq!(output.content, "b");

        // 与 pi 的 split("\n") 计数一致：末尾换行后还有一个可定位的空行。
        let output =
            read_lines_bounded(Cursor::new("a\nb\n"), "lines.txt", 3, Some(1), &ctx).unwrap();
        assert_eq!(output.content, "");
        let error =
            read_lines_bounded(Cursor::new("a\nb\n"), "lines.txt", 4, None, &ctx).unwrap_err();
        assert!(
            error.contains("offset 4 超出文件末尾（共 3 行）"),
            "{error}"
        );

        let params = serde_json::json!({"offset": 0, "limit": -1});
        assert!(positive_u64_param(&params, "offset").is_err());
        assert!(positive_u64_param(&params, "limit").is_err());
        let params = serde_json::json!({"offset": "2", "limit": 1.5});
        assert!(positive_u64_param(&params, "offset").is_err());
        assert!(positive_u64_param(&params, "limit").is_err());
        let params = serde_json::json!({"offset": 2});
        assert_eq!(positive_u64_param(&params, "offset").unwrap(), Some(2));
        assert_eq!(positive_u64_param(&params, "limit").unwrap(), None);
    }

    #[test]
    fn line_byte_limit_applies_only_to_selected_content() {
        let ctx = tool_ctx();
        let mut contents = vec![b'x'; MAX_READ_BYTES as usize + 1];
        contents.extend_from_slice(b"\nsecond");

        let skipped = read_lines_bounded(Cursor::new(contents.clone()), "lines.txt", 2, None, &ctx)
            .expect("跳过的超长首行不进入输出上限");
        assert_eq!(skipped.content, "second");

        let selected = read_lines_bounded(Cursor::new(contents), "lines.txt", 1, Some(1), &ctx)
            .expect_err("选中的超长行必须失败");
        assert!(selected.contains("选中的内容超过"), "{selected}");

        let mut two_large_lines = vec![b'a'; 600_000];
        two_large_lines.push(b'\n');
        two_large_lines.extend(std::iter::repeat_n(b'b', 600_000));
        two_large_lines.extend_from_slice(b"\nthird\n");
        let partial = read_lines_bounded(Cursor::new(two_large_lines), "lines.txt", 1, None, &ctx)
            .expect("后续行超过字节上限时，应保留此前的完整行");
        assert!(
            partial.content.starts_with(&"a".repeat(600_000)),
            "应保留第一行"
        );
        assert!(!partial.content.contains('b'), "不能输出第二行的半截内容");
        assert!(
            partial.content.contains("offset=2"),
            "应从导致超限的第二行继续：{}",
            &partial.content[partial.content.len().saturating_sub(160)..]
        );
    }

    #[test]
    fn rooted_read_allows_inside_and_rejects_traversal_absolute_and_symlink_escapes() {
        let seq = NEXT_TEMP_FILE.fetch_add(1, Ordering::Relaxed);
        let base =
            std::env::temp_dir().join(format!("fasti-read-file-root-{}-{seq}", std::process::id()));
        let root = base.join("root");
        std::fs::create_dir_all(&root).unwrap();
        let inside = root.join("inside.txt");
        let outside = base.join("outside.txt");
        std::fs::write(&inside, "inside-content").unwrap();
        std::fs::write(&outside, "outside-content").unwrap();
        let tool = ReadFile::with_root(&root).unwrap();

        let output = tool
            .run(
                &serde_json::json!({"path": "inside.txt"}).to_string(),
                &tool_ctx(),
            )
            .unwrap();
        assert_eq!(output.content, "inside-content");

        for path in ["../outside.txt", outside.to_str().unwrap()] {
            let error = tool
                .run(&serde_json::json!({"path": path}).to_string(), &tool_ctx())
                .unwrap_err();
            assert!(error.contains("超出 read_file 允许目录"), "{path}: {error}");
        }

        #[cfg(unix)]
        {
            let link = root.join("escape-link");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            let error = tool
                .run(
                    &serde_json::json!({"path": "escape-link"}).to_string(),
                    &tool_ctx(),
                )
                .unwrap_err();
            assert!(error.contains("超出 read_file 允许目录"), "{error}");
        }

        std::fs::remove_dir_all(base).unwrap();
    }
}
