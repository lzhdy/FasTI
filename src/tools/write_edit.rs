use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Deserialize;

use super::MAX_READ_BYTES;
use crate::ports::{Tool, ToolCtx, ToolExecutionMode};
use crate::types::ToolOutput;

/// 创建或完整替换指定目录中的 UTF-8 文件。
pub struct WriteFile(PathBuf);

/// 在指定目录内替换一个唯一匹配的 UTF-8 文本片段。
pub struct EditFile(PathBuf);

fn directory(root: &Path) -> std::io::Result<PathBuf> {
    let root = root.canonicalize()?;
    if !root.is_dir() {
        return Err(std::io::Error::new(
            ErrorKind::InvalidInput,
            "工作目录不是目录",
        ));
    }
    Ok(root)
}

impl WriteFile {
    pub fn with_root(root: impl AsRef<Path>) -> std::io::Result<Self> {
        directory(root.as_ref()).map(Self)
    }
}

impl EditFile {
    pub fn with_root(root: impl AsRef<Path>) -> std::io::Result<Self> {
        directory(root.as_ref()).map(Self)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteArgs {
    path: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditArgs {
    path: String,
    old_text: String,
    new_text: String,
}

fn write_arguments(arguments: &str) -> Result<WriteArgs, String> {
    serde_json::from_str(arguments).map_err(|e| format!("path/content 参数无效：{e}"))
}

fn edit_arguments(arguments: &str) -> Result<EditArgs, String> {
    let args: EditArgs = serde_json::from_str(arguments)
        .map_err(|e| format!("path/old_text/new_text 参数无效：{e}"))?;
    if args.old_text.is_empty() {
        return Err("old_text 不能为空".into());
    }
    Ok(args)
}

impl Tool for WriteFile {
    fn result_data(&self, output: &ToolOutput) -> Option<serde_json::Value> {
        serde_json::from_str(&output.content).ok()
    }

    fn validate_arguments(&self, arguments: &str, _: &ToolCtx) -> Result<(), String> {
        write_arguments(arguments).map(|_| ())
    }
    fn name(&self) -> &str {
        "write_file"
    }

    fn description(&self) -> &str {
        "在宿主授权的文件工作目录内创建 UTF-8 文件或完整覆盖现有文件。相对路径从该目录解析，父目录须已存在。成功时返回目标路径和写入状态。"
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{"path":{"type":"string","description":"宿主授权目录内的文件路径，父目录须已存在"},"content":{"type":"string","description":"文件的完整 UTF-8 内容"}},"required":["path","content"],"additionalProperties":false}"#
    }

    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        Some(ToolExecutionMode::Sequential)
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let args = write_arguments(arguments)?;
        let path = target(&self.0, &args.path, true)?;
        replace(&path, args.content.as_bytes(), ctx)?;
        Ok(ToolOutput::ok(
            serde_json::json!({"path": args.path, "status": "written"}).to_string(),
        ))
    }
}

impl Tool for EditFile {
    fn result_data(&self, output: &ToolOutput) -> Option<serde_json::Value> {
        serde_json::from_str(&output.content).ok()
    }

    fn validate_arguments(&self, arguments: &str, _: &ToolCtx) -> Result<(), String> {
        edit_arguments(arguments).map(|_| ())
    }
    fn name(&self) -> &str {
        "edit_file"
    }

    fn description(&self) -> &str {
        "在宿主授权的文件工作目录内，对现有 UTF-8 文件做唯一一处精确替换。匹配区分大小写和换行，零处或多处匹配时报错并保留原文件。成功时返回目标路径与替换数量。"
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{"path":{"type":"string","description":"工作目录内的现有 UTF-8 文件，相对路径从该目录解析"},"old_text":{"type":"string","minLength":1,"description":"文件中唯一的原文片段，须精确保留大小写及换行"},"new_text":{"type":"string","description":"替换文本，空字符串表示删除这处匹配"}},"required":["path","old_text","new_text"],"additionalProperties":false}"#
    }

    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        Some(ToolExecutionMode::Sequential)
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let args = edit_arguments(arguments)?;
        let first_char = args.old_text.chars().next().ok_or("old_text 不能为空")?;
        let path = target(&self.0, &args.path, false)?;
        check_cancelled(ctx)?;
        let mut text = String::new();
        fs::File::open(&path)
            .and_then(|file| file.take(MAX_READ_BYTES + 1).read_to_string(&mut text))
            .map_err(|e| format!("读取待编辑文件失败：{e}"))?;
        if text.len() as u64 > MAX_READ_BYTES {
            return Err("待编辑文件超过 1 MiB".into());
        }
        let start = text.find(&args.old_text).ok_or("未找到 old_text")?;
        // 从下一个字符开始查找，重叠的匹配同样属于歧义。
        if text[start + first_char.len_utf8()..].contains(&args.old_text) {
            return Err("old_text 匹配多处，请提供更长的唯一片段".into());
        }
        text.replace_range(start..start + args.old_text.len(), &args.new_text);
        replace(&path, text.as_bytes(), ctx)?;
        Ok(ToolOutput::ok(
            serde_json::json!({"path": args.path, "replacements": 1}).to_string(),
        ))
    }
}

fn target(root: &Path, path: &str, allow_create: bool) -> Result<PathBuf, String> {
    let requested = root.join(path);
    let name = requested.file_name().ok_or("需要指定文件名")?;
    #[cfg(windows)]
    if name.to_string_lossy().contains(':') {
        return Err("不支持备用数据流路径".into());
    }
    let parent = requested
        .parent()
        .ok_or("缺少父目录")?
        .canonicalize()
        .map_err(|e| format!("无法访问文件父目录：{e}"))?;
    if !parent.starts_with(root) {
        return Err("文件超出允许目录".into());
    }
    let path = parent.join(name);
    let resolved = match fs::symlink_metadata(&path) {
        Ok(_) => {
            let target = path.canonicalize().map_err(|e| e.to_string())?;
            if !target.is_file() {
                return Err("目标不是普通文件".into());
            }
            target
        }
        Err(error) if error.kind() == ErrorKind::NotFound && allow_create => path,
        Err(error) => return Err(format!("无法访问文件：{error}")),
    };
    if !resolved.starts_with(root) {
        return Err("文件超出允许目录".into());
    }
    Ok(resolved)
}

fn check_cancelled(ctx: &ToolCtx) -> Result<(), String> {
    if ctx.is_cancelled() {
        return Err("文件操作已取消".into());
    }
    Ok(())
}

fn replace(path: &Path, bytes: &[u8], ctx: &ToolCtx) -> Result<(), String> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    check_cancelled(ctx)?;
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let temporary = path.with_file_name(format!(".fasti-write-{}-{id}.tmp", std::process::id()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&temporary)
        .map_err(|e| format!("创建临时文件失败：{e}"))?;
    let result = file
        .write_all(bytes)
        .map_err(|e| format!("写入文件失败：{e}"));
    drop(file);
    let result = result.and_then(|()| {
        #[cfg(unix)]
        if let Ok(metadata) = fs::metadata(path) {
            fs::set_permissions(&temporary, metadata.permissions())
                .map_err(|e| format!("保留文件权限失败：{e}"))?;
        }
        check_cancelled(ctx)?;
        fs::rename(&temporary, path).map_err(|e| format!("替换文件失败：{e}"))
    });
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}
