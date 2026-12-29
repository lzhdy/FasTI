//! Optional host-authorized command tool. The working directory is not a sandbox.

use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::ports::{Tool, ToolCtx, ToolExecutionMode, ToolOutputLimits};
use crate::types::ToolOutput;

mod platform;

#[derive(Clone, Copy)]
pub struct ShellLimits {
    pub timeout: Duration,
    /// Maximum captured bytes per output stream.
    pub output_bytes: usize,
}

impl Default for ShellLimits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            output_bytes: 4 * 1024,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ShellResult {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
    pub error: Option<String>,
}

/// The host may supply its own executor. It must honor cancellation and limits
/// and decide explicitly which environment and permissions the command receives.
pub trait ShellBackend: Send + Sync {
    /// Label shown to the model so that it can choose the correct command syntax.
    fn command_language(&self) -> &str {
        "宿主配置的自定义后端"
    }

    fn execute(
        &self,
        command: &str,
        cwd: &Path,
        limits: ShellLimits,
        ctx: &ToolCtx,
    ) -> io::Result<ShellResult>;
}

pub struct SystemShell;

/// Registering this tool grants model-driven command execution under the host's account.
pub struct Shell<B = SystemShell> {
    cwd: PathBuf,
    backend: B,
    limits: ShellLimits,
    description: String,
}

impl<B: ShellBackend> Shell<B> {
    pub fn new(cwd: impl AsRef<Path>, backend: B, limits: ShellLimits) -> io::Result<Self> {
        // Keep the caller's path spelling. Windows PowerShell providers can
        // misinterpret the verbatim prefix that canonicalize adds to drive paths.
        let cwd = std::path::absolute(cwd)?;
        if !cwd.metadata()?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shell 工作目录不是目录",
            ));
        }
        let description = format!(
            "通过 {} 执行宿主授权的命令。工作目录为 {}，工作目录不是沙箱。超时为 {:?}（默认 30 秒），每路输出保留开头最多 {} 字节。返回 exit_code、stdout、stderr、truncated 和 error。",
            backend.command_language(),
            cwd.display(),
            limits.timeout,
            limits.output_bytes,
        );
        Ok(Self {
            cwd,
            backend,
            limits,
            description,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Args {
    command: String,
}

impl<B: ShellBackend> Tool for Shell<B> {
    fn name(&self) -> &str {
        "shell"
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{"command":{"type":"string","minLength":1,"description":"按工具描述所列实际后端的语法编写命令，默认从工具描述中的工作目录执行"}},"required":["command"],"additionalProperties":false}"#
    }

    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        Some(ToolExecutionMode::Sequential)
    }

    fn output_limits(&self) -> ToolOutputLimits {
        // JSON escapes can expand each captured byte to six bytes.
        ToolOutputLimits {
            max_bytes: self
                .limits
                .output_bytes
                .saturating_mul(12)
                .saturating_add(1024),
            max_lines: 1,
        }
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let args: Args = serde_json::from_str(arguments).map_err(|e| e.to_string())?;
        if args.command.trim().is_empty() {
            return Err("command 不能为空".into());
        }
        let result = if ctx.is_cancelled() {
            Err(io::Error::new(io::ErrorKind::Interrupted, "命令已取消"))
        } else {
            self.backend
                .execute(&args.command, &self.cwd, self.limits, ctx)
        };
        let result = result.unwrap_or_else(|error| ShellResult {
            exit_code: None,
            stdout: String::new(),
            stderr: String::new(),
            truncated: false,
            error: Some(error.to_string()),
        });
        let failed = result.exit_code != Some(0) || result.error.is_some();
        let content = serde_json::to_string(&result).map_err(|e| e.to_string())?;
        Ok(if failed {
            ToolOutput::error(content)
        } else {
            ToolOutput::ok(content)
        })
    }
}

impl ShellBackend for SystemShell {
    fn command_language(&self) -> &str {
        if cfg!(windows) {
            "Windows PowerShell"
        } else {
            "/bin/sh"
        }
    }

    fn execute(
        &self,
        command: &str,
        cwd: &Path,
        limits: ShellLimits,
        ctx: &ToolCtx,
    ) -> io::Result<ShellResult> {
        let start = Instant::now();
        let mut command = platform::command(command)?;
        command
            .current_dir(cwd)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = platform::ChildGroup::spawn(command)?;
        let mut stdout = child.process.stdout.take().expect("piped stdout");
        let mut stderr = child.process.stderr.take().expect("piped stderr");
        platform::prepare_pipe(&stdout)?;
        platform::prepare_pipe(&stderr)?;
        let mut out = Capture::default();
        let mut err = Capture::default();
        let error = loop {
            out.drain(&mut stdout, limits.output_bytes)?;
            err.drain(&mut stderr, limits.output_bytes)?;
            if child.exited()? {
                break None;
            }
            if ctx.is_cancelled() {
                break Some("命令已取消".into());
            }
            if start.elapsed() >= limits.timeout {
                break Some("命令执行超时".into());
            }
            thread::sleep(Duration::from_millis(10));
        };
        let status = child.stop()?;
        out.drain(&mut stdout, limits.output_bytes)?;
        err.drain(&mut stderr, limits.output_bytes)?;
        Ok(ShellResult {
            exit_code: status.code(),
            stdout: String::from_utf8_lossy(&out.bytes).into_owned(),
            stderr: String::from_utf8_lossy(&err.bytes).into_owned(),
            truncated: out.truncated || err.truncated,
            error,
        })
    }
}

#[derive(Default)]
struct Capture {
    bytes: Vec<u8>,
    truncated: bool,
}

#[cfg(test)]
mod tests;

impl Capture {
    fn drain(&mut self, pipe: &mut (impl Read + platform::Pipe), limit: usize) -> io::Result<()> {
        let mut buffer = [0; 4096];
        // Give the other stream, cancellation and timeout a chance even during a flood.
        for _ in 0..16 {
            let count = platform::read_available(pipe, &mut buffer)?;
            if count == 0 {
                break;
            }
            let retained = count.min(limit.saturating_sub(self.bytes.len()));
            self.bytes.extend_from_slice(&buffer[..retained]);
            self.truncated |= retained < count;
        }
        Ok(())
    }
}
