//! Optional host-configured external script executor. The working directory is
//! not a sandbox: processes keep the host account's file and network access.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::Executable;
use super::Executor;
use crate::contracts::{ToolCtx, ToolFact, ToolOutput};
use crate::script_process::{self, ChildGroup};

pub const MAX_SCRIPT_BYTES: usize = 64 * 1024;
pub const MAX_SCRIPT_TIMEOUT_MS: u64 = 5 * 60 * 1000;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_OUTPUT_BYTES: usize = 64 * 1024;
const DIAGNOSTIC_LIMIT: usize = 2048;

/// Content digest recorded in the implementation and checked again at assembly.
pub fn script_digest(script: &str) -> String {
    let digest = Sha256::digest(script.as_bytes());
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(7 + 64);
    text.push_str("sha256:");
    for byte in digest {
        text.push(HEX[(byte >> 4) as usize] as char);
        text.push(HEX[(byte & 0x0f) as usize] as char);
    }
    text
}

/// Trusted host configuration. Disabled until explicitly enabled by the host.
#[derive(Clone, Debug)]
pub struct ScriptExecutorConfig {
    interpreter: PathBuf,
    enabled: bool,
    timeout: Duration,
    output_bytes: usize,
    working_directory: Option<PathBuf>,
}

impl ScriptExecutorConfig {
    pub fn new(interpreter: impl Into<PathBuf>) -> Self {
        Self {
            interpreter: interpreter.into(),
            enabled: false,
            timeout: DEFAULT_TIMEOUT,
            output_bytes: DEFAULT_OUTPUT_BYTES,
            working_directory: None,
        }
    }

    pub fn enable(mut self) -> Self {
        self.enabled = true;
        self
    }

    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_output_limit(mut self, output_bytes: usize) -> Self {
        self.output_bytes = output_bytes;
        self
    }

    pub fn with_working_directory(mut self, directory: impl Into<PathBuf>) -> Self {
        self.working_directory = Some(directory.into());
        self
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn interpreter(&self) -> &Path {
        &self.interpreter
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    pub fn output_limit(&self) -> usize {
        self.output_bytes
    }

    pub fn working_directory(&self) -> Option<&Path> {
        self.working_directory.as_deref()
    }
}

/// A script language adapter. Implementations are trusted host code and only
/// choose interpreter arguments; the executor owns the snapshot, pipe protocol,
/// environment allowlist, timeout and process-tree cleanup.
pub trait ScriptLanguage: Send + Sync + 'static {
    fn id(&self) -> &str;

    fn description(&self) -> &str;

    fn snapshot_extension(&self) -> &str {
        "txt"
    }

    /// Optional line written to stdin on Windows before the snapshot runs,
    /// giving the parent a chance to place the process in its Job Object first.
    fn handshake(&self) -> Option<&'static str> {
        None
    }

    /// Configure invocation of the trusted interpreter path. The command already
    /// has a cleared environment plus the minimal host allowlist.
    fn configure(&self, command: &mut Command, snapshot: &Path);
}

pub struct PowerShell;

const WINDOWS_WRAPPER: &str = concat!(
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-start'); ",
    "$stdin = [Console]::OpenStandardInput(); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-stdin'); ",
    "$reader = [System.IO.StreamReader]::new($stdin, [System.Text.UTF8Encoding]::new($false), $false, 4096, $true); ",
    "if ($reader.ReadLine() -ne 'run') { [Console]::Error.WriteLine('pw-handshake-bad'); exit 1 }; ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-handshake-ok'); ",
    "$json = $reader.ReadToEnd(); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-json-' + $json.Length); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-setin-before'); ",
    "[Console]::SetIn([System.IO.StringReader]::new($json)); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-setin-after'); ",
    "$utf8 = [System.Text.UTF8Encoding]::new($false); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-utf8'); ",
    "[Console]::OutputEncoding = $utf8; $OutputEncoding = $utf8; ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-encoding'); ",
    "$path = $env:FASTI_SCRIPT_SNAPSHOT; ",
    "[Environment]::SetEnvironmentVariable('FASTI_SCRIPT_SNAPSHOT', $null); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-path-' + $path); ",
    "$source = [System.IO.File]::ReadAllText($path, [System.Text.UTF8Encoding]::new($false)); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-source-' + $source.Length); ",
    "& ([ScriptBlock]::Create($source)); ",
    "[Console]::Error.WriteLine([DateTime]::UtcNow.ToString('HH:mm:ss.fff') + ' pw-script-done'); ",
    "$ok = $?; if ($LASTEXITCODE) { exit $LASTEXITCODE }; if (!$ok) { exit 1 }"
);

const UNIX_WRAPPER: &str = concat!(
    "$stdin = [Console]::OpenStandardInput(); ",
    "$reader = [System.IO.StreamReader]::new($stdin, [System.Text.UTF8Encoding]::new($false), $false, 4096, $true); ",
    "$json = $reader.ReadToEnd(); ",
    "[Console]::SetIn([System.IO.StringReader]::new($json)); ",
    "$utf8 = [System.Text.UTF8Encoding]::new($false); ",
    "[Console]::OutputEncoding = $utf8; $OutputEncoding = $utf8; ",
    "$path = $env:FASTI_SCRIPT_SNAPSHOT; Remove-Item Env:FASTI_SCRIPT_SNAPSHOT -ErrorAction SilentlyContinue; ",
    "$source = [System.IO.File]::ReadAllText($path, [System.Text.UTF8Encoding]::new($false)); ",
    "& ([ScriptBlock]::Create($source)); ",
    "$ok = $?; if ($LASTEXITCODE) { exit $LASTEXITCODE }; if (!$ok) { exit 1 }"
);

impl ScriptLanguage for PowerShell {
    fn id(&self) -> &str {
        "powershell"
    }

    fn description(&self) -> &str {
        "Windows PowerShell / PowerShell (pwsh)"
    }

    fn snapshot_extension(&self) -> &str {
        "ps1"
    }

    fn handshake(&self) -> Option<&'static str> {
        cfg!(windows).then_some("run\n")
    }

    fn configure(&self, command: &mut Command, snapshot: &Path) {
        command.env("FASTI_SCRIPT_SNAPSHOT", snapshot);
        command.args(["-NoLogo", "-NoProfile", "-NonInteractive"]);
        if cfg!(windows) {
            command.args(["-ExecutionPolicy", "Bypass"]);
        }
        command.arg("-Command").arg(if cfg!(windows) {
            WINDOWS_WRAPPER
        } else {
            UNIX_WRAPPER
        });
    }
}

pub struct ScriptExecutor<L = PowerShell> {
    config: ScriptExecutorConfig,
    language: Arc<L>,
}

impl<L: ScriptLanguage> ScriptExecutor<L> {
    /// Reject disabled or invalid trusted configuration before registration.
    pub fn new(config: ScriptExecutorConfig, language: L) -> Result<Self, String> {
        if !config.enabled {
            return Err("脚本执行器默认禁用，须由可信宿主配置显式开启".into());
        }
        if language.id().trim().is_empty() {
            return Err("脚本语言标识不能为空".into());
        }
        if !config.interpreter.is_absolute() {
            return Err("脚本解释器路径必须是绝对路径".into());
        }
        if !config.interpreter.is_file() {
            return Err(format!(
                "脚本解释器不存在或不是文件：{}",
                config.interpreter.display()
            ));
        }
        if config.timeout.is_zero() {
            return Err("脚本执行超时必须大于零".into());
        }
        if config.output_bytes == 0 {
            return Err("脚本输出上限必须大于零".into());
        }
        if let Some(directory) = &config.working_directory {
            if !directory.is_dir() {
                return Err(format!(
                    "脚本工作目录不存在或不是目录：{}",
                    directory.display()
                ));
            }
        }
        Ok(Self {
            config,
            language: Arc::new(language),
        })
    }

    pub fn register(self, executors: &mut super::Executors) {
        let id = self.language.id().to_owned();
        executors.register(&id, self);
    }

    pub fn language_id(&self) -> &str {
        self.language.id()
    }
}

impl ScriptExecutor<PowerShell> {
    pub fn powershell(config: ScriptExecutorConfig) -> Result<Self, String> {
        Self::new(config, PowerShell)
    }
}

impl<L: ScriptLanguage> Executor for ScriptExecutor<L> {
    fn implementation_help(&self) -> &str {
        r#"implementation 必须包含 {"script":"完整脚本内容","version":"实现版本","digest":"sha256:<64位小写十六进制脚本摘要>","output_schema":{...}}，可选 timeout_ms（正整数，不超过宿主超时上限）。脚本通过标准输入接收经 input_schema 校验的 JSON 对象；成功退出时标准输出必须恰好是一个符合 output_schema 的 JSON 值。工作目录不是沙箱。"#
    }

    fn assemble(&self, implementation: &Value) -> Result<Box<dyn Executable>, String> {
        let parsed: Implementation =
            serde_json::from_value(implementation.clone()).map_err(|error| {
                format!("脚本实现须提供 script、version、digest、output_schema：{error}")
            })?;
        if parsed.script.trim().is_empty() {
            return Err("脚本 script 不能为空".into());
        }
        if parsed.script.len() > MAX_SCRIPT_BYTES {
            return Err(format!("脚本内容超过 {MAX_SCRIPT_BYTES} 字节快照上限"));
        }
        if parsed.version.trim().is_empty() || parsed.version.len() > 128 {
            return Err("脚本实现 version 须为 1–128 字节的非空文本".into());
        }
        if parsed.digest != script_digest(&parsed.script) {
            return Err("脚本内容与 digest 摘要不匹配，拒绝装配".into());
        }
        let timeout = match parsed.timeout_ms {
            Some(0) => return Err("timeout_ms 必须为正整数".into()),
            Some(ms) => {
                if ms > MAX_SCRIPT_TIMEOUT_MS {
                    return Err(format!(
                        "timeout_ms 超过脚本执行上限 {MAX_SCRIPT_TIMEOUT_MS} ms"
                    ));
                }
                let requested = Duration::from_millis(ms);
                if requested > self.config.timeout {
                    return Err(format!(
                        "timeout_ms 超过宿主配置的脚本超时上限 {} ms",
                        self.config.timeout.as_millis()
                    ));
                }
                requested
            }
            None => self.config.timeout,
        };
        if !parsed.output_schema.is_object() {
            return Err("output_schema 须为 JSON Schema 对象".into());
        }
        let validator = jsonschema::options()
            .should_validate_formats(true)
            .build(&parsed.output_schema)
            .map_err(|error| {
                format!(
                    "脚本 output_schema 无效（{}）：{}",
                    error.instance_path(),
                    error.masked()
                )
            })?;
        Ok(Box::new(ScriptProgram {
            config: self.config.clone(),
            language: self.language.clone(),
            script: parsed.script,
            version: parsed.version,
            digest: parsed.digest,
            timeout,
            validator: Arc::new(validator),
        }))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Implementation {
    script: String,
    version: String,
    digest: String,
    output_schema: Value,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

/// Screening checks the exact script payload before a candidate can be
/// reviewed. Returns stable field paths and messages for `ScreeningIssue`.
#[cfg(feature = "decision-authority")]
pub(crate) fn validate_script_payload(
    implementation: &Value,
    implementation_version: &str,
) -> Vec<(String, String)> {
    let mut issues = Vec::new();
    let parsed: Implementation = match serde_json::from_value(implementation.clone()) {
        Ok(parsed) => parsed,
        Err(error) => {
            issues.push((
                "change.payload.implementation".into(),
                format!(
                    "脚本实现契约无效（须且仅须包含 script、version、digest、output_schema，可选 timeout_ms）：{error}"
                ),
            ));
            return issues;
        }
    };
    if parsed.script.trim().is_empty() {
        issues.push((
            "change.payload.implementation.script".into(),
            "脚本内容不能为空".into(),
        ));
    } else if parsed.script.len() > MAX_SCRIPT_BYTES {
        issues.push((
            "change.payload.implementation.script".into(),
            format!("脚本内容不能超过 {MAX_SCRIPT_BYTES} 字节"),
        ));
    }
    if parsed.version.trim().is_empty() || parsed.version.len() > 128 {
        issues.push((
            "change.payload.implementation.version".into(),
            "脚本实现版本须为 1–128 字节的非空文本".into(),
        ));
    } else if parsed.version != implementation_version {
        issues.push((
            "change.payload.implementation.version".into(),
            "脚本实现版本必须等于申请 implementation_version".into(),
        ));
    }
    if parsed.digest != script_digest(&parsed.script) {
        issues.push((
            "change.payload.implementation.digest".into(),
            "脚本内容摘要与 digest 不一致".into(),
        ));
    }
    if !parsed.output_schema.is_object() {
        issues.push((
            "change.payload.implementation.output_schema".into(),
            "output_schema 须为 JSON Schema 对象".into(),
        ));
    } else if let Err(error) = jsonschema::options()
        .should_validate_formats(true)
        .build(&parsed.output_schema)
    {
        issues.push((
            "change.payload.implementation.output_schema".into(),
            format!(
                "output_schema 无效（{}）：{}",
                error.instance_path(),
                error.masked()
            ),
        ));
    }
    if let Some(timeout_ms) = parsed.timeout_ms {
        if timeout_ms == 0 || timeout_ms > MAX_SCRIPT_TIMEOUT_MS {
            issues.push((
                "change.payload.implementation.timeout_ms".into(),
                format!("timeout_ms 须为 1–{MAX_SCRIPT_TIMEOUT_MS} 的整数"),
            ));
        }
    }
    issues
}

struct ScriptProgram {
    config: ScriptExecutorConfig,
    language: Arc<dyn ScriptLanguage>,
    script: String,
    version: String,
    digest: String,
    timeout: Duration,
    validator: Arc<jsonschema::Validator>,
}

struct SnapshotDir {
    path: PathBuf,
}

impl Drop for SnapshotDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

static SNAPSHOT_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn create_snapshot(script: &str, extension: &str) -> Result<(SnapshotDir, PathBuf), String> {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let sequence = SNAPSHOT_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "fasti-script-{}-{nonce}-{sequence}",
        std::process::id()
    ));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(&path)
        .map_err(|error| format!("创建脚本快照目录失败：{error}"))?;
    let directory = SnapshotDir { path };
    let extension: String = extension
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    let extension = if extension.is_empty() {
        "txt".into()
    } else {
        extension
    };
    let snapshot = directory.path.join(format!("snapshot.{extension}"));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&snapshot)
        .map_err(|error| format!("写入脚本快照失败：{error}"))?;
    file.write_all(script.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(|error| format!("写入脚本快照失败：{error}"))?;
    Ok((directory, snapshot))
}

struct StreamCapture {
    bytes: Vec<u8>,
    exceeded: bool,
    limit: usize,
}

impl StreamCapture {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            exceeded: false,
            limit,
        }
    }

    fn drain(&mut self, pipe: &mut (impl Read + script_process::Pipe)) -> io::Result<()> {
        let mut buffer = [0; 4096];
        for _ in 0..16 {
            let count = script_process::read_available(pipe, &mut buffer)?;
            if count == 0 {
                break;
            }
            let room = self.limit.saturating_sub(self.bytes.len());
            if count > room {
                self.bytes.extend_from_slice(&buffer[..room]);
                self.exceeded = true;
            } else {
                self.bytes.extend_from_slice(&buffer[..count]);
            }
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct ErrorReport<'a> {
    kind: &'a str,
    error: String,
    exit_code: Option<i32>,
    stderr: String,
    outcome_unknown: bool,
    duration_ms: u64,
}

impl ScriptProgram {
    fn failure(
        &self,
        ctx: &ToolCtx,
        started: Instant,
        kind: &'static str,
        error: String,
        exit_code: Option<i32>,
        stderr: &str,
        outcome_unknown: bool,
        output_bytes: usize,
    ) -> ToolOutput {
        let duration_ms = started.elapsed().as_millis() as u64;
        let diagnostic = truncate_diagnostic(stderr);
        let report = ErrorReport {
            kind,
            error: error.clone(),
            exit_code,
            stderr: diagnostic,
            outcome_unknown,
            duration_ms,
        };
        let content = serde_json::to_string(&report).unwrap_or_else(|_| {
            format!("{{\"kind\":\"{kind}\",\"outcome_unknown\":{outcome_unknown}}}")
        });
        let status = if outcome_unknown { "unknown" } else { "error" };
        let mut fact = ToolFact::new("tool.script.execution", status)
            .data("language", self.language.id().to_owned())
            .data("implementation_version", self.version.clone())
            .data("digest", self.digest.clone())
            .data("script_bytes", self.script.len())
            .data("duration_ms", duration_ms)
            .data("exit_code", exit_code)
            .data("outcome_unknown", outcome_unknown)
            .data("output_bytes", output_bytes)
            .data("error_kind", kind);
        fact.error = Some(format!("脚本执行失败（{kind}）：{error}"));
        ctx.report_fact(fact);
        ToolOutput::error(content)
    }

    fn success(
        &self,
        ctx: &ToolCtx,
        started: Instant,
        value: &Value,
        output_bytes: usize,
    ) -> ToolOutput {
        let duration_ms = started.elapsed().as_millis() as u64;
        let fact = ToolFact::new("tool.script.execution", "ok")
            .data("language", self.language.id().to_owned())
            .data("implementation_version", self.version.clone())
            .data("digest", self.digest.clone())
            .data("script_bytes", self.script.len())
            .data("duration_ms", duration_ms)
            .data("exit_code", 0)
            .data("outcome_unknown", false)
            .data("output_bytes", output_bytes);
        ctx.report_fact(fact);
        ToolOutput::ok(value.to_string())
    }
}

fn truncate_diagnostic(text: &str) -> String {
    if text.len() <= DIAGNOSTIC_LIMIT {
        return text.to_owned();
    }
    let mut end = DIAGNOSTIC_LIMIT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n[诊断输出已截断]", &text[..end])
}

impl Executable for ScriptProgram {
    fn run(&self, input: &Value) -> Result<Value, String> {
        let ctx = ToolCtx::new(
            "script".into(),
            crate::contracts::CancelToken::default(),
            Arc::new(|_| {}),
        );
        let output = self.run_with_context(input, &ctx)?;
        if output.is_error {
            return Err(output.content);
        }
        serde_json::from_str(&output.content)
            .map_err(|error| format!("脚本结果不是有效 JSON：{error}"))
    }

    fn run_with_context(&self, input: &Value, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let started = Instant::now();
        if ctx.is_cancelled() {
            return Ok(self.failure(
                ctx,
                started,
                "cancelled",
                "脚本执行已取消".into(),
                None,
                "",
                false,
                0,
            ));
        }
        let input_bytes = match serde_json::to_vec(input) {
            Ok(bytes) => bytes,
            Err(error) => {
                return Ok(self.failure(
                    ctx,
                    started,
                    "serialize_failed",
                    format!("脚本输入无法序列化：{error}"),
                    None,
                    "",
                    false,
                    0,
                ))
            }
        };
        let (_directory, snapshot) =
            match create_snapshot(&self.script, self.language.snapshot_extension()) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    return Ok(self.failure(
                        ctx,
                        started,
                        "setup_failed",
                        error,
                        None,
                        "",
                        false,
                        0,
                    ))
                }
            };
        let working_directory = self
            .config
            .working_directory
            .clone()
            .unwrap_or_else(|| snapshot.parent().expect("snapshot directory").to_path_buf());
        let mut command = Command::new(&self.config.interpreter);
        script_process::apply_environment(&mut command);
        self.language.configure(&mut command, &snapshot);
        command
            .current_dir(&working_directory)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut child =
            match ChildGroup::spawn(command, self.language.handshake().map(str::as_bytes)) {
                Ok(child) => child,
                Err(error) => {
                    return Ok(self.failure(
                        ctx,
                        started,
                        "spawn_failed",
                        format!("启动脚本解释器失败：{error}"),
                        None,
                        "",
                        false,
                        0,
                    ))
                }
            };
        let writer = child.stdin.take().map(|mut stdin| {
            thread::spawn(move || {
                let _ = stdin.write_all(&input_bytes);
                let _ = stdin.flush();
            })
        });
        let stdout = match child.process.stdout.take() {
            Some(stdout) => stdout,
            None => {
                let _ = child.stop();
                if let Some(writer) = writer {
                    let _ = writer.join();
                }
                return Ok(self.failure(
                    ctx,
                    started,
                    "setup_failed",
                    "脚本标准输出管道不可用".into(),
                    None,
                    "",
                    false,
                    0,
                ));
            }
        };
        let stderr = match child.process.stderr.take() {
            Some(stderr) => stderr,
            None => {
                let _ = child.stop();
                if let Some(writer) = writer {
                    let _ = writer.join();
                }
                return Ok(self.failure(
                    ctx,
                    started,
                    "setup_failed",
                    "脚本标准错误管道不可用".into(),
                    None,
                    "",
                    false,
                    0,
                ));
            }
        };
        let mut stdout = stdout;
        let mut stderr = stderr;
        if let Err(error) = script_process::prepare_pipe(&stdout)
            .and_then(|()| script_process::prepare_pipe(&stderr))
        {
            let _ = child.stop();
            if let Some(writer) = writer {
                let _ = writer.join();
            }
            return Ok(self.failure(
                ctx,
                started,
                "setup_failed",
                format!("初始化脚本输出管道失败：{error}"),
                None,
                "",
                false,
                0,
            ));
        }
        let mut out = StreamCapture::new(self.config.output_bytes);
        let mut err = StreamCapture::new(self.config.output_bytes);
        let deadline = started + self.timeout;
        let mut failure: Option<(&'static str, String, bool)> = None;
        loop {
            if let Err(error) = out.drain(&mut stdout).and_then(|()| err.drain(&mut stderr)) {
                failure = Some(("io_failed", format!("读取脚本输出失败：{error}"), true));
                break;
            }
            if out.exceeded {
                failure = Some((
                    "output_limit",
                    format!("脚本输出超过 {} 字节上限", self.config.output_bytes),
                    true,
                ));
                break;
            }
            match child.exited() {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => {
                    failure = Some(("io_failed", format!("等待脚本进程失败：{error}"), true));
                    break;
                }
            }
            if ctx.is_cancelled() {
                failure = Some(("cancelled", "脚本执行已取消".into(), true));
                break;
            }
            if Instant::now() >= deadline
                || ctx
                    .remaining_time()
                    .is_some_and(|remaining| remaining.is_zero())
            {
                failure = Some(("timeout", "脚本执行超时".into(), true));
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let status = match child.stop() {
            Ok(status) => Some(status),
            Err(error) => {
                failure.get_or_insert_with(|| {
                    ("io_failed", format!("回收脚本进程失败：{error}"), true)
                });
                None
            }
        };
        let _ = out.drain(&mut stdout);
        let _ = err.drain(&mut stderr);
        if let Some(writer) = writer {
            let _ = writer.join();
        }
        let stderr_text = String::from_utf8_lossy(&err.bytes).into_owned();
        let exit_code = status.and_then(|status| status.code());
        if let Some((kind, message, unknown)) = failure {
            return Ok(self.failure(
                ctx,
                started,
                kind,
                message,
                exit_code,
                &stderr_text,
                unknown,
                out.bytes.len(),
            ));
        }
        if exit_code != Some(0) {
            let message = match exit_code {
                Some(code) => format!("脚本异常退出，退出码 {code}"),
                None => "脚本被信号终止，未得到正常退出码".into(),
            };
            return Ok(self.failure(
                ctx,
                started,
                "nonzero_exit",
                message,
                exit_code,
                &stderr_text,
                false,
                out.bytes.len(),
            ));
        }
        if out.exceeded {
            return Ok(self.failure(
                ctx,
                started,
                "output_limit",
                format!("脚本输出超过 {} 字节上限", self.config.output_bytes),
                exit_code,
                &stderr_text,
                true,
                out.bytes.len(),
            ));
        }
        let value: Value = match serde_json::from_slice(&out.bytes) {
            Ok(value) => value,
            Err(error) => {
                return Ok(self.failure(
                    ctx,
                    started,
                    "invalid_json",
                    format!("脚本输出不是单个有效 JSON 值：{error}"),
                    exit_code,
                    &stderr_text,
                    false,
                    out.bytes.len(),
                ))
            }
        };
        if let Err(error) = self.validator.validate(&value) {
            let path = error.instance_path().to_string();
            let field = if path.is_empty() { "<根值>" } else { &path };
            return Ok(self.failure(
                ctx,
                started,
                "output_schema",
                format!(
                    "脚本输出字段 {field} 不符合 output_schema 的 {} 约束：{}",
                    error.kind().keyword(),
                    error.masked()
                ),
                exit_code,
                &stderr_text,
                false,
                out.bytes.len(),
            ));
        }
        Ok(self.success(ctx, started, &value, out.bytes.len()))
    }

    fn outcome_unknown(&self, output: &ToolOutput) -> bool {
        if !output.is_error {
            return false;
        }
        serde_json::from_str::<Value>(&output.content)
            .ok()
            .and_then(|body| body.get("outcome_unknown").and_then(Value::as_bool))
            .unwrap_or(false)
    }

    fn failure_message(&self, output: &ToolOutput) -> String {
        serde_json::from_str::<Value>(&output.content)
            .ok()
            .and_then(|body| {
                let kind = body.get("kind").and_then(Value::as_str)?;
                let error = body.get("error").and_then(Value::as_str)?;
                Some(format!("脚本执行失败（{kind}）：{error}"))
            })
            .unwrap_or_else(|| output.content.clone())
    }
}
