//! `fasti-host` 的离线进程契约：配置失败清楚退出；回环假模型下验证重启恢复与幂等。

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn isolated_command(program: &str) -> Command {
    let mut command = Command::new(program);
    command.env_clear();
    // Windows 的 Winsock 初始化依赖 SystemRoot。仍隔离宿主的模型凭据和用户配置。
    #[cfg(windows)]
    command.env(
        "SystemRoot",
        std::env::var_os("SystemRoot").expect("Windows SystemRoot"),
    );
    command
}

fn host_command() -> Command {
    isolated_command(env!("CARGO_BIN_EXE_fasti-host"))
}

fn tool_crash_command() -> Command {
    isolated_command(env!("CARGO_BIN_EXE_fasti-tool-crash-fixture"))
}

fn run_with_env(envs: &[(&str, &str)]) -> Output {
    let mut command = host_command();
    for (name, value) in envs {
        command.env(name, value);
    }
    command.output().expect("启动 fasti-host 失败")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn missing_api_key_exits_2_without_panic() {
    let output = run_with_env(&[("FASTI_MODEL", "offline-test-model")]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("FASTI_API_KEY"), "{text}");
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn missing_model_exits_2_after_key_is_present() {
    let output = run_with_env(&[("FASTI_API_KEY", "offline-not-a-real-key")]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("FASTI_MODEL"), "{text}");
    assert!(
        !text.contains("offline-not-a-real-key"),
        "不得回显密钥：{text}"
    );
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn blank_api_key_is_rejected_as_missing() {
    let output = run_with_env(&[
        ("FASTI_API_KEY", "   "),
        ("FASTI_MODEL", "offline-test-model"),
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("FASTI_API_KEY"), "{text}");
    assert!(text.contains("为空"), "{text}");
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn invalid_journal_exits_2_before_serving() {
    let output = run_with_env(&[
        ("FASTI_API_KEY", "offline-not-a-real-key"),
        ("FASTI_MODEL", "offline-test-model"),
        ("FASTI_ADDR", "127.0.0.1:0"),
        // 目录不能当 JSONL 文件读取；用于验证账本装配错误被清楚返回。
        ("FASTI_JOURNAL", "."),
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("打开 JSONL 账本失败"), "{text}");
    assert!(!text.contains("panicked"), "{text}");
}

#[cfg(feature = "observability")]
#[test]
fn observation_open_failure_does_not_prevent_host_from_serving() {
    let model = MockModel::start();
    let unique = format!(
        "fasti_host_bad_observation_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&dir).unwrap();
    let observation_path = dir.join("not-a-directory");
    std::fs::write(&observation_path, "x").unwrap();
    let observation_path = observation_path.to_str().unwrap();
    let journal = dir.join("journal.jsonl");

    let (mut host, port) = HostProcess::start_with(
        host_command(),
        &journal,
        model.port,
        &[("FASTI_OBSERVABILITY_DIR", observation_path)],
    );
    let input = serde_json::json!({
        "text": "host-must-continue-without-observation",
        "request_id": "bad-observation-continues"
    });
    let (status, body) = request_json(port, "POST", "/v1/turns", Some(&input));
    assert_eq!(status, 202, "{body}");
    let submission = wait_for_status(port, "bad-observation-continues", "answered");
    assert_eq!(submission["status"], "answered");

    host.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn invalid_desired_max_output_exits_2_before_serving() {
    let output = run_with_env(&[
        ("FASTI_API_KEY", "offline-not-a-real-key"),
        ("FASTI_MODEL", "offline-test-model"),
        ("FASTI_ADDR", "127.0.0.1:0"),
        ("FASTI_DESIRED_MAX_OUTPUT_TOKENS", "0"),
    ]);
    assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
    let text = stderr(&output);
    assert!(
        text.contains("FASTI_DESIRED_MAX_OUTPUT_TOKENS 必须是大于 0 的整数"),
        "{text}"
    );
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn invalid_model_timeout_exits_2_before_serving() {
    for value in ["0", "not-seconds"] {
        let output = run_with_env(&[
            ("FASTI_API_KEY", "offline-not-a-real-key"),
            ("FASTI_MODEL", "offline-test-model"),
            ("FASTI_ADDR", "127.0.0.1:0"),
            ("FASTI_MODEL_TIMEOUT_SECS", value),
        ]);
        assert_eq!(output.status.code(), Some(2), "stderr={}", stderr(&output));
        let text = stderr(&output);
        assert!(
            text.contains("FASTI_MODEL_TIMEOUT_SECS 必须是大于 0 的整数"),
            "{text}"
        );
        assert!(!text.contains("panicked"), "{text}");
    }
}

#[test]
fn model_timeout_env_bounds_stalled_stream_in_real_host() {
    let model_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let model_port = model_listener.local_addr().unwrap().port();
    let model_thread = thread::spawn(move || {
        let (mut stream, _) = model_listener.accept().unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut request = [0u8; 8192];
        let _ = stream.read(&mut request);
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
            )
            .unwrap();
        let event = concat!(
            r#"data: {"id":"chatcmpl-idle-timeout","object":"chat.completion.chunk","created":1,"model":"offline-test-model","choices":[{"index":0,"delta":{"role":"assistant","content":"partial"},"finish_reason":null}]}"#,
            "\n\n"
        );
        stream
            .write_all(format!("{:x}\r\n{event}\r\n", event.len()).as_bytes())
            .unwrap();
        stream.flush().unwrap();
        // 保持连接与响应体打开，但不再发送任何字节；1 秒块间 idle 时限应终止本轮。
        thread::sleep(Duration::from_secs(5));
    });

    let unique = format!(
        "fasti_host_model_timeout_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let (mut host, port) = HostProcess::start_with(
        host_command(),
        &journal,
        model_port,
        &[("FASTI_MODEL_TIMEOUT_SECS", "1")],
    );
    let input = serde_json::json!({
        "text": "stall-after-partial",
        "request_id": "model-idle-timeout"
    });
    let started = Instant::now();
    let (status, accepted) = request_json(port, "POST", "/v1/turns", Some(&input));
    assert_eq!(status, 202, "{accepted}");
    let settled = wait_for_status(port, "model-idle-timeout", "unanswered");
    assert!(
        started.elapsed() >= Duration::from_millis(800),
        "应等待 idle 超时，而不是把部分事件当作立即协议失败：{settled}"
    );

    host.stop();
    model_thread.join().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn invalid_inbox_exits_before_listening_log() {
    let unique = format!(
        "fasti_host_bad_inbox_startup_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");

    // JSON、版本与序号都合法，但 Claimed 引用不存在的提交；Ledger 打开本身
    // 允许完整事件，Host::new 的收件箱 fold 必须拒绝它。
    let mut ledger = fasthi_loop::Ledger::open(&journal, "test-seed").unwrap();
    ledger
        .try_append(fasthi_loop::Event::Inbox(
            fasthi_loop::inbox_flow::InboxEvent::Claimed { ids: vec![999] },
        ))
        .unwrap();
    drop(ledger);

    let output = run_with_env(&[
        ("FASTI_API_KEY", "offline-not-a-real-key"),
        ("FASTI_MODEL", "offline-test-model"),
        ("FASTI_ADDR", "127.0.0.1:0"),
        ("FASTI_JOURNAL", journal.to_str().unwrap()),
    ]);
    let text = stderr(&output);
    let code = output.status.code();
    let _ = std::fs::remove_dir_all(dir);

    assert_eq!(code, Some(2), "stderr={text}");
    assert!(text.contains("恢复收件箱投影失败"), "{text}");
    assert!(
        !text.contains("已监听"),
        "初始化失败后不得宣称已监听：{text}"
    );
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn torn_tail_repair_is_reported_on_host_startup() {
    let unique = format!(
        "fasti_host_torn_tail_log_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");

    drop(fasthi_loop::Ledger::open(&journal, "test-seed").unwrap());
    let complete_len = std::fs::metadata(&journal).unwrap().len();
    let torn = b"{\"unfinished\":";
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&journal)
        .unwrap();
    file.write_all(torn).unwrap();
    file.flush().unwrap();
    drop(file);

    let (mut host, _) = HostProcess::start_with_piped_stderr(host_command(), &journal, free_port());
    let text = host.stop_with_stderr();
    let repaired_len = std::fs::metadata(&journal).unwrap().len();
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(repaired_len, complete_len, "撕裂尾行应已被截断");
    assert!(
        text.contains(&format!("账本启动时修复 {} 字节撕裂尾行", torn.len())),
        "启动日志应报告原始残尾字节数且不依赖残尾内容：{text}"
    );
    assert!(
        !text.contains(journal.to_str().unwrap()),
        "不得记录路径：{text}"
    );
    assert!(!text.contains("panicked"), "{text}");
}

#[test]
fn second_host_using_same_journal_exits_and_lock_releases_after_stop() {
    let unique = format!(
        "fasti_host_journal_lock_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let model_port = free_port();

    let (mut first, _) = HostProcess::start(&journal, model_port);

    let mut second = host_command()
        .env("FASTI_API_KEY", "offline-not-a-real-key")
        .env("FASTI_MODEL", "offline-test-model")
        .env(
            "FASTI_BASE_URL",
            format!("http://127.0.0.1:{model_port}/v1"),
        )
        .env("FASTI_ADDR", "127.0.0.1:0")
        .env("FASTI_JOURNAL", &journal)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("启动第二个 fasti-host");

    let deadline = Instant::now() + Duration::from_secs(5);
    let exited = loop {
        if second.try_wait().unwrap().is_some() {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        thread::sleep(Duration::from_millis(50));
    };
    if !exited {
        let _ = second.kill();
        let output = second.wait_with_output().unwrap();
        panic!("第二个宿主没有因同一账本锁退出：{}", stderr(&output));
    }

    let output = second.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("账本") && text.contains("锁"), "{text}");
    assert!(!text.contains("panicked"), "{text}");

    first.stop();
    drop(first);

    // 进程退出后 OS 必须释放锁；同一路径应能立即由新宿主重新打开。
    let (mut restarted, _) = HostProcess::start(&journal, model_port);
    restarted.stop();
    drop(restarted);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn second_host_using_same_task_db_exits_and_lock_releases_after_stop() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "fasti_host_task_db_lock_{}_{unique}",
        std::process::id()
    ));
    std::fs::create_dir(&dir).unwrap();
    let first_journal = dir.join("first.jsonl");
    let third_journal = dir.join("third.jsonl");
    let db = dir.join("tasks.sqlite3");
    let model_port = free_port();
    let task_env = [("FASTI_TASKS_DB", db.to_str().expect("临时路径应为 UTF-8"))];

    let (mut first, _) =
        HostProcess::start_with(host_command(), &first_journal, model_port, &task_env);

    let mut second = host_command()
        .env("FASTI_API_KEY", "offline-not-a-real-key")
        .env("FASTI_MODEL", "offline-test-model")
        .env(
            "FASTI_BASE_URL",
            format!("http://127.0.0.1:{model_port}/v1"),
        )
        .env("FASTI_ADDR", "127.0.0.1:0")
        .env("FASTI_TASKS_DB", &db)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("启动第二个 fasti-host");

    let deadline = Instant::now() + Duration::from_secs(5);
    let exited = loop {
        if second.try_wait().unwrap().is_some() {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        thread::sleep(Duration::from_millis(50));
    };
    if !exited {
        let _ = second.kill();
        let output = second.wait_with_output().unwrap();
        panic!("第二个宿主没有因同一任务库锁退出：{}", stderr(&output));
    }

    let output = second.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    let text = stderr(&output);
    assert!(text.contains("任务库") && text.contains("锁"), "{text}");
    assert!(!text.contains("panicked"), "{text}");

    first.stop();
    drop(first);

    let (mut third, _) =
        HostProcess::start_with(host_command(), &third_journal, model_port, &task_env);
    third.stop();
    drop(third);
    let _ = std::fs::remove_dir_all(dir);
}

#[derive(Default)]
struct FirstRequestGate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl FirstRequestGate {
    fn wait_until_entered(&self) {
        let mut state = self.state.lock().unwrap();
        while !state.0 {
            state = self.changed.wait(state).unwrap();
        }
    }

    fn mark_entered_and_wait_for_release(&self) {
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            state = self.changed.wait(state).unwrap();
        }
    }

    fn release(&self) {
        let mut state = self.state.lock().unwrap();
        state.1 = true;
        self.changed.notify_all();
    }
}

struct MockModel {
    port: u16,
    requests: Arc<Mutex<Vec<String>>>,
    first_gate: Option<Arc<FirstRequestGate>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl MockModel {
    fn start() -> Self {
        Self::start_with_first_gate(None)
    }

    fn start_with_first_gate(first_gate: Option<Arc<FirstRequestGate>>) -> Self {
        Self::start_inner(first_gate, false, None)
    }

    fn start_tool_first() -> Self {
        Self::start_inner(None, true, None)
    }

    fn start_read_file_first(path: &std::path::Path) -> Self {
        Self::start_inner(
            None,
            false,
            Some(path.to_str().expect("临时文件路径应为 UTF-8").to_owned()),
        )
    }

    fn start_inner(
        first_gate: Option<Arc<FirstRequestGate>>,
        tool_first: bool,
        read_file_path: Option<String>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("绑定模拟模型端口");
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let gate = first_gate.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = thread::spawn(move || {
            while !stopping.load(Ordering::SeqCst) {
                let (stream, _) = match listener.accept() {
                    Ok(pair) => pair,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(20));
                        continue;
                    }
                    Err(_) => break,
                };
                if let Some((body, mut stream)) = read_model_request(stream) {
                    let is_first = recorded.lock().unwrap().is_empty();
                    recorded.lock().unwrap().push(body);
                    if is_first {
                        if let Some(gate) = &gate {
                            gate.mark_entered_and_wait_for_release();
                        }
                    }
                    let _ = if is_first && tool_first {
                        write_tool_call_response(&mut stream)
                    } else if is_first {
                        if let Some(path) = &read_file_path {
                            write_read_file_call_response(&mut stream, path)
                        } else {
                            write_model_response(&mut stream)
                        }
                    } else {
                        write_model_response(&mut stream)
                    };
                }
            }
        });
        Self {
            port,
            requests,
            first_gate,
            stop,
            thread: Some(thread),
        }
    }

    fn start_blocking_first() -> (Self, Arc<FirstRequestGate>) {
        let gate = Arc::new(FirstRequestGate::default());
        let model = Self::start_with_first_gate(Some(gate.clone()));
        (model, gate)
    }

    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

impl Drop for MockModel {
    fn drop(&mut self) {
        if let Some(gate) = &self.first_gate {
            gate.release();
        }
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn read_model_request(stream: TcpStream) -> Option<(String, TcpStream)> {
    stream.set_nonblocking(false).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        let count = reader.read_line(&mut line).ok()?;
        if count == 0 {
            return None;
        }
        headers.push_str(&line);
        if line == "\r\n" || line == "\n" {
            break;
        }
    }
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).ok()?;

    let stream = reader.into_inner();
    Some((String::from_utf8(body).ok()?, stream))
}

fn write_model_response(stream: &mut TcpStream) -> std::io::Result<()> {
    let payload = concat!(
        "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"restart-ok\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    write_sse_response(stream, payload)
}

fn write_tool_call_response(stream: &mut TcpStream) -> std::io::Result<()> {
    let payload = concat!(
        "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"crash_gate\",\"arguments\":\"{}\"}}]},\"finish_reason\":null}]}\n\n",
        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    write_sse_response(stream, payload)
}

fn write_read_file_call_response(stream: &mut TcpStream, path: &str) -> std::io::Result<()> {
    let arguments = serde_json::json!({ "path": path }).to_string();
    let first = serde_json::json!({
        "choices": [{
            "delta": {
                "role": "assistant",
                "tool_calls": [{
                    "index": 0,
                    "id": "call_1",
                    "type": "function",
                    "function": { "name": "read_file", "arguments": arguments }
                }]
            },
            "finish_reason": null
        }]
    });
    let finish = serde_json::json!({
        "choices": [{ "delta": {}, "finish_reason": "tool_calls" }]
    });
    let payload = format!(
        "data: {first}\n\ndata: {finish}\n\ndata: [DONE]\n\n",
        first = first,
        finish = finish
    );
    write_sse_response(stream, &payload)
}

fn write_sse_response(stream: &mut TcpStream, payload: &str) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    stream.write_all(response.as_bytes())?;
    stream.flush()
}

struct HostProcess {
    child: Child,
}

impl HostProcess {
    fn start(journal: &std::path::Path, model_port: u16) -> (Self, u16) {
        Self::start_with(host_command(), journal, model_port, &[])
    }

    fn start_tool_fixture(
        journal: &std::path::Path,
        model_port: u16,
        marker: &std::path::Path,
    ) -> (Self, u16) {
        Self::start_with(
            tool_crash_command(),
            journal,
            model_port,
            &[(
                "FASTI_TOOL_MARKER",
                marker.to_str().expect("临时路径应为 UTF-8"),
            )],
        )
    }

    fn start_with(
        command: Command,
        journal: &std::path::Path,
        model_port: u16,
        extra_env: &[(&str, &str)],
    ) -> (Self, u16) {
        Self::start_with_inner(command, journal, model_port, extra_env, false)
    }

    fn start_with_piped_stderr(
        command: Command,
        journal: &std::path::Path,
        model_port: u16,
    ) -> (Self, u16) {
        Self::start_with_inner(command, journal, model_port, &[], true)
    }

    fn start_with_inner(
        mut command: Command,
        journal: &std::path::Path,
        model_port: u16,
        extra_env: &[(&str, &str)],
        piped_stderr: bool,
    ) -> (Self, u16) {
        let port = free_port();
        let stderr = if piped_stderr {
            Stdio::piped()
        } else {
            Stdio::null()
        };
        let child = command
            .env("FASTI_API_KEY", "offline-not-a-real-key")
            .env("FASTI_MODEL", "offline-test-model")
            .env(
                "FASTI_BASE_URL",
                format!("http://127.0.0.1:{model_port}/v1"),
            )
            .env("FASTI_ADDR", format!("127.0.0.1:{port}"))
            .env("FASTI_JOURNAL", journal)
            .envs(extra_env.iter().copied())
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()
            .expect("启动 fasti-host 子进程");
        let mut process = Self { child };
        process.wait_until_up(port);
        (process, port)
    }

    fn wait_until_up(&mut self, port: u16) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("fasti-host 提前退出：{status}");
            }
            // Windows 上首次建连可能阻塞超过整个就绪期限。仅对探针限制每次连接时间。
            if TcpStream::connect_timeout(&addr, Duration::from_millis(200))
                .ok()
                .and_then(|stream| request_on(stream, "GET", "/v1/submissions/startup-probe", None))
                .is_some()
            {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("等待 fasti-host 监听超时");
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn stop_with_stderr(&mut self) -> String {
        self.stop();
        let mut text = String::new();
        if let Some(mut stderr) = self.child.stderr.take() {
            stderr
                .read_to_string(&mut text)
                .expect("应能读完子进程 stderr");
        }
        text
    }
}

impl Drop for HostProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn read_task_json(db: &std::path::Path, id: &str) -> Option<serde_json::Value> {
    use rusqlite::OptionalExtension;

    let connection =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("只读打开任务库");
    let record: Option<String> = connection
        .query_row("SELECT record_json FROM tasks WHERE id = ?1", [id], |row| {
            row.get(0)
        })
        .optional()
        .expect("读取任务记录");
    record.map(|json| serde_json::from_str(&json).expect("任务记录应为 JSON"))
}

fn wait_for_terminal_json(db: &std::path::Path, id: &str) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last = None;
    while Instant::now() < deadline {
        if let Some(record) = read_task_json(db, id) {
            if record["status"] == "terminal" {
                return record;
            }
            last = Some(record);
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("等待任务 {id} Terminal 超时，最后记录：{last:?}");
}

fn seed_opened_user_claim(journal: &std::path::Path, text: &str) -> u64 {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::NewSubmission;
    use fasthi_loop::Event;

    let mut ledger = fasthi_loop::Ledger::open(journal, "host-crashed-before-abort").unwrap();
    let id = ledger.next_seq();
    let mut draft = NewSubmission::user_text(format!("local-{id}"), text);
    draft.input.flow_id = Some(id);
    ledger
        .try_append(Event::Inbox(InboxEvent::Submitted { id, draft }))
        .unwrap();
    ledger
        .try_append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }))
        .unwrap();
    ledger.try_append(Event::TurnStarted { turn: 1 }).unwrap();
    ledger
        .try_append(Event::StepStarted { turn: 1, step: 1 })
        .unwrap();
    ledger
        .try_append(Event::Inbox(InboxEvent::StepOpened))
        .unwrap();
    let entry_seq = ledger.try_append(Event::User(text.to_string())).unwrap();
    ledger
        .try_append(Event::Inbox(InboxEvent::EntryLinked {
            id,
            entry_seq,
            turn: None,
        }))
        .unwrap();
    id
}

// Running 的 wake 会被后续 checkpoint 清除。在临时库的同一事务中只记录状态转换，
// 避免父进程在 Windows 上被延后调度时漏掉短暂的 Running，或把 bind 更新重复计数。
fn observe_sleep_claims(db: &std::path::Path) {
    rusqlite::Connection::open(db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE sleep_claims(id TEXT, previous TEXT, deadline INTEGER, reason TEXT, attempt INTEGER);
             CREATE TRIGGER observe_sleep_claim AFTER UPDATE ON tasks
             WHEN json_extract(OLD.record_json, '$.status') <> 'running'
              AND json_extract(NEW.record_json, '$.status') = 'running'
             BEGIN
               INSERT INTO sleep_claims VALUES (
                 NEW.id, json_extract(OLD.record_json, '$.status'),
                 json_extract(OLD.record_json, '$.until'),
                 json_extract(NEW.record_json, '$.wake.reason'),
                 json_extract(NEW.record_json, '$.attempt'));
             END;

             CREATE TABLE sleep_probe(at_ms INTEGER, task TEXT);
             CREATE TRIGGER observe_live_drain AFTER UPDATE ON tasks
             WHEN NEW.id = 'host-agent-drain-1'
              AND json_extract(NEW.record_json, '$.status') = 'terminal'
             BEGIN
               INSERT INTO sleep_probe
                 SELECT round(unixepoch('subsec') * 1000), record_json
                 FROM tasks WHERE id = 'host-sleep-live';
             END;",
        )
        .unwrap();
}

// 创建任务触发的排空已经结束，此时必须仍在等待原定时限。检查事务内的快照，
// 即使父进程直到到期后才得到调度，也不会漏检或把正常到期误判成提前执行。
fn check_before_due(db: &std::path::Path, until: u64) {
    let connection =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let (at, json): (i64, String) = connection
        .query_row("SELECT at_ms, task FROM sleep_probe", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .expect("创建任务触发的排空应观察到休眠任务");
    let task: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert!(
        at < i64::try_from(until).unwrap(),
        "缺少到期前的排空观测：{at} >= {until}"
    );
    assert_eq!(task["status"], "sleeping", "{task}");
    assert_eq!(task["until"], until);
    assert_eq!(task["attempt"], 0);
    assert!(task["outcome"].is_null());
}

fn check_sleep_once(db: &std::path::Path, id: &str, until: u64) {
    let connection =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let (total, timed): (i64, i64) = connection
        .query_row(
            "SELECT count(*), count(*) FILTER (
                WHERE previous='sleeping' AND deadline=?2 AND reason='time' AND attempt=1
             ) FROM sleep_claims WHERE id=?1",
            rusqlite::params![id, i64::try_from(until).unwrap()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((total, timed), (1, 1), "{id} 必须且只能由原定时限唤醒一次");
}

fn wait_for_timed_task(db: &std::path::Path, id: &str, until: u64) {
    use fasthi_loop::{Clock, SystemClock};
    // 墙钟只判断任务是否到期。父进程的单调时钟只用于限制等待，不要求重启在到期前完成。
    let timeout = Instant::now() + Duration::from_secs(15);
    loop {
        let task = read_task_json(db, id).expect("休眠任务应已持久化");
        // 先取快照再读时钟，避免在一次读取中跨过到期边界而误判。
        if SystemClock.now_ms() < until {
            assert_eq!(task["status"], "sleeping", "{id} 提前离开休眠：{task}");
            assert_eq!(task["until"], until);
            assert_eq!(task["attempt"], 0);
            assert!(task["outcome"].is_null());
        } else if task["status"] == "terminal" {
            assert_eq!(task["attempt"], 1, "{task}");
            assert_eq!(
                task["outcome"]["completed"]["result"]["end"], "completed",
                "{task}"
            );
            return;
        }
        assert!(Instant::now() < timeout, "等待 {id} 到期终结超时：{task}");
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn task_db_subprocess_recovers_running_and_wakes_sleeping_task() {
    use fasthi_loop::{Clock, SystemClock};

    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "fasti-task-host-restart-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let db = dir.join("tasks.sqlite3");

    let model_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let model_port = model_listener.local_addr().unwrap().port();
    model_listener.set_nonblocking(true).unwrap();
    let stop_model = Arc::new(AtomicBool::new(false));
    let model_connections = Arc::new(AtomicUsize::new(0));
    let model_thread = {
        let stop = stop_model.clone();
        let connections = model_connections.clone();
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                if model_listener.accept().is_ok() {
                    connections.fetch_add(1, Ordering::Relaxed);
                }
                thread::sleep(Duration::from_millis(20));
            }
        })
    };

    let task_env = [("FASTI_TASKS_DB", db.to_str().expect("临时路径应为 UTF-8"))];
    let start =
        || HostProcess::start_with_inner(host_command(), &journal, model_port, &task_env, true);

    // 第一轮先等真实宿主就绪和启动排空完成，再开始计时。创建后只读 SQLite，
    // 不发送 turn 或后续 HTTP 唤醒。即使下一次启动很慢，这里也必须观察到未到期的休眠。
    let boot = Instant::now();
    let (mut first, port) = start();
    wait_for_terminal_json(&db, "host-agent-drain-0");
    eprintln!("首次启动及排空耗时 {:?}", boot.elapsed());
    observe_sleep_claims(&db);
    let live_until = SystemClock.now_ms() + 3_000;
    let body = serde_json::json!({
        "id": "host-sleep-live",
        "kind": fasthi_loop::AGENT_DRAIN_KIND,
        "until_ms": live_until,
    });
    let (status, created) = request_json(port, "POST", "/v1/tasks", Some(&body));
    assert_eq!(status, 202, "{created}");
    assert_eq!(created["status"], "sleeping");
    wait_for_timed_task(&db, "host-sleep-live", live_until);
    check_before_due(&db, live_until);
    let stderr = first.stop_with_stderr();
    assert!(!stderr.contains("panicked"), "首个宿主发生 panic：{stderr}");

    // 停机期间准备上次被切断的 Running 与持久 Sleeping。新进程重开同一任务库和账本。
    let until;
    {
        let store = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
        let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
        until = SystemClock.now_ms() + 2_000;
        tasks
            .transact(|table| {
                table.add_pending_kind(
                    "host-running-recovery",
                    fasthi_loop::AGENT_DRAIN_KIND,
                    None,
                    true,
                );
                assert!(table.mark_running("host-running-recovery"));
                table.add_pending_kind(
                    "host-sleep-restart",
                    fasthi_loop::AGENT_DRAIN_KIND,
                    None,
                    true,
                );
                assert!(table.mark_sleeping("host-sleep-restart", Some(until)));
            })
            .unwrap();
    }

    let restart = Instant::now();
    let (mut host, _port) = start();
    let running = wait_for_terminal_json(&db, "host-running-recovery");
    let startup = wait_for_terminal_json(&db, "host-agent-drain-2");
    eprintln!("重启及 Running 恢复耗时 {:?}", restart.elapsed());
    assert!(startup["outcome"].is_object(), "启动排空应有 outcome");
    assert_eq!(
        running["attempt"].as_u64(),
        Some(2),
        "Running 旧记录必须先经启动恢复，再以新 attempt 认领：{running}"
    );
    assert_eq!(
        running["restarts"].as_u64(),
        Some(0),
        "旧记录首次写入 phase=bind 属于新的持久进展，按通用 checkpoint 规则清零重启计数：{running}"
    );
    wait_for_timed_task(&db, "host-sleep-restart", until);
    let stderr = host.stop_with_stderr();
    assert!(
        !stderr.contains("panicked"),
        "Host 不应发生线程 panic：{stderr}"
    );
    stop_model.store(true, Ordering::Relaxed);
    model_thread.join().unwrap();
    assert_eq!(
        model_connections.load(Ordering::Relaxed),
        0,
        "没有 HTTP turn，空 agent-drain 不应连接模型"
    );

    check_sleep_once(&db, "host-sleep-live", live_until);
    check_sleep_once(&db, "host-sleep-restart", until);
    let reopened = fasthi_loop::SharedTaskRuntime::open(
        fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap(),
    )
    .unwrap();
    for id in [
        "host-running-recovery",
        "host-sleep-restart",
        "host-sleep-live",
        "host-agent-drain-0",
        "host-agent-drain-1",
        "host-agent-drain-2",
    ] {
        let record = reopened.task(id).unwrap().unwrap();
        assert_eq!(record.status, fasthi_loop::scheduler::TaskStatus::Terminal);
        assert!(record.outcome.is_some(), "{id} 重开后应保留 outcome");
    }
    drop(reopened);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn task_db_subprocess_keeps_abort_recovery_when_another_drain_runs_first() {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::SettleOutcome;
    use fasthi_loop::Event;

    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "fasti-task-host-abort-recovery-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let db = dir.join("tasks.sqlite3");
    let submission_id = seed_opened_user_claim(&journal, "真实宿主重启前已开步");

    {
        let store = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
        let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
        tasks
            .transact(|table| {
                table.add_pending_kind(
                    "000-empty-before-abort",
                    fasthi_loop::AGENT_DRAIN_KIND,
                    None,
                    false,
                );
                table.add_pending_kind(
                    "zzz-abort-recovery",
                    fasthi_loop::AGENT_DRAIN_KIND,
                    None,
                    false,
                );
                assert!(table.mark_running("zzz-abort-recovery"));
                assert!(table.request_abort("zzz-abort-recovery"));
            })
            .unwrap();
    }

    let model_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let model_port = model_listener.local_addr().unwrap().port();
    model_listener.set_nonblocking(true).unwrap();
    let stop_model = Arc::new(AtomicBool::new(false));
    let model_connections = Arc::new(AtomicUsize::new(0));
    let model_thread = {
        let stop = stop_model.clone();
        let connections = model_connections.clone();
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                if model_listener.accept().is_ok() {
                    connections.fetch_add(1, Ordering::Relaxed);
                }
                thread::sleep(Duration::from_millis(20));
            }
        })
    };

    let (mut host, _port) = HostProcess::start_with_inner(
        host_command(),
        &journal,
        model_port,
        &[("FASTI_TASKS_DB", db.to_str().expect("临时路径应为 UTF-8"))],
        true,
    );

    let empty = wait_for_terminal_json(&db, "000-empty-before-abort");
    assert!(
        empty["outcome"].is_object(),
        "普通空 drain 应先完成：{empty}"
    );
    let aborted = wait_for_terminal_json(&db, "zzz-abort-recovery");
    assert_eq!(
        aborted["outcome"]["aborted"]["reason"], "Parent",
        "{aborted}"
    );

    let stderr = host.stop_with_stderr();
    assert!(!stderr.contains("panicked"), "Host 不应 panic：{stderr}");
    stop_model.store(true, Ordering::Relaxed);
    model_thread.join().unwrap();
    assert_eq!(model_connections.load(Ordering::Relaxed), 0);

    let ledger = fasthi_loop::Ledger::open_readonly(&journal).unwrap();
    let settlements: Vec<_> = ledger
        .records()
        .iter()
        .filter_map(|record| match &record.event {
            Event::Inbox(InboxEvent::Settled { id, outcome, .. }) if *id == submission_id => {
                Some(outcome)
            }
            _ => None,
        })
        .collect();
    assert_eq!(settlements.len(), 1, "{settlements:?}");
    assert!(
        matches!(
            settlements[0],
            SettleOutcome::Unanswered { reason } if reason == "aborted"
        ),
        "{settlements:?}"
    );
    assert!(ledger.records().iter().any(|record| matches!(
        &record.event,
        Event::TurnEnded {
            turn: 1,
            reason: fasthi_loop::TurnEnd::Aborted { .. }
        }
    )));

    std::fs::remove_dir_all(&dir).unwrap();
}

fn request_raw(
    port: u16,
    method: &str,
    path: &str,
    body: Option<&serde_json::Value>,
) -> Option<(u16, String)> {
    let stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    request_on(stream, method, path, body)
}

fn request_on(
    mut stream: TcpStream,
    method: &str,
    path: &str,
    body: Option<&serde_json::Value>,
) -> Option<(u16, String)> {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let payload = body.map(|value| value.to_string()).unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nhost: 127.0.0.1\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(request.as_bytes()).ok()?;
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).ok()?;
    let text = String::from_utf8(bytes).ok()?;
    let (head, body) = text.split_once("\r\n\r\n")?;
    let status = head
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    Some((status, body.to_string()))
}

fn request_json(
    port: u16,
    method: &str,
    path: &str,
    body: Option<&serde_json::Value>,
) -> (u16, serde_json::Value) {
    let (status, text) = request_raw(port, method, path, body)
        .unwrap_or_else(|| panic!("HTTP 请求失败：{method} {path}"));
    let json = serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("响应不是 JSON：{error}; status={status}, body={text}"));
    (status, json)
}

fn wait_for_status(port: u16, request_id: &str, expected: &str) -> serde_json::Value {
    let path = format!("/v1/submissions/{request_id}");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last = None;
    while Instant::now() < deadline {
        let (status, body) = request_json(port, "GET", &path, None);
        assert_eq!(status, 200, "{body}");
        if body["status"] == expected {
            return body;
        }
        last = Some(body);
        thread::sleep(Duration::from_millis(50));
    }
    panic!("等待 {expected} 超时：{last:?}");
}

fn wait_answered(port: u16, request_id: &str) -> serde_json::Value {
    wait_for_status(port, request_id, "answered")
}

fn wait_model_requests(model: &MockModel, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if model.request_count() == expected {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!(
        "等待模型请求数 {expected} 超时，实际 {}",
        model.request_count()
    );
}

#[test]
fn completed_journal_survives_process_restart_and_request_retry_does_not_rerun() {
    let unique = format!(
        "fasti_host_restart_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let model = MockModel::start();

    let first_body = serde_json::json!({
        "text": "first-process",
        "request_id": "restart-first",
        "source": "user_text",
        "audience": "all"
    });
    let (mut host, first_port) = HostProcess::start(&journal, model.port);
    let (status, accepted) = request_json(first_port, "POST", "/v1/turns", Some(&first_body));
    assert_eq!(status, 202, "{accepted}");
    assert_eq!(accepted["request_id"], "restart-first");
    let answered = wait_answered(first_port, "restart-first");
    assert_eq!(answered["result"], "restart-ok");
    assert_eq!(model.request_count(), 1);

    let (status, live) = request_json(first_port, "GET", "/v1/submissions/restart-first", None);
    assert_eq!(status, 200, "{live}");
    let created_ts_ms = live["created_ts_ms"]
        .as_u64()
        .expect("已持久化提交应返回创建时间");
    assert!(created_ts_ms > 0);
    let turn = live["turn"].as_u64().expect("已关联提交应返回所属 turn");
    assert!(turn > 0);

    // 已完成并 fsync 的 turn 后终止进程，再用同一 JSONL 启动全新进程。
    host.stop();
    let submitted_seq = answered["id"].as_u64().expect("提交应有内部 id");
    let viewer = fasthi_loop::Ledger::open_readonly(&journal).unwrap();
    let submitted = viewer
        .records()
        .iter()
        .find(|record| record.seq == submitted_seq)
        .expect("提交 id 应对应 Submitted 账本记录");
    assert_eq!(submitted.ts_ms, created_ts_ms);
    drop(viewer);

    let (mut restarted, second_port) = HostProcess::start(&journal, model.port);
    let (status, restored) =
        request_json(second_port, "GET", "/v1/submissions/restart-first", None);
    assert_eq!(status, 200, "{restored}");
    assert_eq!(restored["status"], "answered");
    assert_eq!(restored["result"], "restart-ok");
    assert_eq!(restored["audience"], "all");
    assert_eq!(restored["created_ts_ms"].as_u64(), Some(created_ts_ms));
    assert_eq!(restored["turn"].as_u64(), Some(turn));

    let (status, events) = request_json(
        second_port,
        "GET",
        "/v1/submissions/restart-first/events",
        None,
    );
    assert_eq!(status, 200, "{events}");
    assert!(events["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|event| event["type"] == "assistant" && event["text"] == "restart-ok"));

    // 同 rid 重试不得重跑；重启后也直接回放已持久化的结果。
    let (status, replayed) = request_json(second_port, "POST", "/v1/turns", Some(&first_body));
    assert_eq!(status, 200, "{replayed}");
    assert_eq!(replayed["status"], "answered");
    assert_eq!(replayed["result"], "restart-ok");
    let second_body = serde_json::json!({
        "text": "second-process",
        "request_id": "restart-second"
    });
    let (status, _) = request_json(second_port, "POST", "/v1/turns", Some(&second_body));
    assert_eq!(status, 202);
    let answered = wait_answered(second_port, "restart-second");
    assert_eq!(answered["result"], "restart-ok");
    assert_eq!(model.request_count(), 2, "重复 request_id 不应再次请求模型");

    restarted.stop();
    drop(host);
    drop(restarted);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn active_context_threshold_compacts_before_first_main_model_request() {
    let unique = format!(
        "fasti_host_threshold_compaction_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let old_text = format!("需要被压缩的旧历史：{}", "旧任务".repeat(6_000));

    {
        let mut ledger = fasthi_loop::Ledger::open(&journal, "seed-old-turn").unwrap();
        ledger
            .try_append(fasthi_loop::Event::TurnStarted { turn: 1 })
            .unwrap();
        ledger
            .try_append(fasthi_loop::Event::User(old_text.clone()))
            .unwrap();
        ledger
            .try_append(fasthi_loop::Event::Assistant {
                text: Some("旧回答".into()),
                calls: Vec::new(),
                stop: fasthi_loop::Stop::Completed,
                reasoning: Vec::new(),
            })
            .unwrap();
        ledger
            .try_append(fasthi_loop::Event::TurnEnded {
                turn: 1,
                reason: fasthi_loop::TurnEnd::Completed,
            })
            .unwrap();
    }

    let model = MockModel::start();
    let (mut host, port) = HostProcess::start_with(
        host_command(),
        &journal,
        model.port,
        &[("FASTI_CONTEXT_WINDOW_TOKENS", "20000")],
    );
    let input = serde_json::json!({
        "text": "阈值压缩后的当前任务",
        "request_id": "threshold-compaction"
    });
    let (status, accepted) = request_json(port, "POST", "/v1/turns", Some(&input));
    assert_eq!(status, 202, "{accepted}");
    let answered = wait_answered(port, "threshold-compaction");
    assert_eq!(answered["result"], "restart-ok");
    wait_model_requests(&model, 2);

    let requests = model.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2, "应为一次摘要请求加一次主请求");
    assert!(requests[0].contains("需要被压缩的旧历史"));
    assert!(!requests[0].contains("阈值压缩后的当前任务"));
    assert!(requests[1].contains("restart-ok"), "主请求应携带摘要结果");
    assert!(requests[1].contains("阈值压缩后的当前任务"));
    assert!(
        !requests[1].contains("需要被压缩的旧历史"),
        "主请求投影应已用摘要替换旧 turn：{}",
        requests[1]
    );

    host.stop();
    let reopened = fasthi_loop::Ledger::open(&journal, "verify-compaction").unwrap();
    let compactions = reopened
        .records()
        .iter()
        .filter(|record| matches!(record.event, fasthi_loop::Event::Compaction { .. }))
        .count();
    assert_eq!(compactions, 1, "同一旧区间只应写入一个压缩检查点");

    drop(reopened);
    drop(host);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn persisted_usage_drives_threshold_compaction_after_host_restart() {
    let unique = format!(
        "fasti_host_usage_restart_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let old_text = "short-old-turn";

    {
        let mut ledger = fasthi_loop::Ledger::open(&journal, "seed-usage-turn").unwrap();
        ledger
            .try_append(fasthi_loop::Event::TurnStarted { turn: 1 })
            .unwrap();
        ledger
            .try_append(fasthi_loop::Event::User(old_text.into()))
            .unwrap();
        let assistant_seq = ledger
            .try_append(fasthi_loop::Event::Assistant {
                text: Some("old-answer".into()),
                calls: Vec::new(),
                stop: fasthi_loop::Stop::Completed,
                reasoning: Vec::new(),
            })
            .unwrap();
        ledger
            .try_append(fasthi_loop::Event::ModelUsage {
                assistant_seq,
                usage: fasthi_loop::Usage {
                    input_tokens: 10_000,
                    output_tokens: 20,
                    ..fasthi_loop::Usage::default()
                },
            })
            .unwrap();
        ledger
            .try_append(fasthi_loop::Event::TurnEnded {
                turn: 1,
                reason: fasthi_loop::TurnEnd::Completed,
            })
            .unwrap();
    }

    let model = MockModel::start();
    let (mut host, port) = HostProcess::start_with(
        host_command(),
        &journal,
        model.port,
        &[("FASTI_CONTEXT_WINDOW_TOKENS", "20000")],
    );
    let input = serde_json::json!({
        "text": "usage-restart-current-task",
        "request_id": "usage-restart-compaction"
    });
    let (status, accepted) = request_json(port, "POST", "/v1/turns", Some(&input));
    assert_eq!(status, 202, "{accepted}");
    let answered = wait_answered(port, "usage-restart-compaction");
    assert_eq!(answered["result"], "restart-ok");
    wait_model_requests(&model, 2);

    let requests = model.requests.lock().unwrap().clone();
    assert_eq!(
        requests.len(),
        2,
        "持久 usage 必须在重启后触发一次摘要加一次主请求；若只按短文本字节估算则不会过阈值"
    );
    assert!(requests[0].contains(old_text));
    assert!(!requests[0].contains("usage-restart-current-task"));
    assert!(requests[1].contains("usage-restart-current-task"));
    assert!(
        !requests[1].contains(old_text),
        "主请求应使用摘要替换旧 turn：{}",
        requests[1]
    );

    host.stop();
    let reopened = fasthi_loop::Ledger::open(&journal, "verify-usage-compaction").unwrap();
    assert_eq!(
        reopened
            .records()
            .iter()
            .filter(|record| matches!(record.event, fasthi_loop::Event::Compaction { .. }))
            .count(),
        1
    );

    drop(reopened);
    drop(host);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn preexisting_durable_queued_submission_runs_on_host_start_without_new_post() {
    let unique = format!(
        "fasti_host_queued_restart_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");

    // 模拟上一进程已把 Submitted fsync、但尚未认领就退出的现场。直接写同一公开
    // JSONL 事件格式，避免依赖“阻塞模型时第二条 POST 尚未落账”的时序。
    let mut ledger = fasthi_loop::Ledger::open(&journal, "test-seed").unwrap();
    let mut draft = fasthi_loop::store::NewSubmission::user_text(
        "queued-restart-second",
        "must-survive-restart",
    );
    draft.input.flow_id = Some(0);
    ledger
        .try_append(fasthi_loop::Event::Inbox(
            fasthi_loop::inbox_flow::InboxEvent::Submitted { id: 0, draft },
        ))
        .unwrap();
    drop(ledger);

    let model = MockModel::start();
    let (mut host, port) = HostProcess::start(&journal, model.port);

    // 不发送任何新 POST：新进程启动时应从 JSONL fold 出 Queued 并主动排空。
    let answered = wait_answered(port, "queued-restart-second");
    assert_eq!(answered["result"], "restart-ok");
    assert!(answered["entry_seq"].as_u64().is_some());
    wait_model_requests(&model, 1);

    let (status, events) = request_json(
        port,
        "GET",
        "/v1/submissions/queued-restart-second/events",
        None,
    );
    assert_eq!(status, 200, "{events}");
    let user_events: Vec<_> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["type"] == "user")
        .collect();
    assert_eq!(user_events.len(), 1, "启动续跑不得重复写入 User：{events}");
    assert_eq!(user_events[0]["text"], "must-survive-restart");

    host.stop();
    drop(host);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[test]
fn real_file_size_write_failure_poisons_host_without_losing_last_read_model() {
    use std::os::unix::process::CommandExt;

    let unique = format!(
        "fasti_host_efbig_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");

    let mut ledger = fasthi_loop::Ledger::open(&journal, "test-seed").unwrap();
    let mut draft =
        fasthi_loop::store::NewSubmission::user_text("efbig-queued", "must-remain-queryable");
    draft.input.flow_id = Some(0);
    ledger
        .try_append(fasthi_loop::Event::Inbox(
            fasthi_loop::inbox_flow::InboxEvent::Submitted { id: 0, draft },
        ))
        .unwrap();
    drop(ledger);

    let mut command = host_command();
    // 子进程的文件大小上限为 0：既有 journal 可读，任何追加都会触发真实写失败。
    // 忽略 SIGXFSZ 后 write(2) 返回 EFBIG，而不是让测试进程被信号直接终止。
    unsafe {
        command.pre_exec(|| {
            if libc::signal(libc::SIGXFSZ, libc::SIG_IGN) == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error());
            }
            let limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::setrlimit(libc::RLIMIT_FSIZE, &limit) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let model = MockModel::start();
    let (mut host, port) = HostProcess::start_with_piped_stderr(command, &journal, model.port);

    let deadline = Instant::now() + Duration::from_secs(10);
    let readiness = loop {
        if let Some(status) = host.child.try_wait().unwrap() {
            panic!("真实写失败不应让宿主进程提前退出：{status}");
        }
        if let Some((status, body)) = request_raw(port, "GET", "/v1/ready", None) {
            if status == 503 {
                let json: serde_json::Value = serde_json::from_str(&body).unwrap();
                assert_eq!(json["status"], "not_ready");
                assert_eq!(json["storage"], "poisoned");
                break json;
            }
            assert_eq!(status, 200, "故障前 readiness 应可查询：{body}");
        }
        if Instant::now() >= deadline {
            panic!("等待真实 EFBIG 后 readiness=503 超时");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(readiness["storage"], "poisoned");

    let (status, restored) = request_json(port, "GET", "/v1/submissions/efbig-queued", None);
    assert_eq!(status, 200, "{restored}");
    assert_eq!(restored["status"], "queued", "{restored}");

    let new_turn = serde_json::json!({"text": "must-not-register", "request_id": "efbig-new"});
    let (status, rejected) = request_json(port, "POST", "/v1/turns", Some(&new_turn));
    assert_eq!(status, 503, "{rejected}");
    let (status, withdrawn) = request_json(
        port,
        "POST",
        "/v1/withdraw",
        Some(&serde_json::json!({"request_id": "efbig-queued"})),
    );
    assert_eq!(status, 503, "{withdrawn}");
    assert!(host.child.try_wait().unwrap().is_none());

    let log_text = host.stop_with_stderr();
    assert!(
        log_text.contains("账本持久化失败"),
        "实际 stderr：{log_text}"
    );
    assert!(
        log_text.contains("账本持久化失败（"),
        "应包含错误类别：{log_text}"
    );
    #[cfg(target_os = "linux")]
    assert!(
        log_text.contains("FileTooLarge"),
        "Linux EFBIG 应映射为 FileTooLarge：{log_text}"
    );
    assert_eq!(
        log_text.matches("账本持久化失败").count(),
        1,
        "首次毒化只应告警一次：{log_text}"
    );
    assert!(
        !log_text.contains(dir.to_string_lossy().as_ref()),
        "告警不得泄露账本路径：{log_text}"
    );
    assert!(
        !log_text.contains("offline-not-a-real-key"),
        "告警不得泄露测试密钥：{log_text}"
    );

    let journal_text = std::fs::read_to_string(&journal).unwrap();
    assert_eq!(
        journal_text.lines().count(),
        1,
        "EFBIG 发生在任何新行完整落盘之前：{journal_text}"
    );

    // 解除限制并启动新进程：完整的 Submitted 前缀仍可正常认领、执行和结算。
    let (mut restarted, restart_port) = HostProcess::start(&journal, model.port);
    let answered = wait_answered(restart_port, "efbig-queued");
    assert_eq!(answered["result"], "restart-ok", "{answered}");
    wait_model_requests(&model, 1);

    restarted.stop();
    drop(host);
    drop(restarted);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn killed_running_turn_is_settled_interrupted_without_model_replay() {
    let unique = format!(
        "fasti_host_killed_turn_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let tasks_db = dir.join("tasks.sqlite3");
    let task_env = [(
        "FASTI_TASKS_DB",
        tasks_db.to_str().expect("临时任务库路径应为 UTF-8"),
    )];
    let (model, gate) = MockModel::start_blocking_first();

    let first_body = serde_json::json!({
        "text": "kill-during-model",
        "request_id": "killed-turn"
    });
    let (mut host, first_port) =
        HostProcess::start_with(host_command(), &journal, model.port, &task_env);
    let (status, accepted) = request_json(first_port, "POST", "/v1/turns", Some(&first_body));
    assert_eq!(status, 202, "{accepted}");
    gate.wait_until_entered();
    assert_eq!(model.request_count(), 1, "首次模型请求应已发出");
    let running = wait_for_status(first_port, "killed-turn", "running");
    assert!(running["entry_seq"].as_u64().is_some(), "{running}");

    // 已开步且模型请求在途时强杀进程；不是正常 cancel / TurnEnded 后退出。
    host.stop();
    gate.release();

    let task_connection = rusqlite::Connection::open_with_flags(
        &tasks_db,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .expect("只读查找在途 task");
    let task_id: String = task_connection
        .query_row(
            "SELECT id FROM tasks
             WHERE json_extract(record_json, '$.status') = 'running'
             ORDER BY rowid DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .expect("模型在途时应有 Running agent-drain task");
    drop(task_connection);
    let interrupted_task = read_task_json(&tasks_db, &task_id).unwrap();
    assert_eq!(interrupted_task["status"], "running");
    assert_eq!(
        interrupted_task["checkpoint"]["phase"], "bind",
        "崩溃窗口必须落在 bind 之后、模型响应完成之前"
    );
    assert_eq!(
        interrupted_task["checkpoint"]["turn_ids"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    let (mut restarted, second_port) =
        HostProcess::start_with(host_command(), &journal, model.port, &task_env);
    let interrupted = wait_for_status(second_port, "killed-turn", "unanswered");
    assert_eq!(interrupted["detail"], "interrupted", "{interrupted}");
    assert!(interrupted["result"].is_null(), "{interrupted}");

    let recovered_task = wait_for_terminal_json(&tasks_db, &task_id);
    assert_eq!(
        recovered_task["outcome"]["completed"]["result"]["end"], "completed",
        "旧 turn 的 interrupted 结算应让 task 正常收尾，而不是重放模型请求"
    );
    assert_eq!(
        recovered_task["outcome"]["completed"]["result"]["request_ids"],
        serde_json::json!(["killed-turn"])
    );

    // 恢复补的 TurnEnded / Settled 与历史发布可能分属同一驱动的不同安全点，
    // 因此轮询到完整事件，而不是假设状态和 events 同一次锁发布。
    let deadline = Instant::now() + Duration::from_secs(10);
    let events = loop {
        let (status, events) = request_json(
            second_port,
            "GET",
            "/v1/submissions/killed-turn/events",
            None,
        );
        assert_eq!(status, 200, "{events}");
        let items = events["events"].as_array().unwrap();
        let user_count = items.iter().filter(|event| event["type"] == "user").count();
        let has_turn_end = items.iter().any(|event| event["type"] == "turn_ended");
        if user_count == 1 && has_turn_end {
            break events;
        }
        if Instant::now() >= deadline {
            panic!("恢复事件不完整：{events}");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        events["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["type"] == "user")
            .count(),
        1,
        "恢复不得重复写入 User：{events}"
    );

    // 旧提交不重放；新提交仍能正常驱动，且只产生第二次模型请求。
    let new_body = serde_json::json!({
        "text": "after-crash",
        "request_id": "after-crash"
    });
    let (status, accepted) = request_json(second_port, "POST", "/v1/turns", Some(&new_body));
    assert_eq!(status, 202, "{accepted}");
    let answered = wait_answered(second_port, "after-crash");
    assert_eq!(answered["result"], "restart-ok");
    assert_eq!(
        model.request_count(),
        2,
        "被强杀的已开步请求不得在重启后自动重放"
    );
    let (_, old_status) = request_json(second_port, "GET", "/v1/submissions/killed-turn", None);
    assert_eq!(old_status["status"], "unanswered", "{old_status}");

    restarted.stop();
    drop(host);
    drop(restarted);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn enabled_read_file_runs_through_real_host_model_and_http_events() {
    let unique = format!(
        "fasti_host_read_file_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let input = dir.join("input.txt");
    let marker = "FASTI_HOST_READ_FILE_CONTENT";
    std::fs::write(&input, format!("{marker}\n")).unwrap();
    let model = MockModel::start_read_file_first(&input);

    let (mut host, port) = HostProcess::start_with(
        host_command(),
        &journal,
        model.port,
        &[
            ("FASTI_ENABLE_READ_FILE", "true"),
            (
                "FASTI_READ_FILE_ROOT",
                dir.to_str().expect("临时目录应为 UTF-8"),
            ),
        ],
    );
    let body = serde_json::json!({
        "text": "read the file",
        "request_id": "host-read-file"
    });
    let (status, accepted) = request_json(port, "POST", "/v1/turns", Some(&body));
    assert_eq!(status, 202, "{accepted}");
    let answered = wait_answered(port, "host-read-file");
    assert_eq!(answered["result"], "restart-ok", "{answered}");
    wait_model_requests(&model, 2);

    let requests = model.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    let first_request: serde_json::Value = serde_json::from_str(&requests[0]).unwrap();
    let tools = first_request["tools"].as_array().unwrap();
    assert!(
        tools
            .iter()
            .any(|tool| tool["function"]["name"] == "read_file"),
        "首次模型请求应携带 read_file schema：{}",
        requests[0]
    );
    assert!(
        requests[1].contains(marker) && requests[1].contains("\"role\":\"tool\""),
        "第二次模型请求应收到真实文件工具结果：{}",
        requests[1]
    );

    let (status, events) = request_json(
        port,
        "GET",
        "/v1/submissions/host-read-file/events?limit=1000",
        None,
    );
    assert_eq!(status, 200, "{events}");
    let items = events["events"].as_array().unwrap();
    let started = items
        .iter()
        .any(|event| event["type"] == "tool_started" && event["call_id"] == "call_1");
    let result = items
        .iter()
        .find(|event| event["type"] == "tool_result" && event["call_id"] == "call_1");
    assert!(started, "HTTP 事件应有工具开始：{events}");
    let result = result.unwrap_or_else(|| panic!("HTTP 事件应有工具结果：{events}"));
    assert_eq!(result["is_error"], false, "{result}");
    assert!(
        result["content"]
            .as_str()
            .unwrap_or_default()
            .contains(marker),
        "{result}"
    );

    host.stop();
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn killed_in_flight_tool_is_closed_unknown_and_not_replayed() {
    let unique = format!(
        "fasti_host_killed_tool_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let marker = dir.join("tool-started");
    let model = MockModel::start_tool_first();

    let (mut host, first_port) = HostProcess::start_tool_fixture(&journal, model.port, &marker);
    let body = serde_json::json!({
        "text": "kill-during-tool",
        "request_id": "killed-tool"
    });
    let (status, accepted) = request_json(first_port, "POST", "/v1/turns", Some(&body));
    assert_eq!(status, 202, "{accepted}");

    let deadline = Instant::now() + Duration::from_secs(15);
    while !marker.exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(marker.exists(), "真实工具应已启动并写入标记");
    assert_eq!(model.request_count(), 1);

    // ToolStarted 必须已经 fsync；随后在工具结果产生前强杀进程。
    let deadline = Instant::now() + Duration::from_secs(5);
    let persisted = loop {
        let text = std::fs::read_to_string(&journal).unwrap_or_default();
        if text.contains("ToolStarted") && text.contains("call_1") {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        thread::sleep(Duration::from_millis(20));
    };
    assert!(persisted, "kill 前账本应已有 ToolStarted");
    host.stop();

    let (mut restarted, second_port) =
        HostProcess::start_tool_fixture(&journal, model.port, &marker);
    let interrupted = wait_for_status(second_port, "killed-tool", "unanswered");
    assert_eq!(interrupted["detail"], "interrupted", "{interrupted}");
    assert!(interrupted["result"].is_null(), "{interrupted}");

    let deadline = Instant::now() + Duration::from_secs(10);
    let events = loop {
        let (status, events) = request_json(
            second_port,
            "GET",
            "/v1/submissions/killed-tool/events?limit=1000",
            None,
        );
        assert_eq!(status, 200, "{events}");
        let items = events["events"].as_array().unwrap();
        let user_count = items.iter().filter(|event| event["type"] == "user").count();
        let result_count = items
            .iter()
            .filter(|event| event["type"] == "tool_result" && event["call_id"] == "call_1")
            .count();
        let has_turn_end = items.iter().any(|event| event["type"] == "turn_ended");
        let has_step_end = items
            .iter()
            .any(|event| event["type"] == "step_ended" && event["step"] == 1);
        if user_count == 1 && result_count == 1 && has_turn_end && has_step_end {
            break events;
        }
        if Instant::now() >= deadline {
            panic!("恢复的工具历史不完整：{events}");
        }
        thread::sleep(Duration::from_millis(50));
    };

    let items = events["events"].as_array().unwrap();
    let started: Vec<_> = items
        .iter()
        .filter(|event| event["type"] == "tool_started" && event["call_id"] == "call_1")
        .collect();
    let results: Vec<_> = items
        .iter()
        .filter(|event| event["type"] == "tool_result" && event["call_id"] == "call_1")
        .collect();
    assert_eq!(started.len(), 1, "{events}");
    assert_eq!(results.len(), 1, "只能补一条恢复结果：{events}");
    assert_eq!(results[0]["is_error"], true, "{events}");
    let content = results[0]["content"].as_str().unwrap();
    assert!(
        content.contains("TOOL_OUTCOME_UNKNOWN"),
        "已启动但结果丢失必须标为 UNKNOWN，而不是 NOT_STARTED：{content}"
    );
    assert_eq!(model.request_count(), 1, "恢复不得自动重放旧模型 / 工具");

    let step_start = items
        .iter()
        .position(|event| event["type"] == "step_started" && event["step"] == 1)
        .expect("崩溃前应有 step_started");
    let step_end = items
        .iter()
        .position(|event| event["type"] == "step_ended" && event["step"] == 1)
        .expect("恢复应补 step_ended");
    let turn_end = items
        .iter()
        .position(|event| event["type"] == "turn_ended")
        .expect("恢复应补 turn_ended");
    assert!(
        step_start < step_end && step_end < turn_end,
        "事件顺序应为 step_started < step_ended < turn_ended：{events}"
    );

    let new_body = serde_json::json!({
        "text": "after-tool-crash",
        "request_id": "after-tool-crash"
    });
    let (status, accepted) = request_json(second_port, "POST", "/v1/turns", Some(&new_body));
    assert_eq!(status, 202, "{accepted}");
    let answered = wait_answered(second_port, "after-tool-crash");
    assert_eq!(answered["result"], "restart-ok");
    assert_eq!(model.request_count(), 2, "只应执行新提交，不应重放旧工具轮");

    restarted.stop();
    drop(host);
    drop(restarted);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[test]
fn sigterm_during_model_request_settles_aborted_and_does_not_replay_after_restart() {
    let unique = format!(
        "fasti_host_sigterm_running_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let (model, gate) = MockModel::start_blocking_first();
    let (mut host, first_port) = HostProcess::start(&journal, model.port);

    let first_body = serde_json::json!({
        "text": "sigterm-during-model",
        "request_id": "sigterm-running"
    });
    let (status, accepted) = request_json(first_port, "POST", "/v1/turns", Some(&first_body));
    assert_eq!(status, 202, "{accepted}");
    gate.wait_until_entered();
    let running = wait_for_status(first_port, "sigterm-running", "running");
    assert!(running["entry_seq"].as_u64().is_some(), "{running}");

    // 模型服务暂不返回；优雅停止必须由取消链路结束请求并完成轮末结算。
    // SAFETY: host.child 是本测试拥有的运行中子进程，SIGTERM 只发给它的 pid。
    unsafe {
        libc::kill(host.child.id() as i32, libc::SIGTERM);
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    let exit_status = loop {
        if let Some(status) = host.child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            gate.release();
            host.stop();
            panic!("模型在途时 SIGTERM 未使宿主在 15 秒内退出");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(exit_status.code(), Some(0), "优雅停止应成功退出");
    gate.release();

    let (mut restarted, second_port) = HostProcess::start(&journal, model.port);
    let old = wait_for_status(second_port, "sigterm-running", "unanswered");
    assert_eq!(old["detail"], "aborted", "{old}");
    assert!(old["result"].is_null(), "{old}");

    // 用新请求作为重启后的驱动同步点：总模型请求数应为旧 1 次 + 新 1 次。
    let new_body = serde_json::json!({
        "text": "after-sigterm",
        "request_id": "after-sigterm"
    });
    let (status, accepted) = request_json(second_port, "POST", "/v1/turns", Some(&new_body));
    assert_eq!(status, 202, "{accepted}");
    let answered = wait_answered(second_port, "after-sigterm");
    assert_eq!(answered["result"], "restart-ok", "{answered}");
    assert_eq!(
        model.request_count(),
        2,
        "SIGTERM 已中止的旧请求不得在重启后重放"
    );

    restarted.stop();
    drop(host);
    drop(restarted);
    drop(model);
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[test]
fn sigterm_stops_host_with_success_and_releases_journal_lock() {
    let unique = format!(
        "fasti_host_sigterm_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir(&dir).unwrap();
    let journal = dir.join("journal.jsonl");
    let model_port = free_port();
    let (mut host, _port) = HostProcess::start(&journal, model_port);

    // SAFETY: host.child 是本测试拥有的运行中子进程，SIGTERM 只发给它的 pid。
    unsafe {
        libc::kill(host.child.id() as i32, libc::SIGTERM);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = host.child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            host.stop();
            panic!("SIGTERM 后宿主未在 10 秒内退出");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(0), "正常 SIGTERM 应走成功退出");

    // 进程已退出后，同一路径必须立即可由新的写宿主打开，证明 OS 排他锁已释放。
    let reopened = fasthi_loop::Ledger::open(&journal, "after-sigterm");
    assert!(reopened.is_ok(), "SIGTERM 后账本应可重新打开");
    drop(reopened);
    drop(host);
    let _ = std::fs::remove_dir_all(dir);
}
