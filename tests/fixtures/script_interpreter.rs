//! Deterministic fake interpreter for offline script-executor tests.
//! It reads the snapshot path from FASTI_SCRIPT_SNAPSHOT and JSON input from stdin.

use std::io::{Read, Write};
use std::time::Duration;

use serde_json::{json, Value};

fn fail(message: &str, code: i32) -> ! {
    let _ = writeln!(std::io::stderr(), "{message}");
    std::process::exit(code);
}

fn emit(value: &Value) {
    let text = serde_json::to_string(value).expect("fixture json");
    let _ = std::io::stdout().write_all(text.as_bytes());
    let _ = std::io::stdout().flush();
}

fn main() {
    let path = std::env::var("FASTI_SCRIPT_SNAPSHOT")
        .unwrap_or_else(|_| fail("missing FASTI_SCRIPT_SNAPSHOT", 2));
    let script = std::fs::read_to_string(&path).unwrap_or_else(|e| fail(&e.to_string(), 2));
    let mut stdin = String::new();
    let _ = std::io::stdin().read_to_string(&mut stdin);
    let input: Value = serde_json::from_str(&stdin).unwrap_or(Value::Null);
    let script = script.trim();
    let (command, rest) = match script.split_once(char::is_whitespace) {
        Some((command, rest)) => (command, rest.trim()),
        None => (script, ""),
    };
    match command {
        "echo" => emit(&input),
        "raw" => {
            let _ = std::io::stdout().write_all(rest.as_bytes());
            let _ = std::io::stdout().flush();
        }
        "multiply" => {
            let factor: i64 = rest.parse().unwrap_or(1);
            let n = input["n"].as_i64().unwrap_or(0);
            emit(&json!({"value": n * factor}));
        }
        "slow" => {
            let ms: u64 = rest.parse().unwrap_or(0);
            std::thread::sleep(Duration::from_millis(ms));
            emit(&input);
        }
        "hold" => {
            std::thread::sleep(Duration::from_secs(30));
            emit(&input);
        }
        "exit" => {
            let code: i32 = rest.parse().unwrap_or(1);
            fail("fixture exit", code);
        }
        "invalid" => {
            print!("not-json");
            let _ = std::io::stdout().flush();
        }
        "big" => {
            let count: usize = rest.parse().unwrap_or(100_000);
            let text = format!("\"{}\"", "x".repeat(count));
            let _ = std::io::stdout().write_all(text.as_bytes());
            let _ = std::io::stdout().flush();
        }
        "env" => {
            let present = std::env::var_os(rest).is_some();
            emit(&json!({"present": present}));
        }
        "snapshot" => emit(&json!({"script": script})),
        "marker" => {
            if let Some(parent) = std::path::Path::new(rest).parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Err(error) = std::fs::write(rest, b"run") {
                fail(&format!("marker write failed: {error}"), 65);
            }
            emit(&json!({"marker": rest}));
        }
        "cwd" => {
            let cwd = std::env::current_dir()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_default();
            emit(&json!({"cwd": cwd}));
        }
        _ => fail("unknown fixture script", 64),
    }
}
