use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::util::{now_ms, open_append};

#[derive(Debug, Clone)]
pub enum JsonVal {
    Str(String),
    Int(i64),
    Bool(bool),
}

impl From<&str> for JsonVal {
    fn from(value: &str) -> Self {
        JsonVal::Str(value.to_string())
    }
}

impl From<String> for JsonVal {
    fn from(value: String) -> Self {
        JsonVal::Str(value)
    }
}

impl From<u64> for JsonVal {
    fn from(value: u64) -> Self {
        JsonVal::Int(value as i64)
    }
}

impl From<u32> for JsonVal {
    fn from(value: u32) -> Self {
        JsonVal::Int(value as i64)
    }
}

impl From<i64> for JsonVal {
    fn from(value: i64) -> Self {
        JsonVal::Int(value)
    }
}

impl From<bool> for JsonVal {
    fn from(value: bool) -> Self {
        JsonVal::Bool(value)
    }
}

fn json_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 8);
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn val_json(value: &JsonVal) -> String {
    match value {
        JsonVal::Str(s) => format!("\"{}\"", json_escape(s)),
        JsonVal::Int(n) => n.to_string(),
        JsonVal::Bool(b) => b.to_string(),
    }
}

/// Append-only JSONL fact outlet. Every process writes through an OS file lock
/// so an exiting host, a temporary handoff process and the new host can append
/// lifecycle/version facts to the same stream.
pub struct FactLog {
    root: PathBuf,
    module: String,
    instance: String,
    seq: u64,
}

impl FactLog {
    pub fn new(root: &Path, module: &str, instance: &str) -> Self {
        Self {
            root: root.to_path_buf(),
            module: module.to_string(),
            instance: instance.to_string(),
            seq: 0,
        }
    }

    pub fn emit(&mut self, kind: &str, status: &str, data: &[(&str, JsonVal)]) {
        self.seq += 1;
        let ts = now_ms();
        let mut line = String::new();
        line.push_str(&format!(
            "{{\"ts_ms\":{ts},\"module\":\"{}\",\"instance\":\"{}\",\"source_seq\":{},\"kind\":\"{}\",\"status\":\"{}\",\"data\":{{",
            json_escape(&self.module),
            json_escape(&self.instance),
            self.seq,
            json_escape(kind),
            json_escape(status),
        ));
        for (index, (key, value)) in data.iter().enumerate() {
            if index > 0 {
                line.push(',');
            }
            line.push('"');
            line.push_str(&json_escape(key));
            line.push_str("\":");
            line.push_str(&val_json(value));
        }
        line.push_str("}}\n");
        if let Err(error) = self.append(&line) {
            eprintln!("fact append failed: {error}");
        }
    }

    fn append(&self, line: &str) -> io::Result<()> {
        std::fs::create_dir_all(&self.root)?;
        let lock_path = self.root.join("facts.lock");
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)?;
        lock.lock()?;
        let result = (|| {
            let mut file = open_append(&self.root.join("facts.jsonl"))?;
            file.write_all(line.as_bytes())?;
            file.flush()
        })();
        let _ = lock.unlock();
        result
    }
}

fn extract_kind(line: &str) -> Option<String> {
    let needle = "\"kind\":\"";
    let start = line.find(needle)? + needle.len();
    let rest = &line[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

pub fn facts_entry(args: &[String]) -> i32 {
    let mut root: Option<PathBuf> = None;
    let mut kind_prefix: Option<String> = None;
    let mut summary = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--root" => {
                i += 1;
                if i < args.len() {
                    root = Some(PathBuf::from(&args[i]));
                }
            }
            "--kind" => {
                i += 1;
                if i < args.len() {
                    kind_prefix = Some(args[i].clone());
                }
            }
            "--summary" => summary = true,
            other => {
                eprintln!("unknown facts argument: {other}");
                return 2;
            }
        }
        i += 1;
    }
    let Some(root) = root else {
        eprintln!("usage: minimal-host facts --root <dir> [--kind <prefix>] [--summary]");
        return 2;
    };
    let path = root.join("facts.jsonl");
    let Ok(text) = std::fs::read_to_string(&path) else {
        eprintln!("no facts at {}", path.display());
        return 1;
    };
    if summary {
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            let kind = extract_kind(line).unwrap_or_else(|| "unknown".to_string());
            if kind_prefix
                .as_ref()
                .is_some_and(|prefix| !kind.starts_with(prefix))
            {
                continue;
            }
            *counts.entry(kind).or_insert(0) += 1;
        }
        for (kind, count) in counts {
            println!("{count} {kind}");
        }
    } else {
        for line in text.lines() {
            if let Some(prefix) = &kind_prefix {
                let kind = extract_kind(line).unwrap_or_default();
                if !kind.starts_with(prefix) {
                    continue;
                }
            }
            println!("{line}");
        }
    }
    0
}
