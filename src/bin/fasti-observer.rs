//! 独立观察进程：接收跨进程事实、追加 JSONL，并提供只读查询。
//! 不运行 Agent、不访问账本，也不做分析或决策。

use std::io::Write;
use std::net::TcpListener;

use fasthi_loop::observability::{
    serve_tcp, FactQuery, FactQueryTransport, Observation, ObservationConfig, TcpFactTransport,
};

fn main() {
    if let Err(error) = run() {
        eprintln!("fasti-observer: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let command = args.next().ok_or_else(usage)?;
    match command.as_str() {
        "serve" => serve(args.collect()),
        "query" => query(args.collect()),
        "--help" | "-h" | "help" => {
            println!("{}", usage());
            Ok(())
        }
        _ => Err(format!("未知子命令 {command:?}\n{}", usage())),
    }
}

fn serve(args: Vec<String>) -> Result<(), String> {
    let mut directory = None;
    let mut listen = "127.0.0.1:0".to_string();
    let mut sync_each = false;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--dir" => {
                directory = Some(next_value(&args, &mut index, "--dir")?);
            }
            "--listen" => {
                listen = next_value(&args, &mut index, "--listen")?;
            }
            "--sync-each" => sync_each = true,
            other => return Err(format!("未知 serve 参数 {other:?}")),
        }
        index += 1;
    }
    let directory = directory.ok_or_else(|| "serve 需要 --dir".to_string())?;
    let observation = Observation::open_dir_with_config(
        directory,
        ObservationConfig {
            sync_each,
            ..ObservationConfig::default()
        },
    )?;
    let listener = TcpListener::bind(&listen)
        .map_err(|error| format!("监听观察地址 {listen} 失败：{error}"))?;
    let address = listener
        .local_addr()
        .map_err(|error| format!("读取监听地址失败：{error}"))?;
    println!("fasti-observer listening {address}");
    std::io::stdout()
        .flush()
        .map_err(|error| error.to_string())?;
    serve_tcp(listener, observation).map_err(|error| format!("观察服务失败：{error}"))
}

fn query(args: Vec<String>) -> Result<(), String> {
    let mut address = None;
    let mut query = FactQuery::new();
    let mut index = 0;
    while index < args.len() {
        let flag = args[index].clone();
        match flag.as_str() {
            "--addr" => address = Some(next_value(&args, &mut index, "--addr")?),
            "--after-id" => {
                let value = next_value(&args, &mut index, "--after-id")?;
                query.after_id = parse_u64(&value, "--after-id")?;
            }
            "--limit" => {
                let value = next_value(&args, &mut index, "--limit")?;
                query = query.limit(parse_usize(&value, "--limit")?);
            }
            "--run-id" => {
                let value = next_value(&args, &mut index, "--run-id")?;
                query = query.run_id(value);
            }
            "--session-id" => {
                let value = next_value(&args, &mut index, "--session-id")?;
                query = query.session_id(value);
            }
            "--module" => {
                let value = next_value(&args, &mut index, "--module")?;
                query = query.module(value);
            }
            "--kind" => {
                let value = next_value(&args, &mut index, "--kind")?;
                query = query.kind(value);
            }
            "--event-id" => {
                let value = next_value(&args, &mut index, "--event-id")?;
                query = query.event_id(parse_u64(&value, "--event-id")?);
            }
            other => return Err(format!("未知 query 参数 {other:?}")),
        }
        index += 1;
    }
    let address = address.ok_or_else(|| "query 需要 --addr".to_string())?;
    let mut transport = TcpFactTransport::new(address);
    let page = transport.query(&query)?;
    println!(
        "{}",
        serde_json::to_string(&page).map_err(|error| format!("序列化查询结果失败：{error}"))?
    );
    Ok(())
}

fn next_value(args: &[String], index: &mut usize, flag: &str) -> Result<String, String> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| format!("{flag} 缺少值"))
}

fn parse_u64(value: &str, flag: &str) -> Result<u64, String> {
    value
        .parse()
        .map_err(|error| format!("{flag} 不是有效 u64：{error}"))
}

fn parse_usize(value: &str, flag: &str) -> Result<usize, String> {
    value
        .parse()
        .map_err(|error| format!("{flag} 不是有效 usize：{error}"))
}

fn usage() -> String {
    "用法：\n  fasti-observer serve --dir DIR [--listen 127.0.0.1:0] [--sync-each]\n  fasti-observer query --addr HOST:PORT [--after-id N] [--limit N] [--run-id ID] [--session-id ID] [--module M] [--kind K] [--event-id N]".to_string()
}
