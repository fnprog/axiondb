//! Minimal std-only CLI client for `axion-sql-http`.
//!
//! Example:
//!   axion-sql-client --addr 127.0.0.1:8080 "SELECT 1"
//!   axion-sql-client --addr 127.0.0.1:8080 --arrow "SELECT * FROM items"
//!   axion-sql-client --params '[3,"O'Brien"]' --sql "INSERT INTO items VALUES ($1,$2)"

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::time::Duration;

use axion_sql_http::json::json_string;

struct ClientArgs {
    addr: String,
    token: Option<String>,
    api_key: Option<String>,
    arrow: bool,
    max_rows: Option<u64>,
    params_json: String,
    sql: String,
}

fn usage() -> &'static str {
    "usage: axion-sql-client [--addr host:port] [--token T] [--api-key K] [--arrow]\n\
     \x20                      [--max-rows N] [--params JSON-ARRAY] <sql>\n\
     Positions with --sql <text> also supported."
}

fn parse_args() -> Result<ClientArgs, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut addr = "127.0.0.1:8080".to_string();
    let mut token = None;
    let mut api_key = None;
    let mut arrow = false;
    let mut max_rows = None;
    let mut params_json = "[]".to_string();
    let mut sql_parts = Vec::new();
    let mut explicit_sql = None;
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                i += 1;
                addr = args.get(i).cloned().ok_or("missing --addr value")?;
            }
            "--token" => {
                i += 1;
                token = Some(args.get(i).cloned().ok_or("missing --token value")?);
            }
            "--api-key" => {
                i += 1;
                api_key = Some(args.get(i).cloned().ok_or("missing --api-key value")?);
            }
            "--arrow" => arrow = true,
            "--max-rows" => {
                i += 1;
                max_rows = Some(
                    args.get(i)
                        .ok_or("missing --max-rows value")?
                        .parse()
                        .map_err(|_| "invalid --max-rows value")?,
                );
            }
            "--params" => {
                i += 1;
                params_json = args.get(i).cloned().ok_or("missing --params value")?;
            }
            "--sql" => {
                i += 1;
                explicit_sql = Some(args.get(i).cloned().ok_or("missing --sql value")?);
            }
            "--help" | "-h" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            other if other.starts_with("--") => return Err(format!("unknown option: {other}")),
            value => {
                sql_parts.push(value.to_string());
                sql_parts.extend(args[i + 1..].iter().cloned());
                break;
            }
        }
        i += 1;
    }
    let sql = explicit_sql
        .or_else(|| (!sql_parts.is_empty()).then(|| sql_parts.join(" ")))
        .ok_or("missing SQL text")?;
    Ok(ClientArgs {
        addr,
        token,
        api_key,
        arrow,
        max_rows,
        params_json,
        sql,
    })
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(args) => args,
        Err(err) => {
            eprintln!("error: {err}\n{}", usage());
            return ExitCode::from(2);
        }
    };
    let mut body = format!(
        "{{\"sql\":{},\"params\":{}",
        json_string(&args.sql),
        args.params_json
    );
    if let Some(max_rows) = args.max_rows {
        body.push_str(&format!(",\"max_rows\":{max_rows}"));
    }
    body.push('}');
    let path = if args.arrow { "/query-arrow" } else { "/query" };
    let mut stream = match TcpStream::connect(&args.addr) {
        Ok(stream) => stream,
        Err(err) => {
            eprintln!("connect failed: {err}");
            return ExitCode::from(1);
        }
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        args.addr,
        body.len()
    );
    if let Some(token) = &args.token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if let Some(api_key) = &args.api_key {
        request.push_str(&format!("X-API-Key: {api_key}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(&body);
    if let Err(err) = stream.write_all(request.as_bytes()) {
        eprintln!("write failed: {err}");
        return ExitCode::from(1);
    }
    let mut response = Vec::new();
    if let Err(err) = stream.read_to_end(&mut response) {
        eprintln!("read failed: {err}");
        return ExitCode::from(1);
    }
    let Some(split) = response.windows(4).position(|window| window == b"\r\n\r\n") else {
        eprintln!("malformed HTTP response");
        return ExitCode::from(1);
    };
    let head = String::from_utf8_lossy(&response[..split]);
    let payload = &response[split + 4..];
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    if status != 200 {
        eprintln!("HTTP {status}: {}", String::from_utf8_lossy(payload));
        return ExitCode::from(1);
    }
    if args.arrow {
        if let Err(err) = std::io::stdout().write_all(payload) {
            eprintln!("write stdout failed: {err}");
            return ExitCode::from(1);
        }
    } else {
        println!("{}", String::from_utf8_lossy(payload));
    }
    ExitCode::SUCCESS
}
