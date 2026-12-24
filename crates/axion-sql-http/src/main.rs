//! CLI for `axion-sql-http`: serve a JSON-over-HTTP SQL endpoint over an OS data dir.

use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_schema::TableEngine;
use axion_sql_http::{SqlHttpConfig, SqlHttpServer};

fn parse_args() -> Result<(String, PathBuf, String, SqlHttpConfig), String> {
    let mut addr = "127.0.0.1:8080".to_string();
    let mut data_dir = PathBuf::from("./axion_sql_http_data");
    let mut prefix = "sql_http".to_string();
    let mut config = SqlHttpConfig::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0usize;
    while i < args.len() {
        let arg = args[i].as_str();
        let next = |i: usize, name: &str| -> Result<String, String> {
            args.get(i + 1)
                .cloned()
                .ok_or_else(|| format!("missing {name} value"))
        };
        match arg {
            "--addr" => {
                i += 1;
                addr = next(i, "--addr")?;
            }
            "--data-dir" => {
                i += 1;
                data_dir = PathBuf::from(next(i, "--data-dir")?);
            }
            "--prefix" => {
                i += 1;
                prefix = next(i, "--prefix")?;
            }
            "--token" => {
                i += 1;
                config.auth_token = Some(next(i, "--token")?);
            }
            "--read-only" => config.read_only = true,
            "--max-request-bytes" => {
                i += 1;
                config.max_request_bytes = next(i, "--max-request-bytes")?
                    .parse()
                    .map_err(|_| "invalid --max-request-bytes".to_string())?;
            }
            "--max-sql-bytes" => {
                i += 1;
                config.max_sql_bytes = next(i, "--max-sql-bytes")?
                    .parse()
                    .map_err(|_| "invalid --max-sql-bytes".to_string())?;
            }
            "--max-result-rows" => {
                i += 1;
                config.max_result_rows = next(i, "--max-result-rows")?
                    .parse()
                    .map_err(|_| "invalid --max-result-rows".to_string())?;
            }
            "--max-response-bytes" => {
                i += 1;
                config.max_response_bytes = next(i, "--max-response-bytes")?
                    .parse()
                    .map_err(|_| "invalid --max-response-bytes".to_string())?;
            }
            "--max-statements" => {
                i += 1;
                config.max_statements = next(i, "--max-statements")?
                    .parse()
                    .map_err(|_| "invalid --max-statements".to_string())?;
            }
            "--help" | "-h" => {
                println!(
                    "axion-sql-http [--addr <host:port>] [--data-dir <path>] [--prefix <name>]\n\
                     \x20               [--token <token>] [--read-only] [--max-request-bytes N]\n\
                     \x20               [--max-sql-bytes N] [--max-result-rows N]\n\
                     \x20               [--max-response-bytes N] [--max-statements N]\n\
                     \nEndpoints: POST /query, POST /query-arrow (alias /adbc), GET /schema-arrow?table=T,\n\
                     GET /metadata, GET /health, GET /tables, GET /schema"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok((addr, data_dir, prefix, config))
}

fn main() {
    let (addr, data_dir, prefix, config) = match parse_args() {
        Ok(parsed) => parsed,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };
    let env = match OsEnv::new(data_dir.clone()) {
        Ok(env) => env,
        Err(err) => {
            eprintln!("failed to open data dir: {err}");
            std::process::exit(1);
        }
    };
    let engine = match TableEngine::open_owned(env, &prefix) {
        Ok(engine) => engine,
        Err(err) => {
            eprintln!("failed to open table engine: {err}");
            std::process::exit(1);
        }
    };
    let server = match SqlHttpServer::bind(&addr, engine, config) {
        Ok(server) => server,
        Err(err) => {
            eprintln!("failed to bind {addr}: {err}");
            std::process::exit(1);
        }
    };
    println!(
        "Axion SQL HTTP server listening on http://{}/query and /query-arrow (data: {})",
        server.local_addr(),
        data_dir.display()
    );
    loop {
        thread::park_timeout(Duration::from_secs(3600));
    }
}
