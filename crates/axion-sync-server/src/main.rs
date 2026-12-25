//! Tiny std-only HTTP sync authority server binary.
//!
//! The reusable server lives in the `axion_sync_server` library crate; this
//! binary only parses flags and runs until the process is terminated.

use std::path::PathBuf;
use std::thread;

use axion_sync_server::{SyncServer, SyncServerConfig};

fn parse_args() -> Result<SyncServerConfig, String> {
    let mut config = SyncServerConfig::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                i += 1;
                config.addr = args.get(i).ok_or("missing --addr value")?.clone();
            }
            "--data-dir" => {
                i += 1;
                config.data_dir = PathBuf::from(args.get(i).ok_or("missing --data-dir value")?);
            }
            "--static-root" => {
                i += 1;
                config.static_root = PathBuf::from(args.get(i).ok_or("missing --static-root value")?);
            }
            "--help" | "-h" => {
                println!(
                    "axion-sync-server [--addr <host:port>] [--data-dir <path>] [--static-root <path>]\n\
                     defaults: addr=127.0.0.1:8787 data-dir=./axion_sync_data static-root=."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok(config)
}

fn main() {
    let config = match parse_args() {
        Ok(c) => c,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };
    let server = match SyncServer::bind(config.clone()) {
        Ok(server) => server,
        Err(err) => {
            eprintln!("failed to start sync server: {err}");
            std::process::exit(1);
        }
    };
    println!(
        "Axion sync server listening on http://{}/examples/sync-notes/ (data: {}, static: {})",
        server.local_addr(),
        config.data_dir.display(),
        config.static_root.display()
    );
    loop {
        thread::park();
    }
}
