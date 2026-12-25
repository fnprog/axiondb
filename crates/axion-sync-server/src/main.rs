//! Tiny HTTP sync authority server binary.
//!
//! The reusable server lives in the `axion_sync_server` library crate; this
//! binary only parses flags and runs until the process is terminated.

use std::fs;
use std::path::{Path, PathBuf};
use std::thread;

use axion_crypto::{CryptoAlgorithm, CryptoKey};
use axion_sync_server::{SyncServer, SyncServerConfig, SyncTls};

fn check_private_file(path: &Path, what: &str) -> Result<(), String> {
    let meta = fs::metadata(path)
        .map_err(|e| format!("failed to stat {what} {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!("{what} {} is not a regular file", path.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "{what} {} has insecure mode {mode:o}; require 0600 or stricter",
                path.display()
            ));
        }
    }
    Ok(())
}

fn parse_key(raw: &str, source: &str) -> Result<CryptoKey, String> {
    let raw = raw.trim();
    if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "{source}: data key must be exactly 64 hex characters"
        ));
    }
    let mut key = [0u8; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[i * 2..i * 2 + 2], 16)
            .map_err(|_| format!("{source}: invalid hex in data key"))?;
    }
    Ok(key)
}

fn load_data_key(
    file: Option<&Path>,
    env_var: Option<&str>,
) -> Result<Option<CryptoKey>, String> {
    match (file, env_var) {
        (Some(_), Some(_)) => Err("specify only one of --data-key-file or --data-key-env".into()),
        (Some(path), None) => {
            check_private_file(path, "--data-key-file")?;
            let raw = fs::read_to_string(path)
                .map_err(|e| format!("failed to read --data-key-file {}: {e}", path.display()))?;
            parse_key(&raw, "--data-key-file").map(Some)
        }
        (None, Some(var)) => {
            let raw = std::env::var(var)
                .map_err(|_| format!("environment variable {var} for --data-key-env is not set"))?;
            parse_key(&raw, "--data-key-env").map(Some)
        }
        (None, None) => Ok(None),
    }
}

fn load_token(
    inline: Option<String>,
    file: Option<PathBuf>,
    env_var: Option<String>,
) -> Result<Option<String>, String> {
    let count = inline.is_some() as u8 + file.is_some() as u8 + env_var.is_some() as u8;
    if count > 1 {
        return Err("specify only one of --auth-token, --auth-token-file, or --auth-token-env".into());
    }
    if let Some(token) = inline {
        if token.is_empty() {
            return Err("--auth-token must not be empty".into());
        }
        return Ok(Some(token));
    }
    if let Some(path) = file {
        check_private_file(&path, "--auth-token-file")?;
        let raw = fs::read_to_string(&path)
            .map_err(|e| format!("failed to read --auth-token-file {}: {e}", path.display()))?;
        let token = raw.trim_end_matches(['\r', '\n']).to_string();
        if token.is_empty() {
            return Err("--auth-token-file is empty".into());
        }
        return Ok(Some(token));
    }
    if let Some(var) = env_var {
        let token = std::env::var(&var)
            .map_err(|_| format!("environment variable {var} for --auth-token-env is not set"))?;
        if token.is_empty() {
            return Err(format!("environment variable {var} is empty"));
        }
        return Ok(Some(token));
    }
    Ok(None)
}

fn parse_args() -> Result<SyncServerConfig, String> {
    let mut config = SyncServerConfig::default();
    let mut token: Option<String> = None;
    let mut token_file: Option<PathBuf> = None;
    let mut token_env: Option<String> = None;
    let mut tls_cert: Option<PathBuf> = None;
    let mut tls_key: Option<PathBuf> = None;
    let mut data_key_file: Option<PathBuf> = None;
    let mut data_key_env: Option<String> = None;
    let mut data_cipher: Option<String> = None;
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
            "--auth-token" => {
                i += 1;
                token = Some(args.get(i).ok_or("missing --auth-token value")?.clone());
            }
            "--auth-token-file" => {
                i += 1;
                token_file = Some(PathBuf::from(
                    args.get(i).ok_or("missing --auth-token-file value")?,
                ));
            }
            "--auth-token-env" => {
                i += 1;
                token_env = Some(args.get(i).ok_or("missing --auth-token-env value")?.clone());
            }
            "--tls-cert" => {
                i += 1;
                tls_cert = Some(PathBuf::from(args.get(i).ok_or("missing --tls-cert value")?));
            }
            "--tls-key" => {
                i += 1;
                tls_key = Some(PathBuf::from(args.get(i).ok_or("missing --tls-key value")?));
            }
            "--data-key-file" => {
                i += 1;
                data_key_file = Some(PathBuf::from(
                    args.get(i).ok_or("missing --data-key-file value")?,
                ));
            }
            "--data-key-env" => {
                i += 1;
                data_key_env = Some(args.get(i).ok_or("missing --data-key-env value")?.clone());
            }
            "--data-cipher" => {
                i += 1;
                data_cipher = Some(args.get(i).ok_or("missing --data-cipher value")?.clone());
            }
            "--help" | "-h" => {
                println!(
                    "axion-sync-server [--addr <host:port>] [--data-dir <path>] [--static-root <path>]\n\
                     \x20 [--auth-token <token>|--auth-token-file <path>|--auth-token-env <var>]\n\
                     \x20 [--tls-cert <pem> --tls-key <pem>] [--data-key-file <path>|--data-key-env <var>]\n\
                     \x20 [--data-cipher xchacha20-poly1305|aes-256-gcm]\n\
                     defaults: addr=127.0.0.1:8787 data-dir=./axion_sync_data static-root=."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    config.auth_token = load_token(token, token_file, token_env)?;
    config.tls = match (tls_cert, tls_key) {
        (None, None) => None,
        (Some(cert), Some(key)) => Some(
            SyncTls::from_files(&cert, &key)
                .map_err(|e| format!("invalid sync TLS configuration: {e}"))?,
        ),
        _ => return Err("--tls-cert and --tls-key must be provided together".into()),
    };
    config.data_key = load_data_key(data_key_file.as_deref(), data_key_env.as_deref())?;
    if let Some(cipher) = data_cipher {
        config.data_algorithm =
            CryptoAlgorithm::parse(&cipher).map_err(|e| format!("invalid --data-cipher: {e}"))?;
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
    let scheme = if config.tls.is_some() { "https" } else { "http" };
    println!(
        "Axion sync server listening on {scheme}://{}/examples/sync-notes/ (data: {}, static: {}{}{})",
        server.local_addr(),
        config.data_dir.display(),
        config.static_root.display(),
        if config.auth_token.is_some() { ", auth=bearer" } else { "" },
        if config.tls.is_some() { ", tls=rustls" } else { "" },
    );
    loop {
        thread::park();
    }
}
