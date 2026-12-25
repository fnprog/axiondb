//! Tiny HTTP sync authority server binary.
//!
//! The reusable server lives in the `axion_sync_server` library crate; this
//! binary only parses flags and runs until the process is terminated.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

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

#[derive(Clone)]
struct TlsFiles {
    cert: PathBuf,
    key: PathBuf,
    ca: Option<PathBuf>,
    require: bool,
}

impl TlsFiles {
    fn load(&self) -> Result<SyncTls, String> {
        SyncTls::from_files_with_client_auth(&self.cert, &self.key, self.ca.as_deref(), self.require)
            .map_err(|e| format!("invalid sync TLS configuration: {e}"))
    }
}

fn parse_args() -> Result<(SyncServerConfig, Option<TlsFiles>), String> {
    let mut config = SyncServerConfig::default();
    let mut token: Option<String> = None;
    let mut token_file: Option<PathBuf> = None;
    let mut token_env: Option<String> = None;
    let mut tls_cert: Option<PathBuf> = None;
    let mut tls_key: Option<PathBuf> = None;
    let mut tls_ca: Option<PathBuf> = None;
    let mut tls_require = false;
    let mut auth_max_failures: Option<u64> = None;
    let mut auth_failure_window_secs: Option<u64> = None;
    let mut auth_lockout_secs: Option<u64> = None;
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
            "--tls-ca" => {
                i += 1;
                tls_ca = Some(PathBuf::from(args.get(i).ok_or("missing --tls-ca value")?));
            }
            "--tls-require" => tls_require = true,
            "--auth-max-failures" => {
                i += 1;
                auth_max_failures = Some(
                    args.get(i)
                        .ok_or("missing --auth-max-failures value")?
                        .parse()
                        .map_err(|_| "invalid --auth-max-failures value".to_string())?,
                );
            }
            "--auth-failure-window-secs" => {
                i += 1;
                auth_failure_window_secs = Some(
                    args.get(i)
                        .ok_or("missing --auth-failure-window-secs value")?
                        .parse()
                        .map_err(|_| "invalid --auth-failure-window-secs value".to_string())?,
                );
            }
            "--auth-lockout-secs" => {
                i += 1;
                auth_lockout_secs = Some(
                    args.get(i)
                        .ok_or("missing --auth-lockout-secs value")?
                        .parse()
                        .map_err(|_| "invalid --auth-lockout-secs value".to_string())?,
                );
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
                     \x20 [--tls-cert <pem> --tls-key <pem> [--tls-ca <pem> --tls-require]]\n\
                     \x20 [--auth-max-failures <n>] [--auth-failure-window-secs <n>] [--auth-lockout-secs <n>]\n\
                     \x20 [--data-key-file <path>|--data-key-env <var>] [--data-cipher xchacha20-poly1305|aes-256-gcm]\n\
                     defaults: addr=127.0.0.1:8787 data-dir=./axion_sync_data static-root=."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    config.auth_token = load_token(token, token_file, token_env)?;
    if (tls_ca.is_some() || tls_require) && (tls_cert.is_none() || tls_key.is_none()) {
        return Err("--tls-ca/--tls-require require --tls-cert and --tls-key".into());
    }
    if tls_require && tls_ca.is_none() {
        return Err("--tls-require requires --tls-ca".into());
    }
    let tls_files = match (tls_cert, tls_key) {
        (None, None) => None,
        (Some(cert), Some(key)) => Some(TlsFiles {
            cert,
            key,
            ca: tls_ca,
            require: tls_require,
        }),
        _ => return Err("--tls-cert and --tls-key must be provided together".into()),
    };
    config.tls = match &tls_files {
        Some(files) => Some(files.load()?),
        None => None,
    };
    config.auth_max_failures = auth_max_failures.unwrap_or(10) as usize;
    config.auth_failure_window_secs = auth_failure_window_secs.unwrap_or(300);
    config.auth_lockout_secs = auth_lockout_secs.unwrap_or(30);
    if config.auth_max_failures > 0
        && (config.auth_failure_window_secs == 0 || config.auth_lockout_secs == 0)
    {
        return Err("--auth-failure-window-secs and --auth-lockout-secs must be > 0".into());
    }
    config.data_key = load_data_key(data_key_file.as_deref(), data_key_env.as_deref())?;
    if let Some(cipher) = data_cipher {
        config.data_algorithm =
            CryptoAlgorithm::parse(&cipher).map_err(|e| format!("invalid --data-cipher: {e}"))?;
    }
    Ok((config, tls_files))
}

#[cfg(unix)]
mod reload_signal {
    use super::*;
    use std::ffi::c_void;
    use std::sync::atomic::AtomicPtr;

    static SLOT: AtomicPtr<AtomicBool> = AtomicPtr::new(std::ptr::null_mut());

    extern "C" {
        fn signal(signum: i32, handler: *mut c_void) -> *mut c_void;
    }

    extern "C" fn handle(_signum: i32) {
        let ptr = SLOT.load(Ordering::SeqCst);
        if !ptr.is_null() {
            unsafe {
                (*ptr).store(true, Ordering::SeqCst);
            }
        }
    }

    pub fn install(flag: Arc<AtomicBool>) {
        const SIGHUP: i32 = 1;
        let raw = Arc::into_raw(flag) as *mut AtomicBool;
        let old = SLOT.swap(raw, Ordering::SeqCst);
        if !old.is_null() {
            unsafe {
                drop(Arc::from_raw(old as *const AtomicBool));
            }
        }
        unsafe {
            signal(SIGHUP, handle as *const () as *mut c_void);
        }
    }
}

#[cfg(not(unix))]
mod reload_signal {
    use super::*;
    pub fn install(_flag: Arc<AtomicBool>) {}
}

fn main() {
    let (config, tls_files) = match parse_args() {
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
    let reload_flag = Arc::new(AtomicBool::new(false));
    reload_signal::install(Arc::clone(&reload_flag));
    loop {
        if reload_flag.swap(false, Ordering::SeqCst) {
            if let Some(files) = &tls_files {
                match files.load() {
                    Ok(tls) => match server.reload_tls(Some(tls)) {
                        Ok(()) => eprintln!("axion-sync-server: reloaded TLS configuration"),
                        Err(err) => eprintln!(
                            "axion-sync-server: TLS reload failed: {err}; keeping previous configuration"
                        ),
                    },
                    Err(err) => eprintln!(
                        "axion-sync-server: TLS reload failed: {err}; keeping previous configuration"
                    ),
                }
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
}
