use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use axion_dr_agent::{
    parse_hex_key, promote, token_from_env, token_from_file, BackupKeys, PrimaryConfig,
    PrimaryServer, PrimaryTlsConfig, PromoteConfig, Standby, StandbyConfig, StandbyTlsConfig,
};

const USAGE: &str = "\
Usage: axion-dr-agent <command> [options]

Commands:
  primary --repo <dir> --listen <host:port>
          (--token <secret> | --token-file <path> | --token-env <var>)
          [--max-clients <n>] [--io-timeout-secs <n>] [--max-manifest-bytes <n>]
          [--tls-cert <pem> --tls-key <pem> [--tls-ca <client-ca-pem>]]
          [--fence-file <path>] [--lease-file <path>]
      Serve a backup repository over authenticated framed TCP (PLAIN or TLS/mTLS).
      Prefer --token-file (mode 0600) or --token-env; --token exposes secrets in argv.
      --tls-ca enables required client certificate (mTLS). --fence-file defaults to
      <repo>/.axion-fence; --lease-file is held exclusively while serving.

  standby --primary <host:port> --repo <dir> --state <file>
          (--token <secret> | --token-file <path> | --token-env <var>)
          [--interval-secs <n>] [--once]
          [--key <hex64> | --key-file <path> | --key-env <var>]
          [--connect-timeout-secs <n>] [--io-timeout-secs <n>]
          [--tls-ca <pem> [--tls-server-name <name>]
           [--tls-client-cert <pem> --tls-client-key <pem>] | --tls-insecure]
          [--fence-file <path>] [--lease-file <path>]
          [--auto-promote [--auto-promote-failures <n>]]
      Poll primary and replicate missing manifests/blobs into a local repo.
      Without --once, retries/reconnects with exponential backoff forever.
      --tls-insecure is a test-only hook that disables certificate verification.
      --auto-promote requires --lease-file; after N failures it takes the free lease,
      increments the durable epoch and refuses old-primary replication.

  promote --repo <dir> --data-dir <dir> --prefix <axion>
          [--backup-id <id>]
          [--key <hex64> | --key-file <path> | --key-env <var>]
          [--data-key-file <path> | --data-key-env <var>]
      Verify a standby repository and restore the latest or selected backup
      offline into a new empty data directory (uses the .axion.lock guard).
      Also increments the durable promotion epoch/fence marker in the repository.

  -h, --help    Show this help
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help") {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let result = match args[0].as_str() {
        "primary" => run_primary(&args[1..]),
        "standby" => run_standby(&args[1..]),
        "promote" => run_promote(&args[1..]),
        other => Err(format!("unknown command: {other}")),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("axion-dr-agent: {err}");
            ExitCode::from(1)
        }
    }
}

fn next_value(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("{flag} requires a value"))
}

#[derive(Default)]
struct KeyFlags {
    raw: Option<String>,
    file: Option<String>,
    env: Option<String>,
}

impl KeyFlags {
    fn resolve(&self) -> Result<BackupKeys, String> {
        BackupKeys::from_sources(
            self.raw.as_deref(),
            self.file.as_ref().map(PathBuf::from).as_deref(),
            self.env.as_deref(),
        )
    }
}

#[derive(Default)]
struct TokenFlags {
    raw: Option<String>,
    file: Option<String>,
    env: Option<String>,
}

impl TokenFlags {
    fn resolve(&self, command: &str) -> Result<String, String> {
        let count = usize::from(self.raw.is_some())
            + usize::from(self.file.is_some())
            + usize::from(self.env.is_some());
        if count > 1 {
            return Err("specify only one of --token, --token-file, or --token-env".to_string());
        }
        if let Some(raw) = &self.raw {
            eprintln!(
                "warning: --token on the command line is visible in process listings; prefer --token-file or --token-env"
            );
            if raw.is_empty() {
                return Err("--token must not be empty".to_string());
            }
            return Ok(raw.clone());
        }
        if let Some(path) = &self.file {
            return token_from_file(PathBuf::from(path).as_path())
                .map_err(|e| format!("--token-file: {e}"));
        }
        if let Some(var) = &self.env {
            return token_from_env(var).map_err(|e| format!("--token-env: {e}"));
        }
        Err(format!(
            "{command} requires --token, --token-file, or --token-env"
        ))
    }
}

#[derive(Default)]
struct PrimaryTlsFlags {
    cert: Option<String>,
    key: Option<String>,
    ca: Option<String>,
}

impl PrimaryTlsFlags {
    fn resolve(&self) -> Result<Option<PrimaryTlsConfig>, String> {
        if self.cert.is_none() && self.key.is_none() && self.ca.is_none() {
            return Ok(None);
        }
        let cert = self
            .cert
            .clone()
            .ok_or_else(|| "--tls-cert is required with primary TLS options".to_string())?;
        let key = self
            .key
            .clone()
            .ok_or_else(|| "--tls-key is required with primary TLS options".to_string())?;
        Ok(Some(PrimaryTlsConfig {
            cert_file: PathBuf::from(cert),
            key_file: PathBuf::from(key),
            client_ca_file: self.ca.as_ref().map(PathBuf::from),
        }))
    }
}

#[derive(Default)]
struct StandbyTlsFlags {
    ca: Option<String>,
    server_name: Option<String>,
    client_cert: Option<String>,
    client_key: Option<String>,
    insecure: bool,
}

impl StandbyTlsFlags {
    fn is_set(&self) -> bool {
        self.ca.is_some()
            || self.server_name.is_some()
            || self.client_cert.is_some()
            || self.client_key.is_some()
            || self.insecure
    }

    fn resolve(&self) -> Result<Option<StandbyTlsConfig>, String> {
        if !self.is_set() {
            return Ok(None);
        }
        if self.client_cert.is_some() != self.client_key.is_some() {
            return Err(
                "--tls-client-cert and --tls-client-key must be provided together".to_string(),
            );
        }
        if !self.insecure && self.ca.is_none() {
            return Err(
                "standby TLS requires --tls-ca (or explicit --tls-insecure test hook)".to_string(),
            );
        }
        if self.insecure {
            eprintln!("warning: --tls-insecure disables TLS certificate verification (test only)");
        }
        Ok(Some(StandbyTlsConfig {
            ca_file: self.ca.as_ref().map(PathBuf::from),
            server_name: self.server_name.clone(),
            client_cert_file: self.client_cert.as_ref().map(PathBuf::from),
            client_key_file: self.client_key.as_ref().map(PathBuf::from),
            insecure: self.insecure,
        }))
    }
}

#[derive(Default)]
struct DataKeyFlags {
    file: Option<String>,
    env: Option<String>,
}

impl DataKeyFlags {
    fn resolve(&self) -> Result<Option<[u8; 32]>, String> {
        match (&self.file, &self.env) {
            (Some(_), Some(_)) => {
                Err("specify only one of --data-key-file or --data-key-env".to_string())
            }
            (Some(path), None) => {
                let raw = std::fs::read_to_string(path)
                    .map_err(|e| format!("failed to read --data-key-file {path}: {e}"))?;
                parse_hex_key(&raw)
                    .map(Some)
                    .map_err(|e| format!("--data-key-file {path}: {e}"))
            }
            (None, Some(var)) => {
                let raw = std::env::var(var).map_err(|_| {
                    format!("environment variable {var} for --data-key-env is not set")
                })?;
                parse_hex_key(&raw)
                    .map(Some)
                    .map_err(|e| format!("environment variable {var}: {e}"))
            }
            (None, None) => Ok(None),
        }
    }
}

fn required(value: Option<String>, flag: &str, command: &str) -> Result<String, String> {
    value.ok_or_else(|| format!("{command} requires {flag}"))
}

fn parse_u64(value: &str, flag: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|_| format!("{flag} must be a non-negative integer"))
}

fn parse_secs(value: &str, flag: &str) -> Result<Duration, String> {
    let secs = parse_u64(value, flag)?;
    if secs == 0 {
        return Err(format!("{flag} must be >= 1"));
    }
    Ok(Duration::from_secs(secs))
}

fn run_primary(args: &[String]) -> Result<(), String> {
    let mut repo = None;
    let mut listen = None;
    let mut token = TokenFlags::default();
    let mut max_clients = 16usize;
    let mut io_timeout = Duration::from_secs(30);
    let mut max_manifest_bytes = axion_dr_agent::MAX_MANIFEST_BYTES;
    let mut tls = PrimaryTlsFlags::default();
    let mut fence_file = None;
    let mut lease_file = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => repo = Some(next_value(args, &mut i, "--repo")?),
            "--listen" => listen = Some(next_value(args, &mut i, "--listen")?),
            "--token" => token.raw = Some(next_value(args, &mut i, "--token")?),
            "--token-file" => token.file = Some(next_value(args, &mut i, "--token-file")?),
            "--token-env" => token.env = Some(next_value(args, &mut i, "--token-env")?),
            "--tls-cert" => tls.cert = Some(next_value(args, &mut i, "--tls-cert")?),
            "--tls-key" => tls.key = Some(next_value(args, &mut i, "--tls-key")?),
            "--tls-ca" => tls.ca = Some(next_value(args, &mut i, "--tls-ca")?),
            "--fence-file" => fence_file = Some(next_value(args, &mut i, "--fence-file")?),
            "--lease-file" => lease_file = Some(next_value(args, &mut i, "--lease-file")?),
            "--max-clients" => {
                let v = next_value(args, &mut i, "--max-clients")?;
                max_clients = v
                    .parse::<usize>()
                    .map_err(|_| "--max-clients must be a positive integer".to_string())?;
            }
            "--io-timeout-secs" => {
                let v = next_value(args, &mut i, "--io-timeout-secs")?;
                io_timeout = parse_secs(&v, "--io-timeout-secs")?;
            }
            "--max-manifest-bytes" => {
                let v = next_value(args, &mut i, "--max-manifest-bytes")?;
                max_manifest_bytes = parse_u64(&v, "--max-manifest-bytes")?;
            }
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(());
            }
            other => return Err(format!("unknown primary argument: {other}")),
        }
        i += 1;
    }
    let token = token.resolve("primary")?;
    let mut config = PrimaryConfig::new(
        required(repo, "--repo", "primary")?,
        required(listen, "--listen", "primary")?,
        token,
    );
    config.max_clients = max_clients;
    config.io_timeout = io_timeout;
    config.max_manifest_bytes = max_manifest_bytes;
    config.tls = tls.resolve()?;
    config.fence_file = fence_file.map(PathBuf::from);
    config.lease_file = lease_file.map(PathBuf::from);
    let server = PrimaryServer::start(config).map_err(|e| e.to_string())?;
    println!(
        "axion-dr-agent primary listening on {} (epoch {})",
        server.local_addr(),
        server.epoch()
    );
    loop {
        std::thread::sleep(Duration::from_secs(3600));
    }
}

fn run_standby(args: &[String]) -> Result<(), String> {
    let mut primary = None;
    let mut token = TokenFlags::default();
    let mut repo = None;
    let mut state = None;
    let mut interval = Duration::from_secs(30);
    let mut once = false;
    let mut keys = KeyFlags::default();
    let mut connect_timeout = Duration::from_secs(10);
    let mut io_timeout = Duration::from_secs(30);
    let mut tls = StandbyTlsFlags::default();
    let mut fence_file = None;
    let mut lease_file = None;
    let mut auto_promote = false;
    let mut auto_promote_failures = 3u32;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--primary" => primary = Some(next_value(args, &mut i, "--primary")?),
            "--token" => token.raw = Some(next_value(args, &mut i, "--token")?),
            "--token-file" => token.file = Some(next_value(args, &mut i, "--token-file")?),
            "--token-env" => token.env = Some(next_value(args, &mut i, "--token-env")?),
            "--repo" => repo = Some(next_value(args, &mut i, "--repo")?),
            "--state" => state = Some(next_value(args, &mut i, "--state")?),
            "--interval-secs" => {
                let v = next_value(args, &mut i, "--interval-secs")?;
                interval = parse_secs(&v, "--interval-secs")?;
            }
            "--once" => once = true,
            "--key" => keys.raw = Some(next_value(args, &mut i, "--key")?),
            "--key-file" => keys.file = Some(next_value(args, &mut i, "--key-file")?),
            "--key-env" => keys.env = Some(next_value(args, &mut i, "--key-env")?),
            "--connect-timeout-secs" => {
                let v = next_value(args, &mut i, "--connect-timeout-secs")?;
                connect_timeout = parse_secs(&v, "--connect-timeout-secs")?;
            }
            "--io-timeout-secs" => {
                let v = next_value(args, &mut i, "--io-timeout-secs")?;
                io_timeout = parse_secs(&v, "--io-timeout-secs")?;
            }
            "--tls-ca" => tls.ca = Some(next_value(args, &mut i, "--tls-ca")?),
            "--tls-server-name" => {
                tls.server_name = Some(next_value(args, &mut i, "--tls-server-name")?)
            }
            "--tls-client-cert" => {
                tls.client_cert = Some(next_value(args, &mut i, "--tls-client-cert")?)
            }
            "--tls-client-key" => {
                tls.client_key = Some(next_value(args, &mut i, "--tls-client-key")?)
            }
            "--tls-insecure" => tls.insecure = true,
            "--fence-file" => fence_file = Some(next_value(args, &mut i, "--fence-file")?),
            "--lease-file" => lease_file = Some(next_value(args, &mut i, "--lease-file")?),
            "--auto-promote" => auto_promote = true,
            "--auto-promote-failures" => {
                let v = next_value(args, &mut i, "--auto-promote-failures")?;
                auto_promote_failures = v
                    .parse::<u32>()
                    .map_err(|_| "--auto-promote-failures must be >= 1".to_string())?;
            }
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(());
            }
            other => return Err(format!("unknown standby argument: {other}")),
        }
        i += 1;
    }
    let token = token.resolve("standby")?;
    let mut config = StandbyConfig::new(
        required(primary, "--primary", "standby")?,
        token,
        required(repo, "--repo", "standby")?,
        required(state, "--state", "standby")?,
    );
    config.interval = interval;
    config.keys = keys.resolve()?;
    config.connect_timeout = connect_timeout;
    config.io_timeout = io_timeout;
    config.tls = tls.resolve()?;
    config.fence_file = fence_file.map(PathBuf::from);
    config.lease_file = lease_file.map(PathBuf::from);
    config.auto_promote = auto_promote;
    config.auto_promote_after_failures = auto_promote_failures;
    let standby = Standby::new(config);
    if once {
        let report = standby
            .sync_once()
            .map_err(|e| format!("standby sync failed: {e}"))?;
        println!(
            "sync ok: manifests_seen={} transferred={} blobs_fetched={} skipped_valid={} bytes_fetched={} last_backup_id={} verified={:?} resumed_pending={}",
            report.manifests_seen,
            report.manifests_transferred,
            report.blobs_fetched,
            report.blobs_skipped_valid,
            report.bytes_fetched,
            report.last_backup_id,
            report.latest_verified,
            report.resumed_pending
        );
        Ok(())
    } else {
        standby.run_forever();
    }
}

fn run_promote(args: &[String]) -> Result<(), String> {
    let mut repo = None;
    let mut data_dir = None;
    let mut prefix = "axion".to_string();
    let mut backup_id = None;
    let mut keys = KeyFlags::default();
    let mut data_key = DataKeyFlags::default();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo" => repo = Some(next_value(args, &mut i, "--repo")?),
            "--data-dir" => data_dir = Some(next_value(args, &mut i, "--data-dir")?),
            "--prefix" => prefix = next_value(args, &mut i, "--prefix")?,
            "--backup-id" => {
                let v = next_value(args, &mut i, "--backup-id")?;
                backup_id = Some(parse_u64(&v, "--backup-id")?);
            }
            "--key" => keys.raw = Some(next_value(args, &mut i, "--key")?),
            "--key-file" => keys.file = Some(next_value(args, &mut i, "--key-file")?),
            "--key-env" => keys.env = Some(next_value(args, &mut i, "--key-env")?),
            "--data-key-file" => data_key.file = Some(next_value(args, &mut i, "--data-key-file")?),
            "--data-key-env" => data_key.env = Some(next_value(args, &mut i, "--data-key-env")?),
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(());
            }
            other => return Err(format!("unknown promote argument: {other}")),
        }
        i += 1;
    }
    if prefix.is_empty() {
        return Err("--prefix must not be empty".to_string());
    }
    let config = PromoteConfig {
        repo_dir: PathBuf::from(required(repo, "--repo", "promote")?),
        data_dir: PathBuf::from(required(data_dir, "--data-dir", "promote")?),
        prefix,
        backup_id,
        keys: keys.resolve()?,
        data_key: data_key.resolve()?,
    };
    let report = promote(&config).map_err(|e| format!("promote failed: {e}"))?;
    println!(
        "Promoted backup {} to prefix \"{}\" at LSN {} ({} files, {} bytes) at epoch {}; validated tables: {}",
        report.restore.backup_id,
        report.restore.target_prefix,
        report.restore.restored_lsn,
        report.restore.files_written,
        report.restore.bytes_written,
        report.epoch,
        if report.tables.is_empty() {
            "<none>".to_string()
        } else {
            report.tables.join(", ")
        }
    );
    Ok(())
}
