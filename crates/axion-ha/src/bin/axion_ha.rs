//! Small std-only HA inspection CLI: `axion-ha status` and `axion-ha state`.

use std::path::PathBuf;
use std::time::Duration;

use axion_crypto::CryptoAlgorithm;
use axion_ha::{query_status_tls, state, HaEncryption, HaError, HaTlsConfig};

fn usage() {
    eprintln!(
        "axion-ha (synchronous HA inspection)\n\
         \n\
         USAGE:\n\
         \taxion-ha status --addr <host:port> [--token <t> | --token-file <path> | --token-env <var>] [--timeout-ms <ms>]\n\
         \t                 [--tls-ca <pem> [--tls-client-cert <pem> --tls-client-key <pem>] [--tls-server-name <name>]]\n\
         \taxion-ha state --data-dir <path> [--data-key-file <path> | --data-key-env <var>]\n\
         \t              [--ha-key-file <path> | --ha-key-env <var>]\n\
         \n\
         `status` queries a running node's HA listener and prints role/epoch/fencing/index/LSN/log/compaction fields.\n\
         `state` decodes the durable .axion-ha-state file in a data directory offline (encrypted HA files\nrequire --data-key-*/--ha-key-* with the node's at-rest key).\n\
         TLS is enabled when --tls-* flags are supplied (certificate verification, no plaintext fallback);\n\
         Primary/standby serving is configured through `axion serve --ha-*` flags (see `axion --help` and docs/ha.md)."
    );
}

fn require(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn run_status(args: &[String]) -> Result<(), HaError> {
    let mut addr = None;
    let mut timeout_ms = 2_000u64;
    let mut token = None;
    let mut token_file = None;
    let mut token_env = None;
    let mut tls = HaTlsConfig::default();
    let mut tls_cert = None;
    let mut tls_key = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                addr = Some(require(args, &mut i, "--addr").map_err(HaError::InvalidArgument)?)
            }
            "--timeout-ms" => {
                let raw =
                    require(args, &mut i, "--timeout-ms").map_err(HaError::InvalidArgument)?;
                timeout_ms = raw
                    .parse::<u64>()
                    .map_err(|_| HaError::InvalidArgument(format!("bad timeout {raw}")))?;
            }
            "--token" => token = Some(require(args, &mut i, "--token").map_err(HaError::InvalidArgument)?),
            "--token-file" => {
                token_file = Some(require(args, &mut i, "--token-file").map_err(HaError::InvalidArgument)?)
            }
            "--token-env" => {
                token_env = Some(require(args, &mut i, "--token-env").map_err(HaError::InvalidArgument)?)
            }
            "--tls-cert" => {
                tls_cert = Some(PathBuf::from(
                    require(args, &mut i, "--tls-cert").map_err(HaError::InvalidArgument)?,
                ))
            }
            "--tls-key" => {
                tls_key = Some(PathBuf::from(
                    require(args, &mut i, "--tls-key").map_err(HaError::InvalidArgument)?,
                ))
            }
            "--tls-ca" => {
                tls.ca = Some(PathBuf::from(
                    require(args, &mut i, "--tls-ca").map_err(HaError::InvalidArgument)?,
                ))
            }
            "--tls-require" => tls.require = true,
            "--tls-client-cert" => {
                tls.client_cert = Some(PathBuf::from(
                    require(args, &mut i, "--tls-client-cert").map_err(HaError::InvalidArgument)?,
                ))
            }
            "--tls-client-key" => {
                tls.client_key = Some(PathBuf::from(
                    require(args, &mut i, "--tls-client-key").map_err(HaError::InvalidArgument)?,
                ))
            }
            "--tls-server-name" => {
                tls.server_name = Some(
                    require(args, &mut i, "--tls-server-name").map_err(HaError::InvalidArgument)?,
                )
            }
            "-h" | "--help" => {
                usage();
                return Ok(());
            }
            other => {
                return Err(HaError::InvalidArgument(format!(
                    "unknown argument: {other}"
                )))
            }
        }
        i += 1;
    }
    let addr = addr.ok_or_else(|| HaError::InvalidArgument("--addr is required".to_string()))?;
    let sources = usize::from(token.is_some())
        + usize::from(token_file.is_some())
        + usize::from(token_env.is_some());
    if sources > 1 {
        return Err(HaError::InvalidArgument(
            "specify at most one token source".to_string(),
        ));
    }
    let token = if let Some(t) = token {
        t
    } else if let Some(path) = token_file {
        std::fs::read_to_string(&path)
            .map(|s| s.trim_end_matches(['\r', '\n']).to_string())
            .map_err(|e| HaError::Io(format!("read token file {path}: {e}")))?
    } else if let Some(var) = token_env {
        std::env::var(&var)
            .map_err(|_| HaError::Io(format!("environment variable {var} is not set")))?
    } else {
        String::new()
    };
    tls.cert = tls_cert;
    tls.key = tls_key;
    let tls = match tls.build() {
        Ok(Some(t)) => Some(t),
        Err(_err) if tls.cert.is_none() && tls.key.is_none() && tls.ca.is_some() => {
            tls.build_client_only()?.ok_or_else(|| {
                HaError::InvalidArgument("invalid HA TLS configuration".to_string())
            })?
            .into()
        }
        Ok(None) => None,
        Err(err) => return Err(err),
    };
    let status = query_status_tls(
        &addr,
        &token,
        Duration::from_millis(timeout_ms.max(1)),
        tls.as_ref(),
    )?;
    println!(
        "node_id={} role={} epoch={} fenced={} fenced_reason={:?} force_single={} base_index={} base_lsn={} last_index={} last_log_epoch={} local_lsn={} applied_index={} applied_lsn={} log_entries={} log_bytes={} compactions={} snapshot_index={} snapshot_lsn={} read_only={} auto_election={} lease_valid={} lease_epoch={} lease_expires_in_ms={} primary_last_index={} primary_last_lsn={} primary_contact_age_ms={:?} lag_entries={} elections_started={} failovers={} last_error={:?}",
        status.node_id,
        status.role_str(),
        status.epoch,
        status.fenced,
        status.fenced_reason,
        status.force_single,
        status.base_index,
        status.base_lsn,
        status.last_index,
        status.last_log_epoch,
        status.local_lsn,
        status.applied_index,
        status.applied_lsn,
        status.log_entries,
        status.log_bytes,
        status.compactions,
        status.snapshot_index,
        status.snapshot_lsn,
        status.read_only,
        status.auto_election,
        status.lease_valid,
        status.lease_epoch,
        status.lease_expires_in_ms,
        status.primary_last_index,
        status.primary_last_lsn,
        status.primary_contact_age_ms,
        status.lag_entries,
        status.elections_started,
        status.failovers,
        status.last_error
    );
    Ok(())
}

fn parse_key_hex(raw: &str, source: &str) -> Result<[u8; 32], HaError> {
    let raw = raw.trim();
    if raw.len() != 64 {
        return Err(HaError::InvalidArgument(format!(
            "{source}: key must be exactly 64 hex characters"
        )));
    }
    if !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(HaError::InvalidArgument(format!(
            "{source}: key contains non-hex characters"
        )));
    }
    let mut key = [0u8; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[i * 2..i * 2 + 2], 16)
            .map_err(|_| HaError::InvalidArgument(format!("{source}: invalid hex key")))?;
    }
    Ok(key)
}

fn load_key(
    file: Option<&PathBuf>,
    env: Option<&String>,
    file_flag: &str,
    env_flag: &str,
) -> Result<Option<[u8; 32]>, HaError> {
    match (file, env) {
        (Some(_), Some(_)) => Err(HaError::InvalidArgument(format!(
            "specify only one of {file_flag} or {env_flag}"
        ))),
        (Some(path), None) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let meta = std::fs::metadata(path)
                    .map_err(|e| HaError::Io(format!("stat {file_flag} {}: {e}", path.display())))?;
                if !meta.is_file() {
                    return Err(HaError::InvalidArgument(format!(
                        "{file_flag} {} is not a regular file",
                        path.display()
                    )));
                }
                let mode = meta.permissions().mode();
                if mode & 0o077 != 0 {
                    return Err(HaError::InvalidArgument(format!(
                        "{file_flag} {} has permissions {mode:04o}; run chmod 600",
                        path.display()
                    )));
                }
            }
            let raw = std::fs::read_to_string(path)
                .map_err(|e| HaError::Io(format!("read {file_flag} {}: {e}", path.display())))?;
            parse_key_hex(&raw, &format!("{file_flag} {}", path.display())).map(Some)
        }
        (None, Some(var)) => {
            if var.is_empty() {
                return Err(HaError::InvalidArgument(format!(
                    "{env_flag} must not be empty"
                )));
            }
            let raw = std::env::var(var)
                .map_err(|_| HaError::Io(format!("environment variable {var} is not set")))?;
            parse_key_hex(&raw, &format!("environment variable {var}")).map(Some)
        }
        (None, None) => Ok(None),
    }
}

fn run_state(args: &[String]) -> Result<(), HaError> {
    let mut data_dir: Option<PathBuf> = None;
    let mut data_key_file: Option<PathBuf> = None;
    let mut data_key_env: Option<String> = None;
    let mut ha_key_file: Option<PathBuf> = None;
    let mut ha_key_env: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                data_dir = Some(PathBuf::from(
                    require(args, &mut i, "--data-dir").map_err(HaError::InvalidArgument)?,
                ));
            }
            "--data-key-file" => {
                data_key_file = Some(PathBuf::from(
                    require(args, &mut i, "--data-key-file")
                        .map_err(HaError::InvalidArgument)?,
                ));
            }
            "--data-key-env" => {
                data_key_env = Some(
                    require(args, &mut i, "--data-key-env")
                        .map_err(HaError::InvalidArgument)?,
                );
            }
            "--ha-key-file" => {
                ha_key_file = Some(PathBuf::from(
                    require(args, &mut i, "--ha-key-file").map_err(HaError::InvalidArgument)?,
                ));
            }
            "--ha-key-env" => {
                ha_key_env = Some(
                    require(args, &mut i, "--ha-key-env").map_err(HaError::InvalidArgument)?,
                );
            }
            "-h" | "--help" => {
                usage();
                return Ok(());
            }
            other => {
                return Err(HaError::InvalidArgument(format!(
                    "unknown argument: {other}"
                )))
            }
        }
        i += 1;
    }
    let data_dir =
        data_dir.ok_or_else(|| HaError::InvalidArgument("--data-dir is required".to_string()))?;
    let data_key = load_key(
        data_key_file.as_ref(),
        data_key_env.as_ref(),
        "--data-key-file",
        "--data-key-env",
    )?;
    let ha_key = load_key(
        ha_key_file.as_ref(),
        ha_key_env.as_ref(),
        "--ha-key-file",
        "--ha-key-env",
    )?;
    let encryption = ha_key
        .or(data_key)
        .map(|key| HaEncryption::new(key, CryptoAlgorithm::XChaCha20Poly1305));
    let st = state::load_state_with_encryption(&data_dir, encryption.as_ref())?
        .ok_or_else(|| HaError::Corrupt(format!("no HA state in {}", data_dir.display())))?;
    println!(
        "node_id={} role={} epoch={} voted_for={:?} fenced_primary={} force_single={} base_index={} base_lsn={} base_log_epoch={} last_index={} last_log_epoch={} local_lsn={} compactions={} lease_epoch={} lease_expires_at_ms={} snapshot={:?} pending={:?}",
        st.node_id,
        if st.role == state::ROLE_PRIMARY { "primary" } else if st.role == state::ROLE_STANDBY { "standby" } else { "unknown" },
        st.epoch,
        st.voted_for,
        st.fenced_primary,
        st.force_single,
        st.base_index,
        st.base_lsn,
        st.base_log_epoch,
        st.last_index,
        st.last_log_epoch,
        st.local_lsn,
        st.compactions,
        st.lease_epoch,
        st.lease_expires_at_ms,
        st.snapshot,
        st.pending
    );
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help") {
        usage();
        return;
    }
    let result = match args[0].as_str() {
        "status" => run_status(&args[1..]),
        "state" => run_state(&args[1..]),
        other => Err(HaError::InvalidArgument(format!(
            "unknown subcommand {other:?} (expected status or state)"
        ))),
    };
    if let Err(err) = result {
        eprintln!("axion-ha: {err}");
        std::process::exit(1);
    }
}
