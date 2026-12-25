//! Small std-only HA inspection CLI: `axion-ha status` and `axion-ha state`.

use std::path::PathBuf;
use std::time::Duration;

use axion_ha::{query_status, state, HaError};

fn usage() {
    eprintln!(
        "axion-ha (synchronous HA inspection)\n\
         \n\
         USAGE:\n\
         \taxion-ha status --addr <host:port> [--token <t> | --token-file <path> | --token-env <var>] [--timeout-ms <ms>]\n\
         \taxion-ha state --data-dir <path>\n\
         \n\
         `status` queries a running node's HA listener and prints role/epoch/fencing/index/LSN fields.\n\
         `state` decodes the durable .axion-ha-state file in a data directory offline.\n\
         Primary/standby serving is configured through `axion serve --ha-*` flags (see `axion --help` and docs/ha.md)."
    );
}

fn require(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn token_from_args(args: &[String]) -> Result<String, String> {
    let mut token = None;
    let mut token_file = None;
    let mut token_env = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--token" => token = Some(require(args, &mut i, "--token")?),
            "--token-file" => token_file = Some(require(args, &mut i, "--token-file")?),
            "--token-env" => token_env = Some(require(args, &mut i, "--token-env")?),
            "--addr" | "--timeout-ms" | "--data-dir" => {
                let flag = args[i].clone();
                let _ = require(args, &mut i, &flag)?;
            }
            "-h" | "--help" => {
                usage();
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let sources = usize::from(token.is_some())
        + usize::from(token_file.is_some())
        + usize::from(token_env.is_some());
    if sources > 1 {
        return Err("specify at most one token source".to_string());
    }
    if let Some(t) = token {
        return Ok(t);
    }
    if let Some(path) = token_file {
        return std::fs::read_to_string(&path)
            .map(|s| s.trim_end_matches(['\r', '\n']).to_string())
            .map_err(|e| format!("read token file {path}: {e}"));
    }
    if let Some(var) = token_env {
        return std::env::var(&var).map_err(|_| format!("environment variable {var} is not set"));
    }
    Ok(String::new())
}

fn run_status(args: &[String]) -> Result<(), HaError> {
    let mut addr = None;
    let mut timeout_ms = 2_000u64;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                addr = Some(require(args, &mut i, "--addr").map_err(HaError::InvalidArgument)?)
            }
            "--timeout-ms" => {
                let raw = require(args, &mut i, "--timeout-ms")
                    .map_err(HaError::InvalidArgument)?;
                timeout_ms = raw
                    .parse::<u64>()
                    .map_err(|_| HaError::InvalidArgument(format!("bad timeout {raw}")))?;
            }
            "--token" | "--token-file" | "--token-env" => {
                let flag = args[i].clone();
                let _ = require(args, &mut i, &flag).map_err(HaError::InvalidArgument)?;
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
    let token = token_from_args(args).map_err(HaError::InvalidArgument)?;
    let status = query_status(&addr, &token, Duration::from_millis(timeout_ms.max(1)))?;
    println!(
        "node_id={} role={} epoch={} fenced={} fenced_reason={:?} force_single={} base_index={} base_lsn={} last_index={} last_log_epoch={} local_lsn={} last_error={:?}",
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
        status.last_error
    );
    Ok(())
}

fn run_state(args: &[String]) -> Result<(), HaError> {
    let mut data_dir: Option<PathBuf> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                data_dir = Some(PathBuf::from(
                    require(args, &mut i, "--data-dir").map_err(HaError::InvalidArgument)?,
                ));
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
    let st = state::load_state(&data_dir)?
        .ok_or_else(|| HaError::Corrupt(format!("no HA state in {}", data_dir.display())))?;
    println!(
        "node_id={} role={} epoch={} voted_for={:?} fenced_primary={} force_single={} base_index={} base_lsn={} base_log_epoch={} last_index={} last_log_epoch={} local_lsn={} pending={:?}",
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
