use std::path::PathBuf;
use std::process::ExitCode;

use axion_loadtest::{format_human_summary, run_loadtest, write_report_json, LoadConfig, Workload};

const USAGE: &str = "\
Usage: axion-loadtest [options]

Modes:
  (default)              embedded: fresh temp OsEnv + TableEngine + PgServer on 127.0.0.1:0
  --addr <host:port>     remote: connect to an existing PGWire server

Workloads:
  --workload <name>      mixed | insert-only | read-only | aggregate | transaction-contention
                         (default: mixed)
  --read-pct <0..100>    read percentage for mixed workload (default: 70)

Work flags:
  --clients <n>          concurrent clients (default: 4)
  --ops-per-client <n>   measured operations per client (default: 100)
  --duration-secs <n>    measured duration per client; mutually exclusive with --ops-per-client
  --warmup-ops <n>       unmeasured warmup operations per client before the run (default: 0)
  --seed <u64>           deterministic seed for keys/values/choices (default: 42)
  --rows-prewarm <n>     rows inserted during setup with ids 1..=n (default: 1000)
  --table <name>         target table; must be empty before setup (default: loadtest_items)
  --fail-fast            stop clients on the first terminal operation failure

Auth / connection:
  --user <name>          PGWire user (default: postgres)
  --password <pw>        SCRAM password; in embedded mode also enables SCRAM auth on the server
  --api-key <key>        API key for remote mode (mutually exclusive with --password)

Output:
  --report-json <path>   write deterministic JSON report to <path>
  -h, --help             show this help";

fn parse_args() -> Result<(LoadConfig, Option<PathBuf>), String> {
    let mut cfg = LoadConfig::default();
    let mut report_path: Option<PathBuf> = None;
    let mut saw_ops = false;
    let mut saw_duration = false;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    let next = |i: &mut usize, flag: &str| -> Result<String, String> {
        *i += 1;
        args.get(*i)
            .cloned()
            .ok_or_else(|| format!("{flag} requires a value"))
    };
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            "--addr" => cfg.addr = Some(next(&mut i, arg)?),
            "--user" => cfg.user = next(&mut i, arg)?,
            "--password" => cfg.password = Some(next(&mut i, arg)?),
            "--api-key" => cfg.api_key = Some(next(&mut i, arg)?),
            "--workload" => cfg.workload = Workload::parse(&next(&mut i, arg)?)?,
            "--clients" => {
                cfg.clients = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--clients must be a positive integer".to_string())?
            }
            "--ops-per-client" => {
                cfg.ops_per_client = Some(
                    next(&mut i, arg)?
                        .parse()
                        .map_err(|_| "--ops-per-client must be an integer".to_string())?,
                );
                cfg.duration_secs = None;
                saw_ops = true;
            }
            "--duration-secs" => {
                cfg.duration_secs = Some(
                    next(&mut i, arg)?
                        .parse()
                        .map_err(|_| "--duration-secs must be an integer".to_string())?,
                );
                cfg.ops_per_client = None;
                saw_duration = true;
            }
            "--warmup-ops" => {
                cfg.warmup_ops = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--warmup-ops must be an integer".to_string())?
            }
            "--seed" => {
                cfg.seed = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--seed must be an integer".to_string())?
            }
            "--read-pct" => {
                cfg.read_pct = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--read-pct must be an integer 0..=100".to_string())?
            }
            "--report-json" => {
                report_path = Some(PathBuf::from(next(&mut i, arg)?));
            }
            "--table" => cfg.table = next(&mut i, arg)?,
            "--rows-prewarm" => {
                cfg.rows_prewarm = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--rows-prewarm must be an integer".to_string())?
            }
            "--fail-fast" => cfg.fail_fast = true,
            other => return Err(format!("unknown argument '{other}'\n\n{USAGE}")),
        }
        i += 1;
    }
    if saw_ops && saw_duration {
        return Err("--ops-per-client and --duration-secs are mutually exclusive".to_string());
    }
    if !saw_ops && !saw_duration {
        cfg.ops_per_client = Some(100);
    }
    Ok((cfg, report_path))
}

fn main() -> ExitCode {
    let (cfg, report_path) = match parse_args() {
        Ok(parsed) => parsed,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(2);
        }
    };
    let report = match run_loadtest(&cfg) {
        Ok(report) => report,
        Err(err) => {
            eprintln!("loadtest failed: {err}");
            return ExitCode::from(1);
        }
    };
    print!("{}", format_human_summary(&report));
    if let Some(path) = report_path {
        if let Err(err) = write_report_json(&report, &path) {
            eprintln!("failed to write report {}: {err}", path.display());
            return ExitCode::from(1);
        }
    }
    if report.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}
