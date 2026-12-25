use std::path::PathBuf;
use std::process::ExitCode;

use axion_durability_bench::{
    render_json, render_markdown, run_benchmark, self_check, BenchConfig, EncryptMode, Mode,
};

const USAGE: &str = "\
axion-durability-bench: std-only durability, recovery, backup, and repair benchmark

USAGE:
  axion-durability-bench [OPTIONS]

OPTIONS:
  --rows N                 rows per insert/txn workload (default 2000)
  --batch-size N           rows per atomic WriteBatch (default 50)
  --txn-rows N             puts per transaction (default 20)
  --value-bytes N          value size in bytes, >= 16 (default 64)
  --checkpoint-rounds N    explicit checkpoints per case (default 40)
  --checkpoint-rows N      rows written before each checkpoint (default 25)
  --every-n N              SyncPolicy::EveryN frame interval (default 8)
  --autocheckpoint-every N periodic checkpoint interval for auto_checkpoint mode (default 25)
  --modes LIST             comma list: on_flush,always,every_n,auto_checkpoint|all
                           (default all)
  --encryption MODE        off|on|both (default both)
  --backup-rows N          rows loaded for online backup/restore (default 500)
  --no-backup              skip TableEngine online backup/restore cases
  --tmp-root PATH          temporary data root (default: $TMPDIR/axion-durability-bench)
  --seed N                 deterministic value seed (default 42)
  --json-out PATH          write JSON report
  --markdown-out PATH      write Markdown report
  --self-check             run deterministic helper checks and exit
  -h, --help               show this help";

fn parse_args() -> Result<Option<(BenchConfig, Option<PathBuf>, Option<PathBuf>)>, String> {
    let mut cfg = BenchConfig::default();
    let mut json_out = None;
    let mut markdown_out = None;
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
                return Ok(None);
            }
            "--self-check" => {
                self_check()?;
                println!("self-check: OK");
                return Ok(None);
            }
            "--rows" => {
                cfg.rows = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--rows must be an integer".to_string())?
            }
            "--batch-size" => {
                cfg.batch_size = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--batch-size must be an integer".to_string())?
            }
            "--txn-rows" => {
                cfg.txn_rows = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--txn-rows must be an integer".to_string())?
            }
            "--value-bytes" => {
                cfg.value_bytes = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--value-bytes must be an integer".to_string())?
            }
            "--checkpoint-rounds" => {
                cfg.checkpoint_rounds = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--checkpoint-rounds must be an integer".to_string())?
            }
            "--checkpoint-rows" => {
                cfg.checkpoint_rows = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--checkpoint-rows must be an integer".to_string())?
            }
            "--every-n" => {
                cfg.every_n = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--every-n must be an integer".to_string())?
            }
            "--autocheckpoint-every" => {
                cfg.autocheckpoint_every = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--autocheckpoint-every must be an integer".to_string())?
            }
            "--modes" => {
                let raw = next(&mut i, arg)?;
                if raw == "all" {
                    cfg.modes = vec![
                        Mode::OnFlush,
                        Mode::Always,
                        Mode::EveryN,
                        Mode::AutoCheckpoint,
                    ];
                } else {
                    let mut modes = Vec::new();
                    for part in raw.split(',').filter(|s| !s.is_empty()) {
                        modes.push(Mode::parse(part)?);
                    }
                    cfg.modes = modes;
                }
            }
            "--encryption" => cfg.encryption = EncryptMode::parse(&next(&mut i, arg)?)?,
            "--backup-rows" => {
                cfg.backup_rows = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--backup-rows must be an integer".to_string())?
            }
            "--no-backup" => cfg.include_backup = false,
            "--tmp-root" => cfg.tmp_root = PathBuf::from(next(&mut i, arg)?),
            "--seed" => {
                cfg.seed = next(&mut i, arg)?
                    .parse()
                    .map_err(|_| "--seed must be an integer".to_string())?
            }
            "--json-out" => json_out = Some(PathBuf::from(next(&mut i, arg)?)),
            "--markdown-out" => markdown_out = Some(PathBuf::from(next(&mut i, arg)?)),
            other => return Err(format!("unknown argument '{other}'\n\n{USAGE}")),
        }
        i += 1;
    }
    Ok(Some((cfg, json_out, markdown_out)))
}

fn main() -> ExitCode {
    let (cfg, json_out, markdown_out) = match parse_args() {
        Ok(Some(parsed)) => parsed,
        Ok(None) => return ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(2);
        }
    };
    let report = match run_benchmark(&cfg) {
        Ok(report) => report,
        Err(err) => {
            eprintln!("durability benchmark failed: {err}");
            return ExitCode::from(1);
        }
    };
    let markdown = render_markdown(&report);
    print!("{markdown}");
    if let Some(path) = json_out {
        if let Err(err) = std::fs::write(&path, render_json(&report)) {
            eprintln!("failed to write JSON {}: {err}", path.display());
            return ExitCode::from(1);
        }
    }
    if let Some(path) = markdown_out {
        if let Err(err) = std::fs::write(&path, markdown) {
            eprintln!("failed to write Markdown {}: {err}", path.display());
            return ExitCode::from(1);
        }
    }
    if report.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}
