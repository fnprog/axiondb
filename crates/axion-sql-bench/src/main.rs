use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use axion_sql_bench::{
    render_json, render_markdown, run_benchmark, self_check, BenchConfig, EngineSelection,
    SqliteMode,
};

const USAGE: &str = "\
axion-sql-bench: in-process AxionDB TableEngine vs system libsqlite3 SQL benchmark

USAGE:
  axion-sql-bench [OPTIONS]

OPTIONS:
  --rows N               preloaded dataset rows (default 1000)
  --repeat N             timed ops per workload (default 500)
  --seed N               deterministic dataset/plan seed (default 42)
  --batch-size N         rows per bulk_insert statement (default 100, max 240)
  --engine axion|sqlite|both  engines to run (default both)
  --sqlite-mode prepared|unprepared|both  SQLite baseline style (default both)
  --json-out PATH        write JSON report (includes exact latency samples in us)
  --markdown-out PATH    write Markdown report
  --self-check           run deterministic helper/link checks and exit
  --help, -h             show this help
";

struct Args {
    cfg: BenchConfig,
    json_out: Option<PathBuf>,
    markdown_out: Option<PathBuf>,
    check: bool,
}

fn parse_args() -> Result<Option<Args>, String> {
    let mut cfg = BenchConfig::default();
    let mut json_out = None;
    let mut markdown_out = None;
    let mut check = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut need = |name: &str| -> Result<String, String> {
            args.next()
                .ok_or_else(|| format!("missing value for {name}"))
        };
        match arg.as_str() {
            "--help" | "-h" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "--self-check" => check = true,
            "--rows" => {
                cfg.rows = need("--rows")?
                    .parse()
                    .map_err(|e| format!("invalid --rows: {e}"))?
            }
            "--repeat" => {
                cfg.repeat = need("--repeat")?
                    .parse()
                    .map_err(|e| format!("invalid --repeat: {e}"))?
            }
            "--seed" => {
                cfg.seed = need("--seed")?
                    .parse()
                    .map_err(|e| format!("invalid --seed: {e}"))?
            }
            "--batch-size" => {
                cfg.batch_size = need("--batch-size")?
                    .parse()
                    .map_err(|e| format!("invalid --batch-size: {e}"))?
            }
            "--engine" => cfg.engine = EngineSelection::parse(&need("--engine")?)?,
            "--sqlite-mode" => cfg.sqlite_mode = SqliteMode::parse(&need("--sqlite-mode")?)?,
            "--json-out" => json_out = Some(PathBuf::from(need("--json-out")?)),
            "--markdown-out" => markdown_out = Some(PathBuf::from(need("--markdown-out")?)),
            other => return Err(format!("unknown argument '{other}' (use --help)")),
        }
    }
    Ok(Some(Args {
        cfg,
        json_out,
        markdown_out,
        check,
    }))
}

fn run() -> Result<(), String> {
    let Some(args) = parse_args()? else {
        return Ok(());
    };
    if args.check {
        self_check()?;
        println!("self-check: OK");
        return Ok(());
    }
    let report = run_benchmark(&args.cfg)?;
    let markdown = render_markdown(&report);
    print!("{markdown}");
    if let Some(path) = &args.json_out {
        fs::write(path, render_json(&report))
            .map_err(|e| format!("write {}: {e}", path.display()))?;
    }
    if let Some(path) = &args.markdown_out {
        fs::write(path, &markdown).map_err(|e| format!("write {}: {e}", path.display()))?;
    }
    if report.verification.ok {
        Ok(())
    } else {
        Err(format!(
            "verification failed: {}",
            report.verification.failures.join("; ")
        ))
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(1)
        }
    }
}
