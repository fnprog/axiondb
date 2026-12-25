//! `axion advisor` CLI: plan/apply/status/step/cancel over durable advisor jobs.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use axion::compiler::{
    change_summary, AdvisorAuditEvent, AdvisorJob, ManifestChange, Recommendation, WorkloadStats,
};
use axion::manifest::TierKind;
use axion::Axion;

use crate::serve::{parse_json_value, JsonValue};

const DEFAULT_DATA_DIR: &str = "./axion_data";
const DEFAULT_PROFILE: &str = "embedded";

pub fn usage() -> &'static str {
    "usage: axion advisor plan|apply|status|step|cancel [options]\n\
     \t--data-dir <dir>     Database directory (default: ./axion_data)\n\
     \t--profile <list>     Capability profile (default: embedded)\n\
     \tplan: [--stats <file.json>] [--json]\n\
     \tapply: [--stats <file.json>] [--all] [--table <name>] [--kind <layout|index|projection|tiering|compaction>]\n\
     \t       [--chunk <units>] [--steps <n>] [--run] [--json]\n\
     \tstatus: [--job <id>] [--json]\n\
     \tstep: --job <id> [--steps <n>] [--json]\n\
     \tcancel: --job <id> [--json]\n"
}

pub fn run(args: &[String]) -> Result<(), String> {
    let Some(action) = args.first() else {
        return Err(usage().to_string());
    };
    match action.as_str() {
        "-h" | "--help" => {
            print!("{}", usage());
            Ok(())
        }
        "plan" => run_plan(&args[1..]),
        "apply" => run_apply(&args[1..]),
        "status" => run_status(&args[1..]),
        "step" => run_step(&args[1..]),
        "cancel" => run_cancel(&args[1..]),
        other => Err(format!(
            "unknown advisor subcommand: {other}\n{}",
            usage()
        )),
    }
}

struct Common {
    data_dir: PathBuf,
    profile: String,
    json: bool,
    stats: Option<PathBuf>,
}

impl Default for Common {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from(DEFAULT_DATA_DIR),
            profile: DEFAULT_PROFILE.to_string(),
            json: false,
            stats: None,
        }
    }
}

fn parse_common_flag(
    args: &[String],
    i: &mut usize,
    common: &mut Common,
) -> Result<bool, String> {
    match args[*i].as_str() {
        "--data-dir" => {
            *i += 1;
            common.data_dir = PathBuf::from(
                args.get(*i)
                    .ok_or_else(|| "missing value for --data-dir".to_string())?,
            );
            Ok(true)
        }
        "--profile" => {
            *i += 1;
            common.profile = args
                .get(*i)
                .ok_or_else(|| "missing value for --profile".to_string())?
                .clone();
            Ok(true)
        }
        "--json" => {
            common.json = true;
            Ok(true)
        }
        "--stats" => {
            *i += 1;
            common.stats = Some(PathBuf::from(
                args.get(*i)
                    .ok_or_else(|| "missing value for --stats".to_string())?,
            ));
            Ok(true)
        }
        "-h" | "--help" => {
            print!("{}", usage());
            std::process::exit(0);
        }
        _ => Ok(false),
    }
}

fn parse_job_id(args: &[String], i: &mut usize) -> Result<u64, String> {
    *i += 1;
    let raw = args
        .get(*i)
        .ok_or_else(|| "missing value for --job".to_string())?;
    parse_u64(raw, "--job")
}

fn parse_u64(raw: &str, what: &str) -> Result<u64, String> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{what} must be a non-negative integer, got `{raw}`"));
    }
    raw.parse::<u64>()
        .map_err(|_| format!("{what} is out of range: `{raw}`"))
}

fn parse_usize(raw: &str, what: &str) -> Result<usize, String> {
    let value = parse_u64(raw, what)?;
    usize::try_from(value).map_err(|_| format!("{what} is out of range: `{raw}`"))
}

fn open_db(common: &Common) -> Result<Axion, String> {
    let mut db =
        Axion::open_with_profile(&common.data_dir, &common.profile).map_err(|e| e.to_string())?;
    if let Some(path) = &common.stats {
        let stats = parse_stats_file(path)?;
        db.advisor_record_stats(&stats)
            .map_err(|e| e.to_string())?;
    }
    Ok(db)
}

fn run_plan(args: &[String]) -> Result<(), String> {
    let mut common = Common::default();
    let mut i = 0;
    while i < args.len() {
        if parse_common_flag(args, &mut i, &mut common)? {
            i += 1;
            continue;
        }
        return Err(format!("unknown advisor plan argument: {}", args[i]));
    }
    let db = open_db(&common)?;
    let recs = db.advisor_plan().map_err(|e| e.to_string())?;
    if common.json {
        let items: Vec<String> = recs.iter().map(recommendation_json).collect();
        println!("{{\"recommendations\":[{}]}}", items.join(","));
    } else {
        if recs.is_empty() {
            println!("No advisor recommendations.");
        }
        for rec in &recs {
            println!(
                "plan: table={} kind={} change={} reason={}",
                rec.table,
                rec.change_kind(),
                change_summary(&rec.change),
                rec.reason
            );
        }
        if !recs.is_empty() {
            println!("{} recommendation(s)", recs.len());
        }
    }
    Ok(())
}

fn run_apply(args: &[String]) -> Result<(), String> {
    let mut common = Common::default();
    let mut table: Option<String> = None;
    let mut kind: Option<String> = None;
    let mut chunk_units: u64 = 256;
    let mut max_steps: Option<usize> = Some(0);
    let mut i = 0;
    while i < args.len() {
        if parse_common_flag(args, &mut i, &mut common)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--all" => {}
            "--table" => {
                i += 1;
                table = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --table".to_string())?
                        .clone(),
                );
            }
            "--kind" => {
                i += 1;
                let value = args
                    .get(i)
                    .ok_or_else(|| "missing value for --kind".to_string())?
                    .clone();
                if !matches!(
                    value.as_str(),
                    "layout" | "index" | "projection" | "tiering" | "compaction"
                ) {
                    return Err(format!(
                        "invalid --kind `{value}` (expected layout|index|projection|tiering|compaction)"
                    ));
                }
                kind = Some(value);
            }
            "--chunk" => {
                i += 1;
                chunk_units = parse_u64(
                    args.get(i)
                        .ok_or_else(|| "missing value for --chunk".to_string())?,
                    "--chunk",
                )?;
                if chunk_units == 0 {
                    return Err("--chunk must be positive".to_string());
                }
            }
            "--steps" => {
                i += 1;
                let value = parse_usize(
                    args.get(i)
                        .ok_or_else(|| "missing value for --steps".to_string())?,
                    "--steps",
                )?;
                max_steps = Some(value);
            }
            "--run" => max_steps = Some(1_000_000),
            other => return Err(format!("unknown advisor apply argument: {other}")),
        }
        i += 1;
    }
    let mut db = open_db(&common)?;
    let recs: Vec<Recommendation> = db
        .advisor_plan()
        .map_err(|e| e.to_string())?
        .into_iter()
        .filter(|rec| table.as_deref().is_none_or(|t| rec.table == t))
        .filter(|rec| kind.as_deref().is_none_or(|k| rec.change_kind() == k))
        .collect();
    if recs.is_empty() {
        println!("No matching advisor recommendations.");
        return Ok(());
    }
    let mut jobs = Vec::new();
    for rec in recs {
        let job = db
            .advisor_create_job(rec, chunk_units)
            .map_err(|e| e.to_string())?;
        let job = match max_steps {
            Some(steps) if steps > 0 => db
                .advisor_run(job.id, steps)
                .map_err(|e| e.to_string())?,
            _ => job,
        };
        jobs.push(job);
    }
    if common.json {
        let items: Vec<String> = jobs.iter().map(job_json).collect();
        println!("{{\"jobs\":[{}]}}", items.join(","));
    } else {
        for job in &jobs {
            print_job_line(job);
        }
    }
    Ok(())
}

fn run_status(args: &[String]) -> Result<(), String> {
    let mut common = Common::default();
    let mut job_id: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        if parse_common_flag(args, &mut i, &mut common)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--job" => job_id = Some(parse_job_id(args, &mut i)?),
            other => return Err(format!("unknown advisor status argument: {other}")),
        }
        i += 1;
    }
    let db = open_db(&common)?;
    let status = db.advisor_status();
    if let Some(id) = job_id {
        let job = status
            .jobs
            .iter()
            .find(|job| job.id == id)
            .ok_or_else(|| format!("unknown advisor job {id}"))?;
        if common.json {
            println!("{}", job_json(job));
        } else {
            print_job_line(job);
        }
        return Ok(());
    }
    if common.json {
        let jobs: Vec<String> = status.jobs.iter().map(job_json).collect();
        let audit: Vec<String> = status.audit.iter().map(audit_json).collect();
        println!(
            "{{\"jobs\":[{}],\"history_len\":{},\"history_capacity\":{},\"active_manifest_fingerprint\":{},\"stats\":{},\"audit\":[{}]}}",
            jobs.join(","),
            status.history_len,
            status.history_capacity,
            opt_fingerprint_json(status.active_manifest_fingerprint),
            stats_json(&status.stats),
            audit.join(",")
        );
    } else {
        if status.jobs.is_empty() {
            println!("No advisor jobs.");
        }
        for job in &status.jobs {
            print_job_line(job);
        }
        println!(
            "advisor: {} job(s), history {}/{}, active_manifest={}",
            status.jobs.len(),
            status.history_len,
            status.history_capacity,
            opt_fingerprint_text(status.active_manifest_fingerprint)
        );
    }
    Ok(())
}

fn run_step(args: &[String]) -> Result<(), String> {
    let mut common = Common::default();
    let mut job_id: Option<u64> = None;
    let mut steps: usize = 1;
    let mut i = 0;
    while i < args.len() {
        if parse_common_flag(args, &mut i, &mut common)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--job" => job_id = Some(parse_job_id(args, &mut i)?),
            "--steps" => {
                i += 1;
                steps = parse_usize(
                    args.get(i)
                        .ok_or_else(|| "missing value for --steps".to_string())?,
                    "--steps",
                )?;
                if steps == 0 {
                    return Err("--steps must be positive".to_string());
                }
            }
            other => return Err(format!("unknown advisor step argument: {other}")),
        }
        i += 1;
    }
    let job_id = job_id.ok_or_else(|| "missing --job <id>".to_string())?;
    let mut db = open_db(&common)?;
    let job = db
        .advisor_run(job_id, steps)
        .map_err(|e| e.to_string())?;
    if common.json {
        println!("{}", job_json(&job));
    } else {
        print_job_line(&job);
    }
    Ok(())
}

fn run_cancel(args: &[String]) -> Result<(), String> {
    let mut common = Common::default();
    let mut job_id: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        if parse_common_flag(args, &mut i, &mut common)? {
            i += 1;
            continue;
        }
        match args[i].as_str() {
            "--job" => job_id = Some(parse_job_id(args, &mut i)?),
            other => return Err(format!("unknown advisor cancel argument: {other}")),
        }
        i += 1;
    }
    let job_id = job_id.ok_or_else(|| "missing --job <id>".to_string())?;
    let mut db = open_db(&common)?;
    let job = db.advisor_cancel(job_id).map_err(|e| e.to_string())?;
    if common.json {
        println!("{}", job_json(&job));
    } else {
        print_job_line(&job);
    }
    Ok(())
}

fn parse_stats_file(path: &Path) -> Result<WorkloadStats, String> {
    let text = fs::read_to_string(path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let value = parse_json_value(&text)?;
    parse_stats_value(&value)
}

fn parse_stats_value(value: &JsonValue) -> Result<WorkloadStats, String> {
    let JsonValue::Object(root) = value else {
        return Err("advisor stats must be a JSON object".to_string());
    };
    let mut stats = WorkloadStats::default();
    for (key, value) in root {
        match key.as_str() {
            "table_scans" => stats.table_scans = parse_u64_map(value, key)?,
            "writes" => stats.writes = parse_u64_map(value, key)?,
            "deletes" => stats.deletes = parse_u64_map(value, key)?,
            "cold_reads" => stats.cold_reads = parse_u64_map(value, key)?,
            "column_reads" => stats.column_reads = parse_nested_u64_map(value, key)?,
            "filters" => stats.filters = parse_nested_u64_map(value, key)?,
            other => return Err(format!("unknown advisor stats key `{other}`")),
        }
    }
    Ok(stats)
}

fn parse_u64_map(value: &JsonValue, key: &str) -> Result<BTreeMap<String, u64>, String> {
    let JsonValue::Object(map) = value else {
        return Err(format!("advisor stats `{key}` must be an object of u64 counters"));
    };
    let mut out = BTreeMap::new();
    for (name, raw) in map {
        let JsonValue::Number(number) = raw else {
            return Err(format!(
                "advisor stats `{key}.{name}` must be an unsigned integer"
            ));
        };
        if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!(
                "advisor stats `{key}.{name}` must be an unsigned integer, got `{number}`"
            ));
        }
        let parsed = number
            .parse::<u64>()
            .map_err(|_| format!("advisor stats `{key}.{name}` is out of range"))?;
        out.insert(name.clone(), parsed);
    }
    Ok(out)
}

fn parse_nested_u64_map(
    value: &JsonValue,
    key: &str,
) -> Result<BTreeMap<String, BTreeMap<String, u64>>, String> {
    let JsonValue::Object(map) = value else {
        return Err(format!(
            "advisor stats `{key}` must be an object of per-table objects"
        ));
    };
    let mut out = BTreeMap::new();
    for (table, raw) in map {
        out.insert(
            table.clone(),
            parse_u64_map(raw, &format!("{key}.{table}"))?,
        );
    }
    Ok(out)
}

fn json_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn opt_fingerprint_json(value: Option<u32>) -> String {
    match value {
        Some(fp) => format!("{fp}"),
        None => "null".to_string(),
    }
}

fn opt_fingerprint_text(value: Option<u32>) -> String {
    match value {
        Some(fp) => format!("{fp:08x}"),
        None => "none".to_string(),
    }
}

fn opt_string_json(value: Option<&str>) -> String {
    match value {
        Some(text) => json_escape(text),
        None => "null".to_string(),
    }
}

fn tier_str(tier: TierKind) -> &'static str {
    match tier {
        TierKind::Hot => "hot",
        TierKind::Warm => "warm",
        TierKind::Cold => "cold",
    }
}

fn recommendation_json(rec: &Recommendation) -> String {
    let change = match &rec.change {
        ManifestChange::SetLayout(layout) => {
            format!("\"layout\":{}", json_escape(layout.as_str()))
        }
        ManifestChange::AddIndex(index) => format!(
            "\"index_name\":{},\"index_kind\":{},\"columns\":[{}],\"unique\":{}",
            json_escape(&index.name),
            json_escape(index.kind.as_str()),
            index
                .columns
                .iter()
                .map(|c| json_escape(c))
                .collect::<Vec<_>>()
                .join(","),
            index.unique
        ),
        ManifestChange::AddProjection(projection) => format!(
            "\"projection_name\":{},\"layout\":{},\"columns\":[{}],\"materialized\":{},\"filter\":{}",
            json_escape(&projection.name),
            json_escape(projection.layout.as_str()),
            projection
                .columns
                .iter()
                .map(|c| json_escape(c))
                .collect::<Vec<_>>()
                .join(","),
            projection.materialized,
            opt_string_json(projection.filter.as_deref())
        ),
        ManifestChange::SetTiering(tiering) => format!(
            "\"hot\":{},\"warm\":{},\"cold\":{}",
            json_escape(tier_str(tiering.hot)),
            tiering
                .warm
                .map(|t| json_escape(tier_str(t)))
                .unwrap_or_else(|| "null".to_string()),
            tiering
                .cold
                .map(|t| json_escape(tier_str(t)))
                .unwrap_or_else(|| "null".to_string())
        ),
        ManifestChange::Compact => "\"compaction\":true".to_string(),
    };
    format!(
        "{{\"table\":{},\"kind\":{},\"summary\":{},\"reason\":{},{}}}",
        json_escape(&rec.table),
        json_escape(rec.change_kind()),
        json_escape(&change_summary(&rec.change)),
        json_escape(&rec.reason),
        change
    )
}

fn audit_json(event: &AdvisorAuditEvent) -> String {
    format!(
        "{{\"tick\":{},\"event\":{},\"detail\":{}}}",
        event.tick,
        json_escape(&event.event),
        json_escape(&event.detail)
    )
}

fn job_json(job: &AdvisorJob) -> String {
    let audit: Vec<String> = job.audit.iter().map(audit_json).collect();
    let change = match &job.change {
        ManifestChange::SetLayout(layout) => format!("\"layout\":{}", json_escape(layout.as_str())),
        ManifestChange::AddIndex(index) => format!(
            "\"index_name\":{},\"columns\":[{}]",
            json_escape(&index.name),
            index
                .columns
                .iter()
                .map(|c| json_escape(c))
                .collect::<Vec<_>>()
                .join(",")
        ),
        ManifestChange::AddProjection(projection) => format!(
            "\"projection_name\":{},\"columns\":[{}]",
            json_escape(&projection.name),
            projection
                .columns
                .iter()
                .map(|c| json_escape(c))
                .collect::<Vec<_>>()
                .join(",")
        ),
        ManifestChange::SetTiering(tiering) => format!(
            "\"hot\":{},\"warm\":{},\"cold\":{}",
            json_escape(tier_str(tiering.hot)),
            tiering
                .warm
                .map(|t| json_escape(tier_str(t)))
                .unwrap_or_else(|| "null".to_string()),
            tiering
                .cold
                .map(|t| json_escape(tier_str(t)))
                .unwrap_or_else(|| "null".to_string())
        ),
        ManifestChange::Compact => "\"compaction\":true".to_string(),
    };
    format!(
        "{{\"id\":{},\"table\":{},\"kind\":{},\"state\":{},\"completed_units\":{},\"total_units\":{},\"chunk_units\":{},\"steps\":{},\"reason\":{},\"summary\":{},\"error\":{},\"applied_fingerprint\":{},\"audit\":[{}],{}}}",
        job.id,
        json_escape(&job.table),
        json_escape(job.change.kind()),
        json_escape(job.state.as_str()),
        job.completed_units,
        job.total_units,
        job.chunk_units,
        job.steps,
        json_escape(&job.reason),
        json_escape(&change_summary(&job.change)),
        opt_string_json(job.error.as_deref()),
        opt_fingerprint_json(job.applied_fingerprint),
        audit.join(","),
        change
    )
}

fn print_job_line(job: &AdvisorJob) {
    println!(
        "job {}: table={} kind={} state={} progress={}/{} steps={} change={}{}",
        job.id,
        job.table,
        job.change.kind(),
        job.state.as_str(),
        job.completed_units,
        job.total_units,
        job.steps,
        change_summary(&job.change),
        job.error
            .as_deref()
            .map(|err| format!(" error={err}"))
            .unwrap_or_default()
    );
}

fn stats_json(stats: &WorkloadStats) -> String {
    fn flat(map: &BTreeMap<String, u64>) -> String {
        map.iter()
            .map(|(k, v)| format!("{}:{}", json_escape(k), v))
            .collect::<Vec<_>>()
            .join(",")
    }
    fn nested(map: &BTreeMap<String, BTreeMap<String, u64>>) -> String {
        map.iter()
            .map(|(table, columns)| format!("{}:{{{}}}", json_escape(table), flat(columns)))
            .collect::<Vec<_>>()
            .join(",")
    }
    format!(
        "{{\"table_scans\":{{{}}},\"writes\":{{{}}},\"deletes\":{{{}}},\"cold_reads\":{{{}}},\"column_reads\":{{{}}},\"filters\":{{{}}}}}",
        flat(&stats.table_scans),
        flat(&stats.writes),
        flat(&stats.deletes),
        flat(&stats.cold_reads),
        nested(&stats.column_reads),
        nested(&stats.filters)
    )
}
