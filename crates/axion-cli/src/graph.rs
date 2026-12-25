//! `axion graph`: CLI surface for read-only graph SQL/PGQ queries and planner inspection.

use std::path::PathBuf;

use axion::graph::{plan_graph_sql, GraphSqlRoute};
use axion::{Axion, Value};

pub fn print_graph_usage() {
    eprintln!(
        "axion graph <command> [options]\n\
         \n\
         COMMANDS:\n\
         \tquery   Execute graph SQL/PGQ script (MATCH/OPTIONAL MATCH/WITH/UNION/CALL GRAPH,\n\
         \t        CREATE/DELETE/SET NODE|EDGE, BEGIN/COMMIT/ROLLBACK/savepoints) against graph.snap\n\
         \texec    Alias for query\n\
         \tplan    Print adaptive planner routing for a SQL statement without executing it\n\
         \n\
         OPTIONS (query/exec):\n\
         \t--data-dir <path>   Data directory containing graph.snap (default: ./axion_data)\n\
         \t--sql <sql>         Graph SQL/PGQ script (multiple statements separated by `;`)\n\
         \t--profile <list>    Capability profile (default: graph)\n\
         \t--param <n>=<v>     Bind named SQL parameter `$n` (repeatable; INT/FLOAT/BOOL/NULL or text)\n\
         \n\
         OPTIONS (plan):\n\
         \t--sql <sql>         SQL statement/script to classify as Graph or RowFallback\n\
         \n\
         Query output is tab-separated: a column header line followed by one line per row;\n\
         NULL prints as NULL and text values print as quoted debug strings. Committed\n\
         mutations auto-persist graph.snap for disk handles."
    );
}

pub fn run(args: &[String]) -> Result<(), String> {
    let Some(action) = args.first() else {
        return Err("usage: axion graph <query|plan> [options]".to_string());
    };
    match action.as_str() {
        "query" | "exec" => run_query(&args[1..]),
        "plan" => run_plan(&args[1..]),
        "-h" | "--help" => {
            print_graph_usage();
            Ok(())
        }
        other => Err(format!("unknown graph subcommand: {other}")),
    }
}

fn take_arg(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn run_query(args: &[String]) -> Result<(), String> {
    let mut data_dir = PathBuf::from("./axion_data");
    let mut sql: Option<String> = None;
    let mut profile = "graph".to_string();
    let mut params: std::collections::BTreeMap<String, Value> = std::collections::BTreeMap::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = PathBuf::from(take_arg(args, &mut i, "--data-dir")?),
            "--sql" => sql = Some(take_arg(args, &mut i, "--sql")?),
            "--profile" => profile = take_arg(args, &mut i, "--profile")?,
            "--param" => {
                let raw = take_arg(args, &mut i, "--param")?;
                let (name, value) = raw
                    .split_once('=')
                    .ok_or_else(|| format!("--param expects name=value, got `{raw}`"))?;
                if name.is_empty() {
                    return Err("--param name must not be empty".to_string());
                }
                params.insert(name.to_string(), parse_cli_param(value)?);
            }
            "-h" | "--help" => {
                print_graph_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let sql = sql.ok_or_else(|| "missing required option --sql".to_string())?;
    let mut db = Axion::open_with_profile(&data_dir, &profile).map_err(|err| err.to_string())?;
    let results = db
        .execute_graph_sql_script_with_params(&sql, &params)
        .map_err(|err| err.to_string())?;
    for (idx, result) in results.iter().enumerate() {
        if idx > 0 {
            println!();
        }
        println!("{}", result.columns.join("\t"));
        for row in &result.rows {
            let rendered: Vec<String> = row.iter().map(render_value).collect();
            println!("{}", rendered.join("\t"));
        }
    }
    Ok(())
}

fn run_plan(args: &[String]) -> Result<(), String> {
    let mut sql: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--sql" => sql = Some(take_arg(args, &mut i, "--sql")?),
            "-h" | "--help" => {
                print_graph_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let sql = sql.ok_or_else(|| "missing required option --sql".to_string())?;
    let plan = plan_graph_sql(&sql);
    let route = match plan.route {
        GraphSqlRoute::Graph => "Graph",
        GraphSqlRoute::RowFallback => "RowFallback",
    };
    println!("route: {route}");
    println!("capability: {}", plan.capability);
    println!("backend: {}", plan.backend);
    println!("algorithm: {}", plan.algorithm);
    println!("reason: {}", plan.reason);
    println!("columns: {}", plan.columns.join(", "));
    for diagnostic in &plan.diagnostics {
        println!("diagnostic: {diagnostic}");
    }
    Ok(())
}

fn parse_cli_param(raw: &str) -> Result<Value, String> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("NULL") {
        return Ok(Value::Null);
    }
    if trimmed.eq_ignore_ascii_case("TRUE") {
        return Ok(Value::Bool(true));
    }
    if trimmed.eq_ignore_ascii_case("FALSE") {
        return Ok(Value::Bool(false));
    }
    if let Ok(value) = trimmed.parse::<i64>() {
        return Ok(Value::Int(value));
    }
    if let Ok(value) = trimmed.parse::<f64>() {
        if value.is_finite() {
            return Ok(Value::Float(value));
        }
        return Err(format!("non-finite float parameter value `{raw}`"));
    }
    if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
        return Ok(Value::Text(
            trimmed[1..trimmed.len() - 1].replace("''", "'"),
        ));
    }
    Ok(Value::Text(raw.to_string()))
}

fn render_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Text(value) => format!("{value:?}"),
        other => format!("{other:?}"),
    }
}
