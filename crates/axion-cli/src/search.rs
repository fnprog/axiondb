//! `axion search`: CLI surface for deterministic BM25/vector/hybrid search snapshots.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use axion_hal::{Environment, OsEnv};
use axion_schema::Value;
use axion_search::sql::{parse_filter_expression, parse_vector_literal, validate_index_name};
use axion_search::{
    DistanceMetric, Document, Filter, HybridMethod, SearchIndex, SearchIndexConfig, SearchQuery,
};

pub fn print_search_usage() {
    eprintln!(
        "axion search <command> [options]\n\
         \n\
         COMMANDS:\n\
         \tinit    Create an empty persisted search index snapshot\n\
         \tupsert  Upsert a document into a search index\n\
         \tdelete  Delete a document from a search index\n\
         \tquery   Query a search index (text, vector, hybrid, metadata filters)\n\
         \tshow    Show index config and document count\n\
         \tlist    List persisted search index names\n\
         \n\
         COMMON OPTIONS:\n\
         \t--data-dir <path>    Snapshot directory (default: ./axion_search_data)\n\
         \t--index <name>       Search index name (letters, digits, '_')\n\
         \n\
         init: [--metric cosine|dot|l2] [--clusters <n|auto|none>] [--nprobe <n>]\n\
         \t[--rerank <n|none>] [--k1 <f64>] [--b <f64>]\n\
         upsert: --id <id> [--text <text>] [--vector \"[1.0, 0.0]\"] [--attr key=value ...]\n\
         query: [--text <query>] [--vector \"[1.0, 0.0]\"] [--limit <n>]\n\
         \t[--filter \"lang = 'en' AND price > 10\"]\n\
         \t[--hybrid rrf|weighted] [--rrf-k <f64>] [--vector-weight <f64>] [--text-weight <f64>]"
    );
}

fn snapshot_path(name: &str) -> String {
    format!("search_{name}.snap")
}

fn parse_metric(value: &str) -> Result<DistanceMetric, String> {
    match value.to_ascii_lowercase().as_str() {
        "cosine" => Ok(DistanceMetric::Cosine),
        "dot" => Ok(DistanceMetric::Dot),
        "l2" | "euclidean" => Ok(DistanceMetric::L2),
        other => Err(format!(
            "unknown metric \"{other}\" (expected cosine, dot, or l2)"
        )),
    }
}

fn parse_cli_value(raw: &str) -> Value {
    if raw == "null" {
        return Value::Null;
    }
    if raw == "true" {
        return Value::Bool(true);
    }
    if raw == "false" {
        return Value::Bool(false);
    }
    if let Ok(v) = raw.parse::<i64>() {
        return Value::Int(v);
    }
    if let Ok(v) = raw.parse::<f64>() {
        if v.is_finite() {
            return Value::Float(v);
        }
    }
    let unquoted = if raw.len() >= 2
        && ((raw.starts_with('\'') && raw.ends_with('\''))
            || (raw.starts_with('"') && raw.ends_with('"')))
    {
        &raw[1..raw.len() - 1]
    } else {
        raw
    };
    Value::Text(unquoted.replace("\\'", "'").replace("\\\"", "\""))
}

fn require<'a>(value: Option<&'a String>, context: &str) -> Result<&'a str, String> {
    value
        .map(String::as_str)
        .ok_or_else(|| format!("missing required option {context}"))
}

fn take_arg(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn open_env(data_dir: &Path) -> Result<OsEnv, String> {
    OsEnv::new(data_dir.to_path_buf()).map_err(|e| format!("failed to open data dir: {e}"))
}

fn load_index(env: &mut OsEnv, name: &str) -> Result<SearchIndex, String> {
    let path = snapshot_path(name);
    if !env.file_exists(&path) {
        return Err(format!("search index \"{name}\" does not exist"));
    }
    SearchIndex::load(env, &path).map_err(|e| e.to_string())
}

fn save_index(env: &mut OsEnv, name: &str, index: &SearchIndex) -> Result<(), String> {
    index
        .save(env, &snapshot_path(name))
        .map_err(|e| format!("failed to save search index \"{name}\": {e}"))
}

fn run_init(args: &[String]) -> Result<(), String> {
    let mut data_dir = PathBuf::from("./axion_search_data");
    let mut index_name: Option<String> = None;
    let mut config = SearchIndexConfig::default();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = PathBuf::from(take_arg(args, &mut i, "--data-dir")?),
            "--index" => index_name = Some(take_arg(args, &mut i, "--index")?),
            "--metric" => config.metric = parse_metric(&take_arg(args, &mut i, "--metric")?)?,
            "--clusters" => {
                let raw = take_arg(args, &mut i, "--clusters")?;
                config.ivf.clusters = match raw.as_str() {
                    "auto" => Some(0),
                    "none" => None,
                    _ => Some(
                        raw.parse::<usize>()
                            .map_err(|_| format!("invalid --clusters value: {raw}"))?,
                    ),
                };
            }
            "--nprobe" => {
                let raw = take_arg(args, &mut i, "--nprobe")?;
                config.ivf.nprobe = raw
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --nprobe value: {raw}"))?;
            }
            "--rerank" => {
                let raw = take_arg(args, &mut i, "--rerank")?;
                config.ivf.rerank = match raw.as_str() {
                    "none" => None,
                    _ => Some(
                        raw.parse::<usize>()
                            .map_err(|_| format!("invalid --rerank value: {raw}"))?,
                    ),
                };
            }
            "--k1" => {
                let raw = take_arg(args, &mut i, "--k1")?;
                config.bm25.k1 = raw
                    .parse::<f64>()
                    .map_err(|_| format!("invalid --k1 value: {raw}"))?;
            }
            "--b" => {
                let raw = take_arg(args, &mut i, "--b")?;
                config.bm25.b = raw
                    .parse::<f64>()
                    .map_err(|_| format!("invalid --b value: {raw}"))?;
            }
            "-h" | "--help" => {
                print_search_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let name = require(index_name.as_ref(), "--index")?.to_string();
    validate_index_name(&name).map_err(|e| e.to_string())?;
    let index = SearchIndex::new(config).map_err(|e| e.to_string())?;
    let mut env = open_env(&data_dir)?;
    if env.file_exists(&snapshot_path(&name)) {
        return Err(format!("search index \"{name}\" already exists"));
    }
    save_index(&mut env, &name, &index)?;
    println!("created search index \"{name}\" (documents=0)");
    Ok(())
}

fn run_upsert(args: &[String]) -> Result<(), String> {
    let mut data_dir = PathBuf::from("./axion_search_data");
    let mut index_name: Option<String> = None;
    let mut id: Option<String> = None;
    let mut text: Option<String> = None;
    let mut vector: Option<Vec<f32>> = None;
    let mut attributes = BTreeMap::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = PathBuf::from(take_arg(args, &mut i, "--data-dir")?),
            "--index" => index_name = Some(take_arg(args, &mut i, "--index")?),
            "--id" => id = Some(take_arg(args, &mut i, "--id")?),
            "--text" => text = Some(take_arg(args, &mut i, "--text")?),
            "--vector" => {
                let raw = take_arg(args, &mut i, "--vector")?;
                vector = Some(parse_vector_literal(&raw).map_err(|e| e.to_string())?);
            }
            "--attr" => {
                let raw = take_arg(args, &mut i, "--attr")?;
                let (key, value) = raw
                    .split_once('=')
                    .ok_or_else(|| format!("invalid --attr value \"{raw}\": expected key=value"))?;
                if key.is_empty() {
                    return Err(format!("invalid --attr value \"{raw}\": empty key"));
                }
                attributes.insert(key.to_string(), parse_cli_value(value));
            }
            "-h" | "--help" => {
                print_search_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let name = require(index_name.as_ref(), "--index")?.to_string();
    validate_index_name(&name).map_err(|e| e.to_string())?;
    let id = require(id.as_ref(), "--id")?.to_string();
    let mut env = open_env(&data_dir)?;
    let mut index = load_index(&mut env, &name)?;
    let doc = Document {
        id: id.clone(),
        text,
        vector,
        attributes,
    };
    index.upsert(doc).map_err(|e| e.to_string())?;
    save_index(&mut env, &name, &index)?;
    println!(
        "upserted document \"{id}\" into \"{name}\" (documents={})",
        index.len()
    );
    Ok(())
}

fn run_delete(args: &[String]) -> Result<(), String> {
    let mut data_dir = PathBuf::from("./axion_search_data");
    let mut index_name: Option<String> = None;
    let mut id: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = PathBuf::from(take_arg(args, &mut i, "--data-dir")?),
            "--index" => index_name = Some(take_arg(args, &mut i, "--index")?),
            "--id" => id = Some(take_arg(args, &mut i, "--id")?),
            "-h" | "--help" => {
                print_search_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let name = require(index_name.as_ref(), "--index")?.to_string();
    validate_index_name(&name).map_err(|e| e.to_string())?;
    let id = require(id.as_ref(), "--id")?.to_string();
    let mut env = open_env(&data_dir)?;
    let mut index = load_index(&mut env, &name)?;
    if !index.delete(&id) {
        return Err(format!(
            "document \"{id}\" not found in search index \"{name}\""
        ));
    }
    save_index(&mut env, &name, &index)?;
    println!(
        "deleted document \"{id}\" from \"{name}\" (documents={})",
        index.len()
    );
    Ok(())
}

fn run_query(args: &[String]) -> Result<(), String> {
    let mut data_dir = PathBuf::from("./axion_search_data");
    let mut index_name: Option<String> = None;
    let mut text: Option<String> = None;
    let mut vector: Option<Vec<f32>> = None;
    let mut filter: Option<Filter> = None;
    let mut limit: usize = 10;
    let mut hybrid_kind: Option<String> = None;
    let mut rrf_k = 60.0f64;
    let mut vector_weight: Option<f64> = None;
    let mut text_weight: Option<f64> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = PathBuf::from(take_arg(args, &mut i, "--data-dir")?),
            "--index" => index_name = Some(take_arg(args, &mut i, "--index")?),
            "--text" => text = Some(take_arg(args, &mut i, "--text")?),
            "--vector" => {
                let raw = take_arg(args, &mut i, "--vector")?;
                vector = Some(parse_vector_literal(&raw).map_err(|e| e.to_string())?);
            }
            "--filter" => {
                let raw = take_arg(args, &mut i, "--filter")?;
                filter = Some(parse_filter_expression(&raw).map_err(|e| e.to_string())?);
            }
            "--limit" => {
                let raw = take_arg(args, &mut i, "--limit")?;
                limit = raw
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --limit value: {raw}"))?;
            }
            "--hybrid" => hybrid_kind = Some(take_arg(args, &mut i, "--hybrid")?),
            "--rrf-k" => {
                let raw = take_arg(args, &mut i, "--rrf-k")?;
                rrf_k = raw
                    .parse::<f64>()
                    .map_err(|_| format!("invalid --rrf-k value: {raw}"))?;
            }
            "--vector-weight" => {
                let raw = take_arg(args, &mut i, "--vector-weight")?;
                vector_weight = Some(
                    raw.parse::<f64>()
                        .map_err(|_| format!("invalid --vector-weight value: {raw}"))?,
                );
            }
            "--text-weight" => {
                let raw = take_arg(args, &mut i, "--text-weight")?;
                text_weight = Some(
                    raw.parse::<f64>()
                        .map_err(|_| format!("invalid --text-weight value: {raw}"))?,
                );
            }
            "-h" | "--help" => {
                print_search_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let name = require(index_name.as_ref(), "--index")?.to_string();
    validate_index_name(&name).map_err(|e| e.to_string())?;
    let mut env = open_env(&data_dir)?;
    let mut index = load_index(&mut env, &name)?;
    let hybrid = match hybrid_kind.as_deref() {
        None => {
            if vector_weight.is_some() || text_weight.is_some() {
                HybridMethod::Weighted {
                    vector_weight: vector_weight.unwrap_or(0.0),
                    text_weight: text_weight.unwrap_or(0.0),
                }
            } else {
                HybridMethod::default()
            }
        }
        Some("rrf") => HybridMethod::Rrf { k: rrf_k },
        Some("weighted") => HybridMethod::Weighted {
            vector_weight: vector_weight.unwrap_or(0.5),
            text_weight: text_weight.unwrap_or(0.5),
        },
        Some(other) => {
            return Err(format!(
                "unknown --hybrid value \"{other}\" (expected rrf or weighted)"
            ))
        }
    };
    let mut query = SearchQuery::new().limit(limit).hybrid(hybrid);
    query.text = text;
    query.vector = vector;
    query.filter = filter;
    let hits = index.search(&query).map_err(|e| e.to_string())?;
    for (rank, hit) in hits.iter().enumerate() {
        let vs = hit
            .vector_score
            .map(|s| s.to_string())
            .unwrap_or_else(|| "-".to_string());
        let ts = hit
            .text_score
            .map(|s| s.to_string())
            .unwrap_or_else(|| "-".to_string());
        println!(
            "rank={} id={} score={} vector_score={} text_score={}",
            rank + 1,
            hit.id,
            hit.score,
            vs,
            ts
        );
    }
    Ok(())
}

fn run_show(args: &[String]) -> Result<(), String> {
    let mut data_dir = PathBuf::from("./axion_search_data");
    let mut index_name: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = PathBuf::from(take_arg(args, &mut i, "--data-dir")?),
            "--index" => index_name = Some(take_arg(args, &mut i, "--index")?),
            "-h" | "--help" => {
                print_search_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let name = require(index_name.as_ref(), "--index")?.to_string();
    validate_index_name(&name).map_err(|e| e.to_string())?;
    let mut env = open_env(&data_dir)?;
    let index = load_index(&mut env, &name)?;
    let metric = match index.config().metric {
        DistanceMetric::Cosine => "cosine",
        DistanceMetric::Dot => "dot",
        DistanceMetric::L2 => "l2",
    };
    println!(
        "index={} documents={} metric={} vector_dims={}",
        name,
        index.len(),
        metric,
        index
            .vector_dims()
            .map(|d| d.to_string())
            .unwrap_or_else(|| "-".to_string())
    );
    Ok(())
}

fn run_list(args: &[String]) -> Result<(), String> {
    let mut data_dir = PathBuf::from("./axion_search_data");
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = PathBuf::from(take_arg(args, &mut i, "--data-dir")?),
            "-h" | "--help" => {
                print_search_usage();
                return Ok(());
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let entries = match std::fs::read_dir(&data_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(format!("failed to list {}: {err}", data_dir.display())),
    };
    let mut names = Vec::new();
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if let Some(rest) = name.strip_prefix("search_") {
            if let Some(index_name) = rest.strip_suffix(".snap") {
                if validate_index_name(index_name).is_ok() {
                    names.push(index_name.to_string());
                }
            }
        }
    }
    names.sort();
    for name in names {
        println!("{name}");
    }
    Ok(())
}

pub fn run(args: &[String]) -> Result<(), String> {
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help") {
        print_search_usage();
        return Ok(());
    }
    match args[0].as_str() {
        "init" => run_init(&args[1..]),
        "upsert" => run_upsert(&args[1..]),
        "delete" => run_delete(&args[1..]),
        "query" => run_query(&args[1..]),
        "show" => run_show(&args[1..]),
        "list" => run_list(&args[1..]),
        other => Err(format!("unknown search command: {other}")),
    }
}
