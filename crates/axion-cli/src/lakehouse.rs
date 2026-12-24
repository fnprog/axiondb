//! `axion lakehouse`: Parquet export/import and DataFusion SQL over local lakehouse stores.

use std::collections::BTreeMap;
use std::path::PathBuf;

use axion_lakehouse::{Lakehouse, LocalObjectStore, TableRef};
use axion_schema::Value;

fn take_arg(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn print_usage() {
    eprintln!(
        "axion lakehouse <command> [options]\n\
         \n\
         COMMANDS:\n\
         \texport-parquet  Export a lakehouse table snapshot to a Parquet file\n\
         \timport-parquet  Import a Parquet file into a lakehouse table\n\
         \timport-table-parquet  Import a Parquet file into an Axion TableEngine table\n\
         \tquery           Register a lakehouse table and run DataFusion SQL\n\
         \n\
         COMMON OPTIONS:\n\
         \t--store-dir <path>   Local lakehouse object-store directory (required)\n\
         \t--table <name>       Table name (required)\n\
         \t--branch <name>      Branch ref (default: main)\n\
         \t--tag <name>         Tag ref (overrides branch)\n\
         \t--snapshot <id>      Snapshot manifest id (overrides branch/tag)\n\
         \n\
         export-parquet: --out <file> [--compression snappy|uncompressed]\n\
         \t[--row-group-rows <n>] [--no-stats] [--metadata key=value ...]\n\
         import-parquet: --in <file> [--primary-key <col>] [--mode append|upsert]\n\
         \t[--no-create]\n\
         import-table-parquet: --data-dir <path> [--prefix <name>] --table <name>\n\
         \t--in <file> [--primary-key <col>] [--mode insert|append|upsert] [--no-create]\n\
         query: --sql \"<SQL>\" [--as <registered-name>]"
    );
}

struct CommonArgs {
    store_dir: PathBuf,
    table: String,
    table_ref: TableRef,
}

fn parse_ref(
    branch: Option<String>,
    tag: Option<String>,
    snapshot: Option<u64>,
) -> Result<TableRef, String> {
    let chosen = usize::from(branch.is_some())
        + usize::from(tag.is_some())
        + usize::from(snapshot.is_some());
    if chosen > 1 {
        return Err("use only one of --branch, --tag, or --snapshot".to_string());
    }
    if let Some(id) = snapshot {
        Ok(TableRef::snapshot(id))
    } else if let Some(tag) = tag {
        Ok(TableRef::tag(tag))
    } else if let Some(branch) = branch {
        Ok(TableRef::branch(branch))
    } else {
        Ok(TableRef::branch("main".to_string()))
    }
}

pub fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first() else {
        print_usage();
        return Err("missing lakehouse subcommand".to_string());
    };
    match command.as_str() {
        "-h" | "--help" | "help" => {
            print_usage();
            Ok(())
        }
        "export-parquet" => run_export(&args[1..]),
        "import-parquet" => run_import(&args[1..]),
        "import-table-parquet" => run_import_table(&args[1..]),
        "query" => run_query(&args[1..]),
        other => Err(format!("unknown lakehouse subcommand: {other}")),
    }
}

fn parse_common(
    args: &[String],
) -> Result<(CommonArgs, usize, Option<String>, Option<String>, Option<u64>), String> {
    let mut store_dir: Option<PathBuf> = None;
    let mut table: Option<String> = None;
    let mut branch: Option<String> = None;
    let mut tag: Option<String> = None;
    let mut snapshot: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--store-dir" => store_dir = Some(PathBuf::from(take_arg(args, &mut i, "--store-dir")?)),
            "--table" => table = Some(take_arg(args, &mut i, "--table")?),
            "--branch" => branch = Some(take_arg(args, &mut i, "--branch")?),
            "--tag" => tag = Some(take_arg(args, &mut i, "--tag")?),
            "--snapshot" => {
                let raw = take_arg(args, &mut i, "--snapshot")?;
                snapshot = Some(
                    raw.parse::<u64>()
                        .map_err(|_| format!("invalid --snapshot value: {raw}"))?,
                );
            }
            "-h" | "--help" => {
                print_usage();
                std::process::exit(0);
            }
            _ => {
                i += 1;
                continue;
            }
        }
        i += 1;
    }
    let store_dir = store_dir.ok_or_else(|| "missing --store-dir".to_string())?;
    let table = table.ok_or_else(|| "missing --table".to_string())?;
    Ok((
        CommonArgs {
            store_dir,
            table,
            table_ref: parse_ref(branch.clone(), tag.clone(), snapshot)?,
        },
        i,
        branch,
        tag,
        snapshot,
    ))
}

#[cfg(feature = "lakehouse-parquet")]
fn run_export(args: &[String]) -> Result<(), String> {
    use axion_arrow::{
        export_lakehouse_parquet, ParquetCompression, ParquetExportOptions,
    };

    let (common, _, _, _, _) = parse_common(args)?;
    let mut out_path: Option<PathBuf> = None;
    let mut compression = ParquetCompression::Snappy;
    let mut row_group_rows = 65_536usize;
    let mut statistics = true;
    let mut metadata = BTreeMap::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--out" => out_path = Some(PathBuf::from(take_arg(args, &mut i, "--out")?)),
            "--compression" => {
                let value = take_arg(args, &mut i, "--compression")?;
                compression = match value.to_ascii_lowercase().as_str() {
                    "snappy" => ParquetCompression::Snappy,
                    "uncompressed" | "none" => ParquetCompression::Uncompressed,
                    other => return Err(format!("unknown compression {other:?}")),
                };
            }
            "--row-group-rows" => {
                let value = take_arg(args, &mut i, "--row-group-rows")?;
                row_group_rows = value
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --row-group-rows value: {value}"))?;
            }
            "--no-stats" => statistics = false,
            "--metadata" => {
                let value = take_arg(args, &mut i, "--metadata")?;
                let (key, val) = value
                    .split_once('=')
                    .ok_or_else(|| format!("--metadata expects key=value, got {value:?}"))?;
                metadata.insert(key.to_string(), val.to_string());
            }
            "--store-dir" | "--table" | "--branch" | "--tag" | "--snapshot" => {
                i += 1;
            }
            _ => {}
        }
        i += 1;
    }
    let out_path = out_path.ok_or_else(|| "missing --out".to_string())?;
    let store = LocalObjectStore::open(&common.store_dir)
        .map_err(|e| format!("open store {}: {e}", common.store_dir.display()))?;
    let mut lh = Lakehouse::new(store);
    let options = ParquetExportOptions {
        compression,
        row_group_rows,
        statistics,
        metadata,
    };
    let bytes = export_lakehouse_parquet(&mut lh, &common.table, &common.table_ref, &options)
        .map_err(|e| e.to_string())?;
    std::fs::write(&out_path, &bytes)
        .map_err(|e| format!("write {}: {e}", out_path.display()))?;
    let rows = axion_arrow::parquet_file_summary(&bytes)
        .map_err(|e| e.to_string())?
        .num_rows;
    println!(
        "Exported {} rows from {} to {} ({} bytes, {:?})",
        rows,
        common.table,
        out_path.display(),
        bytes.len(),
        compression
    );
    Ok(())
}

#[cfg(not(feature = "lakehouse-parquet"))]
fn run_export(_args: &[String]) -> Result<(), String> {
    Err("export-parquet requires rebuilding axion with --features lakehouse-parquet".to_string())
}

#[cfg(feature = "lakehouse-parquet")]
fn run_import(args: &[String]) -> Result<(), String> {
    use axion_arrow::{import_lakehouse_parquet, ParquetImportMode, ParquetImportOptions};

    let (common, _, _, _, _) = parse_common(args)?;
    let mut in_path: Option<PathBuf> = None;
    let mut primary_key: Option<String> = None;
    let mut mode = ParquetImportMode::Append;
    let mut create_table = true;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--in" => in_path = Some(PathBuf::from(take_arg(args, &mut i, "--in")?)),
            "--primary-key" => primary_key = Some(take_arg(args, &mut i, "--primary-key")?),
            "--mode" => {
                let value = take_arg(args, &mut i, "--mode")?;
                mode = match value.to_ascii_lowercase().as_str() {
                    "append" => ParquetImportMode::Append,
                    "upsert" => ParquetImportMode::Upsert,
                    other => return Err(format!("unknown import mode {other:?}")),
                };
            }
            "--no-create" => create_table = false,
            "--store-dir" | "--table" | "--branch" | "--tag" | "--snapshot" => {
                i += 1;
            }
            _ => {}
        }
        i += 1;
    }
    let in_path = in_path.ok_or_else(|| "missing --in".to_string())?;
    let bytes = std::fs::read(&in_path)
        .map_err(|e| format!("read {}: {e}", in_path.display()))?;
    let branch = match &common.table_ref {
        TableRef::Branch(branch) => branch.clone(),
        TableRef::Tag(_) => return Err("import-parquet requires --branch, not --tag".to_string()),
        TableRef::Snapshot(_) => {
            return Err("import-parquet requires --branch, not --snapshot".to_string())
        }
    };
    let store = LocalObjectStore::open(&common.store_dir)
        .map_err(|e| format!("open store {}: {e}", common.store_dir.display()))?;
    let mut lh = Lakehouse::new(store);
    let id = import_lakehouse_parquet(
        &mut lh,
        &common.table,
        &branch,
        &bytes,
        &ParquetImportOptions {
            primary_key,
            mode,
            create_table,
        },
    )
    .map_err(|e| e.to_string())?;
    println!(
        "Imported {} into {} branch {} at manifest {}",
        in_path.display(),
        common.table,
        branch,
        id
    );
    Ok(())
}

#[cfg(not(feature = "lakehouse-parquet"))]
fn run_import(_args: &[String]) -> Result<(), String> {
    Err("import-parquet requires rebuilding axion with --features lakehouse-parquet".to_string())
}

#[cfg(feature = "lakehouse-parquet")]
fn run_import_table(args: &[String]) -> Result<(), String> {
    use axion_arrow::{
        import_table_engine_parquet, ParquetTableImportMode, ParquetTableImportOptions,
    };
    use axion_hal::OsEnv;
    use axion_schema::TableEngine;

    let mut data_dir: Option<PathBuf> = None;
    let mut prefix = "axion".to_string();
    let mut table: Option<String> = None;
    let mut in_path: Option<PathBuf> = None;
    let mut primary_key: Option<String> = None;
    let mut mode = ParquetTableImportMode::Append;
    let mut create_table = true;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" | "--store-dir" => {
                data_dir = Some(PathBuf::from(take_arg(args, &mut i, "--data-dir")?))
            }
            "--prefix" => prefix = take_arg(args, &mut i, "--prefix")?,
            "--table" => table = Some(take_arg(args, &mut i, "--table")?),
            "--in" => in_path = Some(PathBuf::from(take_arg(args, &mut i, "--in")?)),
            "--primary-key" => primary_key = Some(take_arg(args, &mut i, "--primary-key")?),
            "--mode" => {
                let value = take_arg(args, &mut i, "--mode")?;
                mode = match value.to_ascii_lowercase().as_str() {
                    "insert" => ParquetTableImportMode::Insert,
                    "append" => ParquetTableImportMode::Append,
                    "upsert" => ParquetTableImportMode::Upsert,
                    other => return Err(format!("unknown import mode {other:?}")),
                };
            }
            "--no-create" => create_table = false,
            _ => {}
        }
        i += 1;
    }
    let data_dir = data_dir.ok_or_else(|| "missing --data-dir".to_string())?;
    let table = table.ok_or_else(|| "missing --table".to_string())?;
    let in_path = in_path.ok_or_else(|| "missing --in".to_string())?;
    let bytes = std::fs::read(&in_path)
        .map_err(|e| format!("read {}: {e}", in_path.display()))?;
    let mut env = OsEnv::new(data_dir.clone())
        .map_err(|e| format!("open data dir {}: {e}", data_dir.display()))?;
    let mut engine = TableEngine::open(&mut env, &prefix)
        .map_err(|e| format!("open TableEngine prefix {prefix}: {e}"))?;
    let summary = import_table_engine_parquet(
        &mut engine,
        &table,
        &bytes,
        &ParquetTableImportOptions {
            primary_key,
            mode,
            create_table,
        },
    )
    .map_err(|e| e.to_string())?;
    println!(
        "Imported {} into table {} (prefix {}, created={}, inserted={}, updated={}, skipped={})",
        in_path.display(),
        summary.table,
        prefix,
        summary.created,
        summary.inserted,
        summary.updated,
        summary.skipped
    );
    Ok(())
}

#[cfg(not(feature = "lakehouse-parquet"))]
fn run_import_table(_args: &[String]) -> Result<(), String> {
    Err("import-table-parquet requires rebuilding axion with --features lakehouse-parquet".to_string())
}

#[cfg(feature = "lakehouse-datafusion")]
fn run_query(args: &[String]) -> Result<(), String> {
    use axion_arrow::query_lakehouse_sql_sync;

    let (common, _, _, _, _) = parse_common(args)?;
    let mut sql: Option<String> = None;
    let mut register_as: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--sql" => sql = Some(take_arg(args, &mut i, "--sql")?),
            "--as" => register_as = Some(take_arg(args, &mut i, "--as")?),
            "--store-dir" | "--table" | "--branch" | "--tag" | "--snapshot" => {
                i += 1;
            }
            _ => {}
        }
        i += 1;
    }
    let sql = sql.ok_or_else(|| "missing --sql".to_string())?;
    let register_as = register_as.unwrap_or_else(|| common.table.clone());
    let store = LocalObjectStore::open(&common.store_dir)
        .map_err(|e| format!("open store {}: {e}", common.store_dir.display()))?;
    let lh = Lakehouse::new(store);
    let result = query_lakehouse_sql_sync(
        lh,
        &common.table,
        common.table_ref,
        &register_as,
        &sql,
    )
    .map_err(|e| e.to_string())?;
    println!("{}", result.columns.join("\t"));
    for row in result.rows {
        let cells: Vec<String> = row
            .iter()
            .map(|value| match value {
                Value::Null => "NULL".to_string(),
                other => other.format_pg_text().unwrap_or_else(|| "NULL".to_string()),
            })
            .collect();
        println!("{}", cells.join("\t"));
    }
    Ok(())
}

#[cfg(not(feature = "lakehouse-datafusion"))]
fn run_query(_args: &[String]) -> Result<(), String> {
    Err("query requires rebuilding axion with --features lakehouse-datafusion".to_string())
}
