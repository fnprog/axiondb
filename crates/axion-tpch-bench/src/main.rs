use axion_tpch_bench::{
    run_benchmark, DEFAULT_REPEATS, DEFAULT_SCALE, DEFAULT_SEED,
};

fn usage() -> &'static str {
    "Usage: axion-tpch-bench [--scale <factor>] [--seed <u64>] [--repeats <n>]\n\
     \n\
     Generates a deterministic TPC-H-like dataset, verifies table row counts,\n\
     runs adapted analytical queries, and prints timings, row counts, checksums.\n\
     \n\
     Defaults: --scale 0.01 --seed 42 --repeats 1"
}

fn parse_args() -> Result<(f64, u64, usize), String> {
    let mut scale = DEFAULT_SCALE;
    let mut seed = DEFAULT_SEED;
    let mut repeats = DEFAULT_REPEATS;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            "--scale" => {
                let value = args.next().ok_or("--scale requires a value")?;
                scale = value
                    .parse::<f64>()
                    .map_err(|_| format!("invalid scale '{value}'"))?;
            }
            "--seed" => {
                let value = args.next().ok_or("--seed requires a value")?;
                seed = value
                    .parse::<u64>()
                    .map_err(|_| format!("invalid seed '{value}'"))?;
            }
            "--repeats" => {
                let value = args.next().ok_or("--repeats requires a value")?;
                repeats = value
                    .parse::<usize>()
                    .map_err(|_| format!("invalid repeats '{value}'"))?;
            }
            other => return Err(format!("unknown argument '{other}'\n\n{}", usage())),
        }
    }
    Ok((scale, seed, repeats))
}

fn main() {
    let (scale, seed, repeats) = match parse_args() {
        Ok(v) => v,
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    };
    let report = match run_benchmark(scale, seed, repeats) {
        Ok(report) => report,
        Err(err) => {
            eprintln!("benchmark failed: {err}");
            std::process::exit(1);
        }
    };

    println!("AxionDB TPC-H-style benchmark");
    println!(
        "scale={} seed={} repeats={}",
        report.scale, report.seed, report.repeats
    );
    println!(
        "dataset_checksum=0x{:016x} generate_ms={:.3} setup_ms={:.3}",
        report.dataset_checksum, report.generate_ms, report.setup_ms
    );
    println!("table row counts (expected == actual):");
    for table in &report.tables {
        println!(
            "  {:<10} {:>8} / {:>8}",
            table.table, table.actual_rows, table.expected_rows
        );
    }
    println!(
        "{:<6} {:>8} {:>18} {:>12} {:>12} {:>12}",
        "query", "rows", "checksum", "min_ms", "mean_ms", "total_ms"
    );
    for query in &report.queries {
        println!(
            "{:<6} {:>8} 0x{:016x} {:>12.3} {:>12.3} {:>12.3}",
            query.name,
            query.rows,
            query.checksum,
            query.min_ms,
            query.mean_ms,
            query.total_ms
        );
    }
}
