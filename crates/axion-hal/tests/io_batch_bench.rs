#[cfg(target_os = "linux")]
#[test]
fn io_uring_completion_batch_benchmark() {
    use std::path::PathBuf;
    use std::time::Instant;

    use axion_hal::{AsyncStorageFile, BufferId, Environment, OsEnv, StorageFile};

    let dir: PathBuf =
        std::env::temp_dir().join(format!("axiondb_batch_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut env = match OsEnv::new_with_io_uring(dir.clone()) {
        Ok(env) => env,
        Err(err) => {
            println!("io_uring_completion_batch_benchmark skipped: {err}");
            return;
        }
    };
    let mut file = env.open_file("batch.dat").unwrap();
    let n = 256usize;
    let payload = vec![0x5Au8; 128];

    // Warm up ring/file setup so the measurement is steady-state completions.
    for round in 0..4 {
        let base = (round * n * payload.len()) as u64;
        for i in 0..n {
            file.submit_write_at(
                base + (i * payload.len()) as u64,
                BufferId(100 + i as u64),
                &payload,
            )
            .unwrap();
        }
        let mut drained = 0usize;
        while drained < n {
            let batch = file.poll_completions(n - drained).unwrap();
            assert!(!batch.is_empty());
            drained += batch.len();
        }
    }

    let rounds = 20usize;
    let mut batch_nanos = 0u128;
    let mut single_nanos = 0u128;
    let mut max_batch = 0usize;
    for round in 0..rounds {
        let base = ((round + 10) * n * payload.len()) as u64;
        for i in 0..n {
            file.submit_write_at(
                base + (i * payload.len()) as u64,
                BufferId(1000 + i as u64),
                &payload,
            )
            .unwrap();
        }
        let start = Instant::now();
        let mut total = 0usize;
        while total < n {
            let batch = file.poll_completions(n - total).unwrap();
            assert!(!batch.is_empty());
            max_batch = max_batch.max(batch.len());
            total += batch.len();
        }
        batch_nanos += start.elapsed().as_nanos();

        let base = ((round + 100) * n * payload.len()) as u64;
        for i in 0..n {
            file.submit_write_at(
                base + (i * payload.len()) as u64,
                BufferId(2000 + i as u64),
                &payload,
            )
            .unwrap();
        }
        let start = Instant::now();
        let mut total = 0usize;
        while total < n {
            let done = file.poll_completion().unwrap();
            assert!(done.is_some());
            total += 1;
        }
        single_nanos += start.elapsed().as_nanos();
    }
    file.sync_all().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    let avg_batch_us = batch_nanos / rounds as u128 / 1000;
    let avg_single_us = single_nanos / rounds as u128 / 1000;
    println!(
        "io_uring_completion_batching: completions={} max_batch={} avg_batch_drain_us={} avg_single_drain_us={}",
        n, max_batch, avg_batch_us, avg_single_us
    );
    assert_eq!(max_batch, n, "batch drain should harvest all ready completions");
    assert!(
        batch_nanos <= single_nanos.saturating_mul(2),
        "batch drain should not be slower than single completion polling"
    );
}
