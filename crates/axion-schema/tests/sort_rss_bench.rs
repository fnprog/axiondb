use axion_hal::{Environment, FaultConfig, OsEnv};
use axion_schema::ExternalSorter;

fn vm_hwm_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            return rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok());
        }
    }
    None
}

#[test]
fn streaming_external_sort_keeps_peak_rss_bounded() {
    let logical_records: u64 = 120_000;
    let payload_bytes = 512usize;
    let logical_bytes = logical_records * (payload_bytes as u64 + 16);
    let baseline_kib = vm_hwm_kib();
    let root = std::env::temp_dir().join(format!(
        "axion-rss-bench-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let mut env = OsEnv::new(root.clone()).unwrap();
    let mut sorter = ExternalSorter::new("rss/runs", 1000);
    let mut written = 0u64;
    for i in 0..logical_records {
        // Deterministic shuffled payload key over 512 bytes; no all-input Vec is retained.
        let mut key = Vec::with_capacity(8);
        let shuffled = (i.wrapping_mul(2654435761)) & 0xFFFF_FFFF;
        key.extend_from_slice(&shuffled.to_be_bytes());
        key.extend_from_slice(&i.to_be_bytes());
        let mut value = vec![(i % 251) as u8; payload_bytes];
        value[..8].copy_from_slice(&i.to_be_bytes());
        sorter.push(&mut env, key, value).unwrap();
        written += 1;
    }
    let runs = sorter.run_count();
    let mut count = 0u64;
    let mut last_key: Option<Vec<u8>> = None;
    sorter
        .merge_into(&mut env, |key, _value| {
            if let Some(prev) = &last_key {
                assert!(prev <= &key, "spill merge order violated");
            }
            last_key = Some(key);
            count += 1;
            Ok(())
        })
        .unwrap();
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(written, count);
    assert!(runs > 50, "expected many spilled runs, got {runs}");
    let after_kib = vm_hwm_kib();
    if let (Some(before), Some(after)) = (baseline_kib, after_kib) {
        let delta_kib = after.saturating_sub(before);
        let delta_bytes = delta_kib * 1024;
        println!(
            "streaming_external_sort_keeps_peak_rss_bounded: logical_bytes={logical_bytes} runs={runs} peak_hwm_delta_bytes={delta_bytes} baseline_kib={before} after_kib={after}"
        );
        assert!(
            delta_bytes < logical_bytes / 4,
            "peak RSS delta {delta_bytes} bytes should be well below logical input {logical_bytes} bytes"
        );
    }
    assert!(env.list_files().is_empty(), "run files must be cleaned up");
    // Keep unused import check happy in non-Linux builds.
    let _ = FaultConfig::lossless();
}
