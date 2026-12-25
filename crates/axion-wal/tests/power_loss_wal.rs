use axion_hal::{FaultConfig, IoError, SimEnv};
use axion_wal::Wal;

#[test]
fn test_wal_power_loss_faults_recover_valid_prefix_multiseed() {
    let base = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(5100);
    for off in 0..16u64 {
        let seed = base + off;
        let faults = FaultConfig {
            torn_write_prob_pct: 50,
            write_error_prob_pct: 12,
            sync_error_prob_pct: 0,
            corrupt_torn_tail_prob_pct: 50,
            out_of_order_dirty_prob_pct: 60,
            enospc_prob_pct: 12,
            short_write_prob_pct: 15,
            partial_sync_prob_pct: 0,
            rename_error_prob_pct: 0,
        };
        let mut env = SimEnv::new(seed, faults);
        let mut wal = None;
        for _ in 0..100 {
            match Wal::open(&mut env, "wal_prefix") {
                Ok(opened) => {
                    wal = Some(opened.0);
                    break;
                }
                Err(IoError::Interrupted) | Err(IoError::NoSpace) => continue,
                Err(err) => panic!("seed {seed}: open error {err}"),
            }
        }
        let mut wal = wal.unwrap_or_else(|| panic!("seed {seed}: open did not succeed"));
        let mut acknowledged: Vec<Vec<u8>> = Vec::new();
        for i in 0..24u8 {
            let payload = vec![i + 1; 12 + (i as usize % 5)];
            match wal.append(&payload) {
                Ok(_) => acknowledged.push(payload),
                Err(IoError::Interrupted) | Err(IoError::NoSpace) => {}
                Err(err) => panic!("seed {seed}: append error {err}"),
            }
        }
        drop(wal);
        env.crash();
        let (_wal, records, stats) = Wal::open(&mut env, "wal_prefix").unwrap();
        let recovered: Vec<Vec<u8>> = records.into_iter().map(|r| r.payload).collect();
        let matched = (0..=acknowledged.len()).any(|n| acknowledged[..n] == recovered[..]);
        assert!(
            matched,
            "seed {seed}: recovered {} records are not a valid acknowledged prefix (stats={stats:?})",
            recovered.len()
        );
        assert!(env.out_of_order_ops_persisted() > 0 || env.short_writes_injected() > 0 || acknowledged.is_empty());
    }
}
