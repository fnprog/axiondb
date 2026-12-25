//! Tiny guest probe used by scripts/qemu_powercut.py for VM power-cut tests.
//! Build for the static musl target and run inside QEMU with the data dir on a
//! raw ext4 virtio disk. `write` acknowledges synced Always-policy puts; `verify`
//! checks every acknowledged key after reboot and prints VERIFY_OK.

use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use axion_hal::OsEnv;
use axion_storage::{
    repair_lsm_store, verify_lsm_store, CompactionStrategy, LsmConfig, LsmStore, RepairOptions,
    StorageEngine, SyncPolicy,
};

const PREFIX: &str = "pc";
const VALUE_BYTES: usize = 48;

fn key_for(i: u64) -> Vec<u8> {
    format!("key:{i:010}").into_bytes()
}

fn value_for(i: u64) -> Vec<u8> {
    let mut v = format!("val:{i:010}:").into_bytes();
    v.resize(VALUE_BYTES, b'p');
    v
}

fn config() -> LsmConfig {
    LsmConfig {
        compaction: CompactionStrategy::SizeTiered { max_tables: 4 },
        manifest_backup: true,
        sync_policy: SyncPolicy::Always,
        ..LsmConfig::default()
    }
}

fn hold_forever() -> ! {
    loop {
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        println!("USAGE: powercut_probe write|verify <dir> [acked] [total]");
        hold_forever();
    }
    let mode = args[1].as_str();
    let dir = PathBuf::from(&args[2]);
    let cfg = config();
    match mode {
        "write" => {
            let total: u64 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(400);
            let mut env = match OsEnv::new(dir) {
                Ok(env) => env,
                Err(err) => {
                    println!("PROBE_OPEN_ERR {err}");
                    hold_forever();
                }
            };
            let mut store = match LsmStore::open_with_config(&mut env, PREFIX, cfg) {
                Ok(store) => store,
                Err(err) => {
                    println!("PROBE_OPEN_ERR {err}");
                    hold_forever();
                }
            };
            for i in 0..total {
                if let Err(err) = store.put(&key_for(i), &value_for(i)) {
                    println!("PROBE_PUT_ERR {i} {err}");
                    hold_forever();
                }
                if i % 25 == 24 {
                    if let Err(err) = store.checkpoint(&mut env) {
                        println!("PROBE_CKPT_ERR {i} {err}");
                        hold_forever();
                    }
                }
                println!("ACK {i}");
                let _ = std::io::stdout().flush();
            }
            println!("WRITE_DONE {total}");
            let _ = std::io::stdout().flush();
            hold_forever();
        }
        "verify" => {
            let acked: u64 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
            let mut env = match OsEnv::new(dir) {
                Ok(env) => env,
                Err(err) => {
                    println!("VERIFY_FAIL open env: {err}");
                    println!("VERIFY_DONE");
                    hold_forever();
                }
            };
            match verify_lsm_store(&mut env, PREFIX) {
                Ok(report) => println!(
                    "PRE_VERIFY ok={} ssts={} wal_records={} issues={}",
                    report.is_ok(),
                    report.checked_ssts,
                    report.checked_wal_records,
                    report.issues.len()
                ),
                Err(err) => println!("PRE_VERIFY_ERR {err}"),
            }
            let mut repair_ok = false;
            for _ in 0..20 {
                match repair_lsm_store(
                    &mut env,
                    PREFIX,
                    RepairOptions {
                        salvage_corrupt_ssts: false,
                        remove_orphans: true,
                    },
                ) {
                    Ok(r) => {
                        println!(
                            "REPAIR ok tmp_removed={} truncated_wal={} wal_corrupt={} orphans={} dropped={:?} remaining={}",
                            r.removed_tmp_files,
                            r.truncated_wal_bytes,
                            r.wal_corruption_detected,
                            r.removed_orphan_files,
                            r.dropped_corrupt_ssts,
                            r.remaining_issues.len()
                        );
                        repair_ok = r.remaining_issues.is_empty() && r.dropped_corrupt_ssts.is_empty();
                        break;
                    }
                    Err(err) => println!("REPAIR_ERR {err}"),
                }
            }
            let store = match LsmStore::open_with_config(&mut env, PREFIX, cfg) {
                Ok(store) => store,
                Err(err) => {
                    println!("VERIFY_FAIL open store: {err}");
                    println!("VERIFY_DONE");
                    hold_forever();
                }
            };
            let rows = match store.scan(b"", b"\xff") {
                Ok(rows) => rows,
                Err(err) => {
                    println!("VERIFY_FAIL scan: {err}");
                    println!("VERIFY_DONE");
                    hold_forever();
                }
            };
            let mut missing = 0u64;
            for i in 0..acked {
                let want_key = key_for(i);
                let found = rows.iter().find(|(k, _)| k == &want_key);
                match found {
                    Some((_, v)) if v == &value_for(i) => {}
                    _ => missing += 1,
                }
            }
            let mut bad = 0u64;
            for (k, v) in &rows {
                let text = String::from_utf8_lossy(k);
                let Some(id) = text.strip_prefix("key:").and_then(|s| s.parse::<u64>().ok()) else {
                    bad += 1;
                    continue;
                };
                if v != &value_for(id) {
                    bad += 1;
                }
            }
            let ok = repair_ok && missing == 0 && bad == 0;
            println!(
                "VERIFY acked={acked} rows={} missing={missing} bad={bad} repair_ok={repair_ok}",
                rows.len()
            );
            println!("{}", if ok { "VERIFY_OK" } else { "VERIFY_FAIL" });
            let _ = std::io::stdout().flush();
            println!("VERIFY_DONE");
            let _ = std::io::stdout().flush();
            drop(store);
            hold_forever();
        }
        other => {
            println!("UNKNOWN_MODE {other}");
            hold_forever();
        }
    }
}
