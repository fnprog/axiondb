use std::collections::BTreeMap;

use axion_hal::{crc32c, FaultConfig, NetworkFaultConfig};
use axion_sharding::{
    ReadConsistency, ReshardOp, ReshardPhase, RoutingTable, ShardedCluster,
};

fn val(tag: &str, i: u64) -> Vec<u8> {
    format!("{tag}:{i:05}").into_bytes()
}

fn fresh_cluster(seed: u64) -> ShardedCluster {
    let mut cluster = ShardedCluster::new(
        seed,
        3,
        3,
        25,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
    );
    cluster.wait_for_all_leaders(600).unwrap();
    cluster.step_ticks(100);
    cluster
}

fn keys_in_token_band(start: u64, end: u64, count: usize) -> Vec<Vec<u8>> {
    let mut keys = Vec::with_capacity(count);
    let mut i = 0u64;
    while keys.len() < count {
        let key = format!("band-key:{i:06}").into_bytes();
        let token = crc32c(&key) as u64;
        if token >= start && token < end {
            keys.push(key);
        }
        i += 1;
        assert!(i < 5_000_000, "could not find enough keys in token band");
    }
    keys
}

fn leader_get(cluster: &ShardedCluster, shard: usize, key: &[u8]) -> Option<Vec<u8>> {
    let replica = cluster.shard_leader_replica(shard).unwrap();
    cluster
        .replica_node(shard, replica)
        .unwrap()
        .get(key)
        .unwrap()
}

fn finish_pending(cluster: &mut ShardedCluster) -> u64 {
    loop {
        let phase = cluster.pending_reshard().unwrap().phase;
        match phase {
            ReshardPhase::Snapshot => {
                let progress = cluster.reshard_copy_snapshot(2).unwrap();
                if progress.done {
                    assert_eq!(progress.phase, ReshardPhase::DualWrite);
                }
            }
            ReshardPhase::DualWrite => {
                cluster.reshard_cutover().unwrap();
            }
            ReshardPhase::Cleanup => {
                let version = cluster.routing_version().unwrap();
                cluster.reshard_cleanup().unwrap();
                return version;
            }
        }
    }
}

#[test]
fn test_split_range_dual_write_crash_cutover_and_cleanup() {
    let mut cluster = fresh_cluster(101);
    assert_eq!(cluster.enable_token_routing().unwrap(), 1);
    let initial = cluster.routing_table().unwrap().clone();
    assert_eq!(initial.ranges().len(), 3);
    let roundtrip = RoutingTable::decode(&initial.encode()).unwrap();
    assert_eq!(roundtrip, initial);

    let range0 = initial.ranges()[0].clone();
    assert_eq!(range0.shard, 0);
    let at_token = ((range0.start as u64 + range0.end_exclusive) / 2) as u32;
    let left = keys_in_token_band(range0.start as u64, at_token as u64, 5);
    let right = keys_in_token_band(at_token as u64, range0.end_exclusive, 6);
    let range1 = initial.ranges()[1].clone();
    let range2 = initial.ranges()[2].clone();
    let band1 = keys_in_token_band(range1.start as u64, range1.end_exclusive, 4);
    let band2 = keys_in_token_band(range2.start as u64, range2.end_exclusive, 4);

    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut idx = 0u64;
    for key in left
        .iter()
        .chain(right.iter())
        .chain(band1.iter())
        .chain(band2.iter())
    {
        let value = val("init", idx);
        idx += 1;
        assert!(cluster.put_routed(key.clone(), value.clone()).is_some());
        oracle.insert(key.clone(), value);
    }
    cluster.step_ticks(80);

    let op_id = cluster
        .begin_reshard(ReshardOp::Split {
            at_token,
            new_owner: 2,
        })
        .unwrap();
    assert_eq!(op_id, 1);
    assert_eq!(cluster.pending_reshard().unwrap().phase, ReshardPhase::Snapshot);
    assert!(cluster.pending_reshard().unwrap().dual_write_active());

    let mut copied = 0usize;
    loop {
        let progress = cluster.reshard_copy_snapshot(3).unwrap();
        copied += progress.copied_this_step;
        if progress.done {
            assert_eq!(progress.phase, ReshardPhase::DualWrite);
            assert_eq!(progress.copied_keys, right.len() as u64);
            break;
        }
    }
    assert_eq!(copied, right.len());

    // Dual writes while the split is pending: update and delete keys in the moving span.
    let updated_key = right[0].clone();
    let updated_value = val("dual", 9);
    assert!(cluster
        .put_routed(updated_key.clone(), updated_value.clone())
        .is_some());
    oracle.insert(updated_key.clone(), updated_value.clone());
    let deleted_key = right[1].clone();
    assert!(cluster.delete_routed(deleted_key.clone()).is_some());
    oracle.remove(&deleted_key);
    cluster.step_ticks(80);
    assert!(cluster.dual_writes >= 2);
    assert_eq!(
        leader_get(&cluster, 0, &updated_key),
        Some(updated_value.clone())
    );
    assert_eq!(
        leader_get(&cluster, 2, &updated_key),
        Some(updated_value.clone()),
        "destination shard must receive dual writes before cutover"
    );
    assert_eq!(leader_get(&cluster, 2, &deleted_key), None);
    assert_eq!(
        cluster.get_routed(&updated_key).unwrap(),
        Some(updated_value.clone())
    );

    // Coordinator crash in DualWrite resumes old routing version and pending phase.
    cluster.crash_reshard().unwrap();
    assert_eq!(cluster.routing_version(), Some(1));
    assert_eq!(
        cluster.pending_reshard().unwrap().phase,
        ReshardPhase::DualWrite
    );

    let version = cluster.reshard_cutover().unwrap();
    assert_eq!(version, 2);
    let after_cutover = cluster.routing_table().unwrap();
    assert_eq!(after_cutover.shard_for_key(&right[0]), 2);
    assert_eq!(after_cutover.shard_for_key(&left[0]), 0);
    assert_eq!(after_cutover.shard_for_key(&band1[0]), 1);
    assert_eq!(after_cutover.shard_for_key(&band2[0]), 2);

    // Crash again after cutover but before stale-copy cleanup.
    cluster.crash_reshard().unwrap();
    assert_eq!(cluster.routing_version(), Some(2));
    assert_eq!(cluster.pending_reshard().unwrap().phase, ReshardPhase::Cleanup);
    let deleted_stale = cluster.reshard_cleanup().unwrap();
    assert!(deleted_stale >= 4);
    assert!(cluster.pending_reshard().is_none());
    assert_eq!(cluster.reshard_ops_completed, 1);

    let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    assert_eq!(cluster.scan_routed(b"\x00", b"\xff").unwrap(), expected);
    for (key, value) in &oracle {
        assert_eq!(cluster.get_routed(key).unwrap().as_ref(), Some(value));
    }
    // Stale copies on the old owner are removed; untouched left-side keys remain.
    assert_eq!(leader_get(&cluster, 0, &updated_key), None);
    assert_eq!(leader_get(&cluster, 0, &left[0]), oracle.get(&left[0]).cloned());
}

#[test]
fn test_move_range_with_2pc_during_rebalance_node_crash_and_partition() {
    let mut cluster = fresh_cluster(102);
    assert_eq!(cluster.enable_token_routing().unwrap(), 1);
    let initial = cluster.routing_table().unwrap().clone();
    let range0 = initial.ranges()[0].clone();
    let mid = ((range0.start as u64 + range0.end_exclusive) / 2) as u32;
    let moved_keys = keys_in_token_band(range0.start as u64, mid as u64, 5);
    let stay_keys = keys_in_token_band(mid as u64, range0.end_exclusive, 5);
    let range1 = initial.ranges()[1].clone();
    let range2 = initial.ranges()[2].clone();
    let band1 = keys_in_token_band(range1.start as u64, range1.end_exclusive, 4);
    let band2 = keys_in_token_band(range2.start as u64, range2.end_exclusive, 4);

    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut idx = 0u64;
    for key in moved_keys
        .iter()
        .chain(stay_keys.iter())
        .chain(band1.iter())
        .chain(band2.iter())
    {
        let value = val("seed", idx);
        idx += 1;
        assert!(cluster.put_routed(key.clone(), value.clone()).is_some());
        oracle.insert(key.clone(), value);
    }
    cluster.step_ticks(80);

    assert!(cluster
        .begin_reshard(ReshardOp::Move {
            start_token: 0,
            end_exclusive: mid as u64,
            new_owner: 2,
        })
        .is_ok());
    // Copy one chunk only, leaving the move in Snapshot with dual writes active.
    let progress = cluster.reshard_copy_snapshot(2).unwrap();
    assert!(!progress.done);
    assert_eq!(progress.phase, ReshardPhase::Snapshot);
    // Crash mid-snapshot: cursor and partial progress resume idempotently.
    cluster.crash_reshard().unwrap();
    assert_eq!(cluster.routing_version(), Some(1));
    let resumed = cluster.pending_reshard().unwrap();
    assert_eq!(resumed.phase, ReshardPhase::Snapshot);
    assert_eq!(resumed.copied_keys, 2);
    assert!(resumed.snapshot_cursor.is_some());

    // Cross-shard 2PC spanning old owner 0, destination 2, and shard 1 while rebalancing.
    let moved_key = moved_keys[0].clone();
    let stay_key = stay_keys[0].clone();
    let shard1_key = band1[0].clone();
    let shard2_key = band2[0].clone();
    let mut batch = axion_storage::WriteBatch::new();
    let updates = [
        (moved_key.clone(), val("txn-moved", 1)),
        (stay_key.clone(), val("txn-stay", 2)),
        (shard1_key.clone(), val("txn-s1", 3)),
        (shard2_key.clone(), val("txn-s2", 4)),
    ];
    for (key, value) in &updates {
        batch.put(key.clone(), value.clone());
    }
    let outcome = cluster.execute_transaction(&batch, 600).unwrap();
    assert_eq!(outcome.shards, vec![0, 1, 2]);
    assert_eq!(outcome.commit_indices.len(), 3);
    cluster.step_ticks(80);
    for (key, value) in updates {
        oracle.insert(key, value);
    }
    for shard in 0..3 {
        assert_eq!(
            cluster.leader_node(shard).unwrap().pending_txn_count(),
            0
        );
    }
    assert_eq!(
        cluster.get_routed(&moved_key).unwrap().as_ref(),
        oracle.get(&moved_key)
    );

    // Partition a source follower and crash/restart the destination leader mid-operation.
    let all_ids = cluster.all_node_ids();
    let source_leader = cluster.shard_leader_replica(0).unwrap();
    let source_follower = (0..3).find(|&r| r != source_leader).unwrap();
    let isolated_id = cluster.node_id(0, source_follower);
    cluster.network.isolate_node(isolated_id, &all_ids);
    let dest_leader = cluster.shard_leader_replica(2).unwrap();
    cluster.crash_and_restart_node(2, dest_leader);

    loop {
        let p = cluster.reshard_copy_snapshot(2).unwrap();
        if p.done {
            break;
        }
    }
    // Another dual write after the destination leadership recovery.
    let moved_key2 = moved_keys[1].clone();
    let dual_value = val("dual-after-crash", 11);
    assert!(cluster
        .put_routed(moved_key2.clone(), dual_value.clone())
        .is_some());
    oracle.insert(moved_key2.clone(), dual_value);
    cluster.step_ticks(80);
    assert!(cluster.dual_writes >= 1);

    let version = cluster.reshard_cutover().unwrap();
    assert_eq!(version, 2);
    assert_eq!(cluster.routing_table().unwrap().shard_for_key(&moved_key), 2);
    assert_eq!(cluster.routing_table().unwrap().shard_for_key(&stay_key), 0);
    cluster.reshard_cleanup().unwrap();
    assert!(cluster.pending_reshard().is_none());

    cluster.network.heal_all();
    cluster.step_ticks(400);

    let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    assert_eq!(cluster.scan_routed(b"\x00", b"\xff").unwrap(), expected);
    for (key, value) in &oracle {
        assert_eq!(cluster.get_routed(key).unwrap().as_ref(), Some(value));
    }
    assert_eq!(leader_get(&cluster, 0, &moved_key), None);
    assert_eq!(
        leader_get(&cluster, 0, &stay_key),
        oracle.get(&stay_key).cloned()
    );
    assert_eq!(
        leader_get(&cluster, 2, &moved_key),
        oracle.get(&moved_key).cloned()
    );
    assert_eq!(
        leader_get(&cluster, 2, &moved_key2),
        oracle.get(&moved_key2).cloned()
    );
    // Every replica converges byte-for-byte after heal.
    for shard in 0..3 {
        let mut canonical: Option<Vec<u8>> = None;
        for replica in 0..3 {
            let node = cluster.replica_node(shard, replica).unwrap();
            let image = node.storage_image_bytes().unwrap();
            if let Some(expected_image) = &canonical {
                assert_eq!(&image, expected_image, "shard {shard} replica {replica} diverged");
            } else {
                canonical = Some(image);
            }
        }
    }
}

#[test]
fn test_merge_adjacent_ranges_and_routing_consistency() {
    let mut cluster = fresh_cluster(103);
    assert_eq!(cluster.enable_token_routing().unwrap(), 1);
    let initial = cluster.routing_table().unwrap().clone();
    let boundary = initial.ranges()[0].end_exclusive as u32;
    let band0 = keys_in_token_band(
        initial.ranges()[0].start as u64,
        initial.ranges()[0].end_exclusive,
        4,
    );
    let band1 = keys_in_token_band(
        initial.ranges()[1].start as u64,
        initial.ranges()[1].end_exclusive,
        4,
    );
    let band2 = keys_in_token_band(
        initial.ranges()[2].start as u64,
        initial.ranges()[2].end_exclusive,
        4,
    );
    let mut oracle = BTreeMap::new();
    let mut idx = 0u64;
    for key in band0.iter().chain(band1.iter()).chain(band2.iter()) {
        let value = val("merge", idx);
        idx += 1;
        assert!(cluster.put_routed(key.clone(), value.clone()).is_some());
        oracle.insert(key.clone(), value);
    }
    cluster.step_ticks(80);

    let _op_id = cluster
        .begin_reshard(ReshardOp::Merge {
            boundary_token: boundary,
            new_owner: 0,
        })
        .unwrap();
    let pending = cluster.pending_reshard().unwrap().clone();
    assert_eq!(pending.old_owners, vec![0, 1]);
    assert_eq!(pending.dest, 0);
    let version = finish_pending(&mut cluster);
    assert_eq!(version, 2);
    let table = cluster.routing_table().unwrap();
    assert_eq!(table.ranges().len(), 2);
    assert_eq!(table.shard_for_key(&band0[0]), 0);
    assert_eq!(table.shard_for_key(&band1[0]), 0);
    assert_eq!(table.shard_for_key(&band2[0]), 2);
    assert!(cluster.pending_reshard().is_none());

    let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    assert_eq!(cluster.scan_routed(b"\x00", b"\xff").unwrap(), expected);
    for (key, value) in &oracle {
        assert_eq!(cluster.get_routed(key).unwrap().as_ref(), Some(value));
    }
    // Old owner 1 no longer holds stale copies after cleanup.
    for key in &band1 {
        assert_eq!(leader_get(&cluster, 1, key), None);
        assert!(leader_get(&cluster, 0, key).is_some());
    }
}

#[test]
fn test_follower_reads_read_index_lease_and_rejection() {
    let mut cluster = fresh_cluster(104);
    let key = b"follower-read-key".to_vec();
    let value = val("follower", 7);
    assert!(cluster.put_routed(key.clone(), value.clone()).is_some());
    cluster.step_ticks(120);

    let linear = cluster
        .get_routed_with_consistency(&key, ReadConsistency::Linearizable)
        .unwrap();
    assert!(linear.served_by_leader);
    assert_eq!(linear.value.as_ref(), Some(&value));
    assert_eq!(linear.lag_entries, 0);

    let follower = cluster
        .get_routed_with_consistency(
            &key,
            ReadConsistency::FollowerRead {
                max_staleness_entries: 0,
                max_staleness_ticks: 60,
            },
        )
        .unwrap();
    assert!(!follower.served_by_leader);
    assert_eq!(follower.value.as_ref(), Some(&value));
    assert_eq!(follower.lag_entries, 0);
    assert!(follower.lease_age_ticks <= 60);
    assert_eq!(cluster.follower_reads_served, 1);

    // Make one follower lag behind via isolation, then write on the leader.
    let all_ids = cluster.all_node_ids();
    let shard = cluster.shard_for_key_current(&key);
    let leader_replica = cluster.shard_leader_replica(shard).unwrap();
    let isolated_replica = (0..3).find(|&r| r != leader_replica).unwrap();
    let isolated_id = cluster.node_id(shard, isolated_replica);
    cluster.network.isolate_node(isolated_id, &all_ids);
    for i in 0..5u64 {
        let k = format!("lag-key:{i}").into_bytes();
        assert!(cluster.put_routed(k, val("lag", i)).is_some());
    }
    cluster.step_ticks(15);
    let second = cluster
        .get_routed_follower(&key, 0, 60)
        .unwrap();
    assert!(!second.served_by_leader);
    assert_eq!(second.value.as_ref(), Some(&value));
    assert_eq!(second.lag_entries, 0, "read must pick caught-up replica");

    // Isolate both followers (and expire their lease/role) so follower reads reject.
    for replica in 0..3 {
        if replica != leader_replica {
            let id = cluster.node_id(shard, replica);
            cluster.network.isolate_node(id, &all_ids);
        }
    }
    cluster.step_ticks(90);
    let rejected = cluster.get_routed_follower(&key, 0, 5);
    assert!(
        rejected.is_err(),
        "follower read should reject without a live caught-up follower"
    );
    assert!(rejected.unwrap_err().contains("no follower"));
    assert_eq!(cluster.follower_reads_rejected, 1);

    cluster.network.heal_all();
    cluster.step_ticks(300);
    let recovered = cluster.get_routed_follower(&key, 100, 60).unwrap();
    assert_eq!(recovered.value.as_ref(), Some(&value));
    assert!(!recovered.served_by_leader);
}
