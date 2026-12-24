use std::collections::BTreeMap;

use axion_db::KvCommand;
use axion_hal::{FaultConfig, NetworkFaultConfig};
use axion_sharding::{ShardRouter, ShardedCluster};
use axion_storage::{BatchOp, WriteBatch};

fn val(tag: &str, i: u64) -> Vec<u8> {
    format!("{tag}:{i:05}").into_bytes()
}

#[test]
fn test_shard_router_deterministic_and_batch_partitioning() {
    let router = ShardRouter::new(4);
    let mut counts = [0usize; 4];
    let mut keys_by_shard: Vec<Vec<Vec<u8>>> = vec![Vec::new(); 4];

    for i in 0..600u64 {
        let key = format!("route-key:{i:04}").into_bytes();
        let shard = router.shard_for_key(&key);
        assert_eq!(shard, router.shard_for_key(&key));
        assert!(shard < 4);
        counts[shard] += 1;
        if keys_by_shard[shard].len() < 3 {
            keys_by_shard[shard].push(key);
        }
    }
    assert!(counts.iter().all(|&count| count > 0), "all shards should receive keys");

    let mut batch = WriteBatch::new();
    for (shard, keys) in keys_by_shard.iter().enumerate() {
        batch.put(keys[0].clone(), val("put", shard as u64));
        batch.delete(keys[1].clone());
        batch.put(keys[2].clone(), val("put2", shard as u64));
    }

    let partitions = router.partition_batch(&batch);
    assert_eq!(partitions.len(), 4);
    let total_ops: usize = partitions.values().map(|b| b.len()).sum();
    assert_eq!(total_ops, batch.len());
    for (&shard, shard_batch) in &partitions {
        for op in shard_batch.ops() {
            let key = match op {
                BatchOp::Put { key, .. } | BatchOp::Delete { key } => key,
                BatchOp::DeleteRange { .. } => continue,
            };
            assert_eq!(router.shard_for_key(key), shard);
        }
    }
}

#[test]
fn test_multi_raft_shards_route_replicate_and_converge_under_faults() {
    let mut cluster = ShardedCluster::new(
        77,
        3,
        3,
        20,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
    );
    cluster.wait_for_all_leaders(500).unwrap();
    let all_ids = cluster.all_node_ids();
    assert_eq!(all_ids.len(), 9);

    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for i in 0..90u64 {
        let key = format!("item:{i:04}").into_bytes();
        let value = val("initial", i);
        assert!(cluster.put_routed(key.clone(), value.clone()).is_some());
        oracle.insert(key, value);
    }
    cluster.step_ticks(80);

    // Explicit multi-shard faults: isolate a follower in shard 0 and crash/restart
    // the leader of shard 1; shard 2 stays healthy.
    let leader0 = cluster.shard_leader_replica(0).unwrap();
    let faulty_replica = (0..3).find(|&r| r != leader0).unwrap();
    let isolated_id = cluster.node_id(0, faulty_replica);
    cluster.network.isolate_node(isolated_id, &all_ids);

    let old_leader1 = cluster.shard_leader_replica(1).unwrap();
    cluster.crash_and_restart_node(1, old_leader1);
    cluster.step_ticks(120);
    while cluster.shard_leader_replica(1).is_none() {
        cluster.step_tick();
    }

    for i in 0..30u64 {
        let key = format!("item:{:04}", (i * 7) % 90).into_bytes();
        if i % 5 == 0 {
            assert!(cluster.delete_routed(key.clone()).is_some());
            oracle.remove(&key);
        } else {
            let value = val("updated", i);
            assert!(cluster.put_routed(key.clone(), value.clone()).is_some());
            oracle.insert(key, value);
        }
    }
    cluster.step_ticks(100);

    cluster.network.heal_all();
    cluster.step_ticks(200);

    let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(
        cluster.scan_routed(b"\x00", b"\xff").unwrap(),
        expected,
        "sharded scan must match the global oracle after heal"
    );
    for (key, value) in &oracle {
        assert_eq!(
            cluster.get_routed(key).unwrap().as_ref(),
            Some(value),
            "routed point read diverged"
        );
    }

    // Every replica of every shard must converge to identical storage bytes.
    for shard in 0..3 {
        let mut canonical: Option<(u64, Vec<u8>)> = None;
        for replica in 0..3 {
            let node = cluster
                .replica_node(shard, replica)
                .expect("all replicas restarted/healthy after heal");
            let image = node.storage_image_bytes().unwrap();
            if let Some((applied, bytes)) = &canonical {
                assert_eq!(
                    node.last_applied(),
                    *applied,
                    "shard {shard} replica {replica} lagging after heal"
                );
                assert_eq!(
                    &image, bytes,
                    "shard {shard} replica {replica} storage image differs byte-for-byte"
                );
            } else {
                canonical = Some((node.last_applied(), image));
            }
        }
    }
}

fn keys_per_shard(router: &ShardRouter, per_shard: usize) -> Vec<Vec<Vec<u8>>> {
    let mut keys: Vec<Vec<Vec<u8>>> = vec![Vec::new(); router.shard_count()];
    let mut i = 0u64;
    while keys.iter().any(|list| list.len() < per_shard) {
        let key = format!("txn-key:{i:04}").into_bytes();
        let shard = router.shard_for_key(&key);
        if keys[shard].len() < per_shard {
            keys[shard].push(key);
        }
        i += 1;
    }
    keys
}

#[test]
fn test_cross_shard_transaction_commit_and_abort() {
    let mut cluster = ShardedCluster::new(
        88,
        3,
        3,
        25,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
    );
    cluster.wait_for_all_leaders(500).unwrap();
    let keys = keys_per_shard(&cluster.router, 3);

    // Seed two keys per shard through the routed path.
    for shard in 0..3 {
        assert!(cluster
            .put_routed(keys[shard][0].clone(), val("seed", shard as u64))
            .is_some());
        assert!(cluster
            .put_routed(keys[shard][1].clone(), val("seed2", shard as u64))
            .is_some());
    }
    cluster.step_ticks(80);

    // Cross-shard batch: update key 0 and delete key 1 on every shard.
    let mut batch = WriteBatch::new();
    for shard in 0..3 {
        batch.put(keys[shard][0].clone(), val("committed", shard as u64));
        batch.delete(keys[shard][1].clone());
    }
    let outcome = cluster.execute_transaction(&batch, 600).unwrap();
    assert_eq!(outcome.txn_id, 1);
    assert_eq!(outcome.shards, vec![0, 1, 2]);
    assert_eq!(outcome.commit_indices.len(), 3);
    cluster.step_ticks(50);

    for shard in 0..3 {
        assert_eq!(
            cluster.get_routed(&keys[shard][0]).unwrap(),
            Some(val("committed", shard as u64))
        );
        assert_eq!(cluster.get_routed(&keys[shard][1]).unwrap(), None);
        assert_eq!(
            cluster.leader_node(shard).unwrap().pending_txn_count(),
            0
        );
    }

    // Explicit prepare + abort: staged values must never become visible.
    let abort_batch = {
        let mut b = WriteBatch::new();
        for shard in 0..3 {
            b.put(keys[shard][2].clone(), val("aborted", shard as u64));
        }
        b
    };
    let txn_id = 999u64;
    let partitions = cluster.router.partition_batch(&abort_batch);
    let mut prepare_targets = BTreeMap::new();
    for (&shard, shard_batch) in &partitions {
        let index = cluster
            .propose_to_shard(
                shard,
                KvCommand::TxnPrepare {
                    txn_id,
                    batch: shard_batch.clone(),
                },
            )
            .unwrap();
        prepare_targets.insert(shard, index);
    }
    cluster.wait_until_applied(&prepare_targets, 400).unwrap();
    cluster.step_ticks(20);
    for shard in 0..3 {
        assert_eq!(cluster.get_routed(&keys[shard][2]).unwrap(), None);
        assert_eq!(cluster.leader_node(shard).unwrap().pending_txn_count(), 1);
    }

    let mut abort_targets = BTreeMap::new();
    for shard in 0..3 {
        let index = cluster
            .propose_to_shard(shard, KvCommand::TxnAbort { txn_id })
            .unwrap();
        abort_targets.insert(shard, index);
    }
    cluster.wait_until_applied(&abort_targets, 400).unwrap();
    cluster.step_ticks(20);
    for shard in 0..3 {
        assert_eq!(cluster.get_routed(&keys[shard][2]).unwrap(), None);
        assert_eq!(cluster.leader_node(shard).unwrap().pending_txn_count(), 0);
    }

    // Timeout during prepare must abort already-prepared shards (breaking shard 1 quorum).
    let all_ids = cluster.all_node_ids();
    for replica in 0..3 {
        let id = cluster.node_id(1, replica);
        cluster.network.isolate_node(id, &all_ids);
    }
    let mut timeout_batch = WriteBatch::new();
    for shard in 0..3 {
        timeout_batch.put(keys[shard][2].clone(), val("timeout", shard as u64));
    }
    let err = cluster.execute_transaction(&timeout_batch, 40).unwrap_err();
    assert!(err.contains("timed out"), "unexpected error: {err}");
    cluster.step_ticks(40);
    for shard in 0..3 {
        assert_eq!(
            cluster.get_routed(&keys[shard][2]).unwrap(),
            None,
            "aborted transaction became visible on shard {shard}"
        );
    }

    cluster.network.heal_all();
    cluster.step_ticks(200);
    for shard in 0..3 {
        assert_eq!(cluster.get_routed(&keys[shard][2]).unwrap(), None);
    }
}
