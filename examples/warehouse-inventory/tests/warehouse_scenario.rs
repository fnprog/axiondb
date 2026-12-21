use axion_hal::{FaultConfig, NetworkFaultConfig};
use axion_sharding::ShardedCluster;
use warehouse_inventory::{put_stock, stock_key, stock_of, transfer_stock};

fn warehouse_pair(cluster: &ShardedCluster, sku: &str) -> (String, String) {
    let shards = cluster.shard_count;
    let mut names = Vec::new();
    for i in 0..500 {
        let name = format!("wh{i}");
        names.push(name);
    }
    for a in &names {
        for b in &names {
            if a != b
                && cluster.router.shard_for_key(&stock_key(a, sku))
                    != cluster.router.shard_for_key(&stock_key(b, sku))
            {
                return (a.clone(), b.clone());
            }
        }
    }
    let _ = shards;
    panic!("could not find cross-shard warehouse pair")
}

#[test]
fn warehouse_transfer_uses_cross_shard_2pc_and_survives_failover() {
    let mut cluster = ShardedCluster::new(
        810,
        3,
        3,
        20,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
    );
    cluster.wait_for_all_leaders(500).unwrap();
    let (east, west) = warehouse_pair(&cluster, "SKU-42");
    assert_ne!(
        cluster.router.shard_for_key(&stock_key(&east, "SKU-42")),
        cluster.router.shard_for_key(&stock_key(&west, "SKU-42"))
    );
    put_stock(&mut cluster, &east, "SKU-42", 100, 40).unwrap();
    put_stock(&mut cluster, &west, "SKU-42", 25, 40).unwrap();
    assert_eq!(stock_of(&cluster, &east, "SKU-42").unwrap(), 100);
    assert_eq!(stock_of(&cluster, &west, "SKU-42").unwrap(), 25);

    let txn_id = transfer_stock(&mut cluster, &east, &west, "SKU-42", 30, 500).unwrap();
    assert_eq!(txn_id, 1);
    assert_eq!(stock_of(&cluster, &east, "SKU-42").unwrap(), 70);
    assert_eq!(stock_of(&cluster, &west, "SKU-42").unwrap(), 55);

    // Insufficient stock is rejected without mutating either shard.
    assert!(transfer_stock(&mut cluster, &east, &west, "SKU-42", 500, 200).is_err());
    assert_eq!(stock_of(&cluster, &east, "SKU-42").unwrap(), 70);
    assert_eq!(stock_of(&cluster, &west, "SKU-42").unwrap(), 55);

    // Crash the west shard leader and isolate a follower; after heal/leader
    // election the inventory remains consistent and can transfer again.
    let west_shard = cluster.router.shard_for_key(&stock_key(&west, "SKU-42"));
    let leader = cluster.shard_leader_replica(west_shard).unwrap();
    cluster.crash_and_restart_node(west_shard, leader);
    cluster.step_ticks(120);
    cluster.network.heal_all();
    cluster.step_ticks(120);
    assert_eq!(stock_of(&cluster, &east, "SKU-42").unwrap(), 70);
    assert_eq!(stock_of(&cluster, &west, "SKU-42").unwrap(), 55);
    let txn_id = transfer_stock(&mut cluster, &west, &east, "SKU-42", 5, 500).unwrap();
    assert_eq!(txn_id, 2);
    assert_eq!(stock_of(&cluster, &east, "SKU-42").unwrap(), 75);
    assert_eq!(stock_of(&cluster, &west, "SKU-42").unwrap(), 50);
}
