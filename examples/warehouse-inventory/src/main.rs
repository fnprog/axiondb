use axion_hal::{FaultConfig, NetworkFaultConfig};
use axion_sharding::ShardedCluster;
use warehouse_inventory::{put_stock, stock_of, transfer_stock};

fn main() {
    let mut cluster = ShardedCluster::new(
        810,
        3,
        3,
        20,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
    );
    cluster.wait_for_all_leaders(500).unwrap();
    put_stock(&mut cluster, "east", "SKU-42", 100, 40).unwrap();
    put_stock(&mut cluster, "west", "SKU-42", 25, 40).unwrap();
    transfer_stock(&mut cluster, "east", "west", "SKU-42", 30, 500).unwrap();
    println!(
        "east={} west={}",
        stock_of(&cluster, "east", "SKU-42").unwrap(),
        stock_of(&cluster, "west", "SKU-42").unwrap()
    );
}
