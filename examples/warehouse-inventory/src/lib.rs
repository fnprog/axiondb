//! Replicated sharded inventory helpers built on `axion-sharding` 2PC.

use axion_sharding::ShardedCluster;
use axion_storage::WriteBatch;

pub fn stock_key(warehouse: &str, sku: &str) -> Vec<u8> {
    format!("inv:{warehouse}:{sku}").into_bytes()
}

pub fn decode_stock(bytes: &[u8]) -> Result<u64, String> {
    Ok(u64::from_be_bytes(
        bytes
            .try_into()
            .map_err(|_| "corrupt stock value".to_string())?,
    ))
}

pub fn put_stock(
    cluster: &mut ShardedCluster,
    warehouse: &str,
    sku: &str,
    quantity: u64,
    wait_ticks: u64,
) -> Result<(), String> {
    let key = stock_key(warehouse, sku);
    cluster
        .put_routed(key, quantity.to_be_bytes().to_vec())
        .ok_or_else(|| "no shard leader".to_string())?;
    cluster.step_ticks(wait_ticks);
    Ok(())
}

pub fn stock_of(
    cluster: &ShardedCluster,
    warehouse: &str,
    sku: &str,
) -> Result<u64, String> {
    let key = stock_key(warehouse, sku);
    match cluster.get_routed(&key)? {
        Some(bytes) => decode_stock(&bytes),
        None => Ok(0),
    }
}

/// Atomically transfers stock between two warehouses (possibly different shards).
pub fn transfer_stock(
    cluster: &mut ShardedCluster,
    from_warehouse: &str,
    to_warehouse: &str,
    sku: &str,
    quantity: u64,
    max_ticks: u64,
) -> Result<u64, String> {
    let from_key = stock_key(from_warehouse, sku);
    let to_key = stock_key(to_warehouse, sku);
    let from_stock = match cluster.get_routed(&from_key)? {
        Some(bytes) => decode_stock(&bytes)?,
        None => 0,
    };
    if from_stock < quantity {
        return Err(format!(
            "insufficient stock at {from_warehouse}: have {from_stock}, need {quantity}"
        ));
    }
    let to_stock = match cluster.get_routed(&to_key)? {
        Some(bytes) => decode_stock(&bytes)?,
        None => 0,
    };
    let to_stock = to_stock
        .checked_add(quantity)
        .ok_or_else(|| "warehouse stock overflow".to_string())?;
    let mut batch = WriteBatch::new();
    batch.put(from_key, (from_stock - quantity).to_be_bytes().to_vec());
    batch.put(to_key, to_stock.to_be_bytes().to_vec());
    let outcome = cluster.execute_transaction(&batch, max_ticks)?;
    cluster.step_ticks(20);
    Ok(outcome.txn_id)
}
