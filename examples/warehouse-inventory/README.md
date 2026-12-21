# Warehouse Inventory Example

Sharded, replicated warehouse stock transfer example using `axion-sharding`:
- multi-Raft shard groups with routed reads/writes
- cross-shard 2PC stock transfer with insufficient-stock rejection
- leader crash/restart, healing, and post-failover consistency checks

Run tests: `cargo test -p warehouse-inventory`
Run demo: `cargo run -p warehouse-inventory`
