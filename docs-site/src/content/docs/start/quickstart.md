---
title: Quickstart
description: Build AxionDB, replay the deterministic WAL simulator, run embedded Rust, and start a local PGWire server.
---

:::caution[Alpha software]
This guide starts from the repository or a prebuilt alpha release. The loopback server uses
plaintext/unauthenticated defaults for local development only. Do **not** expose it to a
network; use [Installation & deployment](../../start/install/) and the production runbook for
TLS, authentication, encryption and backups.
:::

## Prerequisites

- Linux (x86_64 or aarch64) for prebuilt artifacts; Rust stable for source builds.
- A C toolchain/linker for building `ring`. On Ubuntu CI we install `lld`, but it is optional
  for a normal build.
- `psql` (or any PostgreSQL client) if you want to connect over PGWire.
- Git, and Python 3 for the optional QA/benchmark harnesses.

## 1. Run the deterministic simulator

From a clone of the repository:

```sh
git clone https://github.com/fnprog/axiondb.git
cd axiondb
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

You should see a summary beginning with `AxionDB WAL DST PASSED`. The operation count, crashes,
torn writes, corrupted tails and recovered records are deterministic for that seed and operation
count; `elapsed_ms` varies by machine. Try another seed or cycle count to replay a different
schedule.

The 5-node Raft network simulator is also built in:

```sh
cargo run -p axion-cli -- cluster-sim --nodes 5 --ticks 2000 --seed 42
```

## 2. Use it embedded (Rust)

The default `axion` crate is `std`-only and does not pull in a server or async runtime. The
workspace crates are not published to crates.io yet, so use a path dependency (or the
repository) for now:

```toml
# Cargo.toml
[dependencies]
axion = { path = "../axiondb/crates/axion" }
```

```rust
use axion::Axion;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut db = Axion::open("./app")?;
    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")?;
    db.execute_sql("INSERT INTO items VALUES (1, 'widget')")?;
    let rows = db.query("SELECT name FROM items WHERE id = 1")?;
    println!("{rows:?}");
    Ok(())
}
```

Transactions, savepoints, checkpoint/reopen, schema inspection and optional `graph` /
`hybrid` / `analytics` facade features are available from the same handle. See
[Architecture & DST](../../reference/architecture/) and the repository
[`docs/facade.md`](https://github.com/fnprog/axiondb/blob/main/docs/facade.md).

## 3. Start a local server

From the repository root:

```sh
# terminal 1 — plaintext loopback development server
cargo run -p axion-cli -- serve \
  --addr 127.0.0.1:5432 \
  --data-dir ./axion_data

# terminal 2 — connect with any PostgreSQL client
psql "host=127.0.0.1 port=5432" -c "CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"
psql "host=127.0.0.1 port=5432" -c "INSERT INTO items VALUES (1, 'widget')"
psql "host=127.0.0.1 port=5432" -c "SELECT name FROM items WHERE id = 1"
```

The default profile is `server`, which serves PGWire and the shared engine. You can add
capabilities explicitly — unknown or uncompiled tokens fail closed before binding:

```sh
cargo run -p axion-cli -- serve \
  --profile server,search \
  --addr 127.0.0.1:5432 \
  --data-dir ./axion_data \
  --sql-http-addr 127.0.0.1:8080 \
  --sql-http-read-only
```

For the local-first notes demo:

```sh
cargo run -p axion-sync-server
# open http://127.0.0.1:8787/examples/sync-notes/
```

## 4. What to read next

- [Installation & deployment](../../start/install/) — release archives, containers, systemd,
  Kubernetes/Helm, and production configuration.
- [SQL & protocols](../../guides/sql/) — SQL surface, transactions, types, PGWire and SQL HTTP.
- [Server & security](../../guides/server/) — strict config, TLS, SCRAM/JWT/OIDC/LDAP, RBAC/RLS.
- [Status & limitations](../../reference/status/) — what is solid today and what is not.

## Verify the build yourself

```sh
cargo check --workspace --all-targets
cargo test --workspace
cargo nextest run --workspace   # matches CI if nextest is installed
cargo test --workspace --doc
```

Optional feature matrices (Arrow/Parquet/DataFusion, lakehouse HTTP/TLS, etc.) and the
bounded QA/soak harnesses are documented in the repository
[`README.md`](https://github.com/fnprog/axiondb#readme) and
[`docs/testing-dst.md`](https://github.com/fnprog/axiondb/blob/main/docs/testing-dst.md).
