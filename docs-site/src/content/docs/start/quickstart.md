---
title: Quickstart
description: Start a local Postgres-compatible AxionDB server, embed it in Rust, or turn on search and offline-first sync in minutes.
---

Go from clone to running queries in under a minute — either as a Postgres-compatible server or
directly embedded inside your Rust application.

## Prerequisites

- **Rust stable** for building from source, or a prebuilt Linux archive from
  [GitHub Releases](https://github.com/fnprog/axiondb/releases).
- **`psql`** (or any PostgreSQL client) to connect over Postgres Wire v3.

## 1. Start a server and query with `psql`

```sh
git clone https://github.com/fnprog/axiondb.git
cd axiondb
cargo run -p axion-cli -- serve \
  --addr 127.0.0.1:5432 \
  --data-dir ./axion_data
```

In a second terminal, connect with any standard PostgreSQL client:

```sh
psql "host=127.0.0.1 port=5432" \
  -c "CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"

psql "host=127.0.0.1 port=5432" \
  -c "INSERT INTO items VALUES (1, 'widget')"

psql "host=127.0.0.1 port=5432" \
  -c "SELECT id, name FROM items WHERE id = 1"
```

:::note[Local development defaults]
The loopback command above uses plaintext defaults for fast local development. Before exposing
AxionDB to a network, follow [Installation & deployment](../../start/install/) for TLS,
authentication, encryption at rest, and strict JSON config.
:::

## 2. Embed it in Rust

The default `axion` crate is pure `std` with no network daemon or async runtime required. Add it
as a path dependency from your clone:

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

Transactions, savepoints, checkpoints, and schema inspection are all available through the same
handle. When you later need network access, point `axion serve` at the same directory.

## 3. Turn on capabilities as you need them

Enable full-text & vector search alongside a read-only SQL HTTP endpoint:

```sh
cargo run -p axion-cli -- serve \
  --profile server,search \
  --addr 127.0.0.1:5432 \
  --data-dir ./axion_data \
  --sql-http-addr 127.0.0.1:8080 \
  --sql-http-read-only
```

Or try the offline-first sync server with the bundled browser notes demo:

```sh
cargo run -p axion-sync-server
# open http://127.0.0.1:8787/examples/sync-notes/
```

## Next steps

- [Installation & deployment](../../start/install/) — prebuilt binaries, Docker, systemd,
  Kubernetes, and Helm.
- [SQL & protocols](../../guides/sql/) — queries, transactions, JSONB, PGWire v3, SQL HTTP, and
  Arrow IPC.
- [Search, vectors & hybrid queries](../../guides/search/) — BM25, HNSW, and combined SQL search.
- [Local-first sync](../../guides/sync/) — live subscriptions, offline writes, and TypeScript client.
- [Server & security](../../guides/server/) — TLS, SCRAM/JWT/OIDC/LDAP, RBAC, and row-level security.
- [Status & limitations](../../reference/status/) — current alpha scope and open roadmap items.
