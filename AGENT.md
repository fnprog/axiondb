# AGENT.md — Repository Rules for AI Agents & Contributors

## 1. Determinism Invariants (Core Kernel)

Inside `crates/axion-hal` (excluding `fs_env.rs`), `crates/axion-wal`, and `crates/axion-storage`:

- **No wall-clock time**: Never call `std::time::SystemTime`, `std::time::Instant`, or sleep functions. Always use `Environment::now()` (`VirtualTimestamp`) and `Scheduler`.
- **No OS entropy**: Never use `rand::thread_rng()`, `getrandom`, or non-seeded randomness. Always use `Environment::random_u64()` or `DeterministicRng`.
- **No non-deterministic iteration**: Never iterate over `std::collections::HashMap` or `std::collections::HashSet` in logic that affects state, WAL order, or outputs. Use `BTreeMap` and `BTreeSet`.
- **No direct OS I/O**: Never call `std::fs` or `std::net` outside `crates/axion-hal/src/fs_env.rs` (and temporary test directories in explicit `OsEnv` integration tests). All I/O must go through `Environment` and `StorageFile`.
- **No un-simulated async runtimes**: Do not pull `tokio` or multi-threaded executors into the kernel. The core state machine is single-threaded and deterministic.
- **Sync kernel**: The same determinism invariants apply to `crates/axion-sync` (no wall clock, OS entropy, nondeterministic map iteration, direct OS I/O, or async runtime). Its replica/authority state machines are explicit and event-driven so DST can drive them over `SimEnv`/`SimNetwork`.

## 2. Trait & Crate Boundaries

- Keep `StorageEngine` in `axion-storage` minimal and focused on transactional row operations (`get`, `put`, `delete`, `scan`, `flush`).
- Never leak Arrow, Parquet, DataFusion, or columnar batch methods into `StorageEngine`. Columnar capabilities belong behind the separate, optional `ColumnarExport` trait and feature-gated crates.
- Keep kernel crates dependency-free (`std` only) unless an explicit architectural decision adds a vetted dependency.
- **Edge-crate security dependency decision (2026-12-18)**: `axion-pgwire` may depend on external crates for SCRAM-SHA-256 authentication and TLS (`ring`, `base64`, `rustls`, `rustls-pemfile`, `subtle`). No kernel crate (`axion-hal`, `axion-wal`, `axion-storage`, `axion-consensus`, `axion-db`, `axion-sync`, `axion-schema`, `axion-columnar`, `axion-codegen`) may add dependencies, and no async runtime is permitted.
- **Optional Arrow/DataFusion integration decision (2026-12-18)**: The separate `axion-arrow` crate may pull Apache Arrow (`arrow-array`, `arrow-schema`) behind the off-by-default `arrow` feature and DataFusion (`datafusion`) behind the off-by-default `datafusion` feature. Default workspace builds and all kernel crates remain dependency-free `std`-only; Arrow/DataFusion types must never enter `StorageEngine` or core kernel crates.
- **Optional Parquet connector decision (2026-12-24)**: The separate `axion-arrow` crate may depend on the std-only `axion-lakehouse` crate and, behind the off-by-default `parquet` feature (which implies `arrow`), on the `parquet` crate (`default-features = false, features = ["arrow", "snap"]`) plus `bytes` for flat-scalar Parquet export/import, SNAPPY/uncompressed pages, row-group stats, and metadata. The off-by-default `datafusion` feature may also enable `async-trait` and `tokio` (`rt`) for the `TableProvider` and blocking CLI helper. No kernel crate gains dependencies or Arrow/Parquet/DataFusion types; `axion-cli` exposes the lakehouse commands only behind off-by-default `lakehouse`, `lakehouse-parquet`, and `lakehouse-datafusion` features.
- **HTTP object-store edge hook decision (2026-12-24)**: `axion-lakehouse` remains std-only by default and exposes an HTTP `ObjectStore` adapter over an injectable `HttpTransport` plus `RequestSigner` (S3 SigV4 signing hook) and a deterministic `MockHttpTransport`. Its off-by-default `http-transport` feature may use `std::net::TcpStream` for plain HTTP/1.1 in this edge crate only; kernel crates remain free of `std::net` and OS I/O.
- **HTTP object-store TLS edge decision (2026-12-24)**: The off-by-default `http-tls` feature of `axion-lakehouse` (which implies `http-transport`) may add optional `rustls`, `rustls-pemfile`, and `ring` dependencies, plus `std::fs` reads of explicit CA PEM files or common system CA bundle paths, strictly for HTTPS in `TcpHttpTransport` in this edge crate. Default workspace builds and all kernel crates remain dependency-free std-only; no other kernel crate may add TLS/network dependencies or use `std::net`/OS I/O.
- **At-rest encryption decision (2026-12-18)**: The separate `axion-crypto` crate may depend on the vetted `chacha20poly1305` crate for XChaCha20-Poly1305 authenticated encryption at rest; nonces are drawn deterministically from `Environment::random_u64()`. Kernel crates stay dependency-free and do not import crypto types.
- **Online backup edge decision (2026-12-24)**: `axion-pgwire` may depend on the std-only edge crates `axion-backup` and `axion-crypto` (path dependencies only; no new external dependencies in its manifest) so the admin HTTP surface can run `backup_table_engine` under the same `TableEngine` mutex as SQL execution, supporting plaintext/`EncryptedEnv` data dirs and optional backup key/key providers. Kernel crates remain dependency-free and deterministic; online backup execution lives only in the edge server/admin path and does not alter kernel invariants.
- **Network DR agent edge decision (2026-12-24)**: `axion-dr-agent` is a std-only edge crate (path dependencies on `axion-backup`, `axion-crypto`, `axion-hal`, and `axion-schema`; no new external dependencies) providing the `axion-dr-agent` binary and library for backup-repository disaster recovery. It may use `std::net`, `std::fs`, threads, advisory `flock`, and wall-clock timeouts/backoff, and exposes a read-only authenticated framed-TCP primary service, a polling standby replicator with atomic local commits/CRC/size verification/resume state, and offline promotion restore into an empty data directory under `.axion.lock`. Kernel crates remain dependency-free, deterministic, and free of direct OS I/O; no async runtime is introduced.
- **SQL HTTP edge adapter decision (2026-12-23)**: `axion-sql-http` is a std-only edge crate over `axion-schema` + `axion-hal::OsEnv`; it may use `std::net`, threads, and a mutex-grouped `TableEngine` for the JSON-over-HTTP SQL server. It may also depend on the default-feature (std-only, no external dependencies) `axion-arrow` deterministic Arrow IPC stream writer; its optional `arrow` feature only passes through `axion-arrow/arrow` for Apache Arrow interop tests. Kernel crates (`axion-schema` included) stay dependency-free, deterministic, and free of direct OS I/O.
- **Load/soak benchmark edge crate decision (2026-12-24)**: `axion-loadtest` is a std-only edge benchmark crate over `axion-pgwire`, `axion-schema`, and `axion-hal::OsEnv`. It may use `std::net`, `std::fs`, threads, and wall-clock timers for client/load/soak measurement and JSON reporting, and may start an in-process `TableEngine<OsEnv>` + `PgServer` on ephemeral loopback in embedded mode. It must not add external dependencies or leak benchmark logic into kernel crates; kernel determinism invariants remain unchanged.
- **Sync edge adapter decision (2026-12-21)**: `axion-sync-server` is a std-only edge crate over `axion-sync` + `OsEnv`; it may use `std::net`/`std::fs` and threads for the HTTP/static example server, but kernel crates (`axion-sync` included) stay pure, deterministic, dependency-free, and free of direct OS I/O. The TypeScript client package and browser example live outside the Rust kernel (`packages/`, `examples/`). `axion-sync-ffi` is a std-only edge crate (no external dependencies) exposing a C ABI for native and wasm32 consumers. `axion-sync-e2ee` is an edge crate that may depend on `axion-crypto` (and transitively `chacha20poly1305`), `ring` (HMAC-SHA256 blind-index tokens), and `num-bigint`/`num-traits` (Paillier homomorphic aggregates) for client-side field encryption; `axion-sync-sharded` is a std-only deterministic edge wrapper over `axion-sync`; `axion-sync-relay` is a std-only HTTP relay edge crate using `std::net`; kernel crates stay dependency-free. The sync kernel stays pure, deterministic, dependency-free, and free of direct OS I/O.

## 3. Testing & Reproducibility

- Every bug discovered in simulation or production must be captured as a deterministic regression test with an explicit seed (and support `AXION_SEED` in DST harnesses).
- Verify all changes with:
  - `cargo test --workspace`
  - `cargo run -p axion-cli -- sim --cycles 100000 --seed 42`

## 4. Reference Repositories (`inspo/`)

- Never clone external reference repositories into the workspace root or tracked paths.
- Always shallow-clone them into `inspo/<name>` using `--depth 1`:
  ```powershell
  git clone --depth 1 <url> inspo/<name>
  ```
- `inspo/` is excluded in `Cargo.toml` and ignored in `.gitignore`.
