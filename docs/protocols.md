# Protocols, Bindings & Arrow IPC

This slice extends the protocol and binding surface with an ADBC-style Arrow IPC HTTP
endpoint, schema/metadata discovery, a minimal CLI client, and protocol conformance tests.

## `axion-sql-http` endpoints

All endpoints except `GET /health` require authentication when `auth_token` is configured
(`Authorization: Bearer <token>` or `X-API-Key: <token>`). `read_only` rejects mutating
statements with SQLSTATE `42501`. Request size, SQL size, statement count, result rows, and
response bytes are bounded by `SqlHttpConfig`.

| Method | Path | Response |
| --- | --- | --- |
| `POST` | `/query` | Deterministic JSON result set (`application/json`). Body: `{"sql":"...","params":[...],"max_rows":N}`. |
| `POST` | `/query-arrow` | Arrow IPC stream (`application/vnd.apache.arrow.stream`) for a single row-returning statement; same body as `/query`. |
| `POST` | `/adbc` | Alias for `/query-arrow`. |
| `GET` | `/schema-arrow?table=<name>` | Arrow IPC stream with the table's schema and an empty record batch. |
| `GET` | `/metadata` | Capability/limits JSON (`arrow_ipc`, `arrow_feature_enabled`, endpoints, limits, auth/read-only flags). |
| `GET` | `/health` | Liveness/configuration JSON (public). |
| `GET` | `/tables` | Sorted table names JSON. |
| `GET` | `/schema` | Full catalog schema JSON. |

### `POST /query-arrow` details

- Request binding matches `/query`: positional `$1..$n` placeholders are rendered as escaped
  SQL literals; unknown fields, non-scalar params, and negative/oversized `max_rows` are
  rejected with the same SQLSTATEs.
- Only one statement is accepted, and it must return rows. Commands (DDL/DML) and
  multi-statement requests return `400` with SQLSTATE `0A000`.
- `max_rows` (clamped by `max_result_rows`) truncates rows before encoding. Response headers
  include `X-Axion-IPC-Format: stream`, `X-Axion-Row-Count`, and `X-Axion-Truncated`.
- Errors remain deterministic JSON (`{"ok":false,"error":...,"sqlstate":...}`), including
  auth (`28000`), read-only (`42501`), parse/bind errors, response limits (`54000`), and
  missing tables (`42P01`).
- SQL types map to Arrow: `INT -> Int64`, `FLOAT -> Float64`, `BOOL -> Boolean`,
  `TEXT -> Utf8`, `BLOB -> Binary`, `DATE -> Date32 (DAY)`, `TIMESTAMP ->
  Timestamp(MICROSECOND)`.
- The response is a complete Arrow IPC **stream** (framed schema message, one record batch
  message, EOS marker) using Arrow metadata version V5, little-endian, uncompressed, with
  null bitmaps and 8-byte aligned buffers.

### Feature flags

- Default build is std-only: `axion-arrow` contains a deterministic hand-written Arrow IPC
  stream writer (`rows_to_ipc_stream`) and does not depend on external Arrow crates.
- `axion-arrow` `--features arrow` adds Apache Arrow `RecordBatch` bridging plus
  `record_batch_to_ipc_stream` / `ipc_stream_to_record_batches` using `arrow-ipc`.
  `axion-sql-http --features arrow` passes that feature through; its HTTP response bytes are
  unchanged and verified by the Apache Arrow reader in tests.
- `axion-arrow --features datafusion` remains optional for DataFusion registration.

Example:

```sh
curl -s -X POST http://127.0.0.1:8080/query-arrow \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer secret' \
  --data '{"sql":"SELECT id, name FROM items WHERE id >= $1 ORDER BY id","params":[1],"max_rows":10}' \
  -o result.arrow

curl -s http://127.0.0.1:8080/schema-arrow?table=items -o schema.arrow
curl -s http://127.0.0.1:8080/metadata
```

## CLI client

`axion-sql-http` ships a std-only CLI client:

```sh
cargo run -p axion-sql-http --bin axion-sql-client -- \
  --addr 127.0.0.1:8080 --token secret "SELECT id FROM items"
cargo run -p axion-sql-http --bin axion-sql-client -- \
  --addr 127.0.0.1:8080 --params '[1,"O Brien"]' \
  --sql "INSERT INTO items (id, name) VALUES ($1, $2)"
cargo run -p axion-sql-http --bin axion-sql-client -- \
  --addr 127.0.0.1:8080 --arrow "SELECT * FROM items" > result.arrow
```

`--params` accepts a JSON array rendered into the request `params`. `--arrow` writes raw IPC
stream bytes to stdout; HTTP/SQL errors go to stderr with a non-zero exit code.

## PGWire protocol v3

`axion-pgwire` supports startup/authentication, simple query, and extended query protocol
(Parse/Bind/Describe/Execute/Close/Flush/Sync), text and selected binary parameter formats,
portal suspension with `max_rows`, transaction status in `ReadyForQuery`, and recovery after
errors until `Sync`. The new `tests/protocol_conformance.rs` covers:

- portal suspension/resume and `SELECT 0` on completed portals;
- statement/portal `Describe`, parameter descriptions, `Close`;
- binary `int8` and `NULL` parameters mixed with text parameters;
- empty query, unsupported frontend messages, malformed messages, unknown
  statements/portals, parameter count/format errors, and session recovery;
- common client flow (`SELECT version()`, DDL/DML, aggregates, constraint errors) through
  both simple and extended query paths.

The protocol also supports simple-query `COPY ... TO STDOUT` / `FROM STDIN` (text/CSV with
optional headers, escaping, NULL markers, RBAC/RLS/quota/transaction handling) and extended-
protocol binary result formats (mixed per-column format codes for supported OIDs). Limitations:
COPY is simple-query-only with `FORMAT text|csv` + `HEADER` and no file targets; binary results
are limited to the supported scalar/date/timestamp types; `bytea` COPY FROM is rejected; and
there is no ADBC/Flight SQL driver package or packaged JDBC/gRPC server in this repository.

## Tests

```sh
cargo test -p axion-arrow --features arrow
cargo test -p axion-sql-http
cargo test -p axion-sql-http -p axion-arrow --features arrow
cargo test -p axion-pgwire --test protocol_conformance
cargo test -p axion-schema --test sql_ecosystem_matrix
```

`crates/axion-sql-http/tests/arrow_http.rs` includes an independent minimal FlatBuffers/IPC
parser for default std-only builds plus an Apache Arrow `arrow-ipc` reader roundtrip under
`--features arrow`. `crates/axion-sql-http/tests/client_ecosystem.rs` exercises the CLI
client, JSON params, Arrow output, error handling, and auth headers.
