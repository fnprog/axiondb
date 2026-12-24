# CDC Connectors (`axion-cdc-connectors`)

`axion-cdc-connectors` is a blocking edge crate over `axion-schema`'s CDC log,
`ChangeSink` trait, and `TableEngine::deliver_changes`. It uses only workspace-vetted
security dependencies (`rustls`, `rustls-pemfile`, `ring`, `base64`, `subtle`) for
TLS/SCRAM/MD5/SASL client auth, with no async runtime or kernel changes. It provides:

- External-source ingestion into AxionDB tables:
  - tailed NDJSON/JSONL files with persisted byte-offset resume tokens,
  - HTTP cursor polling (a practical pull-based webhook/polling source),
  - PostgreSQL logical replication (`pgoutput`) subset over TCP/TLS,
  - Kafka wire-protocol consumer subset over TCP/TLS with SASL PLAIN/SCRAM-SHA-256,
- Deterministic event mapping to table upserts/deletes with schema/table and
  column mapping, record-id dedupe, and persisted checkpoints,
- Durable sinks:
  - rotating JSONL file sink with persisted segment state,
  - HTTP webhook sink over `std::net::TcpStream` with deterministic retries,
  - Kafka wire-protocol producer/sink over `std::net::TcpStream`,
  - `SinkDispatcher` wrapping the existing `ChangeSink`/`deliver_changes`
    pipeline with persisted cursors and at-least-once delivery.

Security dependencies are confined to this edge crate (`AGENT.md` decision 2026-12-24);
no async runtime or kernel crates are changed.

## External source record format

Both JSONL files and HTTP polling responses contain one JSON object per line:

```json
{"id":"evt-1","op":"upsert","table":"orders","data":{"item_id":1,"item_name":"apple","amount":5}}
{"id":"evt-2","op":"delete","table":"orders","key":{"item_id":1}}
```

- `op`: `upsert`, `insert`, `update` (all treated as idempotent upsert), or
  `delete`.
- `id` (optional string/integer): dedupe key. If a record with the same id was
  already applied, it is counted as a duplicate and skipped; the dedupe set is
  persisted with the source checkpoint.
- `table` (optional): external table name resolved through `SourceMapping`
  (`table_map` or passthrough) or `default_table` when omitted.
- `data` (or alias `row`): object of column values for upsert.
- `key` (or `data`/`row` on delete): object containing at least the primary
  key column for delete.
- `cursor` (or alias `token`, optional): per-record HTTP polling cursor hint.

Upsert semantics: the primary key is read from the mapped `data` fields. If the
row exists, supplied columns are merged into the existing row and an update is
applied only when values change; if absent, a new row is inserted using supplied
values, then column `DEFAULT` values, then `NULL`. Deletes are no-ops when the
row is absent. Missing generated columns are computed by the table engine.

Mapping (`SourceMapping`):

```rust
let mapping = SourceMapping::new("items")
    .with_table("orders", "items")          // external table -> Axion table
    .with_column("item_id", "id")           // external field -> column
    .with_column("item_name", "name")
    .with_column("amount", "qty");
```

JSON values map to typed `Value`s and are coerced with `Value::coerce_for_column`
(so integer JSON numbers coerce to `FLOAT` columns and strings to `DATE`/
`TIMESTAMP` where supported). Typed objects `{"$blob":"hex"}`, `{"$date":days}`,
and `{"$timestamp":micros}` are also accepted. Unknown columns/types are record
errors.

### JSONL tailing

`JsonlSource::new(path).tail(&mut engine, &mapping, &checkpoint_path)` reads
only complete newline-terminated lines from the persisted byte offset. A
trailing partial line is left unconsumed until the writer completes it. The
checkpoint file stores `{"token":"offset:<bytes>","seen":[...]}` atomically.

- A file shorter than the saved offset is treated as truncated/rotated and
  restarts at offset 0 (dedupe ids are retained).
- Malformed/unknown records are skipped and reported in `IngestReport.errors`.
  With `IngestOptions { strict: true }`, polling stops at the first malformed
  record; progress before it is saved and the record remains unconsumed.
- Checkpoints are saved after a poll; a crash before checkpoint save replays the
  batch, which is safe because upserts/deletes are idempotent and record ids are
  deduped once the checkpoint is written.

### HTTP polling source

`HttpPollSource` sends `GET` to a configured `HttpEndpoint` (host:port + path)
with the current resume token in `X-Axion-Cursor` (when non-empty) and parses
the 2xx response body as NDJSON using the same record format/mapping/dedupe
rules.

Protocol subset:

- Request: HTTP/1.1 `GET <path>`, `Host`, `Connection: close`, optional
  `X-Axion-Cursor`, plus user headers.
- Response: `200`/other 2xx with NDJSON body, or `204`/`304` meaning no new
  events. Non-2xx (after retries) fails the poll without touching the checkpoint.
- Next resume token precedence: `X-Axion-Next-Cursor` response header, else
  last record `cursor`/`token` field, else unchanged.
- Retries: connection/read errors, `408`, `429`, and `5xx` are retried per
  `RetryPolicy`; `RetryTrace` records attempts, delays, last status/error.

`RetryPolicy::delay_after_failed_attempt` is deterministic exponential backoff
in logical ticks (`base * 2^(attempt-1)`, capped). `sleep_enabled` converts ticks
to wall-clock milliseconds when sleeping; disabled by default so tests/replays
observe identical attempts and delay traces.

## Sinks and dispatcher

### Rotating JSONL sink

`RotatingJsonlSink` implements `axion_schema::ChangeSink`:

- Files: `<dir>/<prefix>-<segment:06>.jsonl`, one deterministic
  `ChangeEvent::to_json()` line per event.
- Rotates before writing when `max_bytes` or `max_events_per_file` would be
  exceeded (0 disables each limit). Current segment/bytes/events are persisted
  in `<dir>/<prefix>.state`; reopening resumes the current segment and
  recomputes actual file size/event count.
- Writes are flushed and `sync_all`'d before state save.

### HTTP webhook sink

`WebhookSink` implements `ChangeSink` and posts each batch as a JSON array of
`ChangeEvent` objects to `POST <path>` with `Content-Type: application/json` and
`X-Axion-Event-Count`. Retries use `RetryPolicy` on connection errors,
`408`/`429`/`5xx`; other non-2xx responses fail immediately. `last_trace()`
exposes attempts/delays/status. `with_sleep(true)` enables actual waits, off by
default for determinism.

### Checkpointed dispatcher

`SinkDispatcher` integrates existing changefeeds and any `ChangeSink`
(`RotatingJsonlSink`, `WebhookSink`, `axion_schema::JsonlSink`, `MemorySink`,
custom sinks):

```rust
let mut dispatcher = SinkDispatcher::for_changefeed(&engine, "checkpoint.json", "items_feed")?;
let report = dispatcher.run_once(&mut engine, &mut sink)?;
```

- `SinkDispatcher::open(checkpoint, Some(table))` or `for_changefeed` (uses the
  durable changefeed definition's optional table filter).
- `run_once` calls `engine.deliver_changes(sink, table, cursor, limit)`, then
  atomically saves `{"cursor": <next_cursor>}` only after the sink returns
  success. `run_pending` drains batches with `has_more` until idle.
- At-least-once semantics: if the process crashes or the sink fails after
  writing some/all events but before cursor save, the next run re-delivers from
  the last committed cursor. Consumers should dedupe using event sequence
  numbers or sink-specific idempotency.

## PostgreSQL logical replication source

`PgReplicationSource` implements a focused subset of PostgreSQL streaming
replication over std TCP/TLS, configured with
`PgReplicationConfig::new(addr, user, database, slot, publication)` (optional
`with_password`, `with_tls`/`with_tls_ca_pem`/`with_tls_server_name`/
`with_tls_insecure_skip_verify`, `with_max_transaction_bytes`, `with_retry`,
`with_timeout`, `with_sleep`, `with_create_slot`, `with_ssl_request`).

Wire protocol subset:

- TCP startup: optional `SSLRequest`. When TLS is configured the server `S`
  upgrade wraps the socket in rustls (`TlsClientConfig`: CA PEM or system bundle,
  SNI/server-name override, optional mTLS client cert/key, and the explicit
  `insecure_skip_verify` test hook); `N` is a protocol error when TLS is
  configured, while no TLS config preserves the plaintext path. Then
  `StartupMessage` protocol 3.0 with `user`, `database`, `replication=database`,
  and `client_encoding=UTF8`.
- Authentication: `AuthenticationOk`, cleartext password
  (`AuthenticationCleartextPassword`), MD5 password
  (`AuthenticationMD5Password` + 4-byte salt), and SCRAM-SHA-256
  (`AuthenticationSASL`/`SASLContinue`/`SASLFinal`, client verifies the
  server-final signature). SCRAM iteration counts above 10,000,000 are rejected
  to bound CPU work.
- Simple Query for `CREATE_REPLICATION_SLOT <slot> LOGICAL pgoutput`
  (duplicate-slot SQLSTATE `42710` / "already exists" is tolerated) and
  `START_REPLICATION SLOT <slot> LOGICAL <lsn> (proto_version '1',
  publication '<pub>')`. Slot/publication identifiers are validated as
  alphanumeric/underscore.
- `CopyBothResponse` (`W`), `CopyData` carrying `XLogData` (`w`: walStart,
  walEnd, serverTime, pgoutput bytes) and primary `Keepalive` (`k`: walEnd,
  serverTime, replyRequested). Keepalives with `replyRequested` are answered
  with a client `StandbyStatusUpdate` (`CopyData` payload `r`) using the last
  committed LSN as write/flush/apply LSN and client time 0. Keepalives preserve
  an in-flight transaction buffer; incomplete buffers are discarded on stream
  error/reconnect and replaced at the next `Begin`.
- `pgoutput` text-protocol messages decoded by `decode_pgoutput_message`:
  `Relation`, `Begin`, `Commit`, `Insert`, `Update` (with optional `O`/`K` old
  tuple), `Delete`, and `Truncate`. pgoutput only streams committed
  transactions (no rollback frame); an incomplete transaction is never applied.

Mapping, atomicity, and resume:

- Each transaction's `Insert`/`Update` map to `SourceRecord` upserts and
  `Delete` maps to a delete using `SourceMapping` table/column maps. Tuple text
  fields are converted by PostgreSQL type OID (bool, int2/4/8, oid, float4/8,
  bytea `\x...` -> `$blob`, other types remain text for `coerce_for_column`).
  Unchanged TOAST fields (`u`) are omitted from the mapped fields.
- `Begin`..`Commit` operations (`Insert`/`Update`/`Delete` and `Truncate`) are
  buffered in memory and applied only at `Commit` inside one engine
  `begin_transaction`/`commit_transaction` batch. Any record or schema/commit
  failure (including strict-mode malformed records) rolls back the entire
  transaction, leaves no partial rows, and drops the connection so the next
  poll replays from the last persisted checkpoint. Bounded by
  `max_transaction_bytes` (default 64 MiB, measured against `XLogData` payload
  bytes); an oversized transaction fails with a clear
  `ConnectorError::Protocol` error without applying or advancing the checkpoint.
- `Truncate` resolves each relation id to its mapped AxionDB table
  (`SourceMapping::resolve_table`) and clears it by schema-aware row deletion
  inside the same transaction (unmapped/nonexistent tables fail the
  transaction). `options` cascade/restart bits are not interpreted and
  truncation is not reported in `IngestReport.outcomes`.
- Checkpoint token is `pg:<end_lsn>` (e.g. `pg:0/1A0`), saved atomically only
  after the transaction committed to the engine; dedupe ids are deterministic
  per `XLogData` WAL start and record index (`pg:<wal_start>:<n>`) and persisted
  in `SourceCheckpoint.seen`.
- On EOF/I/O failure the source drops the connection, reconnects with
  `RetryPolicy` backoff, runs `CREATE_REPLICATION_SLOT` again (duplicate
  tolerated), and issues `START_REPLICATION` from the checkpointed LSN.
  Malformed protocol/pgoutput frames and TLS/authentication failures fail
  immediately without retrying. `IngestOptions::strict` returns
  `MalformedRecord` on the first bad record at commit time and rolls back.

Limitations: no binary `pgoutput`, one `pgoutput` message per `XLogData`, no
two-phase commit, no protocol-level rollback message, primary-key updates are
treated as an upsert on the new key (old row is not removed), `Truncate`
cascade/restart options are ignored, and per-row trigger/FK behavior follows
normal `delete_rows` semantics.

## Kafka wire source, producer, and sink

`kafka_protocol` implements deterministic non-flexible Kafka framing (4-byte
big-endian length frames) and minimal versions:

- ApiVersions v0 (key 18)
- Metadata v0 (key 3)
- ListOffsets v0 (key 2)
- Produce v3 (key 0) with v2 RecordBatch encoding (magic 2, CRC32C Castagnoli,
  zigzag varints/varlongs, headers), optional producer id/epoch/base sequence
- Fetch v4 (key 1) decoding one or more v2 record batches
- SaslHandshake v1 (key 17) and SaslAuthenticate v0 (key 36) for `PLAIN` and
  `SCRAM-SHA-256`

`KafkaClientConfig` supports `with_tls(TlsClientConfig)` (CA PEM/system roots,
SNI/server-name override, optional mTLS client cert/key, explicit
`insecure_skip_verify` test hook), `with_sasl_plain(user, password)` /
`with_sasl_scram_sha_256(user, password)` (or `with_sasl(KafkaSaslConfig)`),
and `with_max_frame_bytes` / `with_max_record_bytes` (defaults 64 MiB frame and
1 MiB record). TLS and SASL handshakes run on every short-lived connection
before the actual request; SCRAM client verifies the server-final signature and
plain SASL uses the `\0user\0password` payload. SASL failures surface as
`ConnectorError::Broker`/`Protocol` and are not retried as success.

`KafkaClient` sends one request per short-lived TCP/TLS connection, verifies the
correlation id, retries transport errors and retriable broker error codes
(3, 5, 6, 7, 13, 19, 20) per `RetryPolicy` with deterministic delays exposed in
`last_trace()`, and returns non-retriable broker codes as
`ConnectorError::Broker`. It exposes `api_versions`, `metadata`, `list_offset`,
`produce_batch`, and `fetch`. Frame lengths are validated against the configured
limit before allocation, zero/negative lengths are rejected, record batches are
bounds-checked, CRC32C-verified, and rejected when compressed or over the record
limit. `KafkaProducer::with_producer_id(id, epoch)` enables idempotent batch
hooks: producer id/epoch and a per-topic-partition monotonic base sequence are
encoded in every batch, reused across retries, and advanced only after a
successful produce. Produce rejects keys/values/headers/total records over
`max_record_bytes` and batches over `max_frame_bytes` before sending.

`KafkaSourceConfig::new(broker, topic, partition)` plus `KafkaStartOffset`
(`Earliest`, `Latest`, `Offset(n)`) feeds JSON source records (one JSON record
per Kafka value, same schema as NDJSON sources) through the shared
`SourceMapping`/`apply_record`/`SourceCheckpoint` pipeline. Checkpoint token is
`kafka:<topic>:<partition>:<next_offset>` and dedupe falls back to
`kafka:<topic>:<partition>:<offset>` when the JSON record has no `id`. Tombstone
records are skipped, malformed JSON is skipped/reported in non-strict mode and
left unconsumed in strict mode, and a checkpoint for another topic/partition is
rejected. Fetch responses enforce `max_frame_bytes` and `max_record_bytes` and
checkpoint offsets advance only after successful application.

`KafkaSink` implements `ChangeSink`: each `ChangeEvent` becomes a Kafka record
(key = `row_key`, value = `ChangeEvent::to_json()`), and `SinkDispatcher`
provides at-least-once delivery with persisted cursors. `KafkaProducer` exposes
`produce_records` for direct use, and `KafkaSink` exposes its producer and
`last_trace()`.

Limitations: no flexible/tagged protocol versions, no consumer-group
JoinGroup/SyncGroup/Heartbeat/OffsetCommit/OffsetFetch coordination (partition
assignment/offset checkpoints remain caller/source-file managed), no
incremental fetch session, no multi-topic/partition watch in one source
instance, no transaction/InitProducerId protocol (idempotence fields are
caller-supplied hooks), and no record-batch compression: gzip/snappy/lz4/zstd
attributes are explicitly rejected with `ConnectorError::Protocol` instead of
being misdecoded.

## Errors and limitations

- PostgreSQL and Kafka connectors cover only the documented protocol subsets
  above (PostgreSQL TLS/cleartext/MD5/SCRAM-SHA-256; Kafka TLS/SASL PLAIN and
  SCRAM-SHA-256, no consumer groups or compression); no cloud queue source. The
  HTTP client subset supports `Content-Length` or connection-close bodies (no
  chunked transfer encoding, gzip, redirects, or TLS).
- HTTP authentication is limited to caller-supplied static headers (e.g.
  bearer token); no built-in TLS.
- Dedupe id sets are persisted in full and are not pruned automatically; size
  limits are left to the operator.
- Single-writer assumption per checkpoint/sink directory; concurrent
  dispatchers/sources sharing a checkpoint are not coordinated.
- Delivery is at-least-once, not exactly-once.
- Malformed-line skip targets JSON/record/mapping/schema constraint errors;
  storage I/O errors remain fatal.
