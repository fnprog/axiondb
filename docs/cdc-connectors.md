# CDC Connectors (`axion-cdc-connectors`)

`axion-cdc-connectors` is a `std`-only edge crate over `axion-schema`'s CDC log,
`ChangeSink` trait, and `TableEngine::deliver_changes`. It provides:

- External-source ingestion into AxionDB tables:
  - tailed NDJSON/JSONL files with persisted byte-offset resume tokens,
  - HTTP cursor polling (a practical pull-based webhook/polling source),
- Deterministic event mapping to table upserts/deletes with schema/table and
  column mapping, record-id dedupe, and persisted checkpoints,
- Durable sinks:
  - rotating JSONL file sink with persisted segment state,
  - HTTP webhook sink over `std::net::TcpStream` with deterministic retries,
  - `SinkDispatcher` wrapping the existing `ChangeSink`/`deliver_changes`
    pipeline with persisted cursors and at-least-once delivery.

No external dependencies, async runtime, or kernel changes are introduced.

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

## Errors and limitations

- No PostgreSQL wire logical-replication decoder, Kafka, or cloud queue source;
  the HTTP source is cursor-based NDJSON polling, and the HTTP client subset
  supports `Content-Length` or connection-close bodies (no chunked transfer
  encoding, gzip, redirects, or TLS).
- HTTP authentication is limited to caller-supplied static headers (e.g.
  bearer token); no built-in TLS.
- Dedupe id sets are persisted in full and are not pruned automatically; size
  limits are left to the operator.
- Single-writer assumption per checkpoint/sink directory; concurrent
  dispatchers/sources sharing a checkpoint are not coordinated.
- Delivery is at-least-once, not exactly-once.
- Malformed-line skip targets JSON/record/mapping/schema constraint errors;
  storage I/O errors remain fatal.
