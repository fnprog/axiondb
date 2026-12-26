---
title: SQL & protocols
description: AxionDB's SQL surface, transactions, rich types, JSONB, bitemporal history, PGWire and SQL-over-HTTP.
---

AxionDB implements a growing SQL dialect over its durable `TableEngine`. The table below
summarises the surface; unsupported syntax fails closed rather than silently doing something
different. The exhaustive SQL/dialect notes are in the repository
[`docs/bug-hunt.md`](https://github.com/fnprog/axiondb/blob/main/docs/bug-hunt.md),
[`docs/doc.md`](https://github.com/fnprog/axiondb/blob/main/docs/doc.md) and
[`docs/bitemporal.md`](https://github.com/fnprog/axiondb/blob/main/docs/bitemporal.md).

## SQL surface at a glance

- **DDL:** `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` (`ADD/DROP/RENAME COLUMN`, add/drop
  constraints, rename/alter supported forms), `CREATE/DROP INDEX`, `CREATE/DROP VIEW`,
  `CREATE/DROP TRIGGER`, `CREATE/DROP FUNCTION`, `CREATE/DROP MATERIALIZED VIEW`,
  `CREATE/DROP SEARCH INDEX`, `CREATE/DROP CHANGEFEED`, `TRUNCATE`.
- **DML:** `INSERT` (including `INSERT ... SELECT`/`WITH`), multi-row values, `UPDATE` with
  arbitrary expressions and `CASE`/`CAST`/scalar functions/subqueries, `DELETE`,
  `INSERT ... ON CONFLICT DO NOTHING` and `DO UPDATE SET` (single PK/UNIQUE target, expressions
  with `excluded.*`), `COPY TO/FROM` text/CSV over PGWire.
- **Queries:** joins (`INNER`/`LEFT`, index/hash/nested-loop strategies), `WHERE` with 3-valued
  logic, `LIKE`/`ILIKE`, `IN`/`BETWEEN`/`IS [NOT] NULL/TRUE/FALSE`, grouped expressions,
  `GROUP BY`/`HAVING`, `COUNT`/`SUM`/`MIN`/`MAX`/`AVG` and aggregate expressions,
  `COUNT(DISTINCT ...)`, `SELECT DISTINCT`, `ORDER BY` (expressions/ordinals/aliases),
  `LIMIT`/`OFFSET`/`LIMIT ALL`, window functions (`ROW_NUMBER`, `RANK`, aggregates with
  `PARTITION BY`/frames), set operations (`UNION`/`INTERSECT`/`EXCEPT` with `ALL`), CTEs,
  non-recursive and correlated/scalar/`EXISTS` subqueries, `RETURNING`-style surface where noted,
  `EXPLAIN [VERBOSE]`.
- **Constraints & schema:** primary keys, unique/composite unique, `NOT NULL`, `CHECK`,
  composite and self-referential foreign keys with `ON DELETE`/`ON UPDATE`
  `RESTRICT`/`CASCADE`/`SET NULL`, defaults, stored generated columns, `DEFAULT` expressions,
  persisted column/index collations (`BINARY`, `NOCASE`, `UNICODE_NOCASE`).
- **Types:** `INT`, `FLOAT`, `BOOL`, `TEXT`, `BLOB`, `DATE`, `TIMESTAMP`, `TIMESTAMPTZ`,
  `UUID`, `JSONB` (alias `JSON`), plus `INET` and `ARRAY` where supported by the SQL layer.
- **Transactions:** per-session/interactive `BEGIN`/`COMMIT`/`ROLLBACK`, `SAVEPOINT`,
  `ROLLBACK TO`, `RELEASE`, `READ COMMITTED`/`REPEATABLE READ`/`SERIALIZABLE` snapshot
  semantics, MVCC, conflict validation and durable WAL commit.
- **History & time:** system-time `AS OF <seq>` and valid-time `WITH VALID TIME (vf, vt)`,
  `FOR VALID_TIME CURRENT|ALL|AS OF`, composable bitemporal queries.
- **Extras:** durable CDC/changefeed log, materialized views with explicit refresh, SQL search
  (`CREATE SEARCH INDEX`/`SEARCH`), bounded SQL/PGQ graph queries through the `graph` capability,
  and conservative SQL routing across row/columnar/cold tiers through `hybrid`.

## A quick SQL tour

```sql
CREATE TABLE items (
    id       INT PRIMARY KEY,
    name     TEXT NOT NULL,
    price    FLOAT DEFAULT 0.0,
    created  TIMESTAMPTZ DEFAULT now()
);

INSERT INTO items (id, name, price) VALUES
  (1, 'widget', 9.50),
  (2, 'gadget', 19.00),
  (3, 'widget', 12.00)
ON CONFLICT (id) DO UPDATE SET price = excluded.price;

SELECT name, COUNT(*) AS n, AVG(price) AS avg_price
FROM items
WHERE name LIKE '%dget' OR price BETWEEN 1 AND 15
GROUP BY name
HAVING COUNT(*) >= 1
ORDER BY avg_price DESC
LIMIT 10;

BEGIN;
INSERT INTO items (id, name) VALUES (4, 'gizmo');
SAVEPOINT before_price;
UPDATE items SET price = price + 1 WHERE id = 4;
ROLLBACK TO SAVEPOINT before_price;
COMMIT;
```

### JSONB

```sql
CREATE TABLE docs (id INT PRIMARY KEY, doc JSONB NOT NULL);
INSERT INTO docs VALUES (1, '{"a": 1, "tags": ["x", "y"]}');

SELECT doc -> 'a', doc ->> 'a', doc #> 'tags.1', doc #>> 'tags.1' FROM docs;
SELECT id FROM docs WHERE doc @> '{"a": 1}' AND doc ? 'tags';

CREATE INDEX docs_nested ON docs (doc, 'a');
```

JSONB uses the same canonical std-only codec shared with the embedded document store
(`axion-doc`). Operator/function support includes `->`, `->>`, `#>`, `#>>`, `@>` and `?`;
path indexes are planned for matching equality/containment shapes. JSONB columns export as
UTF-8 text in columnar/Arrow paths rather than a native JSON type.

### Bitemporal history

Row history is durable and queryable by system sequence (`AS OF <seq>`), with optional
valid-time columns:

```sql
-- system-time history (sequence number from durable row history)
SELECT * FROM items AS OF 120;

-- valid-time table + query
CREATE TABLE rates (
    id INT PRIMARY KEY,
    rate INT,
    WITH VALID TIME (valid_from DATE, valid_to DATE)
);
SELECT * FROM rates FOR VALID_TIME ALL;
```

Retention/`ERASE`, advanced temporal SQL and full bitemporal pushdown remain roadmap items; see
the repository docs for exact supported forms.

## Optimizer & statistics

`ANALYZE`/`SHOW STATS` persist per-table null/NDV/min/max/histogram/MCV statistics; the planner
uses them for selectivity and index costs. A Cascades-style optimizer memo handles 3-valued
constant folding, predicate normalization/pushdown, projection pruning, join reordering and
`EmptyResult`, with `EXPLAIN VERBOSE` and optimized-vs-disabled equivalence tests. Planner
wiring for every optional capability is still evolving (the hybrid router handles a conservative
single-table subset; analytics/lakehouse pushdown and general DataFusion integration remain
open).

## PGWire v3

`axion serve` starts a PostgreSQL wire protocol v3 listener (`--addr`, default
`127.0.0.1:5432`). It supports:

- simple and extended query protocol (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Flush`/`Sync`),
  portal suspension, binary parameters/result formats, SQLSTATE errors and Sync recovery;
- `COPY TO/FROM` text/CSV;
- SCRAM-SHA-256, TLS/mTLS, JWT/JWKS/OIDC, LDAP and API-key/tenant-token startup parameters;
- RBAC, table/index scopes and claim/tenant RLS enforcement;
- transactions, savepoints, quotas, QoS cancellation, audit logging and metrics;
- SQL search and bounded SQL/PGQ routing when the profile includes `search`/`graph`.

Common PostgreSQL clients (including `psql` and libpq flows) are tested in CI; no separate
JDBC/JDBC-compatible driver is shipped. The conformance matrix and known protocol limits live
in [`docs/protocols.md`](https://github.com/fnprog/axiondb/blob/main/docs/protocols.md).

## SQL-over-HTTP and Arrow IPC

The optional shared-engine SQL HTTP listener (`--sql-http-addr`, profile includes `server` or
`sql-http`) exposes a strict JSON API:

```sh
# start with SQL HTTP alongside PGWire
cargo run -p axion-cli -- serve \
  --addr 127.0.0.1:5432 --data-dir ./axion_data \
  --sql-http-addr 127.0.0.1:8080 --sql-http-read-only
```

```sh
curl -s http://127.0.0.1:8080/query \
  -H 'content-type: application/json' \
  -d '{"sql":"SELECT id, name FROM items WHERE id = $1","params":[1],"max_rows":10}'
```

- `POST /query` — JSON rows / SQLSTATE errors, positional `$n` params, max rows.
- `POST /query-arrow` (alias `/adbc`) — deterministic Arrow IPC stream bytes.
- `GET /schema-arrow?table=<name>`, `GET /metadata`, `GET /health`, `GET /tables`,
  `GET /schema`.
- Auth via bearer token / API key when configured; read-only mode, statement/request/result
  limits and SQLSTATE errors. `axion serve` makes SQL HTTP TLS-only when `tls_cert`/`tls_key`
  are configured (programmatic callers can use `SqlHttpConfig::with_tls`); without TLS, bind
  to loopback or put it behind a TLS-terminating proxy.

There is also a minimal CLI client:

```sh
cargo run -p axion-sql-http --bin axion-sql-client -- \
  --addr 127.0.0.1:8080 --params '[1]' \
  "SELECT id FROM items WHERE id = $1"
```

The read-only analytics listener (`--analytics-addr`, profile `analytics`) serves JSON and
Arrow IPC for strictly single-statement read-only SQL; see
[Analytics, hybrid & lakehouse](../analytics/).

## Known SQL limits (honest)

- Locale-specific collations and set-operation collation dedup are not implemented; supported
  collations are `BINARY`, `NOCASE`, `UNICODE_NOCASE` (ASCII/Unicode case-folding behavior as
  documented). Unsupported DDL collations fail closed.
- `ON CONFLICT` targets one PK/UNIQUE column and rejects aggregate/subquery `SET` expressions.
- No Flight SQL/JDBC/gRPC adapters yet.
- Some JSONB operators are single-table/index shapes only; not every operator joins across
  tables in the planner.
- SQL/PGQ is a bounded subset, not full Cypher/openCypher.
- See [Status & limitations](../../reference/status/) for alpha-wide caveats.
