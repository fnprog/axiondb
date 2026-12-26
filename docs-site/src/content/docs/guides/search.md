---
title: Search, vectors & hybrid queries
description: Deterministic BM25 text search, vector indexes, metadata filters, hybrid fusion and SQL/HTTP/CLI integration in AxionDB.
---

`axion-search` is an optional, deterministic search module wired into SQL (through PGWire and
SQL HTTP when the `search` capability is compiled), the sync HTTP server, and the CLI. It adds
no dependencies to kernel crates.

## What it provides

- **BM25 text search** with tokenization, phrase/prefix/trigram boosts, and deterministic
  ranking.
- **Vector search** — deterministic HNSW-style graph index with quantization/incremental
  persistence, plus exact and IVF-style clustered search with residual prefilters and rerank.
- **Filters** — bitset filter planner with metadata filters (strings, numbers, booleans, NULL,
  comparisons, `AND`/`OR`/`NOT`, `IN`), geo radius/bbox (`WITHIN ... KM OF`, `IN BBOX`),
  deterministic regex queries, term/range facets.
- **Hybrid fusion** — RRF or weighted fusion combining text and vector results.
- **Persistence** — checksummed snapshots; SQL-created search indexes are stored in reserved
  catalog keys under the shared `TableEngine` WAL/LSM store, so they follow transactions,
  backup and HA. CLI/HTTP snapshots live under the configured data directory.
- **Incremental refresh** — table-bound SQL indexes can opt into CDC-backed
  `WITH (auto_refresh = true)` maintenance; `SEARCH REFRESH [INCREMENTAL|FULL]` is also available.
  If the CDC cursor is pruned, incremental refresh falls back to a full rebuild.

## SQL usage

```sql
CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, embedding TEXT, lang TEXT, price INT);
INSERT INTO docs VALUES
  (1, 'quick brown walrus', '[1.0, 0.0]', 'en', 10),
  (2, 'walrus walrus walrus', '[0.0, 1.0]', 'fr', 20),
  (3, 'slow turtle', '[0.9, 0.1]', 'en', 30);

CREATE SEARCH INDEX docs_idx ON docs TEXT body VECTOR embedding
  METADATA lang, price
  WITH (metric = 'cosine', k1 = 1.2, b = 0.75);

-- BM25 with metadata filters
SEARCH docs_idx TEXT 'walrus' FILTER lang = 'en' AND price >= 10 LIMIT 5;

-- exact or IVF vector search (configure clusters/nprobe/rerank with WITH (...))
SEARCH docs_idx VECTOR '[1.0, 0.0]' FILTER lang != 'fr' LIMIT 2;

-- hybrid RRF / weighted fusion
SEARCH docs_idx TEXT 'walrus' VECTOR '[1.0, 0.0]' HYBRID RRF LIMIT 5;

-- explicit refresh and introspection
SEARCH REFRESH docs_idx;
SHOW SEARCH INDEXES;
DROP SEARCH INDEX docs_idx;
```

Result columns are `id, score, vector_score, text_score, text`. `CREATE/DROP SEARCH INDEX`
are Admin DDL; `SEARCH` is read-only; `REFRESH` is a write. RBAC, read-only mode and RLS apply
to routed search SQL (result filtering checks policies fail-closed). SQL search statements
cannot be mixed with normal statements in one multi-statement query.

Metadata filter values support strings, numbers, booleans and `NULL`; filters are pushed into
the deterministic filter evaluator over declared metadata attributes. Vector columns in SQL
tables are text-encoded arrays.

## HTTP and CLI

The sync HTTP server exposes persisted search endpoints when search is enabled, for example:

```sh
# create/upsert/query/delete/list indexes (JSON)
curl -s http://127.0.0.1:8787/search/index     -d '{"index":"docs","metric":"cosine"}'
curl -s http://127.0.0.1:8787/search/upsert    -d '{"index":"docs","id":"1","text":"quick brown walrus","vector":[1,0],"attributes":{"lang":"en","price":10}}'
curl -s http://127.0.0.1:8787/search/query     -d '{"index":"docs","text":"walrus","vector":[1,0],"filter":"lang = '"'"'en'"'"'","hybrid":{"method":"rrf","k":60},"limit":5}'
curl -s http://127.0.0.1:8787/search/indexes
curl -s http://127.0.0.1:8787/search/delete    -d '{"index":"docs","id":"1"}'
```

The CLI also exposes `axion search <init|upsert|delete|query|show|list>`. **Direct CLI/HTTP
search snapshots are independent of SQL table search indexes**; the SQL mirror covers sync
store snapshots as documented in the repository.

## Known limits

- Search ranking/tokenization is deterministic by design (no external embedding model or
  reranker service is bundled; embedder/reranker hooks remain integration work).
- Regex and geo operators are supported as documented in the SQL search surface, but SQL
  search is a subset; see the repository README and
  [`docs/`](https://github.com/fnprog/axiondb/tree/main/docs) for the exact grammar.
- Incremental maintenance depends on the CDC log cursor; pruned cursors trigger full rebuilds.
- Vector benchmarks (exact/IVF/HNSW recall and latency) are reported in the repository's
  benchmark docs and are not a production performance guarantee.
- This capability is part of alpha software; verify results against your workloads and check
  [Status & limitations](../../reference/status/).
