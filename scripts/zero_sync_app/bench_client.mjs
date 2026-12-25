import fs from 'node:fs';
import { Pool } from 'pg';
import { Zero } from '@rocicorp/zero';
import { schema, queries, mutators } from './shared.mjs';

const N = Number(process.argv[2] || 1000);
const outPath = process.argv[3] || null;
const upstream = process.env.ZERO_UPSTREAM_DB || 'postgres://postgres@127.0.0.1:55433/zero';
const CACHE_URL = process.env.ZERO_CACHE_URL || 'http://127.0.0.1:4848';
const SEED = 0x243f6a8885a308d3n;
const MASK = (1n << 64n) - 1n;
const MUTATIONS = 50;
const DELTAS = 50;

function splitmix64(x) {
  x = (x + 0x9e3779b97f4a7c15n) & MASK;
  let z = x;
  z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & MASK;
  z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & MASK;
  return (z ^ (z >> 31n)) & MASK;
}

function dataset(n) {
  const rows = [];
  for (let i = 1; i <= n; i++) {
    const id = BigInt(i);
    const x = splitmix64(SEED ^ id);
    const grp = Number(x % 10n);
    const val = Number((x >> 20n) % 1000000n);
    const name = `evt-${i}-${(x & 0xffffn).toString(16).padStart(4, '0')}`;
    rows.push({ id: i, grp, val, name });
  }
  return rows;
}

function percentile(sorted, pct) {
  if (!sorted.length) return 0;
  const rank = Math.max(1, Math.ceil((pct / 100) * sorted.length));
  return sorted[Math.min(rank, sorted.length) - 1];
}

function summarize(samples) {
  const ordered = [...samples].sort((a, b) => a - b);
  const total = ordered.reduce((a, b) => a + b, 0);
  return {
    ops: ordered.length,
    total_ms: Number(total.toFixed(6)),
    ops_per_sec: total > 0 ? Number((ordered.length / (total / 1000)).toFixed(2)) : null,
    p50_ms: Number(percentile(ordered, 50).toFixed(6)),
    p95_ms: Number(percentile(ordered, 95).toFixed(6)),
    p99_ms: Number(percentile(ordered, 99).toFixed(6)),
    min_ms: Number((ordered[0] ?? 0).toFixed(6)),
    max_ms: Number((ordered[ordered.length - 1] ?? 0).toFixed(6)),
  };
}

async function connectZero(opts = {}) {
  const zero = new Zero({
    cacheURL: CACHE_URL,
    schema,
    mutators,
    kvStore: 'mem',
    userID: null,
    logLevel: 'error',
    ...opts,
  });
  await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('zero connect timeout')), 20000);
    const unsub = zero.connection.state.subscribe((s) => {
      if (s.name === 'connected') {
        clearTimeout(timeout);
        unsub();
        resolve();
      } else if (s.name === 'error' || s.name === 'needs-auth') {
        clearTimeout(timeout);
        unsub();
        reject(new Error(`zero connection state ${s.name}: ${JSON.stringify(s.reason)}`));
      }
    });
    if (zero.connection.state.current.name === 'connected') {
      clearTimeout(timeout);
      unsub();
      resolve();
    }
  });
  return zero;
}

async function waitForView(zero, query, predicate, timeoutMs = 30000) {
  const view = zero.materialize(query);
  await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      unsub?.();
      reject(new Error(`view timeout; rows=${view.data?.length}`));
    }, timeoutMs);
    let unsub = view.addListener((data, type, error) => {
      if (error) {
        clearTimeout(timeout);
        unsub();
        reject(new Error(`view error: ${JSON.stringify(error)}`));
        return;
      }
      if (predicate(data, type)) {
        clearTimeout(timeout);
        unsub();
        resolve();
      }
    });
  });
  return view;
}

function waitForRowVal(view, id, val, timeoutMs = 20000) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      unsub();
      reject(new Error(`row ${id} val ${val} view timeout`));
    }, timeoutMs);
    const check = (data) => data.find((r) => r.id === id)?.val === val;
    if (check(view.data)) {
      clearTimeout(timeout);
      resolve();
      return;
    }
    const unsub = view.addListener((data) => {
      if (check(data)) {
        clearTimeout(timeout);
        unsub();
        resolve();
      }
    });
  });
}

const rows = dataset(N);
const grp0CountExpected = rows.filter((r) => r.grp === 0).length;
const datasetSum = rows.reduce((a, r) => a + r.val, 0);
const pool = new Pool({ connectionString: upstream });

// Seed fresh upstream table content (context timing only).
const seedStart = performance.now();
await pool.query('TRUNCATE events');
const BATCH = 500;
for (let start = 0; start < rows.length; start += BATCH) {
  const batch = rows.slice(start, start + BATCH);
  const values = [];
  const params = [];
  let p = 1;
  for (const r of batch) {
    values.push(`($${p++},$${p++},$${p++},$${p++})`);
    params.push(r.id, r.grp, r.val, r.name);
  }
  await pool.query(`INSERT INTO events (id,grp,val,name) VALUES ${values.join(',')}`, params);
}
const seedMs = performance.now() - seedStart;

// Warm up replication until an active subscription sees the seeded grp0 set.
const warmStart = performance.now();
const warm = await connectZero({ storageKey: `warm-${N}-${Date.now()}` });
const warmView = await waitForView(
  warm,
  queries.eventsByGrp({ grp: 0 }),
  (data, type) => type === 'complete' && data.length === grp0CountExpected,
);
const warmMs = performance.now() - warmStart;
warmView.destroy();
warm.close();

// Measured fresh client: initial query hydration (materialize -> complete).
const zero = await connectZero({ storageKey: `bench-${N}-${Date.now()}` });
const hydrateStart = performance.now();
const view = await waitForView(
  zero,
  queries.eventsByGrp({ grp: 0 }),
  (data, type) => type === 'complete' && data.length === grp0CountExpected,
);
const initialHydrationMs = performance.now() - hydrateStart;
const initialRows = view.data.map((r) => ({ id: r.id, grp: r.grp, val: r.val }));
if (initialRows.length !== grp0CountExpected) {
  throw new Error(`initial rows mismatch: ${initialRows.length} != ${grp0CountExpected}`);
}

const grp0Ids = initialRows.map((r) => r.id);
const state = new Map(initialRows.map((r) => [r.id, r.val]));
const localAckMs = [];
const serverAckMs = [];
const mutationViewMs = [];

// Client mutation push + local optimistic ack + server fate/ack.
for (let k = 0; k < MUTATIONS; k++) {
  const id = grp0Ids[k % grp0Ids.length];
  const val = 900000 + k;
  const waiter = waitForRowVal(view, id, val);
  const t0 = performance.now();
  const mr = zero.mutate(mutators.setVal({ id, val }));
  const localMs = await mr.client.then((res) => {
    if (res.type !== 'success') throw new Error(`client mutation failed: ${JSON.stringify(res)}`);
    return performance.now() - t0;
  });
  const serverMs = await mr.server.then((res) => {
    if (res.type !== 'success') throw new Error(`server mutation failed: ${JSON.stringify(res)}`);
    return performance.now() - t0;
  });
  await waiter;
  const viewMs = performance.now() - t0;
  localAckMs.push(localMs);
  serverAckMs.push(serverMs);
  mutationViewMs.push(viewMs);
  state.set(id, val);
}

// Direct upstream (Postgres) updates: server replication + IVM push delta to client view.
const deltaMs = [];
const pgUpdateMs = [];
for (let k = 0; k < DELTAS; k++) {
  const id = grp0Ids[k % grp0Ids.length];
  const val = 1000000 + k;
  const waiter = waitForRowVal(view, id, val);
  const t0 = performance.now();
  await pool.query('UPDATE events SET val = $1 WHERE id = $2', [val, id]);
  const pgMs = performance.now() - t0;
  await waiter;
  const totalMs = performance.now() - t0;
  pgUpdateMs.push(pgMs);
  deltaMs.push(totalMs);
  state.set(id, val);
}

// Verification: Postgres and client view agree with simulated final state.
const [pgCheck] = (await pool.query('SELECT COUNT(*)::int AS c, SUM(val)::bigint AS s FROM events')).rows;
const expectedGrp0Sum = [...state.values()].reduce((a, b) => a + b, 0);
const expectedGrp0Count = state.size;
// Full table sum: initial sum plus differences for touched grp0 rows.
const expectedFullSum = datasetSum + [...state.entries()].reduce((acc, [id, val]) => {
  const orig = initialRows.find((r) => r.id === id).val;
  return acc + (val - orig);
}, 0);
const viewById = new Map(view.data.map((r) => [r.id, r]));
let viewMismatch = 0;
for (const [id, val] of state.entries()) {
  if (viewById.get(id)?.val !== val) viewMismatch++;
}
if (viewMismatch > 0 || view.data.length !== expectedGrp0Count) {
  throw new Error(`view verification mismatch: mismatch=${viewMismatch} rows=${view.data.length}/${expectedGrp0Count}`);
}
if (Number(pgCheck.c) !== N || Number(pgCheck.s) !== expectedFullSum) {
  throw new Error(`postgres verification mismatch: ${pgCheck.c}/${N} sum ${pgCheck.s}/${expectedFullSum}`);
}

const result = {
  engine: 'zero',
  zero_version: '1.13.0',
  n: N,
  workload: {
    initial_rows: N,
    grp0_rows: grp0CountExpected,
    client_mutations: MUTATIONS,
    upstream_deltas: DELTAS,
    query: 'eventsByGrp(grp=0) ordered by id',
    mutator: 'setVal(id,val) -> UPDATE events SET val WHERE id',
    kv_store: 'mem',
  },
  setup: {
    seed_ms: Number(seedMs.toFixed(3)),
    warmup_connection_and_sync_ms: Number(warmMs.toFixed(3)),
  },
  operations: {
    initial_query_hydration: summarize([initialHydrationMs]),
    local_optimistic_ack: summarize(localAckMs),
    mutation_server_ack: summarize(serverAckMs),
    mutation_view_update: summarize(mutationViewMs),
    pg_update_only: summarize(pgUpdateMs),
    upstream_to_view_delta: summarize(deltaMs),
  },
  verify: {
    ok: true,
    postgres_count: Number(pgCheck.c),
    postgres_sum: Number(pgCheck.s),
    expected_full_sum: expectedFullSum,
    view_rows: view.data.length,
    expected_grp0_rows: expectedGrp0Count,
    view_mismatch: viewMismatch,
  },
};
view.destroy();
zero.close();
await pool.end();
const json = JSON.stringify(result, null, 2);
if (outPath) fs.writeFileSync(outPath, json + '\n');
console.log(JSON.stringify(result));
