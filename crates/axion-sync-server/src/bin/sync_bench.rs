//! Deterministic in-process local-first sync benchmark for `axion-sync`.
//!
//! Measures wire-encoded `SyncAuthority`/`Replica` message roundtrips:
//! - initial snapshot pull (`Read` -> `Rows`/`Settled` -> replica apply)
//! - local commit push + authority fate/rows reply + replica apply
//! - batched commit push (10 patches per commit)
//! - query subscription initial snapshot and incremental delta pulls
//! - incremental snapshot pull after ten commits
//! - local query evaluation over the replica cache
//!
//! All messages are encoded and decoded through the `axion-sync` binary wire codec;
//! timing is sequential single-threaded wall-clock. Usage:
//!   sync_bench --n 1000 [--json-out PATH]
//!   sync_bench --self-check

use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use axion_hal::OsEnv;
use axion_schema::Value;
use axion_sync::{
    decode_message, encode_message, Binding, CommitUnit, NodeId, QueryShape, QuerySpec, Replica,
    RowImage, RowKey, RowPatch, SchemaVersion, SyncAuthority, SyncMessage, TxId, TxTime,
};

const SEED: u64 = 0x243f_6a88_85a3_08d3;
const PUSH_OPS: usize = 50;
const BATCH_OPS: usize = 30;
const DELTA_OPS: usize = 50;
const PULL_OPS: usize = 30;
const SNAPSHOT_REPEATS: usize = 3;
const QUERY_REPEATS: usize = 3;
const QUERY_EVAL_REPEATS: usize = 20;

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn row_parts(id: i64) -> (i64, i64, i64, String) {
    let x = splitmix64(SEED ^ (id as u64));
    let grp = (x % 10) as i64;
    let val = ((x >> 20) % 1_000_000) as i64;
    (id, grp, val, format!("evt-{id}-{:04x}", x & 0xffff))
}

fn key_for(id: i64) -> RowKey {
    RowKey::new("events", id.to_le_bytes().to_vec())
}

fn patch_for(id: i64, grp: i64, val: i64, name: &str) -> RowPatch {
    RowPatch::new(key_for(id))
        .set("id", Value::Int(id))
        .set("grp", Value::Int(grp))
        .set("val", Value::Int(val))
        .set("name", Value::Text(name.to_string()))
}

fn dataset_patch(id: i64) -> RowPatch {
    let (id, grp, val, name) = row_parts(id);
    patch_for(id, grp, val, &name)
}

fn schema_version() -> SchemaVersion {
    SchemaVersion(1)
}

fn tx_id(node: u8, time: u64, logical: u32) -> TxId {
    TxId {
        time: TxTime::pack(time, logical),
        node: NodeId([node; 16]),
    }
}

fn commit_unit(tx: TxId, patches: Vec<RowPatch>) -> CommitUnit {
    CommitUnit {
        tx_id: tx,
        schema_version: schema_version(),
        patches,
        read_proofs: Vec::new(),
    }
}

fn encode_decode(msg: SyncMessage) -> Result<(SyncMessage, usize), String> {
    let bytes = encode_message(&msg);
    let len = bytes.len();
    let decoded = decode_message(&bytes).map_err(|e| format!("decode failed: {e}"))?;
    Ok((decoded, len))
}

fn encode_replies(msgs: &[SyncMessage]) -> Result<(Vec<SyncMessage>, usize), String> {
    let mut out = Vec::with_capacity(msgs.len());
    let mut total = 0usize;
    for msg in msgs {
        let (decoded, len) = encode_decode(msg.clone())?;
        total += len;
        out.push(decoded);
    }
    Ok((out, total))
}

fn hash_images(rows: &[RowImage]) -> (usize, i64, u64) {
    let mut sum = 0i64;
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for row in rows {
        if let Some(Value::Int(v)) = row.cells.get("val") {
            sum += v;
        }
        let mut feed = |bytes: &[u8]| {
            for byte in bytes {
                hash ^= *byte as u64;
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
        };
        if let Some(Value::Int(v)) = row.cells.get("id") {
            feed(&v.to_le_bytes());
        }
        if let Some(Value::Int(v)) = row.cells.get("grp") {
            feed(&v.to_le_bytes());
        }
        if let Some(Value::Int(v)) = row.cells.get("val") {
            feed(&v.to_le_bytes());
        }
        if let Some(Value::Text(s)) = row.cells.get("name") {
            feed(s.as_bytes());
        }
    }
    (rows.len(), sum, hash)
}

fn expected_initial(n: usize) -> (usize, i64) {
    let mut sum = 0i64;
    for id in 1..=n as i64 {
        sum += row_parts(id).2;
    }
    (n, sum)
}

fn query_grp0() -> QuerySpec {
    let shape = QueryShape::new("events", schema_version()).filter_eq("grp", Value::Int(0));
    QuerySpec::new(shape, Binding::new())
}

fn all_events_query() -> QuerySpec {
    QuerySpec::new(QueryShape::new("events", schema_version()), Binding::new())
}

fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((pct / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

fn summarize(samples_ms: &[f64]) -> String {
    let mut ordered = samples_ms.to_vec();
    ordered.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let total: f64 = ordered.iter().sum();
    let ops = ordered.len();
    let ops_per_sec = if total > 0.0 {
        ops as f64 / (total / 1000.0)
    } else {
        0.0
    };
    format!(
        "{{\"ops\":{},\"total_ms\":{:.6},\"ops_per_sec\":{:.2},\"p50_ms\":{:.6},\"p95_ms\":{:.6},\"p99_ms\":{:.6},\"min_ms\":{:.6},\"max_ms\":{:.6}}}",
        ops,
        total,
        ops_per_sec,
        percentile(&ordered, 50.0),
        percentile(&ordered, 95.0),
        percentile(&ordered, 99.0),
        ordered.first().copied().unwrap_or(0.0),
        ordered.last().copied().unwrap_or(0.0)
    )
}

fn time_ms<T>(f: impl FnOnce() -> T) -> (T, f64) {
    let start = Instant::now();
    let out = f();
    (out, start.elapsed().as_secs_f64() * 1000.0)
}

struct ByteStats {
    samples: Vec<usize>,
}

impl ByteStats {
    fn new() -> Self {
        Self { samples: Vec::new() }
    }
    fn push(&mut self, bytes: usize) {
        self.samples.push(bytes);
    }
    fn summary(&self) -> String {
        if self.samples.is_empty() {
            return "{\"samples\":0,\"avg_bytes\":0,\"min_bytes\":0,\"max_bytes\":0}".to_string();
        }
        let total: usize = self.samples.iter().sum();
        let min = *self.samples.iter().min().unwrap();
        let max = *self.samples.iter().max().unwrap();
        format!(
            "{{\"samples\":{},\"avg_bytes\":{:.2},\"min_bytes\":{},\"max_bytes\":{},\"total_bytes\":{}}}",
            self.samples.len(),
            total as f64 / self.samples.len() as f64,
            min,
            max,
            total
        )
    }
}

fn send_messages_counted(
    authority: &mut SyncAuthority<OsEnv>,
    msgs: Vec<SyncMessage>,
) -> Result<(Vec<SyncMessage>, usize, usize), String> {
    let mut req_bytes = 0usize;
    let mut reply_bytes = 0usize;
    let mut out = Vec::new();
    for msg in msgs {
        let (decoded, len) = encode_decode(msg)?;
        req_bytes += len;
        let replies = authority
            .handle_message(decoded)
            .map_err(|e| format!("authority: {e}"))?;
        let (decoded_replies, rb) = encode_replies(&replies)?;
        reply_bytes += rb;
        out.extend(decoded_replies);
    }
    Ok((out, req_bytes, reply_bytes))
}

fn apply_replies(replica: &mut Replica<OsEnv>, replies: &[SyncMessage]) -> Result<(), String> {
    replica
        .apply_messages(replies)
        .map_err(|e| format!("replica apply: {e}"))
}

fn expected_query_grp0_count(n: usize) -> usize {
    (1..=n as i64).filter(|id| row_parts(*id).1 == 0).count()
}

struct RunResult {
    json: String,
}

fn run(n: usize) -> Result<RunResult, String> {
    let base = std::env::temp_dir().join(format!(
        "axion-sync-bench-{}-{}",
        std::process::id(),
        n
    ));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).map_err(|e| e.to_string())?;
    let mut env = OsEnv::new(base.join("store")).map_err(|e| e.to_string())?;
    let mut authority = SyncAuthority::open(&mut env, "auth").map_err(|e| e.to_string())?;

    // Setup: one authority commit containing all N initial rows (untimed).
    let setup_start = Instant::now();
    let setup_patches: Vec<RowPatch> = (1..=n as i64).map(dataset_patch).collect();
    let setup_unit = commit_unit(tx_id(1, 1, 0), setup_patches);
    let setup_outcome = authority
        .commit(setup_unit)
        .map_err(|e| format!("setup commit: {e}"))?;
    let setup_ms = setup_start.elapsed().as_secs_f64() * 1000.0;
    if !matches!(setup_outcome.fate, axion_sync::Fate::Accepted { seq: 1 }) {
        return Err(format!("setup commit rejected: {:?}", setup_outcome.fate));
    }

    // 1. Initial snapshot pull into fresh replicas.
    let mut snapshot_pull = Vec::with_capacity(SNAPSHOT_REPEATS);
    let mut snapshot_req_bytes = ByteStats::new();
    let mut snapshot_reply_bytes = ByteStats::new();
    for r in 0..SNAPSHOT_REPEATS {
        let node = NodeId([2u8; 16]);
        let mut replica =
            Replica::open(&mut env, &format!("rep_snap_{r}"), node).map_err(|e| e.to_string())?;
        let (res, ms) = time_ms(|| -> Result<(usize, usize), String> {
            let req = vec![replica.sync_request()];
            let (decoded_req, req_b) = {
                let mut out = Vec::new();
                let mut total = 0;
                for msg in req {
                    let (d, l) = encode_decode(msg)?;
                    out.push(d);
                    total += l;
                }
                (out, total)
            };
            let mut replies = Vec::new();
            let mut reply_b = 0;
            for msg in decoded_req {
                let sent = authority
                    .handle_message(msg)
                    .map_err(|e| format!("authority read: {e}"))?;
                let (d, l) = encode_replies(&sent)?;
                replies.extend(d);
                reply_b += l;
            }
            apply_replies(&mut replica, &replies)?;
            Ok((req_b, reply_b))
        });
        let (req_b, reply_b) = res.map_err(|e| format!("snapshot pull {r}: {e}"))?;
        snapshot_req_bytes.push(req_b);
        snapshot_reply_bytes.push(reply_b);
        snapshot_pull.push(ms);
        let confirmed = replica.confirmed_rows().map_err(|e| e.to_string())?;
        let (count, sum, _hash) = hash_images(&confirmed);
        let (expected_count, expected_sum) = expected_initial(n);
        if count != expected_count || sum != expected_sum {
            return Err(format!(
                "snapshot pull verify failed: got ({count},{sum}), expected ({expected_count},{expected_sum})"
            ));
        }
        if replica.confirmed_through() != 1 || replica.settled_through() != 1 {
            return Err("snapshot pull through/settled mismatch".to_string());
        }
    }

    // 2. Query subscription initial snapshot (filter grp = 0) on fresh replicas.
    let spec = query_grp0();
    let expected_grp0 = expected_query_grp0_count(n);
    let mut query_initial = Vec::with_capacity(QUERY_REPEATS);
    let mut query_init_req_bytes = ByteStats::new();
    let mut query_init_reply_bytes = ByteStats::new();
    for r in 0..QUERY_REPEATS {
        let mut qrep = Replica::open(&mut env, &format!("rep_qinit_{r}"), NodeId([4u8; 16]))
            .map_err(|e| e.to_string())?;
        let (res, ms) = time_ms(|| -> Result<(usize, usize), String> {
            qrep.subscribe(spec.clone()).map_err(|e| e.to_string())?;
            let msgs = qrep.outbound_query_messages().map_err(|e| e.to_string())?;
            let (replies, req_b, reply_b) = send_messages_counted(&mut authority, msgs)?;
            apply_replies(&mut qrep, &replies)?;
            Ok((req_b, reply_b))
        });
        let (req_b, reply_b) = res.map_err(|e| format!("query initial {r}: {e}"))?;
        query_init_req_bytes.push(req_b);
        query_init_reply_bytes.push(reply_b);
        query_initial.push(ms);
        let key = spec.key();
        let members = qrep.query_members(&key).map_err(|e| e.to_string())?;
        if members.len() != expected_grp0 {
            return Err(format!(
                "query initial members mismatch: got {}, expected {}",
                members.len(),
                expected_grp0
            ));
        }
        if !qrep.is_query_got(&key).map_err(|e| e.to_string())? {
            return Err("query not marked got".to_string());
        }
    }

    // 3. Query delta: authority commits one new grp=0 row, replica pulls incremental query delta.
    let mut qrep = Replica::open(&mut env, "rep_qdelta", NodeId([5u8; 16]))
        .map_err(|e| e.to_string())?;
    qrep.subscribe(spec.clone()).map_err(|e| e.to_string())?;
    let init_msgs = qrep.outbound_query_messages().map_err(|e| e.to_string())?;
    let (replies, _, _) = send_messages_counted(&mut authority, init_msgs)?;
    apply_replies(&mut qrep, &replies)?;
    let mut local_query_eval = Vec::with_capacity(QUERY_EVAL_REPEATS);
    for _ in 0..QUERY_EVAL_REPEATS {
        let (res, ms) = time_ms(|| qrep.query_rows(&spec));
        let rows = res.map_err(|e| e.to_string())?;
        if rows.len() < expected_grp0 {
            return Err("local query eval count regressed".to_string());
        }
        local_query_eval.push(ms);
    }

    let mut authority_commit = Vec::with_capacity(DELTA_OPS);
    let mut query_delta = Vec::with_capacity(DELTA_OPS);
    let mut delta_commit_req_bytes = ByteStats::new();
    let mut delta_commit_reply_bytes = ByteStats::new();
    let mut delta_query_req_bytes = ByteStats::new();
    let mut delta_query_reply_bytes = ByteStats::new();
    let mut delta_rows_returned = Vec::new();
    for k in 1..=DELTA_OPS {
        let id = n as i64 + 5000 + k as i64;
        let val = 800_000 + k as i64;
        let name = format!("delta-{id}");
        let patch = patch_for(id, 0, val, &name);
        let unit = commit_unit(tx_id(9, 2, k as u32), vec![patch.clone()]);
        let (res, ms) = time_ms(|| -> Result<(usize, usize, usize), String> {
            let (decoded, req_b) = encode_decode(SyncMessage::Commit(unit.clone()))?;
            let sent = authority
                .handle_message(decoded)
                .map_err(|e| format!("authority delta commit {k}: {e}"))?;
            let (dr, reply_b) = encode_replies(&sent)?;
            let fate_ok = dr.iter().any(|m| matches!(m, SyncMessage::Fate { tx_id: t, fate } if *t == unit.tx_id && matches!(fate, axion_sync::Fate::Accepted { .. })));
            if !fate_ok {
                return Err(format!("delta commit {k} not accepted: {dr:?}"));
            }
            Ok((req_b, reply_b, id as usize))
        });
        let (req_b, reply_b, _) = res.map_err(|e| format!("delta commit {k}: {e}"))?;
        delta_commit_req_bytes.push(req_b);
        delta_commit_reply_bytes.push(reply_b);
        authority_commit.push(ms);

        let (res, ms) = time_ms(|| -> Result<(usize, usize, usize), String> {
            let msgs = qrep.outbound_query_messages().map_err(|e| e.to_string())?;
            let (replies, qreq_b, qreply_b) = send_messages_counted(&mut authority, msgs)?;
            let returned: usize = replies
                .iter()
                .map(|m| match m {
                    SyncMessage::QueryRows { rows, .. } => rows.len(),
                    _ => 0,
                })
                .sum();
            apply_replies(&mut qrep, &replies)?;
            Ok((qreq_b, qreply_b, returned))
        });
        let (qreq_b, qreply_b, returned) = res.map_err(|e| format!("query delta {k}: {e}"))?;
        delta_query_req_bytes.push(qreq_b);
        delta_query_reply_bytes.push(qreply_b);
        query_delta.push(ms);
        delta_rows_returned.push(returned);
        let local = qrep
            .read_row(&key_for(id))
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("delta row {id} missing locally"))?;
        if local.cells.get("val") != Some(&Value::Int(val)) || local.deleted || local.pending {
            return Err(format!("delta row {id} local state mismatch"));
        }
        if returned != 1 {
            return Err(format!(
                "query delta {k} returned {returned} rows, expected 1"
            ));
        }
    }
    let rows_after_delta = qrep.query_rows(&spec).map_err(|e| e.to_string())?;
    if rows_after_delta.len() != expected_grp0 + DELTA_OPS {
        return Err(format!(
            "query rows after delta mismatch: got {}, expected {}",
            rows_after_delta.len(),
            expected_grp0 + DELTA_OPS
        ));
    }

    // 4. Commit push/fate roundtrip for single-row local commits.
    let mut push_fate = Vec::with_capacity(PUSH_OPS);
    let mut push_req_bytes = ByteStats::new();
    let mut push_reply_bytes = ByteStats::new();
    let mut replica =
        Replica::open(&mut env, "rep_push", NodeId([3u8; 16])).map_err(|e| e.to_string())?;
    for k in 1..=PUSH_OPS {
        let id = 1 + ((k * 37) % n) as i64;
        let val = (k * 1000) as i64;
        let grp = (row_parts(id).1 + k as i64) % 10;
        let name = format!("push-{id}-{k}");
        let patch = patch_for(id, grp, val, &name);
        let (res, ms) = time_ms(|| -> Result<(usize, usize), String> {
            let (tx, durability) = replica
                .commit_local(&mut env, schema_version(), vec![patch.clone()])
                .map_err(|e| format!("commit_local: {e}"))?;
            if durability != axion_sync::DurabilityTier::Local {
                return Err("unexpected durability tier".to_string());
            }
            let outbound = replica.outbound_commits().map_err(|e| e.to_string())?;
            if outbound.len() != 1 {
                return Err(format!("expected 1 outbound commit, got {}", outbound.len()));
            }
            let mut req_b = 0;
            let mut all_replies = Vec::new();
            let mut reply_b = 0;
            for msg in outbound {
                let (d, l) = encode_decode(msg)?;
                req_b += l;
                let replies = authority
                    .handle_message(d)
                    .map_err(|e| format!("authority commit {k}: {e}"))?;
                let (dr, rl) = encode_replies(&replies)?;
                reply_b += rl;
                all_replies.extend(dr);
            }
            let mut accepted = false;
            for reply in &all_replies {
                if let SyncMessage::Fate {
                    tx_id: fate_tx,
                    fate,
                } = reply
                {
                    if *fate_tx == tx && matches!(fate, axion_sync::Fate::Accepted { .. }) {
                        accepted = true;
                    }
                }
            }
            if !accepted {
                return Err(format!("commit {k} not accepted: {all_replies:?}"));
            }
            apply_replies(&mut replica, &all_replies)?;
            Ok((req_b, reply_b))
        });
        let (req_b, reply_b) = res.map_err(|e| format!("push fate {k}: {e}"))?;
        push_req_bytes.push(req_b);
        push_reply_bytes.push(reply_b);
        push_fate.push(ms);
        if replica.pending_count().map_err(|e| e.to_string())? != 0 {
            return Err(format!("pending commit remained after fate {k}"));
        }
        let local = replica
            .read_row(&key_for(id))
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("missing local row {id}"))?;
        if local.pending || local.confirmed_seq == 0 {
            return Err(format!("row {id} not confirmed locally"));
        }
        if local.cells.get("val") != Some(&Value::Int(val))
            || local.cells.get("grp") != Some(&Value::Int(grp))
        {
            return Err(format!("local row {id} mismatch after fate"));
        }
    }

    // 5. Batched commit push (10 patches per commit).
    let mut batch_push = Vec::with_capacity(BATCH_OPS);
    let mut batch_req_bytes = ByteStats::new();
    let mut batch_reply_bytes = ByteStats::new();
    for k in 1..=BATCH_OPS {
        let mut patches = Vec::with_capacity(10);
        for j in 0..10i64 {
            let id = n as i64 + 3000 + ((k as i64 - 1) * 10) + j;
            let grp = (k as i64 + j) % 10;
            let val = 700_000 + (k as i64 * 10 + j);
            let name = format!("batch-{id}");
            patches.push(patch_for(id, grp, val, &name));
        }
        let (res, ms) = time_ms(|| -> Result<(usize, usize), String> {
            let (tx, _) = replica
                .commit_local(&mut env, schema_version(), patches.clone())
                .map_err(|e| format!("batch commit_local: {e}"))?;
            let outbound = replica.outbound_commits().map_err(|e| e.to_string())?;
            if outbound.len() != 1 {
                return Err("expected 1 outbound batch commit".to_string());
            }
            let mut req_b = 0;
            let mut reply_b = 0;
            let mut all_replies = Vec::new();
            for msg in outbound {
                let (d, l) = encode_decode(msg)?;
                req_b += l;
                let replies = authority
                    .handle_message(d)
                    .map_err(|e| format!("authority batch {k}: {e}"))?;
                let (dr, rl) = encode_replies(&replies)?;
                reply_b += rl;
                all_replies.extend(dr);
            }
            if !all_replies.iter().any(|m| matches!(m, SyncMessage::Fate { tx_id: t, fate } if *t == tx && matches!(fate, axion_sync::Fate::Accepted { .. }))) {
                return Err(format!("batch {k} not accepted"));
            }
            apply_replies(&mut replica, &all_replies)?;
            Ok((req_b, reply_b))
        });
        let (req_b, reply_b) = res.map_err(|e| format!("batch push {k}: {e}"))?;
        batch_req_bytes.push(req_b);
        batch_reply_bytes.push(reply_b);
        batch_push.push(ms);
        if replica.pending_count().map_err(|e| e.to_string())? != 0 {
            return Err(format!("batch pending remained {k}"));
        }
    }

    // 6. Incremental snapshot pull after ten authority commits.
    let mut inc_rep = Replica::open(&mut env, "rep_inc", NodeId([6u8; 16]))
        .map_err(|e| e.to_string())?;
    let (read_replies, _, _) =
        send_messages_counted(&mut authority, vec![inc_rep.sync_request()])?;
    apply_replies(&mut inc_rep, &read_replies)?;
    let inc_initial_count = inc_rep.confirmed_rows().map_err(|e| e.to_string())?.len();
    let mut incremental_pull = Vec::with_capacity(PULL_OPS);
    let mut inc_req_bytes = ByteStats::new();
    let mut inc_reply_bytes = ByteStats::new();
    for k in 1..=PULL_OPS {
        let mut patches = Vec::with_capacity(10);
        for j in 0..10i64 {
            let id = n as i64 + 7000 + ((k as i64 - 1) * 10) + j;
            let grp = (k as i64 + j) % 10;
            let val = 900_000 + (k as i64 * 10 + j);
            let name = format!("inc-{id}");
            patches.push(patch_for(id, grp, val, &name));
        }
        let unit = commit_unit(tx_id(10, 3, k as u32), patches);
        let (res, ms) = time_ms(|| -> Result<(usize, usize), String> {
            let sent = authority
                .handle_message(SyncMessage::Commit(unit.clone()))
                .map_err(|e| format!("inc authority commit {k}: {e}"))?;
            if !sent.iter().any(|m| matches!(m, SyncMessage::Fate { tx_id: t, fate } if *t == unit.tx_id && matches!(fate, axion_sync::Fate::Accepted { .. }))) {
                return Err(format!("inc commit {k} not accepted"));
            }
            let req = inc_rep.sync_request();
            let (replies, req_b, reply_b) =
                send_messages_counted(&mut authority, vec![req])?;
            let mut rows = 0usize;
            for reply in &replies {
                if let SyncMessage::Rows { rows: r, .. } = reply {
                    rows += r.len();
                }
            }
            if rows != 10 {
                return Err(format!("incremental pull {k} returned {rows} rows, expected 10"));
            }
            apply_replies(&mut inc_rep, &replies)?;
            Ok((req_b, reply_b))
        });
        let (req_b, reply_b) = res.map_err(|e| format!("incremental pull {k}: {e}"))?;
        inc_req_bytes.push(req_b);
        inc_reply_bytes.push(reply_b);
        incremental_pull.push(ms);
    }
    let inc_confirmed = inc_rep.confirmed_rows().map_err(|e| e.to_string())?;
    let expected_inc_count = inc_initial_count + PULL_OPS * 10;
    if inc_confirmed.len() != expected_inc_count {
        return Err(format!(
            "incremental pull final count mismatch: got {}, expected {}",
            inc_confirmed.len(),
            expected_inc_count
        ));
    }

    // All-events query verification context (not timed).
    let all_rows = qrep
        .query_rows(&all_events_query())
        .map_err(|e| e.to_string())?;
    let all_count = all_rows.len();

    let avg_returned = if delta_rows_returned.is_empty() {
        0.0
    } else {
        delta_rows_returned.iter().sum::<usize>() as f64 / delta_rows_returned.len() as f64
    };

    let json = format!(
        "{{\"engine\":\"axion-sync\",\"n\":{},\"seed\":{},\"workload\":{{\"snapshot_repeats\":{},\"query_repeats\":{},\"push_ops\":{},\"batch_ops\":{},\"batch_patches\":10,\"delta_ops\":{},\"pull_ops\":{},\"pull_patches\":10,\"query_eval_repeats\":{}}},\"setup\":{{\"initial_commit_ms\":{:.6},\"initial_rows\":{}}},\"operations\":{{\"snapshot_pull\":{},\"commit_push_fate\":{},\"batch10_push_fate\":{},\"query_subscribe_initial\":{},\"authority_commit\":{},\"query_delta_sync\":{},\"incremental_pull10\":{},\"local_query_eval\":{}}},\"bytes\":{{\"snapshot_pull_request\":{},\"snapshot_pull_reply\":{},\"commit_push_request\":{},\"commit_push_reply\":{},\"batch10_push_request\":{},\"batch10_push_reply\":{},\"query_initial_request\":{},\"query_initial_reply\":{},\"delta_commit_request\":{},\"delta_commit_reply\":{},\"query_delta_request\":{},\"query_delta_reply\":{},\"incremental_pull_request\":{},\"incremental_pull_reply\":{}}},\"verify\":{{\"ok\":true,\"initial_rows\":{},\"snapshot_count\":{},\"snapshot_sum\":{},\"query_grp0_initial_members\":{},\"query_delta_avg_rows_returned\":{:.2},\"query_grp0_after_delta\":{},\"incremental_pull_final_rows\":{},\"push_ops_confirmed\":{},\"batch_ops_confirmed\":{},\"local_query_cached_rows\":{}}}}}",
        n,
        SEED,
        SNAPSHOT_REPEATS,
        QUERY_REPEATS,
        PUSH_OPS,
        BATCH_OPS,
        DELTA_OPS,
        PULL_OPS,
        QUERY_EVAL_REPEATS,
        setup_ms,
        n,
        summarize(&snapshot_pull),
        summarize(&push_fate),
        summarize(&batch_push),
        summarize(&query_initial),
        summarize(&authority_commit),
        summarize(&query_delta),
        summarize(&incremental_pull),
        summarize(&local_query_eval),
        snapshot_req_bytes.summary(),
        snapshot_reply_bytes.summary(),
        push_req_bytes.summary(),
        push_reply_bytes.summary(),
        batch_req_bytes.summary(),
        batch_reply_bytes.summary(),
        query_init_req_bytes.summary(),
        query_init_reply_bytes.summary(),
        delta_commit_req_bytes.summary(),
        delta_commit_reply_bytes.summary(),
        delta_query_req_bytes.summary(),
        delta_query_reply_bytes.summary(),
        inc_req_bytes.summary(),
        inc_reply_bytes.summary(),
        n,
        n,
        expected_initial(n).1,
        expected_grp0,
        avg_returned,
        rows_after_delta.len(),
        inc_confirmed.len(),
        PUSH_OPS,
        BATCH_OPS,
        all_count
    );
    let _ = fs::remove_dir_all(&base);
    Ok(RunResult { json })
}

fn self_check() -> Result<(), String> {
    let n = 20;
    let result = run(n)?;
    if !result.json.contains("\"ok\":true") || !result.json.contains("\"engine\":\"axion-sync\"") {
        return Err("self-check JSON missing verification marker".to_string());
    }
    println!(
        "self-check OK (n={}, initial_rows={})",
        n,
        expected_initial(n).0
    );
    Ok(())
}

fn parse_n(args: &[String]) -> Result<(usize, Option<PathBuf>), String> {
    let mut n = 1000usize;
    let mut json_out = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--n" => {
                i += 1;
                n = args
                    .get(i)
                    .ok_or("missing --n value")?
                    .parse()
                    .map_err(|_| "invalid --n value")?;
            }
            "--json-out" => {
                i += 1;
                json_out = Some(PathBuf::from(args.get(i).ok_or("missing --json-out value")?));
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok((n, json_out))
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--self-check") {
        if let Err(err) = self_check() {
            eprintln!("self-check FAILED: {err}");
            std::process::exit(1);
        }
        return;
    }
    let (n, json_out) = match parse_n(&args) {
        Ok(v) => v,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };
    match run(n) {
        Ok(result) => {
            if let Some(path) = json_out {
                if let Err(err) = fs::write(&path, format!("{}\n", result.json)) {
                    eprintln!("failed to write {}: {err}", path.display());
                    std::process::exit(1);
                }
            }
            println!("{}", result.json);
        }
        Err(err) => {
            eprintln!("benchmark FAILED: {err}");
            std::process::exit(1);
        }
    }
}
