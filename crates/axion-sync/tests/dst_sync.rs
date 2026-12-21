use std::collections::BTreeMap;

use axion_hal::{
    Environment, FaultConfig, Network, NetworkFaultConfig, SimEnv, SimNetwork, VirtualTimestamp,
};
use axion_schema::{ColumnType, Value};
use axion_sync::{
    decode_message, encode_chunked_pokes, encode_message, AggregateSpec, Binding, BranchView,
    ChunkAssembler, CommitUnit, DurabilityTier, EvictionPolicy, Fate, MaintainedViewInfo,
    MergeStrategy, MigrationLens, NodeId, QueryInclude, QueryShape, QuerySpec, ReadProof,
    RejectionReason, Replica, RowImage,
    RlsPolicy, RowKey, RowPatch, SchemaDef, SchemaVersion, SyncAuthority, SyncError,
    SyncMessage, TxId, TxTime,
};

fn lossless_env(seed: u64) -> SimEnv {
    SimEnv::new(seed, FaultConfig::lossless())
}

fn node(id: u8) -> NodeId {
    NodeId([id; 16])
}

fn schema() -> SchemaVersion {
    SchemaVersion(1)
}

fn key(id: &[u8]) -> RowKey {
    RowKey::new("todos", id.to_vec())
}

fn cells(entries: &[(&str, Value)]) -> BTreeMap<String, Value> {
    entries
        .iter()
        .map(|(name, value)| ((*name).to_string(), value.clone()))
        .collect()
}

fn make_patch(id: &[u8], entries: &[(&str, Value)]) -> RowPatch {
    let mut patch = RowPatch::new(key(id));
    for (name, value) in entries {
        patch = patch.set(*name, value.clone());
    }
    patch
}

fn direct_commit(node_id: u8, time: u64, patches: Vec<RowPatch>) -> CommitUnit {
    CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(time, 0),
            node: node(node_id),
        },
        schema_version: schema(),
        patches,
        read_proofs: Vec::new(),
    }
}

fn assert_accepted(fate: &Fate, expected_seq: u64) {
    assert_eq!(*fate, Fate::Accepted { seq: expected_seq });
}

#[test]
fn local_commit_overlay_confirm_and_wire_roundtrip() {
    let mut env = lossless_env(1);
    let mut authority = SyncAuthority::open(&mut env, "auth").unwrap();
    let mut replica = Replica::open(&mut env, "rep", node(2)).unwrap();
    let row = key(b"1");

    let patch = make_patch(
        b"1",
        &[
            ("title", Value::Text("buy milk".into())),
            ("done", Value::Bool(false)),
        ],
    );
    let (tx_id, durability) = replica
        .commit_local(&mut env, SchemaVersion(3), vec![patch])
        .unwrap();
    assert_eq!(durability, DurabilityTier::Local);
    assert_eq!(replica.pending_count().unwrap(), 1);
    assert_eq!(replica.confirmed_through(), 0);
    assert!(authority.row(&row).unwrap().is_none());

    // Reads see the pending local write immediately.
    let local = replica.read_row(&row).unwrap().unwrap();
    assert!(local.pending);
    assert_eq!(local.confirmed_seq, 0);
    assert_eq!(
        local.cells.get("title"),
        Some(&Value::Text("buy milk".into()))
    );

    let commits = replica.pending_commits().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].tx_id, tx_id);

    // Round-trip every reply through the versioned wire codec before applying.
    let replies = authority
        .handle_message(SyncMessage::Commit(commits[0].clone()))
        .unwrap();
    assert_eq!(replies.len(), 2);
    for reply in replies {
        let encoded = encode_message(&reply);
        let decoded = decode_message(&encoded).unwrap();
        assert_eq!(decoded, reply);
        replica.apply_message(decoded).unwrap();
    }

    assert_eq!(replica.pending_count().unwrap(), 0);
    // Commit replies update touched rows but do not advance the read cursor.
    assert_eq!(replica.confirmed_through(), 0);
    assert_eq!(authority.seq(), 1);

    let confirmed = replica.read_row(&row).unwrap().unwrap();
    assert!(!confirmed.pending);
    assert_eq!(confirmed.confirmed_seq, 1);
    assert_eq!(confirmed.cells, cells(&[
        ("done", Value::Bool(false)),
        ("title", Value::Text("buy milk".into())),
    ]));

    let image = authority.row(&row).unwrap().unwrap();
    assert_eq!(image.seq, 1);
    assert_eq!(image.tx_id, tx_id);
    assert_eq!(image.schema_version, SchemaVersion(3));
    assert!(!image.deleted);
    assert_eq!(authority.history(&row).unwrap().len(), 1);

    // A read response carries rows plus settlement and advances both cursors.
    let reply = authority
        .handle_message(SyncMessage::Read { since: None })
        .unwrap();
    assert_eq!(reply.len(), 2);
    assert!(matches!(reply[0], SyncMessage::Rows { ref rows, through: Some(1) } if rows.len() == 1));
    assert_eq!(reply[1], SyncMessage::Settled { through: 1 });
    for msg in reply {
        replica.apply_message(msg).unwrap();
    }
    assert_eq!(replica.confirmed_through(), 1);
    assert_eq!(replica.settled_through(), 1);
}

#[test]
fn column_lww_delete_register_restore_and_history() {
    let mut env = lossless_env(2);
    let mut authority = SyncAuthority::open(&mut env, "auth").unwrap();
    let row = key(b"1");

    let n0 = direct_commit(
        9,
        1,
        vec![make_patch(
            b"1",
            &[
                ("title", Value::Text("a".into())),
                ("done", Value::Bool(false)),
            ],
        )],
    );
    let o0 = authority.commit(n0).unwrap();
    assert_accepted(&o0.fate, 1);

    // Concurrent/offline edit of another column keeps the first column.
    let o1 = authority
        .commit(direct_commit(
            8,
            2,
            vec![make_patch(b"1", &[("done", Value::Bool(true))])],
        ))
        .unwrap();
    assert_accepted(&o1.fate, 2);
    let current = authority.row(&row).unwrap().unwrap();
    assert_eq!(current.cells.get("title"), Some(&Value::Text("a".into())));
    assert_eq!(current.cells.get("done"), Some(&Value::Bool(true)));

    // Delete authors only the separate deletion register.
    let delete = RowPatch::new(row.clone()).delete();
    let o2 = authority.commit(direct_commit(9, 3, vec![delete])).unwrap();
    assert_accepted(&o2.fate, 3);
    assert!(authority.row(&row).unwrap().unwrap().deleted);

    // A stale edit that did not author deletion keeps the row deleted while
    // still applying its authored cell.
    let stale = make_patch(b"1", &[("title", Value::Text("stale".into()))]).base(1);
    let o3 = authority.commit(direct_commit(7, 4, vec![stale])).unwrap();
    assert_accepted(&o3.fate, 4);
    let current = authority.row(&row).unwrap().unwrap();
    assert!(current.deleted);
    assert_eq!(
        current.cells.get("title"),
        Some(&Value::Text("stale".into()))
    );
    assert_eq!(current.cells.get("done"), Some(&Value::Bool(true)));

    // Restore reveals the retained content.
    let restore = RowPatch::new(row.clone()).restore();
    let o4 = authority.commit(direct_commit(7, 5, vec![restore])).unwrap();
    assert_accepted(&o4.fate, 5);
    let current = authority.row(&row).unwrap().unwrap();
    assert!(!current.deleted);
    assert_eq!(
        current.cells.get("title"),
        Some(&Value::Text("stale".into()))
    );

    let history = authority.history(&row).unwrap();
    assert_eq!(history.len(), 5);
    assert_eq!(
        history.iter().map(|image| image.seq).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
    assert_eq!(authority.seq(), 5);
}

#[test]
fn idempotent_dedupe_conflicting_payload_and_malformed_rejection() {
    let mut env = lossless_env(3);
    let mut authority = SyncAuthority::open(&mut env, "auth").unwrap();
    let row = key(b"1");

    let unit = direct_commit(
        6,
        10,
        vec![make_patch(b"1", &[("title", Value::Text("original".into()))])],
    );
    let first = authority.commit(unit.clone()).unwrap();
    assert_accepted(&first.fate, 1);

    // Identical redelivery is idempotent and returns the original fate.
    let again = authority.commit(unit.clone()).unwrap();
    assert_accepted(&again.fate, 1);
    assert_eq!(again.rows, first.rows);
    assert_eq!(authority.seq(), 1);
    assert_eq!(authority.history(&row).unwrap().len(), 1);

    // Same TxId with a different payload is rejected without mutating state.
    let conflicting = direct_commit(
        6,
        10,
        vec![make_patch(b"1", &[("title", Value::Text("other".into()))])],
    );
    let rejected = authority.commit(conflicting).unwrap();
    assert_eq!(
        rejected.fate,
        Fate::Rejected {
            reason: RejectionReason::ConflictingCommitUnit
        }
    );
    assert!(rejected.rows.is_empty());
    assert_eq!(authority.seq(), 1);
    assert_eq!(
        authority.row(&row).unwrap().unwrap().cells.get("title"),
        Some(&Value::Text("original".into()))
    );
    assert_eq!(authority.history(&row).unwrap().len(), 1);

    // A malformed first-seen unit is rejected and consumes no seq.
    let malformed = direct_commit(6, 11, vec![RowPatch::new(row.clone())]);
    let rejected = authority.commit(malformed).unwrap();
    assert!(matches!(
        rejected.fate,
        Fate::Rejected {
            reason: RejectionReason::MalformedCommit(_)
        }
    ));
    assert_eq!(authority.seq(), 1);
    assert!(!rejected.rows.iter().any(|image| image.deleted));
}

#[test]
fn rejection_removes_only_the_rejected_pending_overlay() {
    let mut env = lossless_env(4);
    let mut replica = Replica::open(&mut env, "rep", node(2)).unwrap();
    let row = key(b"1");

    let (rejected_tx, _) = replica
        .commit_local(
            &mut env,
            schema(),
            vec![make_patch(b"1", &[("title", Value::Text("bad".into()))])],
        )
        .unwrap();
    let (kept_tx, _) = replica
        .commit_local(
            &mut env,
            schema(),
            vec![make_patch(b"1", &[("done", Value::Bool(true))])],
        )
        .unwrap();
    assert_eq!(replica.pending_count().unwrap(), 2);
    assert_eq!(
        replica.read_row(&row).unwrap().unwrap().cells.get("title"),
        Some(&Value::Text("bad".into()))
    );

    replica
        .apply_message(SyncMessage::Fate {
            tx_id: rejected_tx,
            fate: Fate::Rejected {
                reason: RejectionReason::MalformedCommit("forced rejection".into()),
            },
        })
        .unwrap();

    assert_eq!(replica.pending_count().unwrap(), 1);
    assert_eq!(
        replica.pending_commits().unwrap()[0].tx_id,
        kept_tx
    );
    let local = replica.read_row(&row).unwrap().unwrap();
    assert!(local.pending);
    assert!(local.cells.get("title").is_none());
    assert_eq!(local.cells.get("done"), Some(&Value::Bool(true)));
}

#[test]
fn stale_rows_and_older_settlement_never_regress_replica() {
    let mut env = lossless_env(5);
    let mut replica = Replica::open(&mut env, "rep", node(2)).unwrap();
    let row = key(b"1");
    let tx_new = TxId {
        time: TxTime::pack(500, 0),
        node: node(1),
    };
    let tx_old = TxId {
        time: TxTime::pack(400, 0),
        node: node(1),
    };
    let newer = RowImage {
        key: row.clone(),
        seq: 5,
        tx_id: tx_new,
        schema_version: schema(),
        cells: cells(&[("title", Value::Text("new".into()))]),
        deleted: false,
    };
    let older = RowImage {
        key: row.clone(),
        seq: 4,
        tx_id: tx_old,
        schema_version: schema(),
        cells: cells(&[("title", Value::Text("old".into()))]),
        deleted: true,
    };

    replica
        .apply_messages(&[
            SyncMessage::Rows {
                rows: vec![newer.clone()],
                through: Some(5),
            },
            SyncMessage::Settled { through: 5 },
        ])
        .unwrap();
    // Delayed/replayed older data and older settlement must be ignored.
    replica
        .apply_messages(&[
            SyncMessage::Rows {
                rows: vec![older],
                through: Some(4),
            },
            SyncMessage::Settled { through: 4 },
        ])
        .unwrap();

    assert_eq!(replica.confirmed_through(), 5);
    assert_eq!(replica.settled_through(), 5);
    let local = replica.read_row(&row).unwrap().unwrap();
    assert_eq!(local.confirmed_seq, 5);
    assert!(!local.deleted);
    assert_eq!(
        local.cells.get("title"),
        Some(&Value::Text("new".into()))
    );
    assert_eq!(replica.confirmed_rows().unwrap(), vec![newer]);
}

#[test]
fn crash_recovery_preserves_authority_history_dedupe_and_replica_pending() {
    let unit = direct_commit(
        5,
        20,
        vec![make_patch(b"1", &[("title", Value::Text("durable".into()))])],
    );
    let row = key(b"1");

    let mut auth_env = lossless_env(6);
    {
        let mut authority = SyncAuthority::open(&mut auth_env, "auth").unwrap();
        assert_accepted(&authority.commit(unit.clone()).unwrap().fate, 1);
    }
    auth_env.crash();
    let mut authority = SyncAuthority::open(&mut auth_env, "auth").unwrap();
    assert_eq!(authority.seq(), 1);
    assert_eq!(
        authority.row(&row).unwrap().unwrap().cells.get("title"),
        Some(&Value::Text("durable".into()))
    );
    assert_eq!(authority.history(&row).unwrap().len(), 1);
    // Dedupe survives restart.
    assert_accepted(&authority.commit(unit.clone()).unwrap().fate, 1);
    assert_eq!(authority.seq(), 1);

    let mut rep_env = lossless_env(7);
    let tx_id;
    {
        let mut replica = Replica::open(&mut rep_env, "rep", node(2)).unwrap();
        let (tx, durability) = replica
            .commit_local(
                &mut rep_env,
                schema(),
                vec![make_patch(
                    b"7",
                    &[("title", Value::Text("offline".into()))],
                )],
            )
            .unwrap();
        tx_id = tx;
        assert_eq!(durability, DurabilityTier::Local);
        assert_eq!(replica.pending_count().unwrap(), 1);
    }
    rep_env.crash();
    let mut replica = Replica::open(&mut rep_env, "rep", node(2)).unwrap();
    assert_eq!(replica.pending_count().unwrap(), 1);
    assert_eq!(replica.pending_commits().unwrap()[0].tx_id, tx_id);
    let local = replica.read_row(&key(b"7")).unwrap().unwrap();
    assert!(local.pending);
    assert_eq!(
        local.cells.get("title"),
        Some(&Value::Text("offline".into()))
    );

    // Identity mismatch fails closed.
    let mismatch = Replica::open(&mut rep_env, "rep", node(9));
    assert_eq!(mismatch.err(), Some(SyncError::NodeMismatch));

    // Pending commit still uploads after restart and is accepted by a separate authority.
    let replies = authority
        .handle_message(replica.outbound_commits().unwrap().remove(0))
        .unwrap();
    assert!(replies.iter().any(|msg| matches!(
        msg,
        SyncMessage::Fate {
            fate: Fate::Accepted { .. },
            ..
        }
    )));

    // A new local commit after recovery sorts strictly after the recovered HLC.
    let (next_tx, _) = replica
        .commit_local(
            &mut rep_env,
            schema(),
            vec![make_patch(b"8", &[("title", Value::Text("after".into()))])],
        )
        .unwrap();
    assert!(next_tx.time > tx_id.time);
}

#[test]
fn wire_codec_roundtrip_errors_and_deterministic_fuzz() {
    let row_key = key(b"1");
    let tx_id = TxId {
        time: TxTime::pack(17, 3),
        node: node(4),
    };
    let commit = CommitUnit {
        tx_id,
        schema_version: SchemaVersion(9),
        patches: vec![RowPatch {
            key: row_key.clone(),
            cells: BTreeMap::from([
                ("a_null".to_string(), Value::Null),
                ("b_bool".to_string(), Value::Bool(true)),
                ("c_int".to_string(), Value::Int(-7)),
                ("d_float".to_string(), Value::Float(1.5)),
                ("e_text".to_string(), Value::Text("hi".into())),
                ("f_blob".to_string(), Value::Blob(vec![0, 1, 255])),
            ]),
            counter_deltas: BTreeMap::from([("likes".to_string(), 3)]),
            deleted: Some(true),
            base_seq: Some(42),
        }],
        read_proofs: vec![
            ReadProof::Row {
                key: row_key.clone(),
                observed_seq: Some(7),
            },
            ReadProof::Predicate {
                table: "todos".into(),
                filters: BTreeMap::from([("done".to_string(), Value::Bool(false))]),
                through_seq: 42,
            },
        ],
    };
    let image = RowImage {
        key: row_key,
        seq: 7,
        tx_id,
        schema_version: SchemaVersion(9),
        cells: cells(&[("title", Value::Text("x".into()))]),
        deleted: false,
    };
    let messages = vec![
        SyncMessage::Commit(commit),
        SyncMessage::Fate {
            tx_id,
            fate: Fate::Pending,
        },
        SyncMessage::Fate {
            tx_id,
            fate: Fate::Accepted { seq: 7 },
        },
        SyncMessage::Fate {
            tx_id,
            fate: Fate::Rejected {
                reason: RejectionReason::MalformedCommit("bad".into()),
            },
        },
        SyncMessage::Fate {
            tx_id,
            fate: Fate::Rejected {
                reason: RejectionReason::UnknownSchema(SchemaVersion(9)),
            },
        },
        SyncMessage::Fate {
            tx_id,
            fate: Fate::Rejected {
                reason: RejectionReason::PolicyDenied,
            },
        },
        SyncMessage::Fate {
            tx_id,
            fate: Fate::Rejected {
                reason: RejectionReason::SerializationConflict,
            },
        },
        SyncMessage::Read { since: None },
        SyncMessage::Read { since: Some(12) },
        SyncMessage::Rows {
            rows: vec![image.clone()],
            through: None,
        },
        SyncMessage::Rows {
            rows: vec![image],
            through: Some(7),
        },
        SyncMessage::Settled { through: 7 },
    ];

    let mut canonical = Vec::new();
    for msg in &messages {
        let bytes = encode_message(msg);
        assert_eq!(bytes, encode_message(msg), "encoding must be deterministic");
        assert_eq!(decode_message(&bytes).unwrap(), *msg);
        canonical.extend_from_slice(&bytes);
    }

    let base = encode_message(&messages[0]);
    let mut bad_magic = base.clone();
    bad_magic[0] ^= 0xFF;
    assert!(matches!(
        decode_message(&bad_magic),
        Err(SyncError::Codec(_))
    ));
    let mut bad_version = base.clone();
    bad_version[4] ^= 0x01;
    assert!(matches!(
        decode_message(&bad_version),
        Err(SyncError::Codec(_))
    ));
    for cut in [0, 1, 3, 6, base.len() - 1] {
        assert!(decode_message(&base[..cut]).is_err());
    }
    let mut trailing = base.clone();
    trailing.push(0);
    assert!(matches!(
        decode_message(&trailing),
        Err(SyncError::Codec(_))
    ));

    // Mutated/truncated inputs must return typed errors, never panic or hang.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for _ in 0..1000 {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let mut mutated = base.clone();
        if mutated.is_empty() {
            continue;
        }
        let pos = (state as usize) % mutated.len();
        mutated[pos] ^= (state >> 32) as u8;
        if state & 1 == 0 {
            mutated.truncate((state as usize) % (base.len() + 1));
        }
        let _ = decode_message(&mutated);
    }
    assert!(!canonical.is_empty());
}

struct SyncCluster {
    net: SimNetwork,
    now: u64,
    auth_env: SimEnv,
    auth: Option<SyncAuthority<SimEnv>>,
    rep_envs: Vec<SimEnv>,
    reps: Vec<Option<Replica<SimEnv>>>,
    net_ids: Vec<u64>,
    full_snapshot_sync: bool,
}

impl SyncCluster {
    fn new(
        seed: u64,
        disk_faults: FaultConfig,
        net_faults: NetworkFaultConfig,
        replicas: usize,
    ) -> Self {
        Self::new_with_mode(seed, disk_faults, net_faults, replicas, true)
    }

    fn new_query(
        seed: u64,
        disk_faults: FaultConfig,
        net_faults: NetworkFaultConfig,
        replicas: usize,
    ) -> Self {
        Self::new_with_mode(seed, disk_faults, net_faults, replicas, false)
    }

    fn new_with_mode(
        seed: u64,
        disk_faults: FaultConfig,
        net_faults: NetworkFaultConfig,
        replicas: usize,
        full_snapshot_sync: bool,
    ) -> Self {
        let mut auth_env = SimEnv::new(seed.wrapping_add(101), disk_faults);
        let auth = SyncAuthority::open(&mut auth_env, "auth").unwrap();
        let mut rep_envs = Vec::new();
        let mut reps = Vec::new();
        let mut net_ids = Vec::new();
        for i in 0..replicas {
            let mut env =
                SimEnv::new(seed.wrapping_add(1009 * (i as u64 + 1)), disk_faults);
            let node_id = node((i + 2) as u8);
            let rep = Replica::open(&mut env, &format!("rep_{i}"), node_id).unwrap();
            rep_envs.push(env);
            reps.push(Some(rep));
            net_ids.push((i + 2) as u64);
        }
        Self {
            net: SimNetwork::new(seed ^ 0x5359_4E43, net_faults),
            now: 0,
            auth_env,
            auth: Some(auth),
            rep_envs,
            reps,
            net_ids,
            full_snapshot_sync,
        }
    }

    fn step(&mut self) {
        self.now += 1;
        self.net.set_now(VirtualTimestamp(self.now));
        self.auth_env.advance_time(1);
        for env in &mut self.rep_envs {
            env.advance_time(1);
        }

        let mut auth = self.auth.take().unwrap();
        while let Some((from, raw)) = self.net.recv(1) {
            if let Ok(msg) = decode_message(&raw) {
                if let Ok(replies) = auth.handle_message(msg) {
                    for reply in replies {
                        let _ = self.net.send(1, from, encode_message(&reply));
                    }
                }
            }
        }
        self.auth = Some(auth);

        for i in 0..self.reps.len() {
            let mut rep = self.reps[i].take().unwrap();
            let net_id = self.net_ids[i];
            while let Some((_from, raw)) = self.net.recv(net_id) {
                if let Ok(msg) = decode_message(&raw) {
                    let _ = rep.apply_message(msg);
                }
            }
            for msg in rep.outbound_commits().unwrap() {
                let _ = self.net.send(net_id, 1, encode_message(&msg));
            }
            for msg in rep.outbound_query_messages().unwrap() {
                let _ = self.net.send(net_id, 1, encode_message(&msg));
            }
            if self.full_snapshot_sync {
                let request = rep.sync_request();
                let _ = self.net.send(net_id, 1, encode_message(&request));
            }
            self.reps[i] = Some(rep);
        }
    }

    fn run_until(&mut self, max_steps: usize, mut done: impl FnMut(&Self) -> bool) -> bool {
        for _ in 0..max_steps {
            if done(self) {
                return true;
            }
            self.step();
        }
        done(self)
    }

    fn converged(&self) -> bool {
        let authority = self.auth.as_ref().unwrap();
        let authority_seq = authority.seq();
        let Ok(authority_rows) = authority.all_rows() else {
            return false;
        };
        self.reps.iter().all(|rep| {
            let Some(rep) = rep else { return false };
            rep.pending_count().map(|n| n == 0).unwrap_or(false)
                && rep.confirmed_through() == authority_seq
                && rep.settled_through() == authority_seq
                && rep
                    .confirmed_rows()
                    .map(|rows| rows == authority_rows)
                    .unwrap_or(false)
        })
    }

    fn replica_commit(&mut self, idx: usize, patches: Vec<RowPatch>) -> TxId {
        let mut rep = self.reps[idx].take().unwrap();
        let result = rep
            .commit_local(&mut self.rep_envs[idx], schema(), patches)
            .unwrap();
        self.reps[idx] = Some(rep);
        result.0
    }

    fn read_local(&mut self, idx: usize, row: &RowKey) -> Option<axion_sync::LocalRow> {
        let rep = self.reps[idx].take().unwrap();
        let out = rep.read_row(row).unwrap();
        self.reps[idx] = Some(rep);
        out
    }

    fn with_replica<R>(&mut self, idx: usize, f: impl FnOnce(&mut Replica<SimEnv>) -> R) -> R {
        let mut rep = self.reps[idx].take().unwrap();
        let out = f(&mut rep);
        self.reps[idx] = Some(rep);
        out
    }

    fn partition_replica(&mut self, idx: usize) {
        let net_id = self.net_ids[idx];
        self.net.partition_link(net_id, 1);
        self.net.partition_link(1, net_id);
    }

    fn heal_all(&mut self) {
        self.net.heal_all();
    }
}

#[test]
fn two_replicas_offline_edits_and_column_conflict_converge_after_heal() {
    let mut cluster = SyncCluster::new(
        21,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
        2,
    );
    let row = key(b"1");

    let create = make_patch(
        b"1",
        &[
            ("title", Value::Text("base".into())),
            ("done", Value::Bool(false)),
        ],
    );
    cluster.replica_commit(0, vec![create]);
    assert!(cluster.run_until(50, SyncCluster::converged));
    assert_eq!(cluster.auth.as_ref().unwrap().seq(), 1);

    // Both replicas go offline and edit concurrently.
    cluster.partition_replica(0);
    cluster.partition_replica(1);
    cluster.step();
    let tx_a = cluster.replica_commit(
        0,
        vec![make_patch(b"1", &[("title", Value::Text("from-A".into()))]).base(1)],
    );
    let tx_b_done = cluster.replica_commit(
        1,
        vec![make_patch(b"1", &[("done", Value::Bool(true))]).base(1)],
    );
    let tx_b_title = cluster.replica_commit(
        1,
        vec![make_patch(b"1", &[("title", Value::Text("from-B".into()))]).base(1)],
    );
    assert!(tx_a != tx_b_done && tx_b_done != tx_b_title);
    assert_eq!(cluster.reps[0].as_ref().unwrap().pending_count().unwrap(), 1);
    assert_eq!(cluster.reps[1].as_ref().unwrap().pending_count().unwrap(), 2);

    // Offline reads reflect local pending edits immediately.
    let local_a = cluster.read_local(0, &row).unwrap();
    assert_eq!(
        local_a.cells.get("title"),
        Some(&Value::Text("from-A".into()))
    );
    assert_eq!(local_a.cells.get("done"), Some(&Value::Bool(false)));
    let local_b = cluster.read_local(1, &row).unwrap();
    assert_eq!(local_b.cells.get("title"), Some(&Value::Text("from-B".into())));
    assert_eq!(local_b.cells.get("done"), Some(&Value::Bool(true)));

    cluster.heal_all();
    assert!(
        cluster.run_until(200, SyncCluster::converged),
        "replicas failed to converge after heal"
    );
    let authority = cluster.auth.as_ref().unwrap();
    assert_eq!(authority.seq(), 4);
    let final_row = authority.row(&row).unwrap().unwrap();
    // Different-column offline edit survives; same-column conflict resolves by
    // authority acceptance order (last accepted wins) and all replicas agree.
    assert_eq!(final_row.cells.get("done"), Some(&Value::Bool(true)));
    assert!(matches!(
        final_row.cells.get("title"),
        Some(Value::Text(text)) if text == "from-A" || text == "from-B"
    ));
}

#[test]
fn multi_seed_lossy_network_drops_duplicates_and_reordering_converge() {
    for seed in 1..=8u64 {
        let net_faults = NetworkFaultConfig {
            drop_prob_pct: 20,
            duplicate_prob_pct: 20,
            max_delay_ticks: 4,
        };
        let mut cluster = SyncCluster::new(seed, FaultConfig::lossless(), net_faults, 2);
        let row = key(b"1");

        cluster.replica_commit(
            0,
            vec![make_patch(
                b"1",
                &[("title", Value::Text("hello".into()))],
            )],
        );
        cluster.replica_commit(
            1,
            vec![make_patch(b"1", &[("done", Value::Bool(true))])],
        );
        assert!(
            cluster.run_until(400, SyncCluster::converged),
            "seed {seed} did not converge"
        );
        let authority = cluster.auth.as_ref().unwrap();
        assert_eq!(authority.seq(), 2, "seed {seed}");
        let final_row = authority.row(&row).unwrap().unwrap();
        assert_eq!(final_row.cells.get("title"), Some(&Value::Text("hello".into())));
        assert_eq!(final_row.cells.get("done"), Some(&Value::Bool(true)));
        let replica_rows = cluster.reps[0]
            .as_ref()
            .unwrap()
            .confirmed_rows()
            .unwrap();
        assert_eq!(replica_rows, vec![final_row]);
    }
}

fn active_todos_spec() -> QuerySpec {
    QuerySpec::new(
        QueryShape::new("todos", SchemaVersion(2)).filter_param("done", "done"),
        Binding::new().bind("done", Value::Bool(false)),
    )
}

fn authority_matching_rows(
    authority: &SyncAuthority<SimEnv>,
    spec: &QuerySpec,
) -> Vec<RowImage> {
    let mut rows: Vec<RowImage> = authority
        .all_rows()
        .unwrap()
        .into_iter()
        .filter(|image| spec.matches_row(&image.key, &image.cells, image.deleted))
        .collect();
    rows.sort_by(|a, b| a.key.cmp(&b.key));
    rows
}

fn authority_commit(
    cluster: &mut SyncCluster,
    time: u64,
    patches: Vec<RowPatch>,
) -> Fate {
    cluster
        .auth
        .as_mut()
        .unwrap()
        .commit(direct_commit(1, time, patches))
        .unwrap()
        .fate
}

fn query_converged(cluster: &SyncCluster, idx: usize, spec: &QuerySpec) -> bool {
    let authority = cluster.auth.as_ref().unwrap();
    let key = spec.key();
    let expected = authority_matching_rows(authority, spec);
    let Some(replica) = cluster.reps[idx].as_ref() else {
        return false;
    };
    replica.pending_count().map(|n| n == 0).unwrap_or(false)
        && replica.confirmed_rows().map(|rows| rows == expected).unwrap_or(false)
        && replica.query_cursor(&key).ok().flatten() == Some(authority.seq())
        && replica.is_query_got(&key).unwrap_or(false)
}

fn oracle_query_converged(cluster: &SyncCluster, idx: usize, spec: &QuerySpec) -> bool {
    let authority = cluster.auth.as_ref().unwrap();
    let expected = authority_matching_rows(authority, spec);
    let Some(rep) = cluster.reps[idx].as_ref() else {
        return false;
    };
    if !rep.pending_count().map(|n| n == 0).unwrap_or(false)
        || rep.query_cursor(&spec.key()).ok().flatten() != Some(authority.seq())
    {
        return false;
    }
    let Ok(rows) = rep.query_rows(spec) else {
        return false;
    };
    rows.len() == expected.len()
        && rows.iter().zip(&expected).all(|(local, remote)| {
            local.key == remote.key
                && local.cells == remote.cells
                && local.deleted == remote.deleted
                && !local.pending
        })
}

#[test]
fn query_sync_ships_only_matches_incremental_updates_reset_and_access_loss() {
    let spec = active_todos_spec();
    let key = spec.key();
    // Shape identity is content-addressed and includes schema version.
    let other_schema = QuerySpec::new(
        QueryShape::new("todos", SchemaVersion(3)).filter_param("done", "done"),
        Binding::new().bind("done", Value::Bool(false)),
    );
    assert_ne!(key, other_schema.key());

    let mut cluster = SyncCluster::new_query(
        41,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
        1,
    );
    let subscribed = cluster
        .with_replica(0, |rep| rep.subscribe(spec.clone()))
        .unwrap();
    assert_eq!(subscribed, key);
    assert!(!cluster
        .with_replica(0, |rep| rep.is_query_got(&key))
        .unwrap());

    assert_eq!(
        authority_commit(
            &mut cluster,
            1,
            vec![
                make_patch(
                    b"1",
                    &[
                        ("title", Value::Text("one".into())),
                        ("done", Value::Bool(false)),
                    ],
                ),
                make_patch(
                    b"2",
                    &[
                        ("title", Value::Text("two".into())),
                        ("done", Value::Bool(true)),
                    ],
                ),
                RowPatch::new(RowKey::new("notes", b"3"))
                    .set("done", Value::Bool(false)),
                make_patch(
                    b"4",
                    &[
                        ("title", Value::Text("four".into())),
                        ("done", Value::Bool(false)),
                    ],
                ),
            ],
        ),
        Fate::Accepted { seq: 1 }
    );

    assert!(
        cluster.run_until(20, |c| query_converged(c, 0, &spec)),
        "initial query reset did not converge"
    );
    let replica_rows = cluster.reps[0]
        .as_ref()
        .unwrap()
        .confirmed_rows()
        .unwrap();
    assert_eq!(
        replica_rows.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
        vec![key_row(b"1"), key_row(b"4")]
    );
    let local_query = cluster
        .with_replica(0, |rep| rep.query_rows(&spec))
        .unwrap();
    assert_eq!(
        local_query.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
        vec![key_row(b"1"), key_row(b"4")]
    );
    assert!(local_query.iter().all(|row| !row.deleted && !row.pending));
    assert_eq!(
        cluster.with_replica(0, |rep| rep.query_members(&key)).unwrap(),
        vec![key_row(b"1"), key_row(b"4")]
    );
    assert_eq!(
        cluster
            .auth
            .as_ref()
            .unwrap()
            .desired_queries(&node(2))
            .unwrap(),
        vec![spec.clone()]
    );
    let authority = cluster.auth.as_ref().unwrap();
    assert!(authority.is_query_got(&node(2), &key).unwrap());
    assert_eq!(authority.query_cursor(&node(2), &key).unwrap(), Some(1));

    // Incremental delta: one row stays matching and updates, one leaves, one enters.
    assert_eq!(
        authority_commit(
            &mut cluster,
            2,
            vec![
                make_patch(b"1", &[("title", Value::Text("one-updated".into()))]),
                make_patch(b"4", &[("done", Value::Bool(true))]),
                make_patch(
                    b"5",
                    &[
                        ("title", Value::Text("five".into())),
                        ("done", Value::Bool(false)),
                    ],
                ),
            ],
        ),
        Fate::Accepted { seq: 2 }
    );
    assert!(
        cluster.run_until(20, |c| query_converged(c, 0, &spec)),
        "incremental query delta did not converge"
    );
    let rows_after_delta = cluster.reps[0]
        .as_ref()
        .unwrap()
        .confirmed_rows()
        .unwrap();
    assert_eq!(
        rows_after_delta
            .iter()
            .map(|row| row.key.clone())
            .collect::<Vec<_>>(),
        vec![key_row(b"1"), key_row(b"5")]
    );
    let row_one = rows_after_delta
        .iter()
        .find(|row| row.key == key_row(b"1"))
        .unwrap();
    assert_eq!(
        row_one.cells.get("title"),
        Some(&Value::Text("one-updated".into()))
    );
    assert_eq!(
        cluster.with_replica(0, |rep| rep.query_cursor(&key)).unwrap(),
        Some(2)
    );
    assert_eq!(
        cluster.with_replica(0, |rep| rep.query_members(&key)).unwrap(),
        vec![key_row(b"1"), key_row(b"5")]
    );
    assert_eq!(
        cluster
            .auth
            .as_ref()
            .unwrap()
            .query_members(&node(2), &key)
            .unwrap(),
        vec![key_row(b"1"), key_row(b"5")]
    );

    // A mismatched since cursor falls back to a whole-result reset.
    let reset_replies = cluster
        .auth
        .as_mut()
        .unwrap()
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec.clone(),
            since: Some(999),
        })
        .unwrap();
    assert!(matches!(
        reset_replies[0],
        SyncMessage::QueryRows {
            through: 2,
            reset: true,
            ref rows,
            ..
        } if rows.len() == 2
    ));

    // A stale reset response (through below current query cursor) is ignored.
    let old_row_one = RowImage {
        key: key_row(b"1"),
        seq: 1,
        tx_id: TxId {
            time: TxTime::pack(10, 0),
            node: node(1),
        },
        schema_version: SchemaVersion(1),
        cells: cells(&[("title", Value::Text("ancient".into()))]),
        deleted: false,
    };
    cluster
        .with_replica(0, |rep| {
            rep.apply_message(SyncMessage::QueryRows {
                group_id: node(2),
                query: key,
                rows: vec![old_row_one],
                through: 1,
                reset: true,
            })
        })
        .unwrap();
    assert_eq!(
        cluster.with_replica(0, |rep| rep.query_cursor(&key)).unwrap(),
        Some(2)
    );
    assert_eq!(
        cluster.reps[0]
            .as_ref()
            .unwrap()
            .confirmed_rows()
            .unwrap()
            .iter()
            .map(|row| row.key.clone())
            .collect::<Vec<_>>(),
        vec![key_row(b"1"), key_row(b"5")]
    );

    // Delete removes the row from the result and evicts its local cached copy.
    assert_eq!(
        authority_commit(
            &mut cluster,
            3,
            vec![RowPatch::new(key_row(b"1")).delete()],
        ),
        Fate::Accepted { seq: 3 }
    );
    assert!(
        cluster.run_until(20, |c| query_converged(c, 0, &spec)),
        "delete/access-lost did not converge"
    );
    assert_eq!(
        cluster.reps[0]
            .as_ref()
            .unwrap()
            .confirmed_rows()
            .unwrap()
            .iter()
            .map(|row| row.key.clone())
            .collect::<Vec<_>>(),
        vec![key_row(b"5")]
    );
    assert_eq!(
        cluster.with_replica(0, |rep| rep.query_members(&key)).unwrap(),
        vec![key_row(b"5")]
    );

    // Unsubscribe cleans local desired/got/members/cache and server CVR state.
    cluster.with_replica(0, |rep| rep.unsubscribe(key)).unwrap();
    assert!(cluster
        .with_replica(0, |rep| rep.desired_queries())
        .unwrap()
        .is_empty());
    assert!(cluster
        .with_replica(0, |rep| rep.got_queries())
        .unwrap()
        .is_empty());
    assert!(cluster
        .with_replica(0, |rep| rep.confirmed_rows())
        .unwrap()
        .is_empty());
    for _ in 0..5 {
        cluster.step();
    }
    let authority = cluster.auth.as_ref().unwrap();
    assert!(authority.desired_queries(&node(2)).unwrap().is_empty());
    assert_eq!(authority.query_cursor(&node(2), &key).unwrap(), None);
    assert!(authority.query_members(&node(2), &key).unwrap().is_empty());
}

fn key_row(id: &[u8]) -> RowKey {
    key(id)
}

#[test]
fn local_query_result_sees_pending_inserts_before_any_sync() {
    let mut env = lossless_env(42);
    let mut replica = Replica::open(&mut env, "rep_q", node(2)).unwrap();
    let spec = active_todos_spec();
    let key = replica.subscribe(spec.clone()).unwrap();
    assert!(!replica.is_query_got(&key).unwrap());

    let (tx, _) = replica
        .commit_local(
            &mut env,
            SchemaVersion(2),
            vec![
                make_patch(
                    b"6",
                    &[
                        ("title", Value::Text("offline".into())),
                        ("done", Value::Bool(false)),
                    ],
                ),
                make_patch(
                    b"7",
                    &[
                        ("title", Value::Text("done".into())),
                        ("done", Value::Bool(true)),
                    ],
                ),
            ],
        )
        .unwrap();
    assert_eq!(replica.pending_count().unwrap(), 1);
    assert_eq!(replica.pending_commits().unwrap()[0].tx_id, tx);

    let rows = replica.query_rows(&spec).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, key_row(b"6"));
    assert!(rows[0].pending);
    assert_eq!(rows[0].confirmed_seq, 0);
    assert_eq!(
        rows[0].cells.get("title"),
        Some(&Value::Text("offline".into()))
    );
}

#[test]
fn query_desired_got_memberships_and_cursors_survive_crash() {
    let spec = active_todos_spec();
    let key = spec.key();
    let group = node(2);

    let mut env = lossless_env(43);
    {
        let mut authority = SyncAuthority::open(&mut env, "auth_q").unwrap();
        let mut replica = Replica::open(&mut env, "rep_q", group).unwrap();
        assert_eq!(replica.subscribe(spec.clone()).unwrap(), key);
        authority
            .commit(direct_commit(
                1,
                50,
                vec![make_patch(
                    b"1",
                    &[
                        ("title", Value::Text("durable".into())),
                        ("done", Value::Bool(false)),
                    ],
                )],
            ))
            .unwrap();
        authority
            .handle_message(SyncMessage::SetDesired {
                group_id: group,
                queries: vec![spec.clone()],
            })
            .unwrap();
        for reply in authority
            .handle_message(SyncMessage::Subscribe {
                group_id: group,
                query: spec.clone(),
                since: None,
            })
            .unwrap()
        {
            replica.apply_message(reply).unwrap();
        }
        assert_eq!(replica.query_cursor(&key).unwrap(), Some(1));
        assert_eq!(replica.got_queries().unwrap(), vec![key]);
    }
    env.crash();
    let authority = SyncAuthority::open(&mut env, "auth_q").unwrap();
    let replica = Replica::open(&mut env, "rep_q", group).unwrap();
    assert_eq!(replica.desired_queries().unwrap(), vec![spec.clone()]);
    assert_eq!(replica.got_queries().unwrap(), vec![key]);
    assert_eq!(replica.query_cursor(&key).unwrap(), Some(1));
    assert_eq!(replica.query_members(&key).unwrap(), vec![key_row(b"1")]);
    assert_eq!(replica.confirmed_rows().unwrap().len(), 1);
    assert_eq!(authority.desired_queries(&group).unwrap(), vec![spec]);
    assert_eq!(authority.query_cursor(&group, &key).unwrap(), Some(1));
    assert_eq!(authority.query_members(&group, &key).unwrap(), vec![key_row(b"1")]);
}

#[test]
fn query_messages_wire_roundtrip() {
    let spec = active_todos_spec();
    let key = spec.key();
    let image = RowImage {
        key: key_row(b"1"),
        seq: 3,
        tx_id: TxId {
            time: TxTime::pack(30, 0),
            node: node(1),
        },
        schema_version: SchemaVersion(2),
        cells: cells(&[("done", Value::Bool(false))]),
        deleted: false,
    };
    let messages = vec![
        SyncMessage::SetDesired {
            group_id: node(2),
            queries: vec![spec.clone()],
        },
        SyncMessage::Subscribe {
            group_id: node(2),
            query: spec,
            since: Some(2),
        },
        SyncMessage::QueryRows {
            group_id: node(2),
            query: key,
            rows: vec![image],
            through: 3,
            reset: false,
        },
        SyncMessage::AccessLost {
            group_id: node(2),
            query: key,
            rows: vec![key_row(b"1")],
            through: 3,
        },
    ];
    for msg in messages {
        let bytes = encode_message(&msg);
        assert_eq!(bytes, encode_message(&msg));
        assert_eq!(decode_message(&bytes).unwrap(), msg);
    }
}

#[test]
fn multi_seed_lossy_network_query_sync_converges_and_evicts() {
    for seed in 1..=4u64 {
        let net_faults = NetworkFaultConfig {
            drop_prob_pct: 25,
            duplicate_prob_pct: 20,
            max_delay_ticks: 4,
        };
        let spec = active_todos_spec();
        let key = spec.key();
        let mut cluster = SyncCluster::new_query(
            seed,
            FaultConfig::lossless(),
            net_faults,
            1,
        );
        cluster
            .with_replica(0, |rep| rep.subscribe(spec.clone()))
            .unwrap();

        assert_eq!(
            authority_commit(
                &mut cluster,
                1,
                vec![
                    make_patch(
                        b"1",
                        &[
                            ("title", Value::Text("one".into())),
                            ("done", Value::Bool(false)),
                        ],
                    ),
                    make_patch(
                        b"2",
                        &[
                            ("title", Value::Text("two".into())),
                            ("done", Value::Bool(true)),
                        ],
                    ),
                ],
            ),
            Fate::Accepted { seq: 1 }
        );
        assert!(
            cluster.run_until(300, |c| query_converged(c, 0, &spec)),
            "seed {seed}: initial query sync did not converge"
        );

        assert_eq!(
            authority_commit(
                &mut cluster,
                2,
                vec![
                    make_patch(b"1", &[("title", Value::Text("one-v2".into()))]),
                    make_patch(b"2", &[("done", Value::Bool(false))]),
                    make_patch(
                        b"3",
                        &[
                            ("title", Value::Text("three".into())),
                            ("done", Value::Bool(false)),
                        ],
                    ),
                ],
            ),
            Fate::Accepted { seq: 2 }
        );
        assert!(
            cluster.run_until(400, |c| query_converged(c, 0, &spec)),
            "seed {seed}: incremental query sync did not converge"
        );
        let rows = cluster.reps[0]
            .as_ref()
            .unwrap()
            .confirmed_rows()
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
            vec![key_row(b"1"), key_row(b"2"), key_row(b"3")]
        );

        assert_eq!(
            authority_commit(
                &mut cluster,
                3,
                vec![RowPatch::new(key_row(b"1")).delete()],
            ),
            Fate::Accepted { seq: 3 }
        );
        assert!(
            cluster.run_until(400, |c| query_converged(c, 0, &spec)),
            "seed {seed}: delete/eviction query sync did not converge"
        );
        assert_eq!(
            cluster.with_replica(0, |rep| rep.query_cursor(&key)).unwrap(),
            Some(3)
        );
        assert_eq!(
            cluster.with_replica(0, |rep| rep.query_members(&key)).unwrap(),
            vec![key_row(b"2"), key_row(b"3")]
        );
    }
}

#[test]
fn counter_strategy_sums_concurrent_deltas_and_rejects_bad_writes() {
    let mut cluster = SyncCluster::new(
        51,
        FaultConfig::lossless(),
        NetworkFaultConfig::lossless(),
        2,
    );
    let row = key_row(b"1");
    cluster
        .auth
        .as_mut()
        .unwrap()
        .set_merge_strategy("todos", "likes", MergeStrategy::Counter)
        .unwrap();
    assert_eq!(
        cluster
            .auth
            .as_ref()
            .unwrap()
            .merge_strategy("todos", "likes"),
        MergeStrategy::Counter
    );

    cluster.replica_commit(
        0,
        vec![RowPatch::new(row.clone()).add_counter("likes", 10)],
    );
    assert!(cluster.run_until(80, SyncCluster::converged));
    assert_eq!(
        cluster
            .auth
            .as_ref()
            .unwrap()
            .row(&row)
            .unwrap()
            .unwrap()
            .cells
            .get("likes"),
        Some(&Value::Int(10))
    );

    // Both replicas add concurrent deltas while offline.
    cluster.partition_replica(0);
    cluster.partition_replica(1);
    cluster.step();
    cluster.replica_commit(
        0,
        vec![RowPatch::new(row.clone()).add_counter("likes", 2).base(1)],
    );
    cluster.replica_commit(
        1,
        vec![RowPatch::new(row.clone()).add_counter("likes", 3).base(1)],
    );
    assert_eq!(
        cluster
            .read_local(0, &row)
            .unwrap()
            .cells
            .get("likes"),
        Some(&Value::Int(12))
    );
    assert_eq!(
        cluster
            .read_local(1, &row)
            .unwrap()
            .cells
            .get("likes"),
        Some(&Value::Int(13))
    );

    cluster.heal_all();
    assert!(cluster.run_until(160, SyncCluster::converged));
    let authority = cluster.auth.as_ref().unwrap();
    assert_eq!(authority.seq(), 3);
    let final_row = authority.row(&row).unwrap().unwrap();
    assert_eq!(final_row.cells.get("likes"), Some(&Value::Int(15)));
    assert_eq!(authority.history(&row).unwrap().len(), 3);

    // A direct set on a declared counter column is rejected without consuming seq.
    let rejected_set = authority_commit(
        &mut cluster,
        4,
        vec![make_patch(b"1", &[("likes", Value::Int(99))])],
    );
    assert!(matches!(
        rejected_set,
        Fate::Rejected {
            reason: RejectionReason::MalformedCommit(_)
        }
    ));
    assert_eq!(cluster.auth.as_ref().unwrap().seq(), 3);
    assert_eq!(
        cluster
            .auth
            .as_ref()
            .unwrap()
            .row(&row)
            .unwrap()
            .unwrap()
            .cells
            .get("likes"),
        Some(&Value::Int(15))
    );

    // A delta on an undeclared column is rejected.
    let undeclared = authority_commit(
        &mut cluster,
        5,
        vec![RowPatch::new(key_row(b"2")).add_counter("views", 1)],
    );
    assert!(matches!(
        undeclared,
        Fate::Rejected {
            reason: RejectionReason::MalformedCommit(_)
        }
    ));
    assert_eq!(cluster.auth.as_ref().unwrap().seq(), 3);

    // Overflow rejects atomically rather than wrapping.
    let overflow = authority_commit(
        &mut cluster,
        6,
        vec![RowPatch::new(row.clone()).add_counter("likes", i64::MAX)],
    );
    assert!(matches!(
        overflow,
        Fate::Rejected {
            reason: RejectionReason::MalformedCommit(_)
        }
    ));
    assert_eq!(cluster.auth.as_ref().unwrap().seq(), 3);
    assert_eq!(
        cluster
            .auth
            .as_ref()
            .unwrap()
            .row(&row)
            .unwrap()
            .unwrap()
            .cells
            .get("likes"),
        Some(&Value::Int(15))
    );
}

#[test]
fn counter_strategy_survives_authority_crash() {
    let mut env = lossless_env(52);
    let row = key_row(b"1");
    {
        let mut authority = SyncAuthority::open(&mut env, "auth_counter").unwrap();
        authority
            .set_merge_strategy("todos", "likes", MergeStrategy::Counter)
            .unwrap();
        authority
            .commit(direct_commit(
                1,
                1,
                vec![RowPatch::new(row.clone()).add_counter("likes", 5)],
            ))
            .unwrap();
    }
    env.crash();
    let mut authority = SyncAuthority::open(&mut env, "auth_counter").unwrap();
    assert_eq!(
        authority.merge_strategy("todos", "likes"),
        MergeStrategy::Counter
    );
    let outcome = authority
        .commit(direct_commit(
            1,
            2,
            vec![RowPatch::new(row.clone()).add_counter("likes", 7)],
        ))
        .unwrap();
    assert_accepted(&outcome.fate, 2);
    assert_eq!(
        authority
            .row(&row)
            .unwrap()
            .unwrap()
            .cells
            .get("likes"),
        Some(&Value::Int(12))
    );
}

#[test]
fn text_merge_and_set_union_strategies_merge_deterministically() {
    let mut env = lossless_env(53);
    let row = key(b"1");
    {
        let mut authority = SyncAuthority::open(&mut env, "auth_merge").unwrap();
        authority
            .set_merge_strategy("todos", "notes", MergeStrategy::TextMerge)
            .unwrap();
        authority
            .set_merge_strategy("todos", "tags", MergeStrategy::SetUnion)
            .unwrap();
        assert_eq!(
            authority.merge_strategy("todos", "notes"),
            MergeStrategy::TextMerge
        );

        let first = authority
            .commit(direct_commit(
                1,
                1,
                vec![make_patch(
                    b"1",
                    &[
                        ("notes", Value::Text("alpha\nbeta".into())),
                        ("tags", Value::Text("z\na".into())),
                    ],
                )],
            ))
            .unwrap();
        assert_accepted(&first.fate, 1);
        let second = authority
            .commit(direct_commit(
                1,
                2,
                vec![make_patch(
                    b"1",
                    &[
                        ("notes", Value::Text("beta\ngamma".into())),
                        ("tags", Value::Text("b\nz".into())),
                    ],
                )],
            ))
            .unwrap();
        assert_accepted(&second.fate, 2);
        let image = authority.row(&row).unwrap().unwrap();
        assert_eq!(
            image.cells.get("notes"),
            Some(&Value::Text("alpha\nbeta\ngamma".into()))
        );
        assert_eq!(image.cells.get("tags"), Some(&Value::Text("a\nb\nz".into())));

        // Re-merging an existing line is idempotent.
        let repeat = authority
            .commit(direct_commit(
                1,
                3,
                vec![make_patch(b"1", &[("notes", Value::Text("gamma".into()))])],
            ))
            .unwrap();
        assert_accepted(&repeat.fate, 3);
        assert_eq!(
            authority
                .row(&row)
                .unwrap()
                .unwrap()
                .cells
                .get("notes"),
            Some(&Value::Text("alpha\nbeta\ngamma".into()))
        );

        // Non-text writes to merge columns are rejected atomically.
        let bad = authority
            .commit(direct_commit(
                1,
                4,
                vec![make_patch(b"1", &[("notes", Value::Int(7))])],
            ))
            .unwrap();
        assert!(matches!(
            bad.fate,
            Fate::Rejected {
                reason: RejectionReason::MalformedCommit(_)
            }
        ));
        assert_eq!(authority.seq(), 3);
    }
    env.crash();
    let authority = SyncAuthority::open(&mut env, "auth_merge").unwrap();
    assert_eq!(
        authority.merge_strategy("todos", "notes"),
        MergeStrategy::TextMerge
    );
    assert_eq!(
        authority.merge_strategy("todos", "tags"),
        MergeStrategy::SetUnion
    );
    let image = authority.row(&row).unwrap().unwrap();
    assert_eq!(
        image.cells.get("notes"),
        Some(&Value::Text("alpha\nbeta\ngamma".into()))
    );
    assert_eq!(image.cells.get("tags"), Some(&Value::Text("a\nb\nz".into())));
}

#[test]
fn serializable_read_proofs_and_base_seq_conflicts_reject_atomically() {
    let mut env = lossless_env(54);
    let mut authority = SyncAuthority::open(&mut env, "auth_serial").unwrap();
    let row1 = key(b"1");
    let row2 = key(b"2");

    let first = authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(b"1", &[("title", Value::Text("match".into()))])],
        ))
        .unwrap();
    assert_accepted(&first.fate, 1);
    let second = authority
        .commit(direct_commit(
            1,
            2,
            vec![make_patch(b"2", &[("title", Value::Text("other".into()))])],
        ))
        .unwrap();
    assert_accepted(&second.fate, 2);

    // Stale row proof (row did not exist at 0) is rejected without consuming seq.
    let stale_row = authority
        .commit(
            direct_commit(
                2,
                3,
                vec![make_patch(b"3", &[("title", Value::Text("x".into()))])],
            )
            .with_read_proof(ReadProof::Row {
                key: row1.clone(),
                observed_seq: Some(0),
            }),
        )
        .unwrap();
    assert_eq!(
        stale_row.fate,
        Fate::Rejected {
            reason: RejectionReason::SerializationConflict
        }
    );
    assert_eq!(authority.seq(), 2);

    // Matching row proof at the current row seq succeeds.
    let ok_row = authority
        .commit(
            direct_commit(
                2,
                4,
                vec![make_patch(b"3", &[("title", Value::Text("x".into()))])],
            )
            .with_read_proof(ReadProof::Row {
                key: row1.clone(),
                observed_seq: Some(1),
            }),
        )
        .unwrap();
    assert_accepted(&ok_row.fate, 3);

    // Predicate proof through seq 2 covers title='match' (row1). Changing row1
    // after seq 2 must reject a later commit relying on that proof.
    let matching_proof = ReadProof::Predicate {
        table: "todos".into(),
        filters: BTreeMap::from([("title".to_string(), Value::Text("match".into()))]),
        through_seq: 2,
    };
    let change = authority
        .commit(direct_commit(
            3,
            5,
            vec![make_patch(b"1", &[("title", Value::Text("changed".into()))])],
        ))
        .unwrap();
    assert_accepted(&change.fate, 4);

    let predicate_conflict = authority
        .commit(
            direct_commit(
                2,
                6,
                vec![make_patch(b"2", &[("title", Value::Text("blocked".into()))])],
            )
            .with_read_proof(matching_proof),
        )
        .unwrap();
    assert_eq!(
        predicate_conflict.fate,
        Fate::Rejected {
            reason: RejectionReason::SerializationConflict
        }
    );
    assert_eq!(authority.seq(), 4);

    // A predicate proof whose predicate touched no changed row remains valid.
    let unrelated = authority
        .commit(
            direct_commit(
                2,
                7,
                vec![make_patch(b"2", &[("title", Value::Text("allowed".into()))])],
            )
            .with_read_proof(ReadProof::Predicate {
                table: "todos".into(),
                filters: BTreeMap::from([("title".to_string(), Value::Text("never".into()))]),
                through_seq: 2,
            }),
        )
        .unwrap();
    assert_accepted(&unrelated.fate, 5);

    // Serialization mode also enforces RowPatch::base_seq staleness.
    let stale_base = authority
        .commit(
            direct_commit(
                2,
                8,
                vec![make_patch(b"2", &[("done", Value::Bool(true))]).base(2)],
            )
            .with_read_proof(ReadProof::Row {
                key: row2.clone(),
                observed_seq: Some(5),
            }),
        )
        .unwrap();
    assert_eq!(
        stale_base.fate,
        Fate::Rejected {
            reason: RejectionReason::SerializationConflict
        }
    );
    assert_eq!(authority.seq(), 5);
}

#[test]
fn rejected_commits_persist_cascade_and_can_be_retried() {
    let mut env = lossless_env(55);
    let row = key(b"1");
    let mut authority = SyncAuthority::open(&mut env, "auth_retry").unwrap();
    // Seed seq 1 so a proof observing row absent at seq 0 is stale.
    authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(b"1", &[("title", Value::Text("base".into()))])],
        ))
        .unwrap();

    let mut replica_env = lossless_env(56);
    let mut replica = Replica::open(&mut replica_env, "rep_retry", node(2)).unwrap();
    let proof = ReadProof::Row {
        key: row.clone(),
        observed_seq: None,
    };
    let (tx1, _) = replica
        .commit_local_with_proofs(
            &mut replica_env,
            schema(),
            vec![make_patch(b"1", &[("title", Value::Text("one".into()))])],
            vec![proof.clone()],
        )
        .unwrap();
    let (tx2, _) = replica
        .commit_local_with_proofs(
            &mut replica_env,
            schema(),
            vec![make_patch(b"1", &[("title", Value::Text("two".into()))])],
            vec![proof],
        )
        .unwrap();
    assert_eq!(replica.pending_count().unwrap(), 2);

    let rejected = authority
        .commit(authority_commit_unit(&mut replica, 0))
        .unwrap();
    assert_eq!(
        rejected.fate,
        Fate::Rejected {
            reason: RejectionReason::SerializationConflict
        }
    );
    replica
        .apply_message(SyncMessage::Fate {
            tx_id: tx1,
            fate: rejected.fate,
        })
        .unwrap();
    // The later proof-carrying local commit cascaded into rejected storage.
    assert_eq!(replica.pending_count().unwrap(), 0);
    let rejected_commits = replica.rejected_commits().unwrap();
    assert_eq!(
        rejected_commits
            .iter()
            .map(|unit| unit.tx_id)
            .collect::<Vec<_>>(),
        vec![tx1, tx2]
    );

    // Rejected retry payloads survive crash/reopen.
    drop(replica);
    replica_env.crash();
    let mut replica = Replica::open(&mut replica_env, "rep_retry", node(2)).unwrap();
    assert_eq!(replica.rejected_commits().unwrap().len(), 2);
    assert!(replica.retry_rejected(&tx1).unwrap());
    assert_eq!(replica.pending_count().unwrap(), 1);
    assert_eq!(replica.pending_commits().unwrap()[0].tx_id, tx1);
    assert_eq!(replica.rejected_commits().unwrap().len(), 1);
    assert!(replica.discard_rejected(&tx2).unwrap());
    assert!(replica.rejected_commits().unwrap().is_empty());
    let _ = authority.seq();
}

fn authority_commit_unit(replica: &mut Replica<SimEnv>, index: usize) -> CommitUnit {
    replica.pending_commits().unwrap().remove(index)
}

#[test]
fn schema_catalogue_strategies_lenses_and_parked_commits() {
    let mut env = lossless_env(57);
    let row = key(b"1");
    let schema_v1 = SchemaDef::new()
        .with_table(
            "todos",
            [
                ("title", ColumnType::Text),
                ("likes", ColumnType::Int),
                ("notes", ColumnType::Text),
            ],
        )
        .with_strategy("todos", "likes", MergeStrategy::Counter);
    let schema_v2 = SchemaDef::new().with_table(
        "todos",
        [
            ("headline", ColumnType::Text),
            ("likes", ColumnType::Int),
            ("memo", ColumnType::Text),
        ],
    );
    let v1 = schema_v1.version();
    let v2 = schema_v2.version();
    assert_ne!(v1, v2);
    assert_eq!(v1, schema_v1.clone().version());

    {
        let mut authority = SyncAuthority::open(&mut env, "auth_schema").unwrap();
        assert_eq!(authority.register_schema(schema_v1.clone()).unwrap(), v1);
        // Strategy declarations flow from the schema catalogue into the registry.
        assert_eq!(
            authority.merge_strategy("todos", "likes"),
            MergeStrategy::Counter
        );
        assert_eq!(authority.register_schema(schema_v2.clone()).unwrap(), v2);
        authority
            .register_lens(
                v1,
                v2,
                MigrationLens::new()
                    .rename("title", "headline")
                    .rename("notes", "memo")
                    .default_value("memo", Value::Text("default-memo".into())),
            )
            .unwrap();

        let mut unit = direct_commit(
            1,
            1,
            vec![
                make_patch(b"1", &[("title", Value::Text("write".into()))]).add_counter("likes", 2),
            ],
        );
        unit.schema_version = v1;
        let outcome = authority.commit(unit).unwrap();
        assert_accepted(&outcome.fate, 1);
        let raw = authority.row(&row).unwrap().unwrap();
        assert_eq!(raw.schema_version, v1);
        assert_eq!(raw.cells.get("likes"), Some(&Value::Int(2)));
        let migrated = authority.row_migrated(&row, v2).unwrap().unwrap();
        assert_eq!(migrated.schema_version, v2);
        assert_eq!(
            migrated.cells.get("headline"),
            Some(&Value::Text("write".into()))
        );
        assert_eq!(
            migrated.cells.get("memo"),
            Some(&Value::Text("default-memo".into()))
        );
        let migrated_rows = authority.rows_since_migrated(0, v2).unwrap();
        assert_eq!(migrated_rows, vec![migrated]);

        // Unknown schema commits are parked and rejected with UnknownSchema.
        let schema_v3 = SchemaDef::new()
            .with_table("todos", [("headline", ColumnType::Text)]);
        let v3 = schema_v3.version();
        let mut parked_unit = direct_commit(
            2,
            2,
            vec![make_patch(b"2", &[("headline", Value::Text("parked".into()))])],
        );
        parked_unit.schema_version = v3;
        let rejected = authority.commit(parked_unit.clone()).unwrap();
        assert_eq!(
            rejected.fate,
            Fate::Rejected {
                reason: RejectionReason::UnknownSchema(v3)
            }
        );
        assert_eq!(authority.seq(), 1);
        assert_eq!(authority.parked_commits().unwrap(), vec![parked_unit]);

        // Admitting the schema replays parked commits.
        let outcomes = authority.admit_schema(schema_v3).unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_accepted(&outcomes[0].fate, 2);
        assert!(authority.parked_commits().unwrap().is_empty());
        assert_eq!(authority.schema_count(), 3);
    }

    env.crash();
    let authority = SyncAuthority::open(&mut env, "auth_schema").unwrap();
    assert_eq!(authority.schema_count(), 3);
    assert_eq!(authority.schema(v1), Some(&schema_v1));
    assert_eq!(
        authority.merge_strategy("todos", "likes"),
        MergeStrategy::Counter
    );
    assert!(authority.migration_lens(v1, v2).is_some());
    assert_eq!(
        authority
            .row_migrated(&row, v2)
            .unwrap()
            .unwrap()
            .cells
            .get("headline"),
        Some(&Value::Text("write".into()))
    );
}

#[test]
fn rls_policies_authorize_claims_and_ship_atomically() {
    let mut env = lossless_env(58);
    let alice = Binding::new().bind("uid", Value::Text("alice".into()));
    let bob = Binding::new().bind("uid", Value::Text("bob".into()));
    let policy = RlsPolicy::new("todos")
        .read_param("owner", "uid")
        .write_param("owner", "uid");
    let mut authority = SyncAuthority::open(&mut env, "auth_rls").unwrap();

    // Default deny before any policy exists.
    let pre = authority
        .commit_authorized(
            &alice,
            direct_commit(
                1,
                1,
                vec![make_patch(b"1", &[("owner", Value::Text("alice".into()))])],
            ),
        )
        .unwrap();
    assert_eq!(
        pre.fate,
        Fate::Rejected {
            reason: RejectionReason::PolicyDenied
        }
    );

    let version = authority.set_rls_policies(vec![policy.clone()]).unwrap();
    assert_eq!(version, 1);
    assert_eq!(authority.policy_version(), 1);
    assert_eq!(authority.policy("todos"), Some(&policy));

    let accepted = authority
        .commit_authorized(
            &alice,
            direct_commit(
                1,
                2,
                vec![make_patch(b"1", &[("owner", Value::Text("alice".into()))])],
            ),
        )
        .unwrap();
    assert_accepted(&accepted.fate, 1);

    // Writing a row owned by another claim is denied.
    let denied = authority
        .commit_authorized(
            &alice,
            direct_commit(
                1,
                3,
                vec![make_patch(b"2", &[("owner", Value::Text("bob".into()))])],
            ),
        )
        .unwrap();
    assert_eq!(
        denied.fate,
        Fate::Rejected {
            reason: RejectionReason::PolicyDenied
        }
    );
    assert_eq!(authority.seq(), 1);

    let bob_commit = authority
        .commit_authorized(
            &bob,
            direct_commit(
                2,
                4,
                vec![make_patch(b"2", &[("owner", Value::Text("bob".into()))])],
            ),
        )
        .unwrap();
    assert_accepted(&bob_commit.fate, 2);

    let spec = QuerySpec::new(QueryShape::new("todos", schema()), Binding::new());
    let alice_rows = authority.query_rows_authorized(&alice, &spec).unwrap();
    assert_eq!(alice_rows.len(), 1);
    assert_eq!(alice_rows[0].key, key(b"1"));
    let bob_rows = authority.query_rows_authorized(&bob, &spec).unwrap();
    assert_eq!(bob_rows.len(), 1);
    assert_eq!(bob_rows[0].key, key(b"2"));

    // Policy set ships atomically over the wire and persists on the replica.
    let reply = authority.handle_message(SyncMessage::GetPolicies).unwrap();
    assert_eq!(
        reply,
        vec![SyncMessage::Policies {
            version: 1,
            policies: vec![policy.clone()],
        }]
    );
    assert_eq!(
        decode_message(&encode_message(&reply[0])).unwrap(),
        reply[0]
    );

    let mut replica_env = lossless_env(59);
    let mut replica = Replica::open(&mut replica_env, "rep_rls", node(3)).unwrap();
    assert_eq!(replica.outbound_policy_request(), SyncMessage::GetPolicies);
    replica.apply_messages(&reply).unwrap();
    assert_eq!(replica.policy_version(), 1);
    assert_eq!(replica.policies().unwrap(), vec![policy.clone()]);

    // Newer policy batch replaces the set; stale version is ignored.
    let policy_v2 = RlsPolicy::new("todos")
        .read_param("owner", "uid")
        .write_eq("owner", Value::Text("alice".into()));
    let v2 = authority.set_rls_policies(vec![policy_v2.clone()]).unwrap();
    assert_eq!(v2, 2);
    let reply2 = authority
        .handle_message(SyncMessage::GetPolicies)
        .unwrap();
    replica.apply_messages(&reply2).unwrap();
    assert_eq!(replica.policies().unwrap(), vec![policy_v2.clone()]);
    // Replaying version 1 must not regress the replica.
    replica.apply_messages(&reply).unwrap();
    assert_eq!(replica.policy_version(), 2);

    // Authority and replica policies survive crash/reopen.
    drop(replica);
    replica_env.crash();
    let replica = Replica::open(&mut replica_env, "rep_rls", node(3)).unwrap();
    assert_eq!(replica.policy_version(), 2);
    assert_eq!(replica.policies().unwrap().len(), 1);
    drop(authority);
    env.crash();
    let authority = SyncAuthority::open(&mut env, "auth_rls").unwrap();
    assert_eq!(authority.policy_version(), 2);
    assert_eq!(authority.policy("todos"), Some(&policy_v2));
}

#[test]
fn query_sync_includes_and_aggregates_local_evaluation() {
    let mut auth_env = lossless_env(60);
    let mut authority = SyncAuthority::open(&mut auth_env, "auth_inc").unwrap();
    authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(
                b"t1",
                &[
                    ("title", Value::Text("one".into())),
                    ("done", Value::Bool(false)),
                    ("owner_id", Value::Int(1)),
                    ("score", Value::Int(10)),
                ],
            )],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            2,
            vec![make_patch(
                b"t2",
                &[
                    ("title", Value::Text("two".into())),
                    ("done", Value::Bool(false)),
                    ("owner_id", Value::Int(1)),
                    ("score", Value::Int(5)),
                ],
            )],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            3,
            vec![
                make_patch(b"t3", &[("title", Value::Text("done".into())), ("done", Value::Bool(true))]),
            ],
        ))
        .unwrap();
    let user_row = RowKey::new("users", b"u1".to_vec());
    authority
        .commit(direct_commit(
            2,
            4,
            vec![RowPatch::new(user_row.clone())
                .set("id", Value::Int(1))
                .set("name", Value::Text("Alice".into()))],
        ))
        .unwrap();

    let shape = QueryShape::new("todos", schema())
        .filter_eq("done", Value::Bool(false))
        .include(QueryInclude::new("users", "owner_id", "id"));
    assert_ne!(
        shape.clone().shape_id(),
        QueryShape::new("todos", schema())
            .filter_eq("done", Value::Bool(false))
            .shape_id()
    );
    let spec = QuerySpec::new(shape.clone(), Binding::new());
    let wire = encode_message(&SyncMessage::Subscribe {
        group_id: node(2),
        query: spec.clone(),
        since: None,
    });
    assert_eq!(decode_message(&wire).unwrap(), SyncMessage::Subscribe {
        group_id: node(2),
        query: spec.clone(),
        since: None,
    });

    let replies = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec.clone(),
            since: None,
        })
        .unwrap();
    let query_rows = replies
        .iter()
        .find_map(|msg| match msg {
            SyncMessage::QueryRows { rows, reset, .. } => Some((rows.clone(), *reset)),
            _ => None,
        })
        .unwrap();
    assert!(query_rows.1);
    let keys: Vec<String> = query_rows
        .0
        .iter()
        .map(|row| format!("{}:{}", row.key.table, String::from_utf8_lossy(&row.key.key)))
        .collect();
    assert_eq!(keys, vec!["todos:t1", "todos:t2", "users:u1"]);

    let mut replica_env = lossless_env(61);
    let mut replica = Replica::open(&mut replica_env, "rep_inc", node(2)).unwrap();
    replica.subscribe(spec.clone()).unwrap();
    replica.apply_messages(&replies).unwrap();
    let joined = replica.query_joined_rows(&spec).unwrap();
    let joined_keys: Vec<String> = joined
        .iter()
        .map(|row| format!("{}:{}", row.key.table, String::from_utf8_lossy(&row.key.key)))
        .collect();
    assert_eq!(joined_keys, vec!["todos:t1", "todos:t2", "users:u1"]);
    assert_eq!(replica.query_aggregate(&spec).unwrap(), None);
    let count_spec = QuerySpec::new(
        QueryShape::new("todos", schema())
            .filter_eq("done", Value::Bool(false))
            .aggregate(AggregateSpec::Count),
        Binding::new(),
    );
    assert_eq!(
        replica.query_aggregate(&count_spec).unwrap().unwrap(),
        Value::Int(2)
    );

    let sum_spec = QuerySpec::new(
        QueryShape::new("todos", schema())
            .filter_eq("done", Value::Bool(false))
            .aggregate(AggregateSpec::Sum("score".into())),
        Binding::new(),
    );
    assert_eq!(
        replica.query_aggregate(&sum_spec).unwrap().unwrap(),
        Value::Int(15)
    );
    let avg_spec = QuerySpec::new(
        QueryShape::new("todos", schema())
            .filter_eq("done", Value::Bool(false))
            .aggregate(AggregateSpec::Avg("score".into())),
        Binding::new(),
    );
    assert_eq!(
        replica.query_aggregate(&avg_spec).unwrap().unwrap(),
        Value::Float(7.5)
    );
    let min_spec = QuerySpec::new(
        QueryShape::new("todos", schema())
            .filter_eq("done", Value::Bool(false))
            .aggregate(AggregateSpec::Min("score".into())),
        Binding::new(),
    );
    assert_eq!(
        replica.query_aggregate(&min_spec).unwrap().unwrap(),
        Value::Int(5)
    );

    // Updating an included row reships it incrementally.
    let cursor = authority.query_cursor(&node(2), &spec.key()).unwrap().unwrap();
    authority
        .commit(direct_commit(
            2,
            5,
            vec![RowPatch::new(user_row.clone()).set("name", Value::Text("Alice B".into()))],
        ))
        .unwrap();
    let delta = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec.clone(),
            since: Some(cursor),
        })
        .unwrap();
    let changed = delta
        .iter()
        .find_map(|msg| match msg {
            SyncMessage::QueryRows { rows, reset, .. } => Some((rows.clone(), *reset)),
            _ => None,
        })
        .unwrap();
    assert!(!changed.1);
    assert_eq!(changed.0.len(), 1);
    assert_eq!(changed.0[0].key, user_row);
    assert_eq!(
        changed.0[0].cells.get("name"),
        Some(&Value::Text("Alice B".into()))
    );
}

#[test]
fn multi_client_group_sharing_and_group_metadata() {
    let mut auth_env = lossless_env(62);
    let mut authority = SyncAuthority::open(&mut auth_env, "auth_group").unwrap();
    authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(
                b"1",
                &[("title", Value::Text("shared".into())), ("done", Value::Bool(false))],
            )],
        ))
        .unwrap();
    let shared_group = node(99);
    let spec = QuerySpec::new(
        QueryShape::new("todos", schema()).filter_eq("done", Value::Bool(false)),
        Binding::new(),
    );

    let mut env0 = lossless_env(63);
    let mut rep0 = Replica::open(&mut env0, "rep_group0", node(2)).unwrap();
    let mut env1 = lossless_env(64);
    let mut rep1 = Replica::open(&mut env1, "rep_group1", node(3)).unwrap();
    rep0.set_client_group(shared_group).unwrap();
    rep1.set_client_group(shared_group).unwrap();
    assert_eq!(rep0.client_group(), shared_group);
    rep0.subscribe(spec.clone()).unwrap();
    rep1.subscribe(spec.clone()).unwrap();

    let out = rep0.outbound_query_messages().unwrap();
    assert!(matches!(
        out.first().unwrap(),
        SyncMessage::SetDesired { group_id, .. } if *group_id == shared_group
    ));
    let mut replies = Vec::new();
    for msg in out {
        replies.extend(authority.handle_message(msg).unwrap());
    }
    rep0.apply_messages(&replies).unwrap();
    rep1.apply_messages(&replies).unwrap();
    for rep in [&rep0, &rep1] {
        assert_eq!(rep.query_rows(&spec).unwrap().len(), 1);
        assert_eq!(rep.query_cursor(&spec.key()).unwrap(), Some(1));
    }
    assert_eq!(authority.desired_queries(&shared_group).unwrap(), vec![spec.clone()]);

    // A second group member resumes from the shared authority cursor.
    let out1 = rep1.outbound_query_messages().unwrap();
    let mut replies1 = Vec::new();
    for msg in out1 {
        replies1.extend(authority.handle_message(msg).unwrap());
    }
    rep1.apply_messages(&replies1).unwrap();

    // New matching row ships to the shared group; both replicas can apply it.
    authority
        .commit(direct_commit(
            1,
            2,
            vec![make_patch(
                b"2",
                &[("title", Value::Text("second".into())), ("done", Value::Bool(false))],
            )],
        ))
        .unwrap();
    let delta = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: shared_group,
            query: spec.clone(),
            since: Some(1),
        })
        .unwrap();
    rep0.apply_messages(&delta).unwrap();
    rep1.apply_messages(&delta).unwrap();
    assert_eq!(rep0.query_rows(&spec).unwrap().len(), 2);
    assert_eq!(rep1.query_rows(&spec).unwrap().len(), 2);

    // Responses for another group are rejected by the replica.
    let wrong_group = SyncMessage::QueryRows {
        group_id: node(100),
        query: spec.key(),
        rows: Vec::new(),
        through: 2,
        reset: true,
    };
    assert_eq!(
        rep0.apply_message(wrong_group).err(),
        Some(SyncError::NodeMismatch)
    );

    // Group membership survives crash/reopen and is used on outbound requests.
    drop(rep1);
    env1.crash();
    let rep1 = Replica::open(&mut env1, "rep_group1", node(3)).unwrap();
    assert_eq!(rep1.client_group(), shared_group);
    assert!(matches!(
        rep1.outbound_query_messages().unwrap().first().unwrap(),
        SyncMessage::SetDesired { group_id, .. } if *group_id == shared_group
    ));
}

#[test]
fn query_coverage_ttl_and_eviction_policy() {
    let mut auth_env = lossless_env(65);
    let mut authority = SyncAuthority::open(&mut auth_env, "auth_evict").unwrap();
    authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(
                b"1",
                &[("title", Value::Text("open".into())), ("done", Value::Bool(false))],
            )],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            2,
            vec![make_patch(
                b"2",
                &[("title", Value::Text("closed".into())), ("done", Value::Bool(true))],
            )],
        ))
        .unwrap();

    let mut env = lossless_env(66);
    let mut replica = Replica::open(&mut env, "rep_evict", node(2)).unwrap();
    let open_spec = QuerySpec::new(
        QueryShape::new("todos", schema()).filter_eq("done", Value::Bool(false)),
        Binding::new(),
    );
    let closed_spec = QuerySpec::new(
        QueryShape::new("todos", schema()).filter_eq("done", Value::Bool(true)),
        Binding::new(),
    );
    let open_key = replica.subscribe(open_spec.clone()).unwrap();
    let closed_key = replica.subscribe(closed_spec).unwrap();

    let coverage = replica.query_coverage().unwrap();
    assert_eq!(coverage.desired, vec![open_key, closed_key]);
    assert!(coverage.got.is_empty());
    assert_eq!(coverage.missing, vec![open_key, closed_key]);

    let mut replies = Vec::new();
    for msg in replica.outbound_query_messages().unwrap() {
        replies.extend(authority.handle_message(msg).unwrap());
    }
    replica.apply_messages(&replies).unwrap();
    let coverage = replica.query_coverage().unwrap();
    assert_eq!(coverage.got, vec![open_key, closed_key]);
    assert!(coverage.missing.is_empty());
    assert!(coverage.orphaned.is_empty());
    let auth_coverage = authority.query_coverage(&node(2)).unwrap();
    assert_eq!(auth_coverage.desired, vec![open_key, closed_key]);
    assert_eq!(auth_coverage.got, vec![open_key, closed_key]);

    // Advance confirmed through without refreshing query cursors; TTL eviction
    // drops queries whose cursor trails by more than max_cursor_lag.
    replica
        .apply_message(SyncMessage::Rows {
            rows: Vec::new(),
            through: Some(10),
        })
        .unwrap();
    assert_eq!(replica.confirmed_through(), 10);
    let report = replica
        .apply_eviction_policy(EvictionPolicy {
            max_cursor_lag: Some(2),
            max_queries: None,
        })
        .unwrap();
    assert_eq!(report.evicted_queries, vec![open_key, closed_key]);
    assert_eq!(report.evicted_rows, 2);
    assert!(replica.desired_queries().unwrap().is_empty());
    assert!(replica.got_queries().unwrap().is_empty());
    assert!(replica.confirmed_rows().unwrap().is_empty());

    // max_queries evicts the lowest cursor deterministically.
    let open_key = replica.subscribe(open_spec).unwrap();
    let closed_key = replica.subscribe(QuerySpec::new(
        QueryShape::new("todos", schema()).filter_eq("done", Value::Bool(true)),
        Binding::new(),
    )).unwrap();
    let mut replies = Vec::new();
    for msg in replica.outbound_query_messages().unwrap() {
        replies.extend(authority.handle_message(msg).unwrap());
    }
    replica.apply_messages(&replies).unwrap();
    assert_eq!(replica.desired_queries().unwrap().len(), 2);
    let report = replica
        .apply_eviction_policy(EvictionPolicy {
            max_cursor_lag: None,
            max_queries: Some(1),
        })
        .unwrap();
    assert_eq!(report.evicted_queries.len(), 1);
    assert_eq!(replica.desired_queries().unwrap().len(), 1);
    assert!(report.evicted_queries[0] == open_key || report.evicted_queries[0] == closed_key);
}

#[test]
fn differential_local_vs_authority_query_oracle_and_resync_equals_fresh() {
    for seed in 1..=4u64 {
        let net_faults = NetworkFaultConfig {
            drop_prob_pct: 15,
            duplicate_prob_pct: 10,
            max_delay_ticks: 3,
        };
        let mut cluster = SyncCluster::new_query(
            seed + 200,
            FaultConfig::lossless(),
            net_faults,
            2,
        );
        let spec = active_todos_spec();
        for i in 0..2 {
            cluster
                .with_replica(i, |rep| rep.subscribe(spec.clone()))
                .unwrap();
        }
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        for op in 1..=8u64 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let id = format!("row-{}", op).into_bytes();
            let done = state & 1 == 0;
            let patch = make_patch(
                &id,
                &[
                    ("title", Value::Text(format!("title-{op}"))),
                    ("done", Value::Bool(done)),
                ],
            );
            let replica_idx = (state as usize) % 2;
            cluster.replica_commit(replica_idx, vec![patch]);
            if op % 3 == 0 {
                cluster.step();
            }
        }
        cluster.heal_all();
        assert!(
            cluster.run_until(400, |c| {
                (0..2).all(|i| oracle_query_converged(c, i, &spec))
            }),
            "seed {seed}: differential oracle cluster did not converge"
        );

        let expected = authority_matching_rows(cluster.auth.as_ref().unwrap(), &spec);
        for idx in 0..2 {
            let local = cluster
                .with_replica(idx, |rep| rep.query_rows(&spec))
                .unwrap();
            assert_eq!(
                local.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
                expected.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
                "seed {seed} replica {idx}: key order mismatch"
            );
            for (local_row, authority_row) in local.iter().zip(&expected) {
                assert_eq!(local_row.cells, authority_row.cells);
                assert_eq!(local_row.deleted, authority_row.deleted);
                assert!(!local_row.pending);
            }
            assert_eq!(
                cluster
                    .with_replica(idx, |rep| rep.query_aggregate(&QuerySpec::new(
                        QueryShape::new("todos", schema())
                            .filter_param("done", "done")
                            .aggregate(AggregateSpec::Count),
                        Binding::new().bind("done", Value::Bool(false)),
                    )))
                    .unwrap(),
                Some(Value::Int(expected.len() as i64))
            );
        }

        // A brand-new replica resyncing from scratch matches the converged replica.
        let mut fresh_env = lossless_env(seed + 900);
        let mut fresh = Replica::open(&mut fresh_env, "rep_fresh", node(40)).unwrap();
        fresh.subscribe(spec.clone()).unwrap();
        let mut replies = Vec::new();
        for msg in fresh.outbound_query_messages().unwrap() {
            replies.extend(
                cluster
                    .auth
                    .as_mut()
                    .unwrap()
                    .handle_message(msg)
                    .unwrap(),
            );
        }
        fresh.apply_messages(&replies).unwrap();
        let fresh_rows = fresh.query_rows(&spec).unwrap();
        let existing = cluster
            .with_replica(0, |rep| rep.query_rows(&spec))
            .unwrap();
        assert_eq!(fresh_rows, existing);
        let expected = authority_matching_rows(cluster.auth.as_ref().unwrap(), &spec);
        assert_eq!(fresh.confirmed_rows().unwrap(), expected);

        // Crash/reopen the existing replica and resync: state matches fresh.
        let mut rep = cluster.reps[0].take().unwrap();
        drop(rep);
        cluster.rep_envs[0].crash();
        rep = Replica::open(&mut cluster.rep_envs[0], "rep_0", node(2)).unwrap();
        cluster.reps[0] = Some(rep);
        cluster.heal_all();
        assert!(cluster.run_until(100, |c| oracle_query_converged(c, 0, &spec)));
        let resynced = cluster
            .with_replica(0, |rep| rep.query_rows(&spec))
            .unwrap();
        assert_eq!(resynced, fresh_rows);
        assert_eq!(
            cluster
                .with_replica(0, |rep| rep.query_cursor(&spec.key()))
                .unwrap(),
            fresh.query_cursor(&spec.key()).unwrap()
        );
    }
}

#[test]
fn mutation_and_crash_matrix_around_ack_points() {
    let spec = active_todos_spec();
    for seed in 1..=3u64 {
        for crash_point in 0..=3u8 {
            let mut cluster = SyncCluster::new_query(
                seed + 300,
                FaultConfig::lossless(),
                NetworkFaultConfig::lossless(),
                1,
            );
            cluster
                .with_replica(0, |rep| rep.subscribe(spec.clone()))
                .unwrap();
            cluster.replica_commit(
                0,
                vec![make_patch(
                    b"1",
                    &[
                        ("title", Value::Text("matrix".into())),
                        ("done", Value::Bool(false)),
                    ],
                )],
            );
            if crash_point == 0 {
                let rep = cluster.reps[0].take().unwrap();
                drop(rep);
                cluster.rep_envs[0].crash();
                cluster.reps[0] =
                    Some(Replica::open(&mut cluster.rep_envs[0], "rep_0", node(2)).unwrap());
            }
            for step in 0..=3u8 {
                if crash_point == 4 {
                    // authority crash variant handled below
                }
                cluster.step();
                if step + 1 == crash_point {
                    let rep = cluster.reps[0].take().unwrap();
                    drop(rep);
                    cluster.rep_envs[0].crash();
                    cluster.reps[0] = Some(
                        Replica::open(&mut cluster.rep_envs[0], "rep_0", node(2)).unwrap(),
                    );
                }
                if step == 1 && crash_point == 3 {
                    let auth = cluster.auth.take().unwrap();
                    drop(auth);
                    cluster.auth_env.crash();
                    cluster.auth =
                        Some(SyncAuthority::open(&mut cluster.auth_env, "auth").unwrap());
                }
            }
            assert!(
                cluster.run_until(100, |c| query_converged(c, 0, &spec)),
                "seed {seed} crash point {crash_point} did not converge"
            );
            let expected = authority_matching_rows(cluster.auth.as_ref().unwrap(), &spec);
            assert_eq!(cluster.auth.as_ref().unwrap().seq(), 1);
            assert_eq!(
                cluster.reps[0]
                    .as_ref()
                    .unwrap()
                    .pending_count()
                    .unwrap(),
                0
            );
            let actual = cluster
                .with_replica(0, |rep| rep.query_rows(&spec))
                .unwrap();
            assert_eq!(actual.len(), expected.len());
            assert_eq!(actual[0].cells, expected[0].cells);
        }
    }
}

#[test]
fn wire_corpus_pinned_v5_vectors() {
    let tx = TxId {
        time: TxTime::pack(1, 2),
        node: node(3),
    };
    let commit = CommitUnit {
        tx_id: tx,
        schema_version: SchemaVersion(1),
        patches: vec![RowPatch::new(RowKey::new("todos", b"t1".to_vec()))
            .set("done", Value::Bool(false))],
        read_proofs: Vec::new(),
    };
    let query = QuerySpec::new(
        QueryShape::new("todos", SchemaVersion(1))
            .filter_eq("done", Value::Bool(false))
            .include(QueryInclude::new("users", "owner", "id"))
            .aggregate(AggregateSpec::Count),
        Binding::new(),
    );
    let vectors: Vec<(&[u8], SyncMessage)> = vec![
        (
            include_bytes!("fixtures/read_since.bin"),
            SyncMessage::Read { since: Some(7) },
        ),
        (
            include_bytes!("fixtures/commit_simple.bin"),
            SyncMessage::Commit(commit),
        ),
        (
            include_bytes!("fixtures/query_spec.bin"),
            SyncMessage::SetDesired {
                group_id: node(9),
                queries: vec![query],
            },
        ),
        (
            include_bytes!("fixtures/policies.bin"),
            SyncMessage::Policies {
                version: 2,
                policies: vec![RlsPolicy::new("todos").read_param("owner", "uid")],
            },
        ),
        (
            include_bytes!("fixtures/fate_rejected.bin"),
            SyncMessage::Fate {
                tx_id: tx,
                fate: Fate::Rejected {
                    reason: RejectionReason::SerializationConflict,
                },
            },
        ),
        (
            include_bytes!("fixtures/get_policies.bin"),
            SyncMessage::GetPolicies,
        ),
    ];
    for (fixture, msg) in vectors {
        assert_eq!(
            encode_message(&msg),
            fixture,
            "pinned wire encoding drifted for {msg:?}"
        );
        assert_eq!(decode_message(fixture).unwrap(), msg);
    }
}

#[test]
fn chunked_poke_framing_out_of_order_duplicates_and_resume() {
    let message = encode_message(&SyncMessage::Commit(direct_commit(
        1,
        1,
        vec![make_patch(
            b"1",
            &[
                ("title", Value::Text("chunked".into())),
                ("done", Value::Bool(false)),
            ],
        )],
    )));
    assert!(message.len() > 16);
    let frames = encode_chunked_pokes(77, &message, 11).unwrap();
    assert!(frames.len() >= 2);
    let mut assembler = ChunkAssembler::new();
    // Out of order with a duplicate chunk before completion.
    assert_eq!(assembler.push(&frames[1]).unwrap(), None);
    assert_eq!(assembler.pending_messages(), 1);
    assert_eq!(assembler.push(&frames[1]).unwrap(), None);
    assert_eq!(assembler.push(frames.last().unwrap()).unwrap(), None);
    let mut complete = None;
    for frame in frames.iter().rev() {
        if let Some(out) = assembler.push(frame).unwrap() {
            complete = Some(out);
        }
    }
    assert_eq!(complete.as_deref(), Some(message.as_slice()));
    assert_eq!(assembler.pending_messages(), 0);
    assert_eq!(decode_message(&complete.unwrap()).unwrap(), decode_message(&message).unwrap());

    // Empty payloads still form one valid frame.
    let empty_frames = encode_chunked_pokes(5, &[], 4).unwrap();
    assert_eq!(empty_frames.len(), 1);
    let mut assembler = ChunkAssembler::new();
    assert_eq!(assembler.push(&empty_frames[0]).unwrap(), Some(Vec::new()));

    // Corrupt/conflicting frames are rejected deterministically.
    assert!(matches!(
        assembler.push(&[1, 2, 3]),
        Err(SyncError::Codec(_))
    ));
    let mut bad_magic = frames[0].clone();
    bad_magic[0] ^= 0xff;
    assert!(matches!(
        assembler.push(&bad_magic),
        Err(SyncError::Codec(_))
    ));
    let mut conflict = frames[0].clone();
    let last = conflict.len() - 1;
    conflict[last] ^= 0xff;
    let mut assembler = ChunkAssembler::new();
    assert_eq!(assembler.push(&frames[0]).unwrap(), None);
    assert!(matches!(
        assembler.push(&conflict),
        Err(SyncError::Codec(_))
    ));
    // Reconnect reset clears partial state.
    assert_eq!(assembler.pending_messages(), 1);
    assembler.clear();
    assert_eq!(assembler.pending_messages(), 0);
}

#[test]
fn client_group_gc_and_replica_cache_stats_and_prune() {
    let mut auth_env = lossless_env(67);
    let mut authority = SyncAuthority::open(&mut auth_env, "auth_gc").unwrap();
    authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(
                b"1",
                &[("title", Value::Text("gc".into())), ("done", Value::Bool(false))],
            )],
        ))
        .unwrap();
    let spec = active_todos_spec();
    for group in [node(2), node(3)] {
        let out = authority
            .handle_message(SyncMessage::SetDesired {
                group_id: group,
                queries: vec![spec.clone()],
            })
            .unwrap();
        assert!(out.is_empty());
        authority
            .handle_message(SyncMessage::Subscribe {
                group_id: group,
                query: spec.clone(),
                since: None,
            })
            .unwrap();
    }
    assert_eq!(authority.active_groups().unwrap(), vec![node(2), node(3)]);

    let reports = authority.gc_inactive_groups(&[node(2)]).unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].group_id, node(3));
    assert_eq!(reports[0].removed_queries, 2);
    assert_eq!(reports[0].removed_members, 1);
    assert_eq!(authority.active_groups().unwrap(), vec![node(2)]);
    assert!(authority.desired_queries(&node(3)).unwrap().is_empty());
    assert_eq!(authority.query_cursor(&node(3), &spec.key()).unwrap(), None);
    assert!(authority.query_members(&node(3), &spec.key()).unwrap().is_empty());

    let report = authority.gc_group(&node(2)).unwrap();
    assert_eq!(report.removed_queries, 2);
    assert_eq!(report.removed_members, 1);
    assert!(authority.active_groups().unwrap().is_empty());

    let mut replica_env = lossless_env(68);
    let mut replica = Replica::open(&mut replica_env, "rep_gc", node(2)).unwrap();
    replica.subscribe(spec.clone()).unwrap();
    let replies = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec.clone(),
            since: None,
        })
        .unwrap();
    replica.apply_messages(&replies).unwrap();
    // Add an unrelated cached row (for example from a commit confirmation).
    replica
        .apply_message(SyncMessage::Rows {
            rows: vec![RowImage {
                key: key_row(b"9"),
                seq: 1,
                tx_id: TxId {
                    time: TxTime::pack(1, 0),
                    node: node(1),
                },
                schema_version: schema(),
                cells: cells(&[("title", Value::Text("extra".into()))]),
                deleted: false,
            }],
            through: None,
        })
        .unwrap();
    let stats = replica.cache_stats().unwrap();
    assert_eq!(stats.confirmed_rows, 2);
    assert_eq!(stats.desired_queries, 1);
    assert_eq!(stats.got_queries, 1);
    assert_eq!(stats.cached_members, 1);
    assert_eq!(replica.prune_unreferenced_query_cache().unwrap(), 1);
    let stats = replica.cache_stats().unwrap();
    assert_eq!(stats.confirmed_rows, 1);
    assert_eq!(replica.query_rows(&spec).unwrap().len(), 1);
}

#[test]
fn sync_branch_views_and_row_time_travel() {
    let mut env = lossless_env(69);
    let mut authority = SyncAuthority::open(&mut env, "auth_branch").unwrap();
    let row1 = key(b"1");
    let row2 = key(b"2");
    authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(b"1", &[("title", Value::Text("v1".into()))])],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            2,
            vec![make_patch(b"1", &[("title", Value::Text("v2".into()))])],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            3,
            vec![RowPatch::new(row1.clone()).delete()],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            4,
            vec![make_patch(b"2", &[("title", Value::Text("new".into()))])],
        ))
        .unwrap();

    assert!(authority.row_as_of(&row1, 0).unwrap().is_none());
    let v1 = authority.row_as_of(&row1, 1).unwrap().unwrap();
    assert_eq!(v1.cells.get("title"), Some(&Value::Text("v1".into())));
    assert!(!v1.deleted);
    let v2 = authority.row_as_of(&row1, 2).unwrap().unwrap();
    assert_eq!(v2.cells.get("title"), Some(&Value::Text("v2".into())));
    assert!(!v2.deleted);
    let deleted = authority.row_as_of(&row1, 3).unwrap().unwrap();
    assert!(deleted.deleted);
    assert_eq!(deleted.cells.get("title"), Some(&Value::Text("v2".into())));

    assert_eq!(
        authority.branch_view(0).unwrap(),
        BranchView {
            through_seq: 0,
            rows: Vec::new()
        }
    );
    let view1 = authority.branch_view(1).unwrap();
    assert_eq!(view1.rows, vec![v1]);
    let view2 = authority.branch_view(2).unwrap();
    assert_eq!(view2.rows, vec![v2]);
    let view3 = authority.branch_view(3).unwrap();
    assert_eq!(view3.rows, vec![deleted]);
    let view4 = authority.branch_view(4).unwrap();
    assert_eq!(view4.rows.len(), 2);
    assert_eq!(view4.rows[1].key, row2);
    assert_eq!(
        view4.rows[1].cells.get("title"),
        Some(&Value::Text("new".into()))
    );
    // Branch view is read-only: current authority state is unchanged.
    assert!(authority.row(&row1).unwrap().unwrap().deleted);
    assert_eq!(authority.seq(), 4);
}

#[test]
fn large_value_chunked_pokes_roundtrip() {
    let blob = vec![0xABu8; 8192];
    let commit = direct_commit(
        1,
        1,
        vec![RowPatch::new(key(b"1")).set("blob", Value::Blob(blob.clone()))],
    );
    let message = encode_message(&SyncMessage::Commit(commit.clone()));
    let frames = encode_chunked_pokes(123, &message, 300).unwrap();
    assert!(frames.len() > 20);
    let mut assembler = ChunkAssembler::new();
    let mut reassembled = None;
    for frame in frames.iter().rev() {
        if let Some(out) = assembler.push(frame).unwrap() {
            reassembled = Some(out);
        }
    }
    let reassembled = reassembled.unwrap();
    assert_eq!(reassembled, message);
    assert_eq!(decode_message(&reassembled).unwrap(), SyncMessage::Commit(commit));
}

#[test]
fn maintained_materialized_views_update_atomically_and_persist() {
    let mut env = lossless_env(70);
    let group = node(2);
    let simple = active_todos_spec();
    {
        let mut authority = SyncAuthority::open(&mut env, "auth_mv").unwrap();
        let info = authority
            .create_maintained_view(&group, simple.clone())
            .unwrap();
        assert_eq!(info.group_id, group);
        assert_eq!(info.query, simple.key());
        assert_eq!(info.row_count, 0);

        authority
            .commit(direct_commit(
                1,
                1,
                vec![
                    make_patch(b"1", &[("title", Value::Text("t1".into())), ("done", Value::Bool(false))]),
                    make_patch(b"2", &[("title", Value::Text("t2".into())), ("done", Value::Bool(true))]),
                ],
            ))
            .unwrap();
        assert_eq!(authority.maintained_view_keys(&group, &simple.key()).unwrap(), vec![key_row(b"1")]);
        assert_eq!(
            authority.maintained_views().unwrap(),
            vec![MaintainedViewInfo {
                group_id: group,
                query: simple.key(),
                row_count: 1,
            }]
        );

        // Update t1 to leave and create t3 to enter atomically with the commit.
        authority
            .commit(direct_commit(
                1,
                2,
                vec![
                    make_patch(b"1", &[("done", Value::Bool(true))]),
                    make_patch(b"3", &[("title", Value::Text("t3".into())), ("done", Value::Bool(false))]),
                ],
            ))
            .unwrap();
        assert_eq!(authority.maintained_view_keys(&group, &simple.key()).unwrap(), vec![key_row(b"3")]);
        let view_rows = authority.maintained_view_rows(&group, &simple.key()).unwrap();
        assert_eq!(view_rows.len(), 1);
        assert_eq!(view_rows[0].key, key_row(b"3"));
        assert_eq!(view_rows[0].seq, 2);

        // Subscribe uses maintained view membership and ships matching rows.
        let replies = authority
            .handle_message(SyncMessage::Subscribe {
                group_id: group,
                query: simple.clone(),
                since: None,
            })
            .unwrap();
        assert!(matches!(
            &replies[0],
            SyncMessage::QueryRows { rows, through: 2, reset: true, .. }
                if rows.len() == 1 && rows[0].key == key_row(b"3")
        ));

        // Included view fallback recomputes membership on related table changes.
        let user_row1 = RowKey::new("users", b"u1".to_vec());
        let user_row2 = RowKey::new("users", b"u2".to_vec());
        authority
            .commit(direct_commit(
                2,
                3,
                vec![
                    RowPatch::new(user_row1.clone()).set("id", Value::Int(1)),
                    RowPatch::new(user_row2.clone()).set("id", Value::Int(2)),
                    make_patch(b"4", &[("title", Value::Text("t4".into())), ("done", Value::Bool(false)), ("owner_id", Value::Int(1))]),
                ],
            ))
            .unwrap();
        let included = QuerySpec::new(
            QueryShape::new("todos", schema())
                .filter_eq("done", Value::Bool(false))
                .include(QueryInclude::new("users", "owner_id", "id")),
            Binding::new(),
        );
        let info = authority
            .create_maintained_view(&group, included.clone())
            .unwrap();
        assert_eq!(info.row_count, 3); // t3, t4, and included u1
        let keys = authority
            .maintained_view_keys(&group, &included.key())
            .unwrap();
        assert!(keys.contains(&key_row(b"3")));
        assert!(keys.contains(&key_row(b"4")));
        assert!(keys.contains(&user_row1));
        assert!(!keys.contains(&user_row2));

        // Changing owner_id of the primary row removes u1 and keeps u2.
        authority
            .commit(direct_commit(
                2,
                4,
                vec![make_patch(b"4", &[("owner_id", Value::Int(2))])],
            ))
            .unwrap();
        let keys = authority
            .maintained_view_keys(&group, &included.key())
            .unwrap();
        assert!(!keys.contains(&user_row1));
        assert!(keys.contains(&user_row2));
        assert!(keys.contains(&key_row(b"4")));
    }

    env.crash();
    let mut authority = SyncAuthority::open(&mut env, "auth_mv").unwrap();
    assert_eq!(authority.maintained_views().unwrap().len(), 2);
    assert_eq!(
        authority.maintained_view_keys(&group, &simple.key()).unwrap(),
        vec![key_row(b"3"), key_row(b"4")]
    );
    assert!(authority.drop_maintained_view(&group, &simple.key()).unwrap());
    assert!(!authority.drop_maintained_view(&group, &simple.key()).unwrap());
    assert_eq!(authority.maintained_views().unwrap().len(), 1);
    assert!(authority.maintained_view_keys(&group, &simple.key()).unwrap().is_empty());
}

#[test]
fn maintained_view_aggregate_projection_updates_atomically_and_persists() {
    let mut env = lossless_env(71);
    let group = node(4);
    let spec = QuerySpec::new(
        QueryShape::new("todos", schema())
            .filter_eq("done", Value::Bool(false))
            .aggregate(AggregateSpec::Sum("score".into())),
        Binding::new(),
    );
    {
        let mut authority = SyncAuthority::open(&mut env, "auth_mv_agg").unwrap();
        authority
            .commit(direct_commit(
                1,
                1,
                vec![
                    make_patch(b"1", &[("done", Value::Bool(false)), ("score", Value::Int(10))]),
                    make_patch(b"2", &[("done", Value::Bool(false)), ("score", Value::Int(5))]),
                    make_patch(b"3", &[("done", Value::Bool(true)), ("score", Value::Int(100))]),
                ],
            ))
            .unwrap();
        authority
            .create_maintained_view(&group, spec.clone())
            .unwrap();
        assert_eq!(
            authority.maintained_view_aggregate(&group, &spec.key()).unwrap(),
            Some(Value::Int(15))
        );

        // Adding a matching row updates the persisted aggregate with the commit.
        authority
            .commit(direct_commit(
                1,
                2,
                vec![make_patch(b"4", &[("done", Value::Bool(false)), ("score", Value::Int(7))])],
            ))
            .unwrap();
        assert_eq!(
            authority.maintained_view_aggregate(&group, &spec.key()).unwrap(),
            Some(Value::Int(22))
        );

        // A row leaving the filter and another changing score update atomically.
        authority
            .commit(direct_commit(
                1,
                3,
                vec![
                    make_patch(b"1", &[("done", Value::Bool(true))]),
                    make_patch(b"4", &[("score", Value::Int(9))]),
                ],
            ))
            .unwrap();
        assert_eq!(
            authority.maintained_view_aggregate(&group, &spec.key()).unwrap(),
            Some(Value::Int(14))
        );

        // Non-aggregate views report no aggregate projection.
        let plain = active_todos_spec();
        authority
            .create_maintained_view(&group, plain.clone())
            .unwrap();
        assert_eq!(
            authority.maintained_view_aggregate(&group, &plain.key()).unwrap(),
            None
        );
    }
    env.crash();
    let authority = SyncAuthority::open(&mut env, "auth_mv_agg").unwrap();
    assert_eq!(
        authority.maintained_view_aggregate(&group, &spec.key()).unwrap(),
        Some(Value::Int(14))
    );
}

#[test]
fn text_merge_base_aware_three_way_heuristic_preserves_disjoint_edits() {
    let mut env = lossless_env(72);
    let mut authority = SyncAuthority::open(&mut env, "auth_3way").unwrap();
    authority
        .set_merge_strategy("todos", "notes", MergeStrategy::TextMerge)
        .unwrap();
    let row = key_row(b"1");
    authority
        .commit(direct_commit(
            1,
            1,
            vec![make_patch(b"1", &[("notes", Value::Text("a\nb\nc".into()))])],
        ))
        .unwrap();
    // First offline writer changes the first line based on seq 1.
    authority
        .commit(direct_commit(
            1,
            2,
            vec![make_patch(b"1", &[("notes", Value::Text("A\nb\nc".into()))]).base(1)],
        ))
        .unwrap();
    assert_eq!(
        authority.row(&row).unwrap().unwrap().cells.get("notes"),
        Some(&Value::Text("A\nb\nc".into()))
    );
    // Second offline writer changes the last line based on seq 1. Both edits survive.
    authority
        .commit(direct_commit(
            1,
            3,
            vec![make_patch(b"1", &[("notes", Value::Text("a\nb\nC".into()))]).base(1)],
        ))
        .unwrap();
    assert_eq!(
        authority.row(&row).unwrap().unwrap().cells.get("notes"),
        Some(&Value::Text("A\nb\nC".into()))
    );

    // Deletion on one side and edit on another disjoint line also combine.
    let row2 = key_row(b"2");
    authority
        .commit(direct_commit(
            1,
            4,
            vec![make_patch(b"2", &[("notes", Value::Text("x\ny\nz".into()))])],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            5,
            vec![make_patch(b"2", &[("notes", Value::Text("x\nz".into()))]).base(4)],
        ))
        .unwrap();
    authority
        .commit(direct_commit(
            1,
            6,
            vec![make_patch(b"2", &[("notes", Value::Text("x\ny\nZ".into()))]).base(4)],
        ))
        .unwrap();
    assert_eq!(
        authority.row(&row2).unwrap().unwrap().cells.get("notes"),
        Some(&Value::Text("x\nZ".into()))
    );
}
