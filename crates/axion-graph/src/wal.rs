//! Durable deterministic graph WAL and atomic checkpoint persistence.
//!
//! Files (all I/O through [`Environment`], no OS I/O or wall clock):
//! - `graph.snap`: canonical snapshot v2 (legacy v1 accepted) carrying stable
//!   `(seq, epoch)` metadata and CRC32C.
//! - `graph.wal`: fixed header (magic/version/epoch/base_seq/checkpoint CRC/header CRC)
//!   followed by CRC32C-framed canonical records (`Begin`, mutation ops, `Commit`,
//!   `Rollback`).
//!
//! Recovery policy: an incomplete/torn trailing frame or a trailing transaction without a
//! `Commit`/`Rollback` marker is recoverably truncated back to the last complete committed
//! marker. Any bad magic, header CRC, frame CRC, unknown version/kind, sequence gap, epoch
//! mismatch, or snapshot/WAL mismatch fails closed without mutating the graph.

use std::collections::BTreeMap;

use axion_hal::{crc32c, Environment, StorageFile};
use axion_schema::Value;

use crate::error::{GraphError, GraphResult};
use crate::graph::Graph;
use crate::snapshot::{push_id, push_properties, push_str, push_u32, push_u64, Reader};
use crate::types::{GraphId, LabelField, LabelFieldType, LabelSchema};

pub const GRAPH_WAL_FILE: &str = "graph.wal";
pub const GRAPH_WAL_MAGIC: u32 = 0x5747_5841; // "AXGW"
pub const GRAPH_WAL_FRAME_MAGIC: u32 = 0x5247_5841; // "AXGR"
pub const GRAPH_WAL_BATCH_MAGIC: u32 = 0x4247_5841; // "AXGB"
pub const GRAPH_WAL_VERSION: u8 = 1;
pub const GRAPH_WAL_HEADER_LEN: usize = 32;
pub const GRAPH_WAL_MAX_BATCH_FRAMES: usize = 4096;
pub const GRAPH_WAL_MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const FRAME_PREFIX_LEN: usize = 12;
const RECORD_HEADER_LEN: usize = 1 + 1 + 8 + 8;

const KIND_BEGIN: u8 = 0;
const KIND_OP: u8 = 1;
const KIND_COMMIT: u8 = 2;
const KIND_ROLLBACK: u8 = 3;

/// Canonical graph mutation payload stored in WAL frames.
#[derive(Debug, Clone, PartialEq)]
pub enum GraphWalOp {
    AddNode {
        id: GraphId,
        label: String,
        properties: BTreeMap<String, Value>,
    },
    AddEdge {
        id: GraphId,
        label: String,
        from: GraphId,
        to: GraphId,
        properties: BTreeMap<String, Value>,
    },
    /// Schema/label change operations are recorded explicitly alongside data mutations.
    SetNodeLabel {
        id: GraphId,
        label: String,
    },
    SetNodeProperties {
        id: GraphId,
        properties: BTreeMap<String, Value>,
    },
    SetEdgeLabel {
        id: GraphId,
        label: String,
    },
    SetEdgeProperties {
        id: GraphId,
        properties: BTreeMap<String, Value>,
    },
    DeleteNode {
        id: GraphId,
        cascade: bool,
    },
    DeleteEdge {
        id: GraphId,
    },
    DeclareNodeLabel {
        label: String,
        schema: LabelSchema,
    },
    DropNodeLabel {
        label: String,
    },
    DeclareEdgeLabel {
        label: String,
        schema: LabelSchema,
    },
    DropEdgeLabel {
        label: String,
    },
}

/// In-memory journal record for transaction framing.
#[derive(Debug, Clone, PartialEq)]
pub enum GraphWalRecord {
    BeginTxn,
    Op(GraphWalOp),
    CommitTxn,
    RollbackTxn,
}

/// Optional synchronous replication hook for committed graph WAL batches.
pub trait GraphReplicationHook: Send + Sync {
    /// Fails closed before a graph write when this node is read-only/fenced.
    fn check_write_allowed(&self) -> Result<(), String> {
        Ok(())
    }

    /// Replicates a bounded committed batch; `Ok` only after the configured quorum
    /// has durably applied it.
    fn replicate(&self, batch: &GraphWalBatch) -> Result<(), String>;
}

/// One canonical WAL frame (sequence + epoch + record).
#[derive(Debug, Clone, PartialEq)]
pub struct GraphWalFrame {
    pub seq: u64,
    pub epoch: u64,
    pub record: GraphWalRecord,
}

/// Bounded replication/export batch of committed transaction frames.
#[derive(Debug, Clone, PartialEq)]
pub struct GraphWalBatch {
    pub epoch: u64,
    pub start_seq: u64,
    pub end_seq: u64,
    pub frames: Vec<GraphWalFrame>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphWalHeader {
    pub epoch: u64,
    pub base_seq: u64,
    pub checkpoint_crc: u32,
}

fn encode_op(op: &GraphWalOp) -> Vec<u8> {
    let mut out = Vec::new();
    match op {
        GraphWalOp::AddNode {
            id,
            label,
            properties,
        } => {
            out.push(1);
            push_id(&mut out, id);
            push_str(&mut out, label);
            push_properties(&mut out, properties);
        }
        GraphWalOp::AddEdge {
            id,
            label,
            from,
            to,
            properties,
        } => {
            out.push(2);
            push_id(&mut out, id);
            push_str(&mut out, label);
            push_id(&mut out, from);
            push_id(&mut out, to);
            push_properties(&mut out, properties);
        }
        GraphWalOp::SetNodeLabel { id, label } => {
            out.push(3);
            push_id(&mut out, id);
            push_str(&mut out, label);
        }
        GraphWalOp::SetNodeProperties { id, properties } => {
            out.push(4);
            push_id(&mut out, id);
            push_properties(&mut out, properties);
        }
        GraphWalOp::SetEdgeLabel { id, label } => {
            out.push(5);
            push_id(&mut out, id);
            push_str(&mut out, label);
        }
        GraphWalOp::SetEdgeProperties { id, properties } => {
            out.push(6);
            push_id(&mut out, id);
            push_properties(&mut out, properties);
        }
        GraphWalOp::DeleteNode { id, cascade } => {
            out.push(7);
            push_id(&mut out, id);
            out.push(u8::from(*cascade));
        }
        GraphWalOp::DeleteEdge { id } => {
            out.push(8);
            push_id(&mut out, id);
        }
        GraphWalOp::DeclareNodeLabel { label, schema } => {
            out.push(9);
            push_str(&mut out, label);
            push_label_schema(&mut out, schema);
        }
        GraphWalOp::DropNodeLabel { label } => {
            out.push(10);
            push_str(&mut out, label);
        }
        GraphWalOp::DeclareEdgeLabel { label, schema } => {
            out.push(11);
            push_str(&mut out, label);
            push_label_schema(&mut out, schema);
        }
        GraphWalOp::DropEdgeLabel { label } => {
            out.push(12);
            push_str(&mut out, label);
        }
    }
    out
}

fn push_label_schema(buf: &mut Vec<u8>, schema: &LabelSchema) {
    buf.push(u8::from(schema.constrained));
    push_u64(buf, schema.fields.len() as u64);
    for (name, field) in &schema.fields {
        push_str(buf, name);
        buf.push(field.ty.tag());
        buf.push(u8::from(field.not_null));
    }
}

fn read_label_schema(r: &mut Reader<'_>) -> GraphResult<LabelSchema> {
    let constrained = match r.read_u8("label schema constrained")? {
        0 => false,
        1 => true,
        other => {
            return Err(GraphError::CorruptWal(format!(
                "invalid label schema constrained flag {other}"
            )))
        }
    };
    let count = r.read_count("label schema field")?;
    let mut fields = BTreeMap::new();
    for _ in 0..count {
        let name = r.read_str("label schema field name")?;
        if name.is_empty() {
            return Err(GraphError::CorruptWal(
                "empty label schema field name".to_string(),
            ));
        }
        let tag = r.read_u8("label schema field type")?;
        let ty = LabelFieldType::from_tag(tag).ok_or_else(|| {
            GraphError::CorruptWal(format!("unknown label schema field type tag {tag}"))
        })?;
        let not_null = match r.read_u8("label schema not_null")? {
            0 => false,
            1 => true,
            other => {
                return Err(GraphError::CorruptWal(format!(
                    "invalid label schema not_null flag {other}"
                )))
            }
        };
        if fields
            .insert(name.clone(), LabelField { ty, not_null })
            .is_some()
        {
            return Err(GraphError::CorruptWal(format!(
                "duplicate label schema field {name:?}"
            )));
        }
    }
    Ok(LabelSchema { constrained, fields })
}

fn decode_op(payload: &[u8]) -> GraphResult<GraphWalOp> {
    let mut r = Reader::new(payload);
    let tag = r.read_u8("wal op tag")?;
    let op = match tag {
        1 => GraphWalOp::AddNode {
            id: r.read_id()?,
            label: r.read_str("wal node label")?,
            properties: r.read_properties()?,
        },
        2 => GraphWalOp::AddEdge {
            id: r.read_id()?,
            label: r.read_str("wal edge label")?,
            from: r.read_id()?,
            to: r.read_id()?,
            properties: r.read_properties()?,
        },
        3 => GraphWalOp::SetNodeLabel {
            id: r.read_id()?,
            label: r.read_str("wal node label")?,
        },
        4 => GraphWalOp::SetNodeProperties {
            id: r.read_id()?,
            properties: r.read_properties()?,
        },
        5 => GraphWalOp::SetEdgeLabel {
            id: r.read_id()?,
            label: r.read_str("wal edge label")?,
        },
        6 => GraphWalOp::SetEdgeProperties {
            id: r.read_id()?,
            properties: r.read_properties()?,
        },
        7 => {
            let id = r.read_id()?;
            let cascade = match r.read_u8("wal cascade flag")? {
                0 => false,
                1 => true,
                other => {
                    return Err(GraphError::CorruptWal(format!(
                        "invalid cascade flag {other}"
                    )))
                }
            };
            GraphWalOp::DeleteNode { id, cascade }
        }
        8 => GraphWalOp::DeleteEdge { id: r.read_id()? },
        9 => GraphWalOp::DeclareNodeLabel {
            label: r.read_str("wal node label")?,
            schema: read_label_schema(&mut r)?,
        },
        10 => GraphWalOp::DropNodeLabel {
            label: r.read_str("wal node label")?,
        },
        11 => GraphWalOp::DeclareEdgeLabel {
            label: r.read_str("wal edge label")?,
            schema: read_label_schema(&mut r)?,
        },
        12 => GraphWalOp::DropEdgeLabel {
            label: r.read_str("wal edge label")?,
        },
        other => {
            return Err(GraphError::CorruptWal(format!(
                "unknown graph op tag {other}"
            )))
        }
    };
    if r.remaining() != 0 {
        return Err(GraphError::CorruptWal(format!(
            "trailing bytes in graph op: {}",
            r.remaining()
        )));
    }
    Ok(op)
}

fn record_kind(record: &GraphWalRecord) -> u8 {
    match record {
        GraphWalRecord::BeginTxn => KIND_BEGIN,
        GraphWalRecord::Op(_) => KIND_OP,
        GraphWalRecord::CommitTxn => KIND_COMMIT,
        GraphWalRecord::RollbackTxn => KIND_ROLLBACK,
    }
}

fn encode_frame_body(frame: &GraphWalFrame) -> GraphResult<Vec<u8>> {
    let payload = match &frame.record {
        GraphWalRecord::Op(op) => encode_op(op),
        GraphWalRecord::BeginTxn | GraphWalRecord::CommitTxn | GraphWalRecord::RollbackTxn => {
            Vec::new()
        }
    };
    let mut body = Vec::with_capacity(RECORD_HEADER_LEN + payload.len());
    body.push(GRAPH_WAL_VERSION);
    body.push(record_kind(&frame.record));
    push_u64(&mut body, frame.seq);
    push_u64(&mut body, frame.epoch);
    body.extend_from_slice(&payload);
    Ok(body)
}

fn decode_frame_body(body: &[u8]) -> GraphResult<GraphWalFrame> {
    if body.len() < RECORD_HEADER_LEN {
        return Err(GraphError::CorruptWal(format!(
            "short graph WAL frame body {}",
            body.len()
        )));
    }
    let mut r = Reader::new(body);
    let version = r.read_u8("wal record version")?;
    if version != GRAPH_WAL_VERSION {
        return Err(GraphError::CorruptWal(format!(
            "unsupported graph WAL record version {version}"
        )));
    }
    let kind = r.read_u8("wal record kind")?;
    let seq = r.read_u64("wal sequence")?;
    let epoch = r.read_u64("wal epoch")?;
    let payload = &body[body.len() - r.remaining()..];
    let record = match kind {
        KIND_BEGIN => {
            if !payload.is_empty() {
                return Err(GraphError::CorruptWal(
                    "begin marker has payload".to_string(),
                ));
            }
            GraphWalRecord::BeginTxn
        }
        KIND_OP => GraphWalRecord::Op(decode_op(payload)?),
        KIND_COMMIT => {
            if !payload.is_empty() {
                return Err(GraphError::CorruptWal(
                    "commit marker has payload".to_string(),
                ));
            }
            GraphWalRecord::CommitTxn
        }
        KIND_ROLLBACK => {
            if !payload.is_empty() {
                return Err(GraphError::CorruptWal(
                    "rollback marker has payload".to_string(),
                ));
            }
            GraphWalRecord::RollbackTxn
        }
        other => {
            return Err(GraphError::CorruptWal(format!(
                "unknown graph WAL record kind {other}"
            )))
        }
    };
    Ok(GraphWalFrame { seq, epoch, record })
}

fn encode_frame_bytes(frame: &GraphWalFrame) -> GraphResult<Vec<u8>> {
    let body = encode_frame_body(frame)?;
    let mut out = Vec::with_capacity(FRAME_PREFIX_LEN + body.len());
    push_u32(&mut out, GRAPH_WAL_FRAME_MAGIC);
    let len = u32::try_from(body.len())
        .map_err(|_| GraphError::CorruptWal("graph WAL frame too large".to_string()))?;
    push_u32(&mut out, len);
    push_u32(&mut out, crc32c(&body));
    out.extend_from_slice(&body);
    Ok(out)
}

fn encode_header(header: &GraphWalHeader) -> Vec<u8> {
    let mut out = Vec::with_capacity(GRAPH_WAL_HEADER_LEN);
    push_u32(&mut out, GRAPH_WAL_MAGIC);
    out.push(GRAPH_WAL_VERSION);
    out.extend_from_slice(&[0u8, 0u8, 0u8]);
    push_u64(&mut out, header.epoch);
    push_u64(&mut out, header.base_seq);
    push_u32(&mut out, header.checkpoint_crc);
    let header_crc = crc32c(&out);
    push_u32(&mut out, header_crc);
    out
}

fn decode_header(bytes: &[u8]) -> GraphResult<GraphWalHeader> {
    if bytes.len() < GRAPH_WAL_HEADER_LEN {
        return Err(GraphError::CorruptWal(format!(
            "graph WAL header too short: {}",
            bytes.len()
        )));
    }
    let mut r = Reader::new(&bytes[..GRAPH_WAL_HEADER_LEN]);
    let magic = r.read_u32("wal magic")?;
    if magic != GRAPH_WAL_MAGIC {
        return Err(GraphError::CorruptWal(format!(
            "bad graph WAL magic 0x{magic:08x}"
        )));
    }
    let version = r.read_u8("wal version")?;
    if version != GRAPH_WAL_VERSION {
        return Err(GraphError::CorruptWal(format!(
            "unsupported graph WAL version {version}"
        )));
    }
    let reserved = r.read_bytes(3, "wal reserved")?;
    if reserved != [0u8, 0u8, 0u8] {
        return Err(GraphError::CorruptWal(
            "non-zero reserved graph WAL header bytes".to_string(),
        ));
    }
    let epoch = r.read_u64("wal epoch")?;
    let base_seq = r.read_u64("wal base seq")?;
    let checkpoint_crc = r.read_u32("wal checkpoint crc")?;
    let stored_crc = r.read_u32("wal header crc")?;
    let actual_crc = crc32c(&bytes[..GRAPH_WAL_HEADER_LEN - 4]);
    if stored_crc != actual_crc {
        return Err(GraphError::CorruptWal(format!(
            "graph WAL header checksum mismatch: stored 0x{stored_crc:08x}, computed 0x{actual_crc:08x}"
        )));
    }
    Ok(GraphWalHeader {
        epoch,
        base_seq,
        checkpoint_crc,
    })
}

fn read_file_bytes<E: Environment>(env: &mut E, path: &str) -> GraphResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    let len = usize::try_from(len)
        .map_err(|_| GraphError::CorruptWal(format!("file {path} too large")))?;
    let mut bytes = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut bytes)?;
    }
    Ok(bytes)
}

fn write_atomic<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> GraphResult<()> {
    let tmp = format!("{path}.tmp");
    let write_result = (|| -> GraphResult<()> {
        let mut file = env.open_file(&tmp)?;
        file.set_len(0)?;
        file.write_all_at(0, bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_result {
        let _ = env.remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = env.rename_file(&tmp, path) {
        let _ = env.remove_file(&tmp);
        return Err(GraphError::Io(err));
    }
    Ok(())
}

fn snapshot_crc_if_exists<E: Environment>(
    env: &mut E,
    snap_path: &str,
) -> GraphResult<(u32, bool)> {
    if env.file_exists(snap_path) {
        let bytes = read_file_bytes(env, snap_path)?;
        Ok((crc32c(&bytes), true))
    } else {
        Ok((0, false))
    }
}

/// Canonicalize journal records so every mutation lies inside explicit
/// `BeginTxn`/`CommitTxn` or `BeginTxn`/`RollbackTxn` framing. Runs of bare
/// autocommit ops are wrapped in an implicit transaction.
fn canonicalize_records(records: &[GraphWalRecord]) -> GraphResult<Vec<GraphWalRecord>> {
    let mut out = Vec::with_capacity(records.len() + 4);
    let mut i = 0usize;
    while i < records.len() {
        match &records[i] {
            GraphWalRecord::BeginTxn => {
                out.push(GraphWalRecord::BeginTxn);
                i += 1;
                let mut closed = false;
                while i < records.len() {
                    match &records[i] {
                        GraphWalRecord::CommitTxn => {
                            out.push(GraphWalRecord::CommitTxn);
                            i += 1;
                            closed = true;
                            break;
                        }
                        GraphWalRecord::RollbackTxn => {
                            out.push(GraphWalRecord::RollbackTxn);
                            i += 1;
                            closed = true;
                            break;
                        }
                        GraphWalRecord::BeginTxn => {
                            return Err(GraphError::Sql(
                                "nested graph WAL transaction markers".to_string(),
                            ))
                        }
                        other => {
                            out.push(other.clone());
                            i += 1;
                        }
                    }
                }
                if !closed {
                    return Err(GraphError::Sql(
                        "graph WAL transaction is not committed".to_string(),
                    ));
                }
            }
            GraphWalRecord::Op(_) => {
                out.push(GraphWalRecord::BeginTxn);
                while i < records.len() && matches!(records[i], GraphWalRecord::Op(_)) {
                    out.push(records[i].clone());
                    i += 1;
                }
                out.push(GraphWalRecord::CommitTxn);
            }
            GraphWalRecord::CommitTxn | GraphWalRecord::RollbackTxn => {
                return Err(GraphError::Sql(
                    "graph WAL marker without matching BeginTxn".to_string(),
                ))
            }
        }
    }
    Ok(out)
}

fn apply_op(graph: &mut Graph, op: &GraphWalOp) -> GraphResult<()> {
    match op {
        GraphWalOp::AddNode {
            id,
            label,
            properties,
        } => graph.add_node(id.clone(), label.clone(), properties.clone()),
        GraphWalOp::AddEdge {
            id,
            label,
            from,
            to,
            properties,
        } => graph.add_edge(
            id.clone(),
            label.clone(),
            from.clone(),
            to.clone(),
            properties.clone(),
        ),
        GraphWalOp::SetNodeLabel { id, label } => graph.set_node_label(id, label),
        GraphWalOp::SetNodeProperties { id, properties } => {
            graph.set_node_properties(id, properties.clone())
        }
        GraphWalOp::SetEdgeLabel { id, label } => graph.set_edge_label(id, label),
        GraphWalOp::SetEdgeProperties { id, properties } => {
            graph.set_edge_properties(id, properties.clone())
        }
        GraphWalOp::DeleteNode { id, cascade } => {
            if *cascade {
                graph.delete_node_cascade(id).map(|_| ())
            } else {
                graph.delete_node(id).map(|_| ())
            }
        }
        GraphWalOp::DeleteEdge { id } => graph.delete_edge(id).map(|_| ()),
        GraphWalOp::DeclareNodeLabel { label, schema } => {
            graph.declare_node_label(label, Some(schema.clone()))
        }
        GraphWalOp::DropNodeLabel { label } => graph.drop_node_label(label),
        GraphWalOp::DeclareEdgeLabel { label, schema } => {
            graph.declare_edge_label(label, Some(schema.clone()))
        }
        GraphWalOp::DropEdgeLabel { label } => graph.drop_edge_label(label),
    }
}

fn apply_committed_ops(graph: &mut Graph, ops: &[GraphWalOp]) -> GraphResult<()> {
    for op in ops {
        apply_op(graph, op)
            .map_err(|err| GraphError::CorruptWal(format!("graph WAL replay op failed: {err}")))?;
    }
    Ok(())
}

fn decode_wal_frames(bytes: &[u8]) -> GraphResult<Vec<GraphWalFrame>> {
    if bytes.len() < GRAPH_WAL_HEADER_LEN {
        return Err(GraphError::CorruptWal("short graph WAL".to_string()));
    }
    let header = decode_header(bytes)?;
    let mut pos = GRAPH_WAL_HEADER_LEN;
    let mut expected_seq = header.base_seq.saturating_add(1);
    let mut frames = Vec::new();
    while pos < bytes.len() {
        if bytes.len() - pos < FRAME_PREFIX_LEN {
            return Err(GraphError::CorruptWal(
                "truncated graph WAL frame prefix".to_string(),
            ));
        }
        let mut r = Reader::new(&bytes[pos..pos + FRAME_PREFIX_LEN]);
        let magic = r.read_u32("frame magic")?;
        if magic != GRAPH_WAL_FRAME_MAGIC {
            return Err(GraphError::CorruptWal(format!(
                "bad graph WAL frame magic 0x{magic:08x}"
            )));
        }
        let body_len = r.read_u32("frame len")? as usize;
        let body_crc = r.read_u32("frame crc")?;
        if body_len < RECORD_HEADER_LEN || body_len > GRAPH_WAL_MAX_BATCH_BYTES {
            return Err(GraphError::CorruptWal(format!(
                "invalid graph WAL frame length {body_len}"
            )));
        }
        let body_start = pos + FRAME_PREFIX_LEN;
        let body_end = body_start
            .checked_add(body_len)
            .ok_or_else(|| GraphError::CorruptWal("graph WAL frame overflow".to_string()))?;
        if body_end > bytes.len() {
            return Err(GraphError::CorruptWal(
                "truncated graph WAL frame body".to_string(),
            ));
        }
        let body = &bytes[body_start..body_end];
        if crc32c(body) != body_crc {
            return Err(GraphError::CorruptWal(
                "graph WAL frame checksum mismatch".to_string(),
            ));
        }
        let frame = decode_frame_body(body)?;
        if frame.seq != expected_seq {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL sequence mismatch: expected {expected_seq}, got {}",
                frame.seq
            )));
        }
        if frame.epoch != header.epoch {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL frame epoch {} != header epoch {}",
                frame.epoch, header.epoch
            )));
        }
        expected_seq = expected_seq.saturating_add(1);
        frames.push(frame);
        pos = body_end;
    }
    Ok(frames)
}

/// Bounded export of committed graph WAL frames after `after_seq`.
/// Stops at a transaction boundary and returns `WalGap` if a single transaction
/// exceeds `max_frames`/`max_bytes`.
pub fn export_wal_frames<E: Environment>(
    env: &mut E,
    wal_path: &str,
    after_seq: u64,
    max_frames: usize,
    max_bytes: usize,
) -> GraphResult<GraphWalBatch> {
    if max_frames == 0 || max_bytes == 0 {
        return Err(GraphError::InvalidConfig(
            "graph WAL export bounds must be non-zero".to_string(),
        ));
    }
    let bytes = read_file_bytes(env, wal_path)?;
    let header = decode_header(&bytes)?;
    let frames = decode_wal_frames(&bytes)?;
    let mut selected = Vec::new();
    let mut bytes_used = 0usize;
    let mut in_txn = false;
    let mut pending = Vec::new();
    let mut pending_bytes = 0usize;
    for frame in frames.into_iter().filter(|f| f.seq > after_seq) {
        let encoded_len = encode_frame_body(&frame)?.len() + FRAME_PREFIX_LEN;
        match frame.record {
            GraphWalRecord::BeginTxn => {
                pending.clear();
                pending_bytes = 0;
                in_txn = true;
                pending.push(frame);
                pending_bytes += encoded_len;
            }
            GraphWalRecord::Op(_) => {
                if !in_txn {
                    return Err(GraphError::CorruptWal(
                        "graph WAL op outside transaction".to_string(),
                    ));
                }
                pending.push(frame);
                pending_bytes += encoded_len;
            }
            GraphWalRecord::CommitTxn | GraphWalRecord::RollbackTxn => {
                if !in_txn {
                    return Err(GraphError::CorruptWal(
                        "graph WAL marker outside transaction".to_string(),
                    ));
                }
                pending.push(frame);
                pending_bytes += encoded_len;
                in_txn = false;
                if !pending.is_empty() {
                    if selected.len() + pending.len() > max_frames
                        || bytes_used + pending_bytes > max_bytes
                    {
                        if selected.is_empty() {
                            return Err(GraphError::WalGap(
                                "single graph transaction exceeds export bounds".to_string(),
                            ));
                        }
                        // Return the already-complete bounded prefix; caller must drain again.
                        break;
                    }
                    selected.extend(std::mem::take(&mut pending));
                    bytes_used += pending_bytes;
                    pending_bytes = 0;
                }
            }
        }
    }
    if in_txn {
        return Err(GraphError::CorruptWal(
            "trailing uncommitted graph WAL transaction".to_string(),
        ));
    }
    if selected.is_empty() {
        return Err(GraphError::WalGap(format!(
            "graph WAL has no committed frames after seq {after_seq} (header base {})",
            header.base_seq
        )));
    }
    let start_seq = selected.first().unwrap().seq;
    let end_seq = selected.last().unwrap().seq;
    let batch = GraphWalBatch {
        epoch: header.epoch,
        start_seq,
        end_seq,
        frames: selected,
    };
    batch.validate()?;
    Ok(batch)
}

impl GraphWalBatch {
    pub fn validate(&self) -> GraphResult<()> {
        if self.frames.is_empty() {
            return Err(GraphError::CorruptWal("empty graph WAL batch".to_string()));
        }
        if self.frames.len() > GRAPH_WAL_MAX_BATCH_FRAMES {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL batch has {} frames > limit {}",
                self.frames.len(),
                GRAPH_WAL_MAX_BATCH_FRAMES
            )));
        }
        if self.start_seq != self.frames.first().unwrap().seq
            || self.end_seq != self.frames.last().unwrap().seq
            || self.start_seq > self.end_seq
        {
            return Err(GraphError::CorruptWal(
                "graph WAL batch sequence metadata mismatch".to_string(),
            ));
        }
        let mut expected = self.start_seq;
        let mut in_txn = false;
        for frame in &self.frames {
            if frame.seq != expected {
                return Err(GraphError::CorruptWal(format!(
                    "graph WAL batch sequence gap: expected {expected}, got {}",
                    frame.seq
                )));
            }
            if frame.epoch != self.epoch {
                return Err(GraphError::CorruptWal(format!(
                    "graph WAL batch epoch mismatch {} != {}",
                    frame.epoch, self.epoch
                )));
            }
            match frame.record {
                GraphWalRecord::BeginTxn => {
                    if in_txn {
                        return Err(GraphError::CorruptWal(
                            "nested transaction in graph WAL batch".to_string(),
                        ));
                    }
                    in_txn = true;
                }
                GraphWalRecord::Op(_) => {
                    if !in_txn {
                        return Err(GraphError::CorruptWal(
                            "graph WAL batch op outside transaction".to_string(),
                        ));
                    }
                }
                GraphWalRecord::CommitTxn | GraphWalRecord::RollbackTxn => {
                    if !in_txn {
                        return Err(GraphError::CorruptWal(
                            "graph WAL batch marker outside transaction".to_string(),
                        ));
                    }
                    in_txn = false;
                }
            }
            expected = expected.saturating_add(1);
        }
        if in_txn {
            return Err(GraphError::CorruptWal(
                "graph WAL batch has uncommitted transaction".to_string(),
            ));
        }
        if !matches!(
            self.frames.last().unwrap().record,
            GraphWalRecord::CommitTxn | GraphWalRecord::RollbackTxn
        ) {
            return Err(GraphError::CorruptWal(
                "graph WAL batch must end at transaction boundary".to_string(),
            ));
        }
        Ok(())
    }

    pub fn encode(&self) -> GraphResult<Vec<u8>> {
        self.validate()?;
        let mut payload = Vec::new();
        for frame in &self.frames {
            let body = encode_frame_body(frame)?;
            let len = u32::try_from(body.len())
                .map_err(|_| GraphError::CorruptWal("graph WAL frame too large".to_string()))?;
            push_u32(&mut payload, len);
            payload.extend_from_slice(&body);
        }
        if payload.len() > GRAPH_WAL_MAX_BATCH_BYTES {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL batch payload {} exceeds limit {}",
                payload.len(),
                GRAPH_WAL_MAX_BATCH_BYTES
            )));
        }
        let mut out = Vec::with_capacity(40 + payload.len());
        push_u32(&mut out, GRAPH_WAL_BATCH_MAGIC);
        out.push(GRAPH_WAL_VERSION);
        out.extend_from_slice(&[0u8, 0u8, 0u8]);
        push_u64(&mut out, self.epoch);
        push_u64(&mut out, self.start_seq);
        push_u64(&mut out, self.end_seq);
        push_u32(&mut out, self.frames.len() as u32);
        push_u32(&mut out, crc32c(&payload));
        out.extend_from_slice(&payload);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> GraphResult<Self> {
        if bytes.len() < 40 {
            return Err(GraphError::CorruptWal("short graph WAL batch".to_string()));
        }
        if bytes.len() > GRAPH_WAL_MAX_BATCH_BYTES + 40 {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL batch {} exceeds byte limit",
                bytes.len()
            )));
        }
        let mut r = Reader::new(&bytes[..40]);
        let magic = r.read_u32("batch magic")?;
        if magic != GRAPH_WAL_BATCH_MAGIC {
            return Err(GraphError::CorruptWal(format!(
                "bad graph WAL batch magic 0x{magic:08x}"
            )));
        }
        let version = r.read_u8("batch version")?;
        if version != GRAPH_WAL_VERSION {
            return Err(GraphError::CorruptWal(format!(
                "unsupported graph WAL batch version {version}"
            )));
        }
        let reserved = r.read_bytes(3, "batch reserved")?;
        if reserved != [0u8, 0u8, 0u8] {
            return Err(GraphError::CorruptWal(
                "non-zero reserved graph WAL batch bytes".to_string(),
            ));
        }
        let epoch = r.read_u64("batch epoch")?;
        let start_seq = r.read_u64("batch start seq")?;
        let end_seq = r.read_u64("batch end seq")?;
        let count = r.read_u32("batch count")? as usize;
        let payload_crc = r.read_u32("batch crc")?;
        if count == 0 || count > GRAPH_WAL_MAX_BATCH_FRAMES {
            return Err(GraphError::CorruptWal(format!(
                "invalid graph WAL batch frame count {count}"
            )));
        }
        let payload = &bytes[40..];
        if crc32c(payload) != payload_crc {
            return Err(GraphError::CorruptWal(
                "graph WAL batch checksum mismatch".to_string(),
            ));
        }
        let mut pos = 0usize;
        let mut frames = Vec::with_capacity(count);
        for _ in 0..count {
            if payload.len() - pos < 4 {
                return Err(GraphError::CorruptWal(
                    "truncated graph WAL batch frame length".to_string(),
                ));
            }
            let len = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if len < RECORD_HEADER_LEN || pos + len > payload.len() {
                return Err(GraphError::CorruptWal(
                    "invalid graph WAL batch frame length".to_string(),
                ));
            }
            let body = &payload[pos..pos + len];
            pos += len;
            frames.push(decode_frame_body(body)?);
        }
        if pos != payload.len() {
            return Err(GraphError::CorruptWal(
                "trailing bytes in graph WAL batch".to_string(),
            ));
        }
        let batch = GraphWalBatch {
            epoch,
            start_seq,
            end_seq,
            frames,
        };
        batch.validate()?;
        Ok(batch)
    }
}

struct WalReplay {
    truncate_to: Option<u64>,
    last_committed_seq: u64,
}

fn replay_wal_bytes(
    bytes: &[u8],
    header: &GraphWalHeader,
    graph: &mut Graph,
    snapshot_seq: u64,
) -> GraphResult<WalReplay> {
    let mut pos = GRAPH_WAL_HEADER_LEN;
    let mut expected_seq = header.base_seq.saturating_add(1);
    let mut last_committed_seq = header.base_seq;
    let mut commit_end_offset = GRAPH_WAL_HEADER_LEN as u64;
    let mut in_txn = false;
    let mut txn_start_seq = 0u64;
    let mut txn_ops: Vec<GraphWalOp> = Vec::new();
    let mut torn = false;
    while pos < bytes.len() {
        if bytes.len() - pos < FRAME_PREFIX_LEN {
            torn = true;
            break;
        }
        let mut r = Reader::new(&bytes[pos..pos + FRAME_PREFIX_LEN]);
        let magic = r.read_u32("frame magic")?;
        if magic != GRAPH_WAL_FRAME_MAGIC {
            return Err(GraphError::CorruptWal(format!(
                "bad graph WAL frame magic 0x{magic:08x} at offset {pos}"
            )));
        }
        let body_len = r.read_u32("frame len")? as usize;
        let body_crc = r.read_u32("frame crc")?;
        if body_len < RECORD_HEADER_LEN || body_len > GRAPH_WAL_MAX_BATCH_BYTES {
            return Err(GraphError::CorruptWal(format!(
                "invalid graph WAL frame length {body_len} at offset {pos}"
            )));
        }
        let body_start = pos + FRAME_PREFIX_LEN;
        let body_end = body_start
            .checked_add(body_len)
            .ok_or_else(|| GraphError::CorruptWal("graph WAL frame overflow".to_string()))?;
        if body_end > bytes.len() {
            torn = true;
            break;
        }
        let body = &bytes[body_start..body_end];
        if crc32c(body) != body_crc {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL frame checksum mismatch at offset {pos}"
            )));
        }
        let frame = decode_frame_body(body)?;
        if frame.seq != expected_seq {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL sequence mismatch at offset {pos}: expected {expected_seq}, got {}",
                frame.seq
            )));
        }
        if frame.epoch != header.epoch {
            return Err(GraphError::CorruptWal(format!(
                "graph WAL frame epoch {} != header epoch {}",
                frame.epoch, header.epoch
            )));
        }
        expected_seq = expected_seq.saturating_add(1);
        match frame.record {
            GraphWalRecord::BeginTxn => {
                if in_txn {
                    return Err(GraphError::CorruptWal(
                        "nested graph WAL transaction".to_string(),
                    ));
                }
                in_txn = true;
                txn_start_seq = frame.seq;
                txn_ops.clear();
            }
            GraphWalRecord::Op(op) => {
                if !in_txn {
                    return Err(GraphError::CorruptWal(
                        "graph WAL op outside transaction".to_string(),
                    ));
                }
                txn_ops.push(op);
            }
            GraphWalRecord::CommitTxn => {
                if !in_txn {
                    return Err(GraphError::CorruptWal(
                        "graph WAL commit outside transaction".to_string(),
                    ));
                }
                if frame.seq <= snapshot_seq {
                    // Covered by a newer snapshot after a crash during checkpoint compaction.
                } else if txn_start_seq <= snapshot_seq {
                    return Err(GraphError::CorruptWal(format!(
                        "graph WAL transaction spans snapshot sequence {snapshot_seq}"
                    )));
                } else {
                    // Apply to a clone so a failed replay never leaves partial state.
                    let mut next = graph.clone();
                    apply_committed_ops(&mut next, &txn_ops)?;
                    *graph = next;
                }
                in_txn = false;
                last_committed_seq = last_committed_seq.max(frame.seq);
                commit_end_offset = body_end as u64;
            }
            GraphWalRecord::RollbackTxn => {
                if !in_txn {
                    return Err(GraphError::CorruptWal(
                        "graph WAL rollback outside transaction".to_string(),
                    ));
                }
                in_txn = false;
                last_committed_seq = last_committed_seq.max(frame.seq);
                commit_end_offset = body_end as u64;
            }
        }
        pos = body_end;
    }
    if torn || in_txn {
        Ok(WalReplay {
            truncate_to: Some(commit_end_offset),
            last_committed_seq,
        })
    } else {
        Ok(WalReplay {
            truncate_to: None,
            last_committed_seq,
        })
    }
}

impl Graph {
    /// Loads a graph from `graph.snap` + `graph.wal` (replaying committed WAL frames
    /// and recoverably truncating torn/uncommitted tails). Missing files return an
    /// empty graph; corrupt/mismatched files fail closed.
    pub fn load_persistent<E: Environment>(
        env: &mut E,
        snap_path: &str,
        wal_path: &str,
    ) -> GraphResult<Self> {
        if snap_path.is_empty() || wal_path.is_empty() {
            return Err(GraphError::InvalidConfig(
                "graph persistence paths must not be empty".to_string(),
            ));
        }
        let snap_exists = env.file_exists(snap_path);
        let wal_exists = env.file_exists(wal_path);
        if !snap_exists && !wal_exists {
            return Ok(Self::new());
        }
        let snap_bytes = if snap_exists {
            Some(read_file_bytes(env, snap_path)?)
        } else {
            None
        };
        let mut graph = if let Some(bytes) = &snap_bytes {
            Self::decode_snapshot(bytes)?
        } else {
            Self::new()
        };
        let (snapshot_seq, snapshot_epoch, snapshot_crc, snapshot_v2) = match &snap_bytes {
            Some(bytes) => {
                let (_, meta) = Self::decode_snapshot_meta(bytes)?;
                (meta.seq, meta.epoch, meta.bytes_crc, meta.version >= 2)
            }
            None => (0, 0, 0, false),
        };
        if !wal_exists {
            if !snapshot_v2 {
                graph.persist_epoch = 1;
            }
            graph.journal.clear();
            return Ok(graph);
        }
        let wal_bytes = read_file_bytes(env, wal_path)?;
        let header = decode_header(&wal_bytes)?;
        if snap_bytes.is_none() {
            if header.base_seq != 0 || header.checkpoint_crc != 0 {
                return Err(GraphError::CorruptWal(format!(
                    "graph WAL requires snapshot (base_seq {}, crc {:#x}) but {} is missing",
                    header.base_seq, header.checkpoint_crc, snap_path
                )));
            }
        } else {
            if snapshot_v2 && snapshot_epoch != header.epoch {
                return Err(GraphError::CorruptWal(format!(
                    "graph snapshot epoch {snapshot_epoch} != WAL epoch {}",
                    header.epoch
                )));
            }
            if header.base_seq > snapshot_seq {
                return Err(GraphError::CorruptWal(format!(
                    "graph WAL base sequence {} is ahead of snapshot sequence {snapshot_seq}",
                    header.base_seq
                )));
            }
            if header.base_seq == snapshot_seq && header.checkpoint_crc != snapshot_crc {
                return Err(GraphError::CorruptWal(format!(
                    "graph WAL checkpoint checksum {:#x} != snapshot checksum {snapshot_crc:#x}",
                    header.checkpoint_crc
                )));
            }
        }
        graph.persist_epoch = header.epoch;
        graph.persist_seq = snapshot_seq;
        graph.journal.clear();
        let replay = replay_wal_bytes(&wal_bytes, &header, &mut graph, snapshot_seq)?;
        if let Some(truncate_to) = replay.truncate_to {
            if truncate_to < wal_bytes.len() as u64 {
                let mut file = env.open_file(wal_path)?;
                file.set_len(truncate_to)?;
                file.sync_all()?;
            }
        }
        graph.persist_seq = snapshot_seq.max(replay.last_committed_seq);
        graph.journal.clear();
        graph.txn = None;
        Ok(graph)
    }

    /// Appends pending journal records to `graph.wal` (creating the header if needed).
    /// Returns the bounded frame batch for replication, or `None` when nothing is pending.
    pub fn append_wal<E: Environment>(
        &mut self,
        env: &mut E,
        snap_path: &str,
        wal_path: &str,
    ) -> GraphResult<Option<GraphWalBatch>> {
        if self.txn.is_some() {
            return Err(GraphError::Sql(
                "cannot flush graph WAL while a transaction is active".to_string(),
            ));
        }
        if self.journal.is_empty() {
            return Ok(None);
        }
        let records = canonicalize_records(&self.journal)?;
        let start_seq = self
            .persist_seq
            .checked_add(1)
            .ok_or_else(|| GraphError::CorruptWal("graph WAL sequence overflow".to_string()))?;
        let mut frames = Vec::with_capacity(records.len());
        let mut seq = start_seq;
        for record in records {
            frames.push(GraphWalFrame {
                seq,
                epoch: self.persist_epoch,
                record,
            });
            seq = seq
                .checked_add(1)
                .ok_or_else(|| GraphError::CorruptWal("graph WAL sequence overflow".to_string()))?;
        }
        let batch = GraphWalBatch {
            epoch: self.persist_epoch,
            start_seq,
            end_seq: seq - 1,
            frames,
        };
        let encoded_frames = {
            let mut buf = Vec::new();
            for frame in &batch.frames {
                buf.extend_from_slice(&encode_frame_bytes(frame)?);
            }
            buf
        };
        if encoded_frames.len() > GRAPH_WAL_MAX_BATCH_BYTES {
            return Err(GraphError::WalGap(format!(
                "graph WAL transaction {} bytes exceeds frame batch limit {}",
                encoded_frames.len(),
                GRAPH_WAL_MAX_BATCH_BYTES
            )));
        }
        let needs_new_header = if !env.file_exists(wal_path) {
            let (crc, _) = snapshot_crc_if_exists(env, snap_path)?;
            let header = GraphWalHeader {
                epoch: self.persist_epoch,
                base_seq: self.persist_seq,
                checkpoint_crc: crc,
            };
            let mut bytes = encode_header(&header);
            bytes.extend_from_slice(&encoded_frames);
            write_atomic(env, wal_path, &bytes)?;
            false
        } else {
            let existing = read_file_bytes(env, wal_path)?;
            let header = decode_header(&existing)?;
            if header.epoch != self.persist_epoch {
                return Err(GraphError::CorruptWal(format!(
                    "graph WAL epoch {} != graph epoch {}",
                    header.epoch, self.persist_epoch
                )));
            }
            if header.base_seq > self.persist_seq {
                return Err(GraphError::CorruptWal(format!(
                    "graph WAL base sequence {} is ahead of graph sequence {}",
                    header.base_seq, self.persist_seq
                )));
            }
            if existing.len() < GRAPH_WAL_HEADER_LEN {
                return Err(GraphError::CorruptWal(
                    "graph WAL is shorter than its header".to_string(),
                ));
            }
            true
        };
        if needs_new_header {
            let old_len = {
                let file = env.open_file(wal_path)?;
                file.len()?
            };
            let write_result = (|| -> GraphResult<()> {
                let mut file = env.open_file(wal_path)?;
                file.write_all_at(old_len, &encoded_frames)?;
                file.sync_all()?;
                Ok(())
            })();
            if let Err(err) = write_result {
                if let Ok(mut file) = env.open_file(wal_path) {
                    let _ = file.set_len(old_len);
                    let _ = file.sync_all();
                }
                return Err(err);
            }
        }
        self.persist_seq = batch.end_seq;
        self.journal.clear();
        Ok(Some(batch))
    }

    /// Writes an atomic snapshot at the current persisted sequence and compacts the WAL
    /// down to a fresh header whose base sequence equals the snapshot sequence.
    pub fn checkpoint_persistent<E: Environment>(
        &mut self,
        env: &mut E,
        snap_path: &str,
        wal_path: &str,
    ) -> GraphResult<Option<GraphWalBatch>> {
        if snap_path.is_empty() || wal_path.is_empty() {
            return Err(GraphError::InvalidConfig(
                "graph persistence paths must not be empty".to_string(),
            ));
        }
        if self.txn.is_some() {
            return Err(GraphError::Sql(
                "cannot checkpoint graph while a transaction is active".to_string(),
            ));
        }
        let batch = self.append_wal(env, snap_path, wal_path)?;
        let snapshot_bytes = self.encode_snapshot();
        write_atomic(env, snap_path, &snapshot_bytes)?;
        let header = GraphWalHeader {
            epoch: self.persist_epoch,
            base_seq: self.persist_seq,
            checkpoint_crc: crc32c(&snapshot_bytes),
        };
        write_atomic(env, wal_path, &encode_header(&header))?;
        Ok(batch)
    }

    /// Applies a replicated bounded WAL batch idempotently. Returns `Ok(true)` when
    /// the batch advanced local sequence state, `Ok(false)` for an already-applied
    /// duplicate, and `WalGap` when a resnapshot is required.
    pub fn apply_wal_batch(&mut self, batch: &GraphWalBatch) -> GraphResult<bool> {
        batch.validate()?;
        if self.persist_epoch == 0 {
            self.persist_epoch = batch.epoch;
        }
        if batch.epoch != self.persist_epoch {
            return Err(GraphError::CorruptWal(format!(
                "replicated graph WAL epoch {} != local epoch {}",
                batch.epoch, self.persist_epoch
            )));
        }
        if batch.end_seq <= self.persist_seq {
            return Ok(false);
        }
        if batch.start_seq != self.persist_seq.saturating_add(1) {
            return Err(GraphError::WalGap(format!(
                "replicated graph WAL requires sequence {}, local is {} (resnapshot required)",
                batch.start_seq, self.persist_seq
            )));
        }
        if self.txn.is_some() {
            return Err(GraphError::Sql(
                "cannot apply replicated graph WAL during a local transaction".to_string(),
            ));
        }
        let mut next = self.clone();
        next.journal.clear();
        let mut in_txn = false;
        let mut txn_ops = Vec::new();
        for frame in &batch.frames {
            match &frame.record {
                GraphWalRecord::BeginTxn => {
                    if in_txn {
                        return Err(GraphError::CorruptWal(
                            "nested replicated graph transaction".to_string(),
                        ));
                    }
                    in_txn = true;
                    txn_ops.clear();
                }
                GraphWalRecord::Op(op) => {
                    if !in_txn {
                        return Err(GraphError::CorruptWal(
                            "replicated graph op outside transaction".to_string(),
                        ));
                    }
                    txn_ops.push(op.clone());
                }
                GraphWalRecord::CommitTxn => {
                    if !in_txn {
                        return Err(GraphError::CorruptWal(
                            "replicated graph commit outside transaction".to_string(),
                        ));
                    }
                    apply_committed_ops(&mut next, &txn_ops)?;
                    in_txn = false;
                    txn_ops.clear();
                }
                GraphWalRecord::RollbackTxn => {
                    if !in_txn {
                        return Err(GraphError::CorruptWal(
                            "replicated graph rollback outside transaction".to_string(),
                        ));
                    }
                    in_txn = false;
                    txn_ops.clear();
                }
            }
        }
        if in_txn {
            return Err(GraphError::CorruptWal(
                "replicated graph batch left transaction open".to_string(),
            ));
        }
        next.persist_seq = batch.end_seq;
        next.persist_epoch = batch.epoch;
        next.journal.clear();
        next.txn = None;
        *self = next;
        Ok(true)
    }

    /// Validates `snapshot_bytes`, atomically installs it as `snap_path`, and resets the
    /// WAL header to the snapshot sequence (used by HA snapshot bootstrap).
    pub fn install_persistent_snapshot<E: Environment>(
        env: &mut E,
        snap_path: &str,
        wal_path: &str,
        snapshot_bytes: &[u8],
    ) -> GraphResult<Self> {
        let (mut graph, meta) = Self::decode_snapshot_meta(snapshot_bytes)?;
        if meta.version < 2 {
            return Err(GraphError::CorruptSnapshot(
                "replicated snapshot must be v2 with sequence/epoch metadata".to_string(),
            ));
        }
        write_atomic(env, snap_path, snapshot_bytes)?;
        let header = GraphWalHeader {
            epoch: meta.epoch,
            base_seq: meta.seq,
            checkpoint_crc: crc32c(snapshot_bytes),
        };
        write_atomic(env, wal_path, &encode_header(&header))?;
        graph.journal.clear();
        graph.txn = None;
        graph.persist_seq = meta.seq;
        graph.persist_epoch = meta.epoch;
        Ok(graph)
    }

    /// Encodes the current graph as a replication snapshot (requires committed state).
    pub fn export_replication_snapshot(&self) -> GraphResult<Vec<u8>> {
        if self.txn.is_some() {
            return Err(GraphError::Sql(
                "cannot export graph snapshot during a transaction".to_string(),
            ));
        }
        Ok(self.encode_snapshot())
    }
}

/// Exports current graph state from a persisted directory into snapshot bytes.
pub fn export_persistent_snapshot<E: Environment>(
    env: &mut E,
    snap_path: &str,
    wal_path: &str,
) -> GraphResult<(Graph, Vec<u8>)> {
    let graph = Graph::load_persistent(env, snap_path, wal_path)?;
    if graph.txn.is_some() {
        return Err(GraphError::Sql(
            "cannot export graph snapshot during a transaction".to_string(),
        ));
    }
    let bytes = graph.encode_snapshot();
    Ok((graph, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::SimEnv;

    #[test]
    fn batch_roundtrip_and_tamper() {
        let mut g = Graph::new();
        g.add_node(1i64, "A", BTreeMap::new()).unwrap();
        let batch = GraphWalBatch {
            epoch: 1,
            start_seq: 1,
            end_seq: 3,
            frames: vec![
                GraphWalFrame {
                    seq: 1,
                    epoch: 1,
                    record: GraphWalRecord::BeginTxn,
                },
                GraphWalFrame {
                    seq: 2,
                    epoch: 1,
                    record: GraphWalRecord::Op(GraphWalOp::AddNode {
                        id: GraphId::Int(1),
                        label: "A".to_string(),
                        properties: BTreeMap::new(),
                    }),
                },
                GraphWalFrame {
                    seq: 3,
                    epoch: 1,
                    record: GraphWalRecord::CommitTxn,
                },
            ],
        };
        let bytes = batch.encode().unwrap();
        assert_eq!(GraphWalBatch::decode(&bytes).unwrap(), batch);
        let mut bad = bytes.clone();
        bad[45] ^= 1;
        assert!(matches!(
            GraphWalBatch::decode(&bad),
            Err(GraphError::CorruptWal(_))
        ));
        let mut env = SimEnv::new(1, axion_hal::FaultConfig::lossless());
        g.checkpoint_persistent(&mut env, "graph.snap", "graph.wal")
            .unwrap();
        let loaded = Graph::load_persistent(&mut env, "graph.snap", "graph.wal").unwrap();
        assert_eq!(loaded, g);
    }
}
