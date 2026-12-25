//! Versioned canonical wire encoding for the first-slice sync protocol.

use std::collections::BTreeMap;

use axion_schema::Value;

use crate::model::{
    CommitUnit, Fate, NodeId, ReadProof, RejectionReason, RowImage, RowKey, RowPatch,
    SchemaVersion, SyncError, SyncMessage, TxId, TxTime,
};
use crate::policy::{decode_policy, encode_policy};
use crate::query::{
    AggregateSpec, Binding, Operand, QueryFilter, QueryInclude, QueryKey, QueryShape, QuerySpec,
};

pub const SYNC_WIRE_MAGIC: u32 = 0x4158_5359; // "AXSY"
pub const SYNC_WIRE_VERSION: u16 = 5;
pub const SYNC_CHUNK_MAGIC: u32 = 0x4158_504B; // "AXPK"
const CHUNK_HEADER_LEN: usize = 4 + 8 + 4 + 4 + 4;

const TAG_COMMIT: u8 = 1;
const TAG_FATE: u8 = 2;
const TAG_READ: u8 = 3;
const TAG_ROWS: u8 = 4;
const TAG_SETTLED: u8 = 5;
const TAG_SET_DESIRED: u8 = 6;
const TAG_SUBSCRIBE: u8 = 7;
const TAG_QUERY_ROWS: u8 = 8;
const TAG_ACCESS_LOST: u8 = 9;
const TAG_GET_POLICIES: u8 = 10;
const TAG_POLICIES: u8 = 11;

const VAL_NULL: u8 = 0;
const VAL_BOOL: u8 = 1;
const VAL_INT: u8 = 2;
const VAL_FLOAT: u8 = 3;
const VAL_TEXT: u8 = 4;
const VAL_BLOB: u8 = 5;
const VAL_DATE: u8 = 6;
const VAL_TIMESTAMP: u8 = 7;
const VAL_JSONB: u8 = 8;
const VAL_TIMESTAMPTZ: u8 = 9;
const VAL_UUID: u8 = 10;
const VAL_ARRAY: u8 = 11;
const VAL_INET: u8 = 12;

const FATE_PENDING: u8 = 0;
const FATE_ACCEPTED: u8 = 1;
const FATE_REJECTED: u8 = 2;

const REJECT_CONFLICT: u8 = 0;
const REJECT_MALFORMED: u8 = 1;
const REJECT_UNKNOWN_SCHEMA: u8 = 2;
const REJECT_DENIED: u8 = 3;
const REJECT_SERIALIZATION: u8 = 4;

fn put_u16(buf: &mut Vec<u8>, v: u16) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_i64(buf: &mut Vec<u8>, v: i64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(buf, u32::try_from(bytes.len()).expect("sync wire field exceeds u32::MAX"));
    buf.extend_from_slice(bytes);
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    put_bytes(buf, s.as_bytes());
}

fn put_value(buf: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => buf.push(VAL_NULL),
        Value::Bool(v) => {
            buf.push(VAL_BOOL);
            buf.push(u8::from(*v));
        }
        Value::Int(v) => {
            buf.push(VAL_INT);
            put_i64(buf, *v);
        }
        Value::Float(v) => {
            buf.push(VAL_FLOAT);
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        Value::Text(v) => {
            buf.push(VAL_TEXT);
            put_str(buf, v);
        }
        Value::Blob(v) => {
            buf.push(VAL_BLOB);
            put_bytes(buf, v);
        }
        Value::Date(v) => {
            buf.push(VAL_DATE);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Timestamp(v) => {
            buf.push(VAL_TIMESTAMP);
            put_i64(buf, *v);
        }
        Value::Jsonb(v) => {
            buf.push(VAL_JSONB);
            put_str(buf, &v.to_json_string());
        }
        Value::TimestampTz(v) => {
            buf.push(VAL_TIMESTAMPTZ);
            put_str(buf, &axion_schema::format_timestamptz(*v));
        }
        Value::Uuid(v) => {
            buf.push(VAL_UUID);
            put_str(buf, &axion_schema::format_uuid(v));
        }
        Value::Array(v) => {
            buf.push(VAL_ARRAY);
            put_str(buf, &axion_schema::format_array(v));
        }
        Value::Inet(v) => {
            buf.push(VAL_INET);
            put_str(buf, &axion_schema::format_inet(v));
        }
    }
}

fn put_tx_id(buf: &mut Vec<u8>, tx: &TxId) {
    put_u64(buf, tx.time.0);
    buf.extend_from_slice(&tx.node.0);
}

fn put_row_key(buf: &mut Vec<u8>, key: &RowKey) {
    put_str(buf, &key.table);
    put_bytes(buf, &key.key);
}

fn put_cells(buf: &mut Vec<u8>, cells: &BTreeMap<String, Value>) {
    put_u32(buf, u32::try_from(cells.len()).expect("cell count exceeds u32::MAX"));
    for (name, value) in cells {
        put_str(buf, name);
        put_value(buf, value);
    }
}

fn put_row_patch(buf: &mut Vec<u8>, patch: &RowPatch) {
    put_row_key(buf, &patch.key);
    match patch.deleted {
        Some(deleted) => {
            buf.push(1);
            buf.push(u8::from(deleted));
        }
        None => buf.push(0),
    }
    match patch.base_seq {
        Some(seq) => {
            buf.push(1);
            put_u64(buf, seq);
        }
        None => buf.push(0),
    }
    put_cells(buf, &patch.cells);
    put_u32(
        buf,
        u32::try_from(patch.counter_deltas.len()).expect("counter delta count exceeds u32::MAX"),
    );
    for (column, delta) in &patch.counter_deltas {
        put_str(buf, column);
        put_i64(buf, *delta);
    }
}

fn put_commit(buf: &mut Vec<u8>, unit: &CommitUnit) {
    put_tx_id(buf, &unit.tx_id);
    put_u64(buf, unit.schema_version.0);
    put_u32(
        buf,
        u32::try_from(unit.patches.len()).expect("patch count exceeds u32::MAX"),
    );
    for patch in &unit.patches {
        put_row_patch(buf, patch);
    }
    put_u32(
        buf,
        u32::try_from(unit.read_proofs.len()).expect("proof count exceeds u32::MAX"),
    );
    for proof in &unit.read_proofs {
        match proof {
            ReadProof::Row { key, observed_seq } => {
                buf.push(0);
                put_row_key(buf, key);
                match observed_seq {
                    Some(seq) => {
                        buf.push(1);
                        put_u64(buf, *seq);
                    }
                    None => buf.push(0),
                }
            }
            ReadProof::Predicate {
                table,
                filters,
                through_seq,
            } => {
                buf.push(1);
                put_str(buf, table);
                put_cells(buf, filters);
                put_u64(buf, *through_seq);
            }
        }
    }
}

fn put_fate(buf: &mut Vec<u8>, fate: &Fate) {
    match fate {
        Fate::Pending => buf.push(FATE_PENDING),
        Fate::Accepted { seq } => {
            buf.push(FATE_ACCEPTED);
            put_u64(buf, *seq);
        }
        Fate::Rejected { reason } => {
            buf.push(FATE_REJECTED);
            match reason {
                RejectionReason::ConflictingCommitUnit => buf.push(REJECT_CONFLICT),
                RejectionReason::MalformedCommit(msg) => {
                    buf.push(REJECT_MALFORMED);
                    put_str(buf, msg);
                }
                RejectionReason::UnknownSchema(schema) => {
                    buf.push(REJECT_UNKNOWN_SCHEMA);
                    put_u64(buf, schema.0);
                }
                RejectionReason::PolicyDenied => buf.push(REJECT_DENIED),
                RejectionReason::SerializationConflict => buf.push(REJECT_SERIALIZATION),
            }
        }
    }
}

fn put_row_image(buf: &mut Vec<u8>, image: &RowImage) {
    put_row_key(buf, &image.key);
    put_u64(buf, image.seq);
    put_tx_id(buf, &image.tx_id);
    put_u64(buf, image.schema_version.0);
    buf.push(u8::from(image.deleted));
    put_cells(buf, &image.cells);
}

fn put_operand(buf: &mut Vec<u8>, operand: &Operand) {
    match operand {
        Operand::Literal(value) => {
            buf.push(0);
            put_value(buf, value);
        }
        Operand::Param(name) => {
            buf.push(1);
            put_str(buf, name);
        }
    }
}

fn put_query_shape(buf: &mut Vec<u8>, shape: &QueryShape) {
    put_str(buf, &shape.table);
    put_u64(buf, shape.schema_version.0);
    put_u32(
        buf,
        u32::try_from(shape.filters.len()).expect("query filter count exceeds u32::MAX"),
    );
    for filter in &shape.filters {
        put_str(buf, &filter.column);
        put_operand(buf, &filter.operand);
    }
    put_u32(
        buf,
        u32::try_from(shape.includes.len()).expect("query include count exceeds u32::MAX"),
    );
    for include in &shape.includes {
        put_str(buf, &include.table);
        put_str(buf, &include.local_column);
        put_str(buf, &include.remote_column);
    }
    match &shape.aggregate {
        None => buf.push(0),
        Some(AggregateSpec::Count) => buf.push(1),
        Some(AggregateSpec::Sum(column)) => {
            buf.push(2);
            put_str(buf, column);
        }
        Some(AggregateSpec::Min(column)) => {
            buf.push(3);
            put_str(buf, column);
        }
        Some(AggregateSpec::Max(column)) => {
            buf.push(4);
            put_str(buf, column);
        }
        Some(AggregateSpec::Avg(column)) => {
            buf.push(5);
            put_str(buf, column);
        }
    }
}

fn put_query_spec(buf: &mut Vec<u8>, spec: &QuerySpec) {
    put_query_shape(buf, &spec.shape);
    put_u32(
        buf,
        u32::try_from(spec.binding.params.len()).expect("query binding count exceeds u32::MAX"),
    );
    for (name, value) in &spec.binding.params {
        put_str(buf, name);
        put_value(buf, value);
    }
}

fn put_query_key(buf: &mut Vec<u8>, key: &QueryKey) {
    buf.extend_from_slice(&key.shape_id.0);
    buf.extend_from_slice(&key.binding_id.0);
}

fn put_node_id(buf: &mut Vec<u8>, node: &NodeId) {
    buf.extend_from_slice(&node.0);
}

fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 2 + 1 + body.len());
    put_u32(&mut out, SYNC_WIRE_MAGIC);
    put_u16(&mut out, SYNC_WIRE_VERSION);
    out.push(tag);
    out.extend_from_slice(body);
    out
}

pub fn encode_message(msg: &SyncMessage) -> Vec<u8> {
    let mut body = Vec::new();
    let tag = match msg {
        SyncMessage::Commit(unit) => {
            put_commit(&mut body, unit);
            TAG_COMMIT
        }
        SyncMessage::Fate { tx_id, fate } => {
            put_tx_id(&mut body, tx_id);
            put_fate(&mut body, fate);
            TAG_FATE
        }
        SyncMessage::Read { since } => {
            match since {
                Some(seq) => {
                    body.push(1);
                    put_u64(&mut body, *seq);
                }
                None => body.push(0),
            }
            TAG_READ
        }
        SyncMessage::Rows { rows, through } => {
            match through {
                Some(seq) => {
                    body.push(1);
                    put_u64(&mut body, *seq);
                }
                None => body.push(0),
            }
            put_u32(
                &mut body,
                u32::try_from(rows.len()).expect("row count exceeds u32::MAX"),
            );
            for row in rows {
                put_row_image(&mut body, row);
            }
            TAG_ROWS
        }
        SyncMessage::Settled { through } => {
            put_u64(&mut body, *through);
            TAG_SETTLED
        }
        SyncMessage::SetDesired { group_id, queries } => {
            put_node_id(&mut body, group_id);
            put_u32(
                &mut body,
                u32::try_from(queries.len()).expect("desired query count exceeds u32::MAX"),
            );
            for query in queries {
                put_query_spec(&mut body, query);
            }
            TAG_SET_DESIRED
        }
        SyncMessage::Subscribe {
            group_id,
            query,
            since,
        } => {
            put_node_id(&mut body, group_id);
            put_query_spec(&mut body, query);
            match since {
                Some(seq) => {
                    body.push(1);
                    put_u64(&mut body, *seq);
                }
                None => body.push(0),
            }
            TAG_SUBSCRIBE
        }
        SyncMessage::QueryRows {
            group_id,
            query,
            rows,
            through,
            reset,
        } => {
            put_node_id(&mut body, group_id);
            put_query_key(&mut body, query);
            put_u64(&mut body, *through);
            body.push(u8::from(*reset));
            put_u32(
                &mut body,
                u32::try_from(rows.len()).expect("row count exceeds u32::MAX"),
            );
            for row in rows {
                put_row_image(&mut body, row);
            }
            TAG_QUERY_ROWS
        }
        SyncMessage::AccessLost {
            group_id,
            query,
            rows,
            through,
        } => {
            put_node_id(&mut body, group_id);
            put_query_key(&mut body, query);
            put_u64(&mut body, *through);
            put_u32(
                &mut body,
                u32::try_from(rows.len()).expect("row count exceeds u32::MAX"),
            );
            for row in rows {
                put_row_key(&mut body, row);
            }
            TAG_ACCESS_LOST
        }
        SyncMessage::GetPolicies => TAG_GET_POLICIES,
        SyncMessage::Policies { version, policies } => {
            put_u64(&mut body, *version);
            put_u32(
                &mut body,
                u32::try_from(policies.len()).expect("policy count exceeds u32::MAX"),
            );
            for policy in policies {
                let encoded = encode_policy(policy);
                put_u32(
                    &mut body,
                    u32::try_from(encoded.len()).expect("policy length exceeds u32::MAX"),
                );
                body.extend_from_slice(&encoded);
            }
            TAG_POLICIES
        }
    };
    frame(tag, &body)
}

pub fn decode_message(bytes: &[u8]) -> Result<SyncMessage, SyncError> {
    let mut r = Reader::new(bytes);
    let magic = r.read_u32()?;
    if magic != SYNC_WIRE_MAGIC {
        return Err(SyncError::Codec("invalid sync wire magic".to_string()));
    }
    let version = r.read_u16()?;
    if version != SYNC_WIRE_VERSION {
        return Err(SyncError::Codec(format!(
            "unsupported sync wire version {version}"
        )));
    }
    let tag = r.read_u8()?;
    let msg = match tag {
        TAG_COMMIT => SyncMessage::Commit(r.read_commit()?),
        TAG_FATE => {
            let tx_id = r.read_tx_id()?;
            let fate = r.read_fate()?;
            SyncMessage::Fate { tx_id, fate }
        }
        TAG_READ => {
            let since = match r.read_u8()? {
                0 => None,
                1 => Some(r.read_u64()?),
                other => {
                    return Err(SyncError::Codec(format!(
                        "invalid Read since option tag {other}"
                    )))
                }
            };
            SyncMessage::Read { since }
        }
        TAG_ROWS => {
            let through = match r.read_u8()? {
                0 => None,
                1 => Some(r.read_u64()?),
                other => {
                    return Err(SyncError::Codec(format!(
                        "invalid Rows through option tag {other}"
                    )))
                }
            };
            let count = r.read_u32()? as usize;
            let mut rows = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                rows.push(r.read_row_image()?);
            }
            SyncMessage::Rows { rows, through }
        }
        TAG_SETTLED => SyncMessage::Settled {
            through: r.read_u64()?,
        },
        TAG_SET_DESIRED => {
            let group_id = r.read_node_id()?;
            let count = r.read_u32()? as usize;
            let mut queries = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                queries.push(r.read_query_spec()?);
            }
            SyncMessage::SetDesired { group_id, queries }
        }
        TAG_SUBSCRIBE => {
            let group_id = r.read_node_id()?;
            let query = r.read_query_spec()?;
            let since = match r.read_u8()? {
                0 => None,
                1 => Some(r.read_u64()?),
                other => {
                    return Err(SyncError::Codec(format!(
                        "invalid Subscribe since option tag {other}"
                    )))
                }
            };
            SyncMessage::Subscribe {
                group_id,
                query,
                since,
            }
        }
        TAG_QUERY_ROWS => {
            let group_id = r.read_node_id()?;
            let query = r.read_query_key()?;
            let through = r.read_u64()?;
            let reset = match r.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(SyncError::Codec(format!(
                        "invalid QueryRows reset flag {other}"
                    )))
                }
            };
            let count = r.read_u32()? as usize;
            let mut rows = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                rows.push(r.read_row_image()?);
            }
            SyncMessage::QueryRows {
                group_id,
                query,
                rows,
                through,
                reset,
            }
        }
        TAG_ACCESS_LOST => {
            let group_id = r.read_node_id()?;
            let query = r.read_query_key()?;
            let through = r.read_u64()?;
            let count = r.read_u32()? as usize;
            let mut rows = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                rows.push(r.read_row_key()?);
            }
            SyncMessage::AccessLost {
                group_id,
                query,
                rows,
                through,
            }
        }
        TAG_GET_POLICIES => SyncMessage::GetPolicies,
        TAG_POLICIES => {
            let version = r.read_u64()?;
            let count = r.read_u32()? as usize;
            let mut policies = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                let len = r.read_u32()? as usize;
                let encoded = r.take(len)?;
                policies.push(decode_policy(encoded)?);
            }
            SyncMessage::Policies { version, policies }
        }
        other => {
            return Err(SyncError::Codec(format!(
                "unknown sync message tag {other}"
            )))
        }
    };
    r.finish()?;
    Ok(msg)
}

/// Splits one encoded sync message into deterministic chunked poke frames.
pub fn encode_chunked_pokes(
    message_id: u64,
    message: &[u8],
    max_chunk_bytes: usize,
) -> Result<Vec<Vec<u8>>, SyncError> {
    if max_chunk_bytes == 0 {
        return Err(SyncError::InvalidQuery(
            "chunk size must be greater than zero".to_string(),
        ));
    }
    let total_len = u32::try_from(message.len())
        .map_err(|_| SyncError::InvalidQuery("message too large to chunk".to_string()))?;
    let chunk_count = if message.is_empty() {
        1usize
    } else {
        (message.len() + max_chunk_bytes - 1) / max_chunk_bytes
    };
    let chunk_count = u32::try_from(chunk_count)
        .map_err(|_| SyncError::InvalidQuery("too many chunks".to_string()))?;
    let mut frames = Vec::with_capacity(chunk_count as usize);
    for index in 0..chunk_count {
        let start = (index as usize).saturating_mul(max_chunk_bytes);
        let end = if message.is_empty() {
            0
        } else {
            (start + max_chunk_bytes).min(message.len())
        };
        let payload = if message.is_empty() { &[][..] } else { &message[start..end] };
        let mut frame = Vec::with_capacity(CHUNK_HEADER_LEN + payload.len());
        put_u32(&mut frame, SYNC_CHUNK_MAGIC);
        put_u64(&mut frame, message_id);
        put_u32(&mut frame, index);
        put_u32(&mut frame, chunk_count);
        put_u32(&mut frame, total_len);
        frame.extend_from_slice(payload);
        frames.push(frame);
    }
    Ok(frames)
}

#[derive(Default)]
struct PartialPoke {
    chunk_count: u32,
    total_len: usize,
    chunks: BTreeMap<u32, Vec<u8>>,
}

/// Reassembles chunked poke frames, tolerating out-of-order and duplicate
/// chunks while staying deterministic. Incomplete state can be cleared on
/// reconnect or retained across transport resumes.
#[derive(Default)]
pub struct ChunkAssembler {
    partial: BTreeMap<u64, PartialPoke>,
}

impl ChunkAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn pending_messages(&self) -> usize {
        self.partial.len()
    }

    pub fn pending_ids(&self) -> Vec<u64> {
        self.partial.keys().copied().collect()
    }

    pub fn clear(&mut self) {
        self.partial.clear();
    }

    pub fn push(&mut self, frame: &[u8]) -> Result<Option<Vec<u8>>, SyncError> {
        if frame.len() < CHUNK_HEADER_LEN {
            return Err(SyncError::Codec("truncated chunked poke".to_string()));
        }
        let magic = u32::from_le_bytes(frame[0..4].try_into().unwrap());
        if magic != SYNC_CHUNK_MAGIC {
            return Err(SyncError::Codec("invalid chunked poke magic".to_string()));
        }
        let message_id = u64::from_le_bytes(frame[4..12].try_into().unwrap());
        let index = u32::from_le_bytes(frame[12..16].try_into().unwrap());
        let chunk_count = u32::from_le_bytes(frame[16..20].try_into().unwrap());
        let total_len = u32::from_le_bytes(frame[20..24].try_into().unwrap()) as usize;
        if chunk_count == 0 || index >= chunk_count {
            return Err(SyncError::Codec("invalid chunk index/count".to_string()));
        }
        if total_len > 64 * 1024 * 1024 {
            return Err(SyncError::Codec("chunked poke exceeds size limit".to_string()));
        }
        let payload = frame[CHUNK_HEADER_LEN..].to_vec();
        if payload.len() > total_len && total_len != 0 {
            return Err(SyncError::Codec("chunk payload exceeds total length".to_string()));
        }
        let partial = self.partial.entry(message_id).or_default();
        if !partial.chunks.is_empty() {
            if partial.chunk_count != chunk_count || partial.total_len != total_len {
                return Err(SyncError::Codec(
                    "inconsistent chunk metadata for message".to_string(),
                ));
            }
        } else {
            partial.chunk_count = chunk_count;
            partial.total_len = total_len;
        }
        if let Some(existing) = partial.chunks.get(&index) {
            if existing != &payload {
                return Err(SyncError::Codec(
                    "conflicting duplicate chunk payload".to_string(),
                ));
            }
            return Ok(None);
        }
        partial.chunks.insert(index, payload);
        if partial.chunks.len() < partial.chunk_count as usize {
            return Ok(None);
        }
        let partial = self.partial.remove(&message_id).unwrap();
        let mut out = Vec::with_capacity(partial.total_len);
        for idx in 0..partial.chunk_count {
            out.extend_from_slice(partial.chunks.get(&idx).unwrap());
        }
        if out.len() != partial.total_len {
            return Err(SyncError::Codec(
                "chunked poke total length mismatch".to_string(),
            ));
        }
        Ok(Some(out))
    }
}

pub(crate) fn encode_stored_commit(unit: &CommitUnit) -> Vec<u8> {
    encode_message(&SyncMessage::Commit(unit.clone()))
}

pub(crate) fn decode_stored_commit(bytes: &[u8]) -> Result<CommitUnit, SyncError> {
    match decode_message(bytes)? {
        SyncMessage::Commit(unit) => Ok(unit),
        _ => Err(SyncError::Codec(
            "stored commit record is not a Commit message".to_string(),
        )),
    }
}

pub(crate) fn encode_stored_image(image: &RowImage) -> Vec<u8> {
    encode_message(&SyncMessage::Rows {
        rows: vec![image.clone()],
        through: None,
    })
}

pub(crate) fn decode_stored_image(bytes: &[u8]) -> Result<RowImage, SyncError> {
    match decode_message(bytes)? {
        SyncMessage::Rows { mut rows, .. } if rows.len() == 1 => Ok(rows.remove(0)),
        _ => Err(SyncError::Codec(
            "stored row image record is malformed".to_string(),
        )),
    }
}

pub(crate) fn encode_stored_query(spec: &QuerySpec) -> Vec<u8> {
    encode_message(&SyncMessage::SetDesired {
        group_id: NodeId::default(),
        queries: vec![spec.clone()],
    })
}

pub(crate) fn decode_stored_query(bytes: &[u8]) -> Result<QuerySpec, SyncError> {
    match decode_message(bytes)? {
        SyncMessage::SetDesired { mut queries, .. } if queries.len() == 1 => {
            Ok(queries.remove(0))
        }
        _ => Err(SyncError::Codec(
            "stored query record is malformed".to_string(),
        )),
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], SyncError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| SyncError::Codec("sync wire length overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(SyncError::Codec("truncated sync wire message".to_string()));
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn read_u8(&mut self) -> Result<u8, SyncError> {
        Ok(self.take(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, SyncError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> Result<u32, SyncError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64, SyncError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn read_i64(&mut self) -> Result<i64, SyncError> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, SyncError> {
        let len = self.read_u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn read_str(&mut self) -> Result<String, SyncError> {
        let bytes = self.read_bytes()?;
        String::from_utf8(bytes)
            .map_err(|e| SyncError::Codec(format!("invalid UTF-8 in sync wire string: {e}")))
    }

    fn read_value(&mut self) -> Result<Value, SyncError> {
        let tag = self.read_u8()?;
        match tag {
            VAL_NULL => Ok(Value::Null),
            VAL_BOOL => match self.read_u8()? {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                other => Err(SyncError::Codec(format!(
                    "invalid bool payload {other}"
                ))),
            },
            VAL_INT => Ok(Value::Int(self.read_i64()?)),
            VAL_FLOAT => Ok(Value::Float(f64::from_bits(self.read_u64()?))),
            VAL_TEXT => Ok(Value::Text(self.read_str()?)),
            VAL_BLOB => Ok(Value::Blob(self.read_bytes()?)),
            VAL_DATE => Ok(Value::Date(self.read_u32()? as i32)),
            VAL_TIMESTAMP => Ok(Value::Timestamp(self.read_i64()?)),
            VAL_JSONB => {
                let text = self.read_str()?;
                axion_json::parse(&text)
                    .map(Value::Jsonb)
                    .map_err(|e| SyncError::Codec(format!("invalid jsonb value: {e}")))
            }
            VAL_TIMESTAMPTZ => {
                let text = self.read_str()?;
                axion_schema::parse_timestamptz(&text)
                    .map(Value::TimestampTz)
                    .ok_or_else(|| SyncError::Codec("invalid timestamptz value".to_string()))
            }
            VAL_UUID => {
                let text = self.read_str()?;
                axion_schema::parse_uuid(&text)
                    .map(Value::Uuid)
                    .ok_or_else(|| SyncError::Codec("invalid uuid value".to_string()))
            }
            VAL_ARRAY => {
                let text = self.read_str()?;
                axion_schema::parse_array_text(&text)
                    .map(|items| Value::Array(items.into_iter().map(Value::Text).collect()))
                    .ok_or_else(|| SyncError::Codec("invalid array value".to_string()))
            }
            VAL_INET => {
                let text = self.read_str()?;
                axion_schema::parse_inet(&text)
                    .map(Value::Inet)
                    .ok_or_else(|| SyncError::Codec("invalid inet value".to_string()))
            }
            other => Err(SyncError::Codec(format!(
                "unknown sync value tag {other}"
            ))),
        }
    }

    fn read_tx_id(&mut self) -> Result<TxId, SyncError> {
        let time = TxTime(self.read_u64()?);
        let mut node = [0u8; 16];
        node.copy_from_slice(self.take(16)?);
        Ok(TxId {
            time,
            node: NodeId(node),
        })
    }

    fn read_node_id(&mut self) -> Result<NodeId, SyncError> {
        let mut node = [0u8; 16];
        node.copy_from_slice(self.take(16)?);
        Ok(NodeId(node))
    }

    fn read_query_key(&mut self) -> Result<QueryKey, SyncError> {
        let bytes = self.take(32)?;
        QueryKey::from_bytes(bytes)
    }

    fn read_operand(&mut self) -> Result<Operand, SyncError> {
        match self.read_u8()? {
            0 => Ok(Operand::Literal(self.read_value()?)),
            1 => Ok(Operand::Param(self.read_str()?)),
            other => Err(SyncError::Codec(format!(
                "invalid query operand tag {other}"
            ))),
        }
    }

    fn read_query_spec(&mut self) -> Result<QuerySpec, SyncError> {
        let table = self.read_str()?;
        let schema_version = SchemaVersion(self.read_u64()?);
        let filter_count = self.read_u32()? as usize;
        let mut filters = Vec::with_capacity(filter_count.min(1024));
        for _ in 0..filter_count {
            let column = self.read_str()?;
            let operand = self.read_operand()?;
            filters.push(QueryFilter { column, operand });
        }
        let include_count = self.read_u32()? as usize;
        let mut includes = Vec::with_capacity(include_count.min(1024));
        for _ in 0..include_count {
            includes.push(QueryInclude {
                table: self.read_str()?,
                local_column: self.read_str()?,
                remote_column: self.read_str()?,
            });
        }
        let aggregate = match self.read_u8()? {
            0 => None,
            1 => Some(AggregateSpec::Count),
            2 => Some(AggregateSpec::Sum(self.read_str()?)),
            3 => Some(AggregateSpec::Min(self.read_str()?)),
            4 => Some(AggregateSpec::Max(self.read_str()?)),
            5 => Some(AggregateSpec::Avg(self.read_str()?)),
            other => {
                return Err(SyncError::Codec(format!(
                    "invalid query aggregate tag {other}"
                )))
            }
        };
        let binding_count = self.read_u32()? as usize;
        let mut params = BTreeMap::new();
        for _ in 0..binding_count {
            let name = self.read_str()?;
            let value = self.read_value()?;
            if params.insert(name, value).is_some() {
                return Err(SyncError::Codec(
                    "duplicate binding parameter in query".to_string(),
                ));
            }
        }
        Ok(QuerySpec {
            shape: QueryShape {
                table,
                schema_version,
                filters,
                includes,
                aggregate,
            },
            binding: Binding { params },
        })
    }

    fn read_row_key(&mut self) -> Result<RowKey, SyncError> {
        Ok(RowKey {
            table: self.read_str()?,
            key: self.read_bytes()?,
        })
    }

    fn read_cells(&mut self) -> Result<BTreeMap<String, Value>, SyncError> {
        let count = self.read_u32()? as usize;
        let mut cells = BTreeMap::new();
        for _ in 0..count {
            let name = self.read_str()?;
            let value = self.read_value()?;
            if cells.insert(name, value).is_some() {
                return Err(SyncError::Codec(
                    "duplicate cell name in sync row".to_string(),
                ));
            }
        }
        Ok(cells)
    }

    fn read_row_patch(&mut self) -> Result<RowPatch, SyncError> {
        let key = self.read_row_key()?;
        let deleted = match self.read_u8()? {
            0 => None,
            1 => Some(match self.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(SyncError::Codec(format!(
                        "invalid deleted flag {other}"
                    )))
                }
            }),
            other => {
                return Err(SyncError::Codec(format!(
                    "invalid deleted option tag {other}"
                )))
            }
        };
        let base_seq = match self.read_u8()? {
            0 => None,
            1 => Some(self.read_u64()?),
            other => {
                return Err(SyncError::Codec(format!(
                    "invalid base_seq option tag {other}"
                )))
            }
        };
        let cells = self.read_cells()?;
        let counter_count = self.read_u32()? as usize;
        let mut counter_deltas = BTreeMap::new();
        for _ in 0..counter_count {
            let column = self.read_str()?;
            let delta = self.read_i64()?;
            if counter_deltas.insert(column, delta).is_some() {
                return Err(SyncError::Codec(
                    "duplicate counter column in sync row patch".to_string(),
                ));
            }
        }
        Ok(RowPatch {
            key,
            cells,
            counter_deltas,
            deleted,
            base_seq,
        })
    }

    fn read_commit(&mut self) -> Result<CommitUnit, SyncError> {
        let tx_id = self.read_tx_id()?;
        let schema_version = SchemaVersion(self.read_u64()?);
        let count = self.read_u32()? as usize;
        let mut patches = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            patches.push(self.read_row_patch()?);
        }
        let proof_count = self.read_u32()? as usize;
        let mut read_proofs = Vec::with_capacity(proof_count.min(1024));
        for _ in 0..proof_count {
            match self.read_u8()? {
                0 => {
                    let key = self.read_row_key()?;
                    let observed_seq = match self.read_u8()? {
                        0 => None,
                        1 => Some(self.read_u64()?),
                        other => {
                            return Err(SyncError::Codec(format!(
                                "invalid proof seq option tag {other}"
                            )))
                        }
                    };
                    read_proofs.push(ReadProof::Row { key, observed_seq });
                }
                1 => {
                    let table = self.read_str()?;
                    let filters = self.read_cells()?;
                    let through_seq = self.read_u64()?;
                    read_proofs.push(ReadProof::Predicate {
                        table,
                        filters,
                        through_seq,
                    });
                }
                other => {
                    return Err(SyncError::Codec(format!(
                        "unknown read proof tag {other}"
                    )))
                }
            }
        }
        Ok(CommitUnit {
            tx_id,
            schema_version,
            patches,
            read_proofs,
        })
    }

    fn read_fate(&mut self) -> Result<Fate, SyncError> {
        match self.read_u8()? {
            FATE_PENDING => Ok(Fate::Pending),
            FATE_ACCEPTED => Ok(Fate::Accepted {
                seq: self.read_u64()?,
            }),
            FATE_REJECTED => {
                let reason = match self.read_u8()? {
                    REJECT_CONFLICT => RejectionReason::ConflictingCommitUnit,
                    REJECT_MALFORMED => RejectionReason::MalformedCommit(self.read_str()?),
                    REJECT_UNKNOWN_SCHEMA => {
                        RejectionReason::UnknownSchema(SchemaVersion(self.read_u64()?))
                    }
                    REJECT_DENIED => RejectionReason::PolicyDenied,
                    REJECT_SERIALIZATION => RejectionReason::SerializationConflict,
                    other => {
                        return Err(SyncError::Codec(format!(
                            "unknown rejection reason tag {other}"
                        )))
                    }
                };
                Ok(Fate::Rejected { reason })
            }
            other => Err(SyncError::Codec(format!("unknown fate tag {other}"))),
        }
    }

    fn read_row_image(&mut self) -> Result<RowImage, SyncError> {
        let key = self.read_row_key()?;
        let seq = self.read_u64()?;
        let tx_id = self.read_tx_id()?;
        let schema_version = SchemaVersion(self.read_u64()?);
        let deleted = match self.read_u8()? {
            0 => false,
            1 => true,
            other => {
                return Err(SyncError::Codec(format!(
                    "invalid row deleted flag {other}"
                )))
            }
        };
        let cells = self.read_cells()?;
        Ok(RowImage {
            key,
            seq,
            tx_id,
            schema_version,
            cells,
            deleted,
        })
    }

    fn finish(self) -> Result<(), SyncError> {
        if self.pos != self.bytes.len() {
            return Err(SyncError::Codec(
                "trailing bytes in sync wire message".to_string(),
            ));
        }
        Ok(())
    }
}
