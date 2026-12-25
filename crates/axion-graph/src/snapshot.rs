//! Versioned, CRC32C-checksummed snapshot codec and atomic HAL persistence.

use std::collections::BTreeMap;

use axion_hal::{crc32c, Environment, StorageFile};
use axion_schema::Value;

use crate::error::{GraphError, GraphResult};
use crate::graph::Graph;
use crate::types::GraphId;

pub const SNAPSHOT_MAGIC: u32 = 0x4158_4752; // "AXGR"
/// Current snapshot version. Version 2 embeds persistence seq/epoch metadata plus the
/// optional node/edge label schema catalog; version 1 snapshots (nodes/edges only) still
/// decode with seq/epoch 0 and an empty catalog.
pub const SNAPSHOT_VERSION: u8 = 2;
/// Legacy version accepted on decode for backward compatibility.
pub const SNAPSHOT_VERSION_V1: u8 = 1;
const HEADER_LEN: usize = 4 + 1 + 3 + 8 + 4;

pub(crate) fn push_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn push_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn push_str(buf: &mut Vec<u8>, text: &str) {
    push_u64(buf, text.len() as u64);
    buf.extend_from_slice(text.as_bytes());
}

pub(crate) fn push_id(buf: &mut Vec<u8>, id: &GraphId) {
    match id {
        GraphId::Int(value) => {
            buf.push(0);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        GraphId::Str(value) => {
            buf.push(1);
            push_str(buf, value);
        }
    }
}

pub(crate) fn push_value(buf: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => buf.push(0),
        Value::Int(value) => {
            buf.push(1);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        Value::Float(value) => {
            buf.push(2);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        Value::Bool(value) => {
            buf.push(3);
            buf.push(u8::from(*value));
        }
        Value::Text(value) => {
            buf.push(4);
            push_str(buf, value);
        }
        Value::Blob(value) => {
            buf.push(5);
            push_u64(buf, value.len() as u64);
            buf.extend_from_slice(value);
        }
        Value::Date(value) => {
            buf.push(6);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        Value::Timestamp(value) => {
            buf.push(7);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        Value::Jsonb(value) => {
            buf.push(8);
            push_str(buf, &value.to_json_string());
        }
        Value::TimestampTz(value) => {
            buf.push(9);
            push_str(buf, &axion_schema::format_timestamptz(*value));
        }
        Value::Uuid(value) => {
            buf.push(10);
            push_str(buf, &axion_schema::format_uuid(value));
        }
        Value::Array(items) => {
            buf.push(11);
            push_str(buf, &axion_schema::format_array(items));
        }
        Value::Inet(addr) => {
            buf.push(12);
            push_str(buf, &axion_schema::format_inet(addr));
        }
    }
}

pub(crate) fn push_properties(buf: &mut Vec<u8>, properties: &BTreeMap<String, Value>) {
    push_u64(buf, properties.len() as u64);
    for (key, value) in properties {
        push_str(buf, key);
        push_value(buf, value);
    }
}

fn push_label_catalog(
    buf: &mut Vec<u8>,
    catalog: &BTreeMap<String, crate::types::LabelSchema>,
) {
    push_u64(buf, catalog.len() as u64);
    for (label, schema) in catalog {
        push_str(buf, label);
        buf.push(u8::from(schema.constrained));
        push_u64(buf, schema.fields.len() as u64);
        for (name, field) in &schema.fields {
            push_str(buf, name);
            buf.push(field.ty.tag());
            buf.push(u8::from(field.not_null));
        }
    }
}

fn encode_payload(graph: &Graph) -> Vec<u8> {
    let mut buf = Vec::new();
    push_u64(&mut buf, graph.persist_seq);
    push_u64(&mut buf, graph.persist_epoch);
    push_u64(&mut buf, graph.node_count() as u64);
    for node in graph.nodes() {
        push_id(&mut buf, &node.id);
        push_str(&mut buf, &node.label);
        push_properties(&mut buf, &node.properties);
    }
    push_u64(&mut buf, graph.edge_count() as u64);
    for edge in graph.edges() {
        push_id(&mut buf, &edge.id);
        push_str(&mut buf, &edge.label);
        push_id(&mut buf, &edge.from);
        push_id(&mut buf, &edge.to);
        push_properties(&mut buf, &edge.properties);
    }
    push_label_catalog(&mut buf, &graph.node_label_catalog);
    push_label_catalog(&mut buf, &graph.edge_label_catalog);
    buf
}

pub(crate) struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    pub(crate) fn read_bytes(&mut self, len: usize, what: &str) -> GraphResult<&'a [u8]> {
        if len > self.remaining() {
            return Err(GraphError::CorruptSnapshot(format!(
                "truncated {what}: need {len} byte(s), have {}",
                self.remaining()
            )));
        }
        let start = self.pos;
        self.pos += len;
        Ok(&self.data[start..self.pos])
    }

    pub(crate) fn read_u8(&mut self, what: &str) -> GraphResult<u8> {
        Ok(self.read_bytes(1, what)?[0])
    }

    pub(crate) fn read_u32(&mut self, what: &str) -> GraphResult<u32> {
        let bytes = self.read_bytes(4, what)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("4 bytes")))
    }

    pub(crate) fn read_u64(&mut self, what: &str) -> GraphResult<u64> {
        let bytes = self.read_bytes(8, what)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("8 bytes")))
    }

    pub(crate) fn read_count(&mut self, what: &str) -> GraphResult<usize> {
        let count = self.read_u64(what)?;
        let count = usize::try_from(count)
            .map_err(|_| GraphError::CorruptSnapshot(format!("{what} count too large")))?;
        if count > self.remaining() {
            return Err(GraphError::CorruptSnapshot(format!(
                "{what} count {count} exceeds remaining {} byte(s)",
                self.remaining()
            )));
        }
        Ok(count)
    }

    pub(crate) fn read_str(&mut self, what: &str) -> GraphResult<String> {
        let len = self.read_count(what)?;
        let bytes = self.read_bytes(len, what)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| GraphError::CorruptSnapshot(format!("{what} is not valid UTF-8")))
    }

    pub(crate) fn read_id(&mut self) -> GraphResult<GraphId> {
        match self.read_u8("id tag")? {
            0 => Ok(GraphId::Int(self.read_u64("integer id")? as i64)),
            1 => Ok(GraphId::Str(self.read_str("string id")?)),
            tag => Err(GraphError::CorruptSnapshot(format!(
                "unknown graph id tag {tag}"
            ))),
        }
    }

    pub(crate) fn read_value(&mut self) -> GraphResult<Value> {
        match self.read_u8("value tag")? {
            0 => Ok(Value::Null),
            1 => Ok(Value::Int(self.read_u64("int value")? as i64)),
            2 => {
                let bits = self.read_u64("float value")?;
                Ok(Value::Float(f64::from_bits(bits)))
            }
            3 => match self.read_u8("bool value")? {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                other => Err(GraphError::CorruptSnapshot(format!(
                    "invalid bool value {other}"
                ))),
            },
            4 => Ok(Value::Text(self.read_str("text value")?)),
            5 => {
                let len = self.read_count("blob value")?;
                Ok(Value::Blob(self.read_bytes(len, "blob value")?.to_vec()))
            }
            6 => Ok(Value::Date(self.read_u32("date value")? as i32)),
            7 => Ok(Value::Timestamp(self.read_u64("timestamp value")? as i64)),
            8 => {
                let text = self.read_str("jsonb value")?;
                axion_json::parse(&text)
                    .map(Value::Jsonb)
                    .map_err(|e| GraphError::CorruptSnapshot(format!("invalid jsonb value: {e}")))
            }
            9 => {
                let text = self.read_str("timestamptz value")?;
                axion_schema::parse_timestamptz(&text)
                    .map(Value::TimestampTz)
                    .ok_or_else(|| {
                        GraphError::CorruptSnapshot("invalid timestamptz value".to_string())
                    })
            }
            10 => {
                let text = self.read_str("uuid value")?;
                axion_schema::parse_uuid(&text)
                    .map(Value::Uuid)
                    .ok_or_else(|| GraphError::CorruptSnapshot("invalid uuid value".to_string()))
            }
            11 => {
                let text = self.read_str("array value")?;
                axion_schema::parse_array_text(&text)
                    .map(|items| Value::Array(items.into_iter().map(Value::Text).collect()))
                    .ok_or_else(|| GraphError::CorruptSnapshot("invalid array value".to_string()))
            }
            12 => {
                let text = self.read_str("inet value")?;
                axion_schema::parse_inet(&text)
                    .map(Value::Inet)
                    .ok_or_else(|| GraphError::CorruptSnapshot("invalid inet value".to_string()))
            }
            tag => Err(GraphError::CorruptSnapshot(format!(
                "unknown value tag {tag}"
            ))),
        }
    }

    pub(crate) fn read_properties(&mut self) -> GraphResult<BTreeMap<String, Value>> {
        let count = self.read_count("property")?;
        let mut properties = BTreeMap::new();
        for _ in 0..count {
            let key = self.read_str("property key")?;
            let value = self.read_value()?;
            if properties.insert(key.clone(), value).is_some() {
                return Err(GraphError::CorruptSnapshot(format!(
                    "duplicate property key {key:?}"
                )));
            }
        }
        Ok(properties)
    }

    fn read_bool(&mut self, what: &str) -> GraphResult<bool> {
        match self.read_u8(what)? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(GraphError::CorruptSnapshot(format!(
                "invalid {what} boolean {other}"
            ))),
        }
    }

    fn read_label_catalog(
        &mut self,
        edge: bool,
        graph: &mut Graph,
    ) -> GraphResult<()> {
        let what = if edge { "edge label catalog" } else { "node label catalog" };
        let count = self.read_count(what)?;
        for _ in 0..count {
            let label = self.read_str("label name")?;
            let constrained = self.read_bool("label constrained flag")?;
            let field_count = self.read_count("label fields")?;
            let mut fields = BTreeMap::new();
            for _ in 0..field_count {
                let name = self.read_str("label field name")?;
                if name.is_empty() {
                    return Err(GraphError::CorruptSnapshot(
                        "label field name must not be empty".to_string(),
                    ));
                }
                let tag = self.read_u8("label field type")?;
                let ty = crate::types::LabelFieldType::from_tag(tag).ok_or_else(|| {
                    GraphError::CorruptSnapshot(format!("unknown label field type tag {tag}"))
                })?;
                let not_null = self.read_bool("label field not-null flag")?;
                if fields
                    .insert(
                        name.clone(),
                        crate::types::LabelField { ty, not_null },
                    )
                    .is_some()
                {
                    return Err(GraphError::CorruptSnapshot(format!(
                        "duplicate label field {name:?}"
                    )));
                }
            }
            graph.insert_decoded_label(
                edge,
                label,
                crate::types::LabelSchema {
                    constrained,
                    fields,
                },
            )?;
        }
        Ok(())
    }
}

/// Decoded snapshot metadata stored inside v2 snapshots (v1 decodes as
/// unspecified `epoch == 0` / `seq == 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphSnapshotMeta {
    pub version: u8,
    pub seq: u64,
    pub epoch: u64,
    pub payload_crc: u32,
    pub bytes_crc: u32,
}

impl Graph {
    /// Deterministic canonical snapshot encoding: magic + version + payload length +
    /// CRC32C(payload) + payload. Nodes/edges/properties are emitted in ascending id/key order.
    /// Version 2 embeds persistence sequence/epoch metadata plus optional label schemas.
    pub fn encode_snapshot(&self) -> Vec<u8> {
        let payload = encode_payload(self);
        let crc = crc32c(&payload);
        let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
        push_u32(&mut out, SNAPSHOT_MAGIC);
        out.push(SNAPSHOT_VERSION);
        out.extend_from_slice(&[0u8, 0u8, 0u8]);
        push_u64(&mut out, payload.len() as u64);
        push_u32(&mut out, crc);
        out.extend_from_slice(&payload);
        out
    }

    fn decode_payload(graph: &mut Graph, payload: &[u8], version: u8) -> GraphResult<()> {
        let mut reader = Reader::new(payload);
        let (seq, epoch) = if version == SNAPSHOT_VERSION {
            let seq = reader.read_u64("sequence")?;
            let epoch = reader.read_u64("epoch")?;
            (seq, epoch)
        } else {
            (0, 0)
        };
        let node_count = reader.read_count("node")?;
        for _ in 0..node_count {
            let id = reader.read_id()?;
            let label = reader.read_str("node label")?;
            let properties = reader.read_properties()?;
            graph.add_node(id, label, properties).map_err(|err| {
                GraphError::CorruptSnapshot(format!("invalid node in snapshot: {err}"))
            })?;
        }
        let edge_count = reader.read_count("edge")?;
        for _ in 0..edge_count {
            let id = reader.read_id()?;
            let label = reader.read_str("edge label")?;
            let from = reader.read_id()?;
            let to = reader.read_id()?;
            let properties = reader.read_properties()?;
            graph.add_edge(id, label, from, to, properties).map_err(|err| {
                GraphError::CorruptSnapshot(format!("invalid edge in snapshot: {err}"))
            })?;
        }
        if version >= SNAPSHOT_VERSION {
            reader.read_label_catalog(false, &mut *graph)?;
            reader.read_label_catalog(true, &mut *graph)?;
            for node in graph.nodes() {
                if let Some(schema) = graph.node_label_catalog.get(&node.label) {
                    schema
                        .validate_properties("node", &node.label, &node.properties)
                        .map_err(|err| {
                            GraphError::CorruptSnapshot(format!(
                                "inconsistent node label schema in snapshot: {err}"
                            ))
                        })?;
                }
            }
            for edge in graph.edges() {
                if let Some(schema) = graph.edge_label_catalog.get(&edge.label) {
                    schema
                        .validate_properties("edge", &edge.label, &edge.properties)
                        .map_err(|err| {
                            GraphError::CorruptSnapshot(format!(
                                "inconsistent edge label schema in snapshot: {err}"
                            ))
                        })?;
                }
            }
        }
        if reader.remaining() != 0 {
            return Err(GraphError::CorruptSnapshot(format!(
                "trailing payload bytes: {}",
                reader.remaining()
            )));
        }
        graph.persist_seq = seq;
        graph.persist_epoch = epoch;
        graph.journal.clear();
        Ok(())
    }

    /// Strict snapshot decode: rejects bad magic, unknown versions, checksum mismatch,
    /// truncation, trailing bytes, duplicate ids/keys, dangling edges, and invalid values.
    /// Accepts legacy v1 (sequence 0 / epoch unspecified) and current v2 snapshots.
    pub fn decode_snapshot(bytes: &[u8]) -> GraphResult<Self> {
        Self::decode_snapshot_meta(bytes).map(|(graph, _)| graph)
    }

    /// Strict snapshot decode returning the embedded snapshot metadata.
    pub fn decode_snapshot_meta(bytes: &[u8]) -> GraphResult<(Self, GraphSnapshotMeta)> {
        if bytes.len() < HEADER_LEN {
            return Err(GraphError::CorruptSnapshot(format!(
                "snapshot too short: {} byte(s), header needs {HEADER_LEN}",
                bytes.len()
            )));
        }
        let mut header = Reader::new(&bytes[..HEADER_LEN]);
        let magic = header.read_u32("magic")?;
        if magic != SNAPSHOT_MAGIC {
            return Err(GraphError::CorruptSnapshot(format!(
                "bad magic 0x{magic:08x}"
            )));
        }
        let version = header.read_u8("version")?;
        if version != SNAPSHOT_VERSION && version != SNAPSHOT_VERSION_V1 {
            return Err(GraphError::CorruptSnapshot(format!(
                "unsupported snapshot version {version}"
            )));
        }
        let reserved = header.read_bytes(3, "reserved bytes")?;
        if reserved != [0u8, 0u8, 0u8] {
            return Err(GraphError::CorruptSnapshot(
                "non-zero reserved header bytes".to_string(),
            ));
        }
        let payload_len = header.read_u64("payload length")?;
        let payload_len = usize::try_from(payload_len)
            .map_err(|_| GraphError::CorruptSnapshot("payload length too large".to_string()))?;
        let expected_len = HEADER_LEN
            .checked_add(payload_len)
            .ok_or_else(|| GraphError::CorruptSnapshot("payload length overflow".to_string()))?;
        if bytes.len() < expected_len {
            return Err(GraphError::CorruptSnapshot(format!(
                "truncated snapshot: have {} byte(s), need {expected_len}",
                bytes.len()
            )));
        }
        if bytes.len() > expected_len {
            return Err(GraphError::CorruptSnapshot(format!(
                "trailing bytes: {} extra byte(s)",
                bytes.len() - expected_len
            )));
        }
        let stored_crc = header.read_u32("checksum")?;
        let payload = &bytes[HEADER_LEN..];
        let actual_crc = crc32c(payload);
        if stored_crc != actual_crc {
            return Err(GraphError::CorruptSnapshot(format!(
                "checksum mismatch: stored 0x{stored_crc:08x}, computed 0x{actual_crc:08x}"
            )));
        }
        let mut graph = Graph::new();
        graph.persist_epoch = 1;
        Self::decode_payload(&mut graph, payload, version)?;
        if version == SNAPSHOT_VERSION_V1 {
            graph.persist_seq = 0;
            graph.persist_epoch = 0;
        }
        let meta = GraphSnapshotMeta {
            version,
            seq: graph.persist_seq,
            epoch: graph.persist_epoch,
            payload_crc: actual_crc,
            bytes_crc: crc32c(bytes),
        };
        Ok((graph, meta))
    }

    /// Atomically saves a snapshot through the HAL: write `{path}.tmp`, sync, rename.
    pub fn save<E: Environment>(&self, env: &mut E, path: &str) -> GraphResult<()> {
        if path.is_empty() {
            return Err(GraphError::InvalidConfig(
                "snapshot path must not be empty".to_string(),
            ));
        }
        let bytes = self.encode_snapshot();
        let tmp = format!("{path}.tmp");
        let write_result = (|| -> GraphResult<()> {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, &bytes)?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(err) = write_result {
            let _ = env.remove_file(&tmp);
            return Err(err);
        }
        if let Err(err) = env.rename_file(&tmp, path) {
            let _ = env.remove_file(&tmp);
            return Err(err.into());
        }
        Ok(())
    }

    /// Loads and validates a snapshot through the HAL.
    pub fn load<E: Environment>(env: &mut E, path: &str) -> GraphResult<Self> {
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len = usize::try_from(len)
            .map_err(|_| GraphError::CorruptSnapshot("snapshot file too large".to_string()))?;
        let mut bytes = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        Self::decode_snapshot(&bytes)
    }
}
