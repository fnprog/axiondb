//! Versioned table manifests, schema column specs, and immutable index-epoch objects.

use axion_schema::{ColumnType, Value};

use crate::error::LakehouseError;
use crate::segment::SegmentStatsSummary;
use crate::wire::{
    append_crc, put_bytes, put_opt_bytes, put_opt_value, put_str, split_crc, Reader,
};

const MANIFEST_MAGIC: &[u8; 4] = b"AXLM";
const MANIFEST_VERSION: u8 = 2;
const INDEX_MAGIC: &[u8; 4] = b"AXLI";
const INDEX_VERSION: u8 = 1;

/// Column schema stored in a table manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec {
    pub name: String,
    pub col_type: ColumnType,
    pub nullable: bool,
    pub default: Option<Value>,
}

impl ColumnSpec {
    pub fn new(name: impl Into<String>, col_type: ColumnType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            col_type,
            nullable,
            default: None,
        }
    }

    pub fn with_default(mut self, default: Value) -> Self {
        self.default = Some(default);
        self
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        put_str(&mut buf, &self.name);
        buf.push(self.col_type.to_tag());
        buf.push(u8::from(self.nullable));
        put_opt_value(&mut buf, &self.default);
        buf
    }

    pub(crate) fn decode(reader: &mut Reader<'_>) -> Result<Self, LakehouseError> {
        let name = reader.string()?;
        let tag = reader.u8()?;
        let col_type = ColumnType::from_tag(tag)
            .map_err(|e| LakehouseError::Corrupt(format!("invalid column type: {e}")))?;
        let nullable = match reader.u8()? {
            0 => false,
            1 => true,
            other => {
                return Err(LakehouseError::Corrupt(format!(
                    "invalid nullable flag {other}"
                )))
            }
        };
        let default = reader.opt_value()?;
        Ok(Self {
            name,
            col_type,
            nullable,
            default,
        })
    }
}

/// Row operation stored in a data segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationKind {
    Insert,
    Upsert,
    Delete,
}

impl MutationKind {
    pub(crate) fn tag(self) -> u8 {
        match self {
            MutationKind::Insert => 1,
            MutationKind::Upsert => 2,
            MutationKind::Delete => 3,
        }
    }

    pub(crate) fn from_tag(tag: u8) -> Result<Self, LakehouseError> {
        match tag {
            1 => Ok(MutationKind::Insert),
            2 => Ok(MutationKind::Upsert),
            3 => Ok(MutationKind::Delete),
            other => Err(LakehouseError::Corrupt(format!(
                "invalid mutation kind tag {other}"
            ))),
        }
    }
}

/// Reference to one immutable data segment object in a manifest epoch.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentRef {
    pub key: String,
    pub epoch: u64,
    pub row_count: u64,
    pub kind: MutationKind,
    pub min_key: Option<Vec<u8>>,
    pub max_key: Option<Vec<u8>>,
    /// Persisted segment-stats summary (v2 manifests; absent/none for legacy v1).
    pub stats: Option<SegmentStatsSummary>,
}

/// Reference to one immutable index-epoch metadata object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexRef {
    pub key: String,
    pub epoch: u64,
    pub entry_count: u32,
}

/// Immutable table manifest; `parent` links snapshots into a lineage for time travel.
#[derive(Debug, Clone, PartialEq)]
pub struct Manifest {
    pub table: String,
    pub id: u64,
    pub parent: Option<u64>,
    pub primary_key: String,
    pub schema: Vec<ColumnSpec>,
    pub segments: Vec<SegmentRef>,
    pub indexes: Vec<IndexRef>,
}

impl Manifest {
    pub fn primary_key_index(&self) -> Result<usize, LakehouseError> {
        self.schema
            .iter()
            .position(|c| c.name == self.primary_key)
            .ok_or_else(|| {
                LakehouseError::Corrupt(format!(
                    "primary key {} missing from manifest schema",
                    self.primary_key
                ))
            })
    }

    pub fn schema_pairs(&self) -> Vec<(String, ColumnType)> {
        self.schema
            .iter()
            .map(|c| (c.name.clone(), c.col_type))
            .collect()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(MANIFEST_MAGIC);
        buf.push(MANIFEST_VERSION);
        put_str(&mut buf, &self.table);
        buf.extend_from_slice(&self.id.to_le_bytes());
        match self.parent {
            None => buf.push(0),
            Some(parent) => {
                buf.push(1);
                buf.extend_from_slice(&parent.to_le_bytes());
            }
        }
        put_str(&mut buf, &self.primary_key);
        buf.extend_from_slice(&(self.schema.len() as u32).to_le_bytes());
        for col in &self.schema {
            let encoded = col.encode();
            put_bytes(&mut buf, &encoded);
        }
        buf.extend_from_slice(&(self.segments.len() as u32).to_le_bytes());
        for seg in &self.segments {
            put_str(&mut buf, &seg.key);
            buf.extend_from_slice(&seg.epoch.to_le_bytes());
            buf.extend_from_slice(&seg.row_count.to_le_bytes());
            buf.push(seg.kind.tag());
            put_opt_bytes(&mut buf, seg.min_key.as_deref());
            put_opt_bytes(&mut buf, seg.max_key.as_deref());
            match &seg.stats {
                None => buf.push(0),
                Some(stats) => {
                    buf.push(1);
                    put_bytes(&mut buf, &stats.encode());
                }
            }
        }
        buf.extend_from_slice(&(self.indexes.len() as u32).to_le_bytes());
        for idx in &self.indexes {
            put_str(&mut buf, &idx.key);
            buf.extend_from_slice(&idx.epoch.to_le_bytes());
            buf.extend_from_slice(&idx.entry_count.to_le_bytes());
        }
        append_crc(&mut buf);
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, LakehouseError> {
        let body = split_crc(bytes, "manifest")?;
        let mut reader = Reader::new(body);
        if reader.take(4)? != MANIFEST_MAGIC {
            return Err(LakehouseError::Corrupt("bad manifest magic".to_string()));
        }
        let version = reader.u8()?;
        if version != 1 && version != MANIFEST_VERSION {
            return Err(LakehouseError::Corrupt(format!(
                "unsupported manifest version {version}"
            )));
        }
        let table = reader.string()?;
        let id = reader.u64()?;
        let parent = match reader.u8()? {
            0 => None,
            1 => Some(reader.u64()?),
            tag => {
                return Err(LakehouseError::Corrupt(format!(
                    "invalid manifest parent tag {tag}"
                )))
            }
        };
        let primary_key = reader.string()?;
        let schema_count = reader.u32()? as usize;
        let mut schema = Vec::with_capacity(schema_count.min(1024));
        for _ in 0..schema_count {
            let raw = reader.bytes()?;
            let mut col_reader = Reader::new(&raw);
            let col = ColumnSpec::decode(&mut col_reader)?;
            col_reader.finish()?;
            schema.push(col);
        }
        let seg_count = reader.u32()? as usize;
        let mut segments = Vec::with_capacity(seg_count.min(1024));
        for _ in 0..seg_count {
            let key = reader.string()?;
            let epoch = reader.u64()?;
            let row_count = reader.u64()?;
            let kind = MutationKind::from_tag(reader.u8()?)?;
            let min_key = reader.opt_bytes()?;
            let max_key = reader.opt_bytes()?;
            let stats = if version >= 2 {
                match reader.u8()? {
                    0 => None,
                    1 => {
                        let raw = reader.bytes()?;
                        let summary = SegmentStatsSummary::decode(&raw)?;
                        Some(summary)
                    }
                    other => {
                        return Err(LakehouseError::Corrupt(format!(
                            "invalid segment stats flag {other}"
                        )))
                    }
                }
            } else {
                None
            };
            segments.push(SegmentRef {
                key,
                epoch,
                row_count,
                kind,
                min_key,
                max_key,
                stats,
            });
        }
        let idx_count = reader.u32()? as usize;
        let mut indexes = Vec::with_capacity(idx_count.min(1024));
        for _ in 0..idx_count {
            let key = reader.string()?;
            let epoch = reader.u64()?;
            let entry_count = reader.u32()?;
            indexes.push(IndexRef {
                key,
                epoch,
                entry_count,
            });
        }
        for seg in &segments {
            if let Some(stats) = &seg.stats {
                stats.validate_shape(&schema, seg.row_count)?;
            }
        }
        reader.finish()?;
        Ok(Self {
            table,
            id,
            parent,
            primary_key,
            schema,
            segments,
            indexes,
        })
    }
}

/// One immutable index entry describing a segment's primary-key bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    pub segment_key: String,
    pub min_key: Option<Vec<u8>>,
    pub max_key: Option<Vec<u8>>,
}

/// Immutable index-epoch metadata object (zone-map key bounds per data segment).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexFile {
    pub table: String,
    pub epoch: u64,
    pub entries: Vec<IndexEntry>,
}

impl IndexFile {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(INDEX_MAGIC);
        buf.push(INDEX_VERSION);
        put_str(&mut buf, &self.table);
        buf.extend_from_slice(&self.epoch.to_le_bytes());
        buf.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for entry in &self.entries {
            put_str(&mut buf, &entry.segment_key);
            put_opt_bytes(&mut buf, entry.min_key.as_deref());
            put_opt_bytes(&mut buf, entry.max_key.as_deref());
        }
        append_crc(&mut buf);
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, LakehouseError> {
        let body = split_crc(bytes, "index")?;
        let mut reader = Reader::new(body);
        if reader.take(4)? != INDEX_MAGIC {
            return Err(LakehouseError::Corrupt("bad index magic".to_string()));
        }
        let version = reader.u8()?;
        if version != INDEX_VERSION {
            return Err(LakehouseError::Corrupt(format!(
                "unsupported index version {version}"
            )));
        }
        let table = reader.string()?;
        let epoch = reader.u64()?;
        let count = reader.u32()? as usize;
        let mut entries = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            let segment_key = reader.string()?;
            let min_key = reader.opt_bytes()?;
            let max_key = reader.opt_bytes()?;
            entries.push(IndexEntry {
                segment_key,
                min_key,
                max_key,
            });
        }
        reader.finish()?;
        Ok(Self {
            table,
            epoch,
            entries,
        })
    }
}
