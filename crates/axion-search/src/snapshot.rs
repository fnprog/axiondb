//! Checksummed binary snapshot codec and HAL-backed persistence for `SearchIndex`.

use std::collections::BTreeMap;

use axion_hal::{crc32c, Environment, IoError, StorageFile};
use axion_schema::Value;

use crate::graph::{HnswConfig, Quantization};
use crate::index::SearchIndex;
use crate::types::{
    Bm25Params, DistanceMetric, Document, IvfConfig, Result, SearchError, SearchIndexConfig,
};

pub const SNAPSHOT_MAGIC: u32 = 0x4158_5352; // "AXSR"
pub const SNAPSHOT_VERSION: u8 = 2;
pub const SNAPSHOT_VERSION_V1: u8 = 1;

fn push_str(buf: &mut Vec<u8>, text: &str) {
    buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
    buf.extend_from_slice(text.as_bytes());
}

fn push_value(buf: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => buf.push(0),
        Value::Int(v) => {
            buf.push(1);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Float(v) => {
            buf.push(2);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Bool(v) => {
            buf.push(3);
            buf.push(u8::from(*v));
        }
        Value::Text(s) => {
            buf.push(4);
            push_str(buf, s);
        }
        Value::Blob(bytes) => {
            buf.push(5);
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        Value::Date(days) => {
            buf.push(6);
            buf.extend_from_slice(&days.to_le_bytes());
        }
        Value::Timestamp(micros) => {
            buf.push(7);
            buf.extend_from_slice(&micros.to_le_bytes());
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

fn encode_body(index: &SearchIndex) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&SNAPSHOT_MAGIC.to_le_bytes());
    buf.push(SNAPSHOT_VERSION);
    let config = index.config();
    buf.push(config.metric.tag());
    buf.extend_from_slice(&config.bm25.k1.to_le_bytes());
    buf.extend_from_slice(&config.bm25.b.to_le_bytes());
    match config.ivf.clusters {
        None => {
            buf.push(0);
            buf.extend_from_slice(&0u64.to_le_bytes());
        }
        Some(k) => {
            buf.push(1);
            buf.extend_from_slice(&(k as u64).to_le_bytes());
        }
    }
    buf.extend_from_slice(&(config.ivf.nprobe as u64).to_le_bytes());
    match config.ivf.rerank {
        None => {
            buf.push(0);
            buf.extend_from_slice(&0u64.to_le_bytes());
        }
        Some(rerank) => {
            buf.push(1);
            buf.extend_from_slice(&(rerank as u64).to_le_bytes());
        }
    }
    match index.hnsw_config() {
        None => buf.push(0),
        Some(hnsw) => {
            buf.push(1);
            buf.extend_from_slice(&(hnsw.m as u64).to_le_bytes());
            buf.extend_from_slice(&(hnsw.ef_construction as u64).to_le_bytes());
            buf.extend_from_slice(&(hnsw.ef_search as u64).to_le_bytes());
            buf.push(hnsw.quantization.tag());
        }
    }
    buf.extend_from_slice(&(index.len() as u64).to_le_bytes());
    for (id, doc) in index.documents() {
        push_str(&mut buf, id);
        match &doc.text {
            None => buf.push(0),
            Some(text) => {
                buf.push(1);
                push_str(&mut buf, text);
            }
        }
        match &doc.vector {
            None => buf.push(0),
            Some(vector) => {
                buf.push(1);
                buf.extend_from_slice(&(vector.len() as u32).to_le_bytes());
                for v in vector {
                    buf.extend_from_slice(&v.to_le_bytes());
                }
            }
        }
        buf.extend_from_slice(&(doc.attributes.len() as u32).to_le_bytes());
        for (key, value) in &doc.attributes {
            push_str(&mut buf, key);
            push_value(&mut buf, value);
        }
    }
    buf
}

pub fn encode_snapshot(index: &SearchIndex) -> Vec<u8> {
    let mut body = encode_body(index);
    let crc = crc32c(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    body
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| SearchError::CorruptSnapshot("length overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(SearchError::CorruptSnapshot(
                "unexpected end of snapshot".to_string(),
            ));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.read_exact(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.read_exact(8)?.try_into().unwrap()))
    }

    fn read_f64(&mut self) -> Result<f64> {
        Ok(f64::from_le_bytes(self.read_exact(8)?.try_into().unwrap()))
    }

    fn read_string(&mut self) -> Result<String> {
        let len = self.read_u32()? as usize;
        let bytes = self.read_exact(len)?;
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| SearchError::CorruptSnapshot("invalid UTF-8 string".to_string()))
    }

    fn read_value(&mut self) -> Result<Value> {
        match self.read_u8()? {
            0 => Ok(Value::Null),
            1 => Ok(Value::Int(i64::from_le_bytes(
                self.read_exact(8)?.try_into().unwrap(),
            ))),
            2 => Ok(Value::Float(self.read_f64()?)),
            3 => Ok(Value::Bool(self.read_u8()? != 0)),
            4 => Ok(Value::Text(self.read_string()?)),
            5 => {
                let len = self.read_u32()? as usize;
                Ok(Value::Blob(self.read_exact(len)?.to_vec()))
            }
            6 => Ok(Value::Date(i32::from_le_bytes(
                self.read_exact(4)?.try_into().unwrap(),
            ))),
            7 => Ok(Value::Timestamp(i64::from_le_bytes(
                self.read_exact(8)?.try_into().unwrap(),
            ))),
            8 => {
                let text = self.read_string()?;
                axion_json::parse(&text)
                    .map(Value::Jsonb)
                    .map_err(|e| SearchError::CorruptSnapshot(format!("invalid jsonb value: {e}")))
            }
            9 => {
                let text = self.read_string()?;
                axion_schema::parse_timestamptz(&text)
                    .map(Value::TimestampTz)
                    .ok_or_else(|| SearchError::CorruptSnapshot("invalid timestamptz value".to_string()))
            }
            10 => {
                let text = self.read_string()?;
                axion_schema::parse_uuid(&text)
                    .map(Value::Uuid)
                    .ok_or_else(|| SearchError::CorruptSnapshot("invalid uuid value".to_string()))
            }
            11 => {
                let text = self.read_string()?;
                axion_schema::parse_array_text(&text)
                    .map(|items| Value::Array(items.into_iter().map(Value::Text).collect()))
                    .ok_or_else(|| SearchError::CorruptSnapshot("invalid array value".to_string()))
            }
            12 => {
                let text = self.read_string()?;
                axion_schema::parse_inet(&text)
                    .map(Value::Inet)
                    .ok_or_else(|| SearchError::CorruptSnapshot("invalid inet value".to_string()))
            }
            tag => Err(SearchError::CorruptSnapshot(format!(
                "unknown value tag {tag}"
            ))),
        }
    }
}

pub fn decode_snapshot(bytes: &[u8]) -> Result<SearchIndex> {
    if bytes.len() < 4 {
        return Err(SearchError::CorruptSnapshot(
            "snapshot too short for checksum".to_string(),
        ));
    }
    let body = &bytes[..bytes.len() - 4];
    let stored_crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
    if crc32c(body) != stored_crc {
        return Err(SearchError::CorruptSnapshot(
            "snapshot CRC32C mismatch".to_string(),
        ));
    }
    let mut r = Reader::new(body);
    let magic = r.read_u32()?;
    if magic != SNAPSHOT_MAGIC {
        return Err(SearchError::CorruptSnapshot("invalid magic".to_string()));
    }
    let version = r.read_u8()?;
    if version != SNAPSHOT_VERSION_V1 && version != SNAPSHOT_VERSION {
        return Err(SearchError::CorruptSnapshot(format!(
            "unsupported snapshot version {version}"
        )));
    }
    let metric = DistanceMetric::from_tag(r.read_u8()?)?;
    let k1 = r.read_f64()?;
    let b = r.read_f64()?;
    let clusters = match r.read_u8()? {
        0 => {
            let _ = r.read_u64()?;
            None
        }
        1 => Some(r.read_u64()? as usize),
        tag => {
            return Err(SearchError::CorruptSnapshot(format!(
                "invalid clusters option tag {tag}"
            )))
        }
    };
    let nprobe = r.read_u64()? as usize;
    let rerank = match r.read_u8()? {
        0 => {
            let _ = r.read_u64()?;
            None
        }
        1 => Some(r.read_u64()? as usize),
        tag => {
            return Err(SearchError::CorruptSnapshot(format!(
                "invalid rerank option tag {tag}"
            )))
        }
    };
    let config = SearchIndexConfig {
        metric,
        bm25: Bm25Params { k1, b },
        ivf: IvfConfig {
            clusters,
            nprobe,
            rerank,
        },
    };
    let hnsw = if version >= SNAPSHOT_VERSION {
        match r.read_u8()? {
            0 => None,
            1 => {
                let m = r.read_u64()? as usize;
                let ef_construction = r.read_u64()? as usize;
                let ef_search = r.read_u64()? as usize;
                let quantization = match Quantization::from_tag(r.read_u8()?) {
                    Ok(q) => q,
                    Err(_) => {
                        return Err(SearchError::CorruptSnapshot(
                            "invalid HNSW quantization tag".to_string(),
                        ))
                    }
                };
                Some(HnswConfig {
                    m,
                    ef_construction,
                    ef_search,
                    quantization,
                })
            }
            tag => {
                return Err(SearchError::CorruptSnapshot(format!(
                    "invalid HNSW option tag {tag}"
                )))
            }
        }
    } else {
        None
    };
    let doc_count = r.read_u64()? as usize;
    let mut index = match hnsw {
        Some(hnsw) => SearchIndex::with_hnsw(config, hnsw)?,
        None => SearchIndex::new(config)?,
    };
    for _ in 0..doc_count {
        let id = r.read_string()?;
        let text = match r.read_u8()? {
            0 => None,
            1 => Some(r.read_string()?),
            tag => {
                return Err(SearchError::CorruptSnapshot(format!(
                    "invalid text option tag {tag}"
                )))
            }
        };
        let vector = match r.read_u8()? {
            0 => None,
            1 => {
                let dims = r.read_u32()? as usize;
                let mut values = Vec::with_capacity(dims);
                for _ in 0..dims {
                    values.push(f32::from_le_bytes(r.read_exact(4)?.try_into().unwrap()));
                }
                Some(values)
            }
            tag => {
                return Err(SearchError::CorruptSnapshot(format!(
                    "invalid vector option tag {tag}"
                )))
            }
        };
        let attr_count = r.read_u32()? as usize;
        let mut attributes = BTreeMap::new();
        for _ in 0..attr_count {
            let key = r.read_string()?;
            let value = r.read_value()?;
            attributes.insert(key, value);
        }
        index.upsert(Document {
            id,
            text,
            vector,
            attributes,
        })?;
    }
    if r.pos != body.len() {
        return Err(SearchError::CorruptSnapshot(
            "trailing bytes in snapshot".to_string(),
        ));
    }
    index.rebuild()?;
    Ok(index)
}

impl SearchIndex {
    pub fn encode_snapshot(&self) -> Vec<u8> {
        encode_snapshot(self)
    }

    pub fn decode_snapshot(bytes: &[u8]) -> Result<Self> {
        decode_snapshot(bytes)
    }

    pub fn save<E: Environment>(&self, env: &mut E, path: &str) -> Result<()> {
        let bytes = self.encode_snapshot();
        let tmp = format!("{path}.tmp");
        {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, &bytes)?;
            file.sync_all()?;
        }
        env.rename_file(&tmp, path)?;
        Ok(())
    }

    pub fn load<E: Environment>(env: &mut E, path: &str) -> Result<Self> {
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len = usize::try_from(len)
            .map_err(|_| SearchError::Io(IoError::InvalidInput("snapshot too large".to_string())))?;
        let mut bytes = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        Self::decode_snapshot(&bytes)
    }
}
