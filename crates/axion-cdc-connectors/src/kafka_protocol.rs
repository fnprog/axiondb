//! Minimal deterministic Kafka wire protocol codec (non-flexible versions).
//!
//! Supported API keys and versions:
//! - ApiVersions v0 (key 18)
//! - Metadata v0 (key 3)
//! - ListOffsets v0 (key 2)
//! - Produce v3 (key 0), with record batch magic 2 (CRC32C, varints)
//! - Fetch v4 (key 1), returning record batch sets
//!
//! All fixed-width integers are big-endian. Request headers are v1 (no tagged fields), response
//! headers are v0 (correlation id only). Records use the v2 RecordBatch layout.

use std::io::{Read, Write};

use crate::error::ConnectorError;

pub const MAX_KAFKA_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_ARRAY_LEN: usize = 100_000;

pub const API_PRODUCE: i16 = 0;
pub const API_FETCH: i16 = 1;
pub const API_LIST_OFFSETS: i16 = 2;
pub const API_METADATA: i16 = 3;
pub const API_API_VERSIONS: i16 = 18;
pub const API_SASL_HANDSHAKE: i16 = 17;
pub const API_SASL_AUTHENTICATE: i16 = 36;

pub const ERROR_NONE: i16 = 0;
pub const ERROR_OFFSET_OUT_OF_RANGE: i16 = 1;
pub const ERROR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const ERROR_LEADER_NOT_AVAILABLE: i16 = 5;
pub const ERROR_NOT_LEADER_OR_FOLLOWER: i16 = 6;
pub const ERROR_REQUEST_TIMED_OUT: i16 = 7;
pub const ERROR_NETWORK_EXCEPTION: i16 = 13;
pub const ERROR_NOT_ENOUGH_REPLICAS: i16 = 19;
pub const ERROR_NOT_ENOUGH_REPLICAS_AFTER_APPEND: i16 = 20;

pub fn error_name(code: i16) -> &'static str {
    match code {
        ERROR_NONE => "NONE",
        ERROR_OFFSET_OUT_OF_RANGE => "OFFSET_OUT_OF_RANGE",
        ERROR_UNKNOWN_TOPIC_OR_PARTITION => "UNKNOWN_TOPIC_OR_PARTITION",
        ERROR_LEADER_NOT_AVAILABLE => "LEADER_NOT_AVAILABLE",
        ERROR_NOT_LEADER_OR_FOLLOWER => "NOT_LEADER_OR_FOLLOWER",
        ERROR_REQUEST_TIMED_OUT => "REQUEST_TIMED_OUT",
        ERROR_NETWORK_EXCEPTION => "NETWORK_EXCEPTION",
        ERROR_NOT_ENOUGH_REPLICAS => "NOT_ENOUGH_REPLICAS",
        ERROR_NOT_ENOUGH_REPLICAS_AFTER_APPEND => "NOT_ENOUGH_REPLICAS_AFTER_APPEND",
        _ => "UNKNOWN",
    }
}

pub fn broker_error(code: i16, context: &str) -> ConnectorError {
    ConnectorError::Broker {
        code,
        message: format!("{context}: {} ({code})", error_name(code)),
    }
}

pub fn is_retriable_error_code(code: i16) -> bool {
    matches!(
        code,
        ERROR_UNKNOWN_TOPIC_OR_PARTITION
            | ERROR_LEADER_NOT_AVAILABLE
            | ERROR_NOT_LEADER_OR_FOLLOWER
            | ERROR_REQUEST_TIMED_OUT
            | ERROR_NETWORK_EXCEPTION
            | ERROR_NOT_ENOUGH_REPLICAS
            | ERROR_NOT_ENOUGH_REPLICAS_AFTER_APPEND
    )
}

fn protocol_err(message: impl Into<String>) -> ConnectorError {
    ConnectorError::Protocol(message.into())
}

/// Big-endian Kafka request encoder.
#[derive(Debug, Default, Clone)]
pub struct Encoder {
    buf: Vec<u8>,
}

impl Encoder {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    pub fn put_i8(&mut self, v: i8) {
        self.buf.push(v as u8);
    }

    pub fn put_bool(&mut self, v: bool) {
        self.buf.push(u8::from(v));
    }

    pub fn put_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn put_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn put_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn put_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn put_string(&mut self, s: &str) {
        self.put_i16(s.len() as i16);
        self.put_raw(s.as_bytes());
    }

    pub fn put_nullable_string(&mut self, s: Option<&str>) {
        match s {
            Some(s) => self.put_string(s),
            None => self.put_i16(-1),
        }
    }

    pub fn put_bytes(&mut self, bytes: &[u8]) {
        self.put_i32(bytes.len() as i32);
        self.put_raw(bytes);
    }

    pub fn put_nullable_bytes(&mut self, bytes: Option<&[u8]>) {
        match bytes {
            Some(bytes) => self.put_bytes(bytes),
            None => self.put_i32(-1),
        }
    }

    pub fn put_varint(&mut self, value: i32) {
        let mut v = ((value << 1) ^ (value >> 31)) as u32;
        loop {
            if v & !0x7F == 0 {
                self.buf.push(v as u8);
                break;
            }
            self.buf.push(((v & 0x7F) | 0x80) as u8);
            v >>= 7;
        }
    }

    pub fn put_varlong(&mut self, value: i64) {
        let mut v = ((value << 1) ^ (value >> 63)) as u64;
        loop {
            if v & !0x7F == 0 {
                self.buf.push(v as u8);
                break;
            }
            self.buf.push(((v & 0x7F) | 0x80) as u8);
            v >>= 7;
        }
    }
}

/// Big-endian Kafka decoder with bounds checks on every read.
#[derive(Debug, Clone)]
pub struct Decoder<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    pub fn take(&mut self, n: usize) -> Result<&'a [u8], ConnectorError> {
        if self.remaining() < n {
            return Err(protocol_err("truncated Kafka protocol message"));
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }

    pub fn i8(&mut self) -> Result<i8, ConnectorError> {
        Ok(self.take(1)?[0] as i8)
    }

    pub fn u8(&mut self) -> Result<u8, ConnectorError> {
        Ok(self.take(1)?[0])
    }

    pub fn bool(&mut self) -> Result<bool, ConnectorError> {
        Ok(self.u8()? != 0)
    }

    pub fn i16(&mut self) -> Result<i16, ConnectorError> {
        let b = self.take(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    pub fn i32(&mut self) -> Result<i32, ConnectorError> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn i64(&mut self) -> Result<i64, ConnectorError> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    pub fn string(&mut self) -> Result<String, ConnectorError> {
        let len = self.i16()?;
        if len < 0 {
            return Err(protocol_err("unexpected null Kafka string"));
        }
        let bytes = self.take(len as usize)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| protocol_err("Kafka string is not UTF-8"))
    }

    pub fn nullable_string(&mut self) -> Result<Option<String>, ConnectorError> {
        let len = self.i16()?;
        if len < 0 {
            return Ok(None);
        }
        let bytes = self.take(len as usize)?;
        Ok(Some(
            String::from_utf8(bytes.to_vec())
                .map_err(|_| protocol_err("Kafka string is not UTF-8"))?,
        ))
    }

    pub fn bytes(&mut self) -> Result<Vec<u8>, ConnectorError> {
        let len = self.i32()?;
        if len < 0 {
            return Err(protocol_err("unexpected null Kafka bytes"));
        }
        Ok(self.take(len as usize)?.to_vec())
    }

    pub fn nullable_bytes(&mut self) -> Result<Option<Vec<u8>>, ConnectorError> {
        let len = self.i32()?;
        if len < 0 {
            return Ok(None);
        }
        Ok(Some(self.take(len as usize)?.to_vec()))
    }

    pub fn array_len(&mut self) -> Result<usize, ConnectorError> {
        let n = self.i32()?;
        if n < 0 || n as usize > MAX_ARRAY_LEN {
            return Err(protocol_err(format!("invalid Kafka array length {n}")));
        }
        Ok(n as usize)
    }

    pub fn nullable_array_len(&mut self) -> Result<Option<usize>, ConnectorError> {
        let n = self.i32()?;
        if n < 0 {
            return Ok(None);
        }
        if n as usize > MAX_ARRAY_LEN {
            return Err(protocol_err(format!("invalid Kafka array length {n}")));
        }
        Ok(Some(n as usize))
    }

    pub fn varint(&mut self) -> Result<i32, ConnectorError> {
        let mut raw: u32 = 0;
        let mut shift = 0u32;
        loop {
            if shift >= 35 {
                return Err(protocol_err("Kafka varint is too long"));
            }
            let b = self.u8()?;
            raw |= ((b & 0x7F) as u32) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        Ok(((raw >> 1) as i32) ^ -((raw & 1) as i32))
    }

    pub fn varlong(&mut self) -> Result<i64, ConnectorError> {
        let mut raw: u64 = 0;
        let mut shift = 0u32;
        loop {
            if shift >= 70 {
                return Err(protocol_err("Kafka varlong is too long"));
            }
            let b = self.u8()?;
            raw |= ((b & 0x7F) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        Ok(((raw >> 1) as i64) ^ -((raw & 1) as i64))
    }

    pub fn finish(&self) -> Result<(), ConnectorError> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(protocol_err(format!(
                "trailing {} bytes in Kafka frame",
                self.remaining()
            )))
        }
    }
}

/// Castagnoli CRC32C used by Kafka record batch v2.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

/// Writes a length-prefixed Kafka frame.
pub fn write_frame<W: Write + ?Sized>(out: &mut W, payload: &[u8]) -> Result<(), ConnectorError> {
    write_frame_limited(out, payload, MAX_KAFKA_FRAME_BYTES)
}

/// Writes a length-prefixed Kafka frame with an explicit maximum payload size.
pub fn write_frame_limited<W: Write + ?Sized>(
    out: &mut W,
    payload: &[u8],
    max_frame_bytes: usize,
) -> Result<(), ConnectorError> {
    if max_frame_bytes == 0
        || payload.len() > max_frame_bytes
        || payload.len() > MAX_KAFKA_FRAME_BYTES
    {
        return Err(protocol_err(format!(
            "Kafka frame size {} exceeds limit {}",
            payload.len(),
            max_frame_bytes.min(MAX_KAFKA_FRAME_BYTES)
        )));
    }
    out.write_all(&(payload.len() as i32).to_be_bytes())?;
    out.write_all(payload)?;
    out.flush()?;
    Ok(())
}

/// Reads one length-prefixed Kafka frame. Returns `None` on a clean EOF at a frame boundary.
pub fn read_frame<R: Read + ?Sized>(input: &mut R) -> Result<Option<Vec<u8>>, ConnectorError> {
    read_frame_limited(input, MAX_KAFKA_FRAME_BYTES)
}

/// Reads one length-prefixed Kafka frame enforcing an explicit maximum payload size.
pub fn read_frame_limited<R: Read + ?Sized>(
    input: &mut R,
    max_frame_bytes: usize,
) -> Result<Option<Vec<u8>>, ConnectorError> {
    let mut len_buf = [0u8; 4];
    let mut read = 0usize;
    while read < 4 {
        match input.read(&mut len_buf[read..]) {
            Ok(0) if read == 0 => return Ok(None),
            Ok(0) => return Err(ConnectorError::Io("truncated Kafka frame length".into())),
            Ok(n) => read += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        }
    }
    let len = i32::from_be_bytes(len_buf);
    let limit = max_frame_bytes.min(MAX_KAFKA_FRAME_BYTES);
    if len <= 0 || len as usize > limit {
        return Err(protocol_err(format!(
            "invalid Kafka frame length {len} (limit {limit})"
        )));
    }
    let mut payload = vec![0u8; len as usize];
    input.read_exact(&mut payload)?;
    Ok(Some(payload))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFrame {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: String,
    pub body: Vec<u8>,
}

pub fn encode_request(
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    body: &[u8],
) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i16(api_key);
    enc.put_i16(api_version);
    enc.put_i32(correlation_id);
    enc.put_string(client_id);
    enc.put_raw(body);
    enc.into_vec()
}

pub fn decode_request(payload: &[u8]) -> Result<RequestFrame, ConnectorError> {
    let mut dec = Decoder::new(payload);
    let api_key = dec.i16()?;
    let api_version = dec.i16()?;
    let correlation_id = dec.i32()?;
    let client_id = dec.nullable_string()?.unwrap_or_default();
    let consumed = payload.len() - dec.remaining();
    Ok(RequestFrame {
        api_key,
        api_version,
        correlation_id,
        client_id,
        body: payload[consumed..].to_vec(),
    })
}

pub fn encode_response(correlation_id: i32, body: &[u8]) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i32(correlation_id);
    enc.put_raw(body);
    enc.into_vec()
}

pub fn decode_response(payload: &[u8]) -> Result<(i32, Vec<u8>), ConnectorError> {
    let mut dec = Decoder::new(payload);
    let correlation_id = dec.i32()?;
    let consumed = payload.len() - dec.remaining();
    Ok((correlation_id, payload[consumed..].to_vec()))
}

pub fn encode_sasl_handshake_request_body(mechanism: &str) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_string(mechanism);
    enc.into_vec()
}

pub fn decode_sasl_handshake_response(body: &[u8]) -> Result<Vec<String>, ConnectorError> {
    let mut dec = Decoder::new(body);
    let error_code = dec.i16()?;
    let n = dec.array_len()?;
    let mut mechanisms = Vec::with_capacity(n);
    for _ in 0..n {
        mechanisms.push(dec.string()?);
    }
    dec.finish()?;
    if error_code != 0 {
        return Err(broker_error(error_code, "SaslHandshake"));
    }
    Ok(mechanisms)
}

pub fn encode_sasl_handshake_response(error_code: i16, mechanisms: &[&str]) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i16(error_code);
    enc.put_i32(mechanisms.len() as i32);
    for mechanism in mechanisms {
        enc.put_string(mechanism);
    }
    enc.into_vec()
}

pub fn encode_sasl_authenticate_request_body(auth_bytes: &[u8]) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_bytes(auth_bytes);
    enc.into_vec()
}

pub fn decode_sasl_authenticate_request_body(body: &[u8]) -> Result<Vec<u8>, ConnectorError> {
    let mut dec = Decoder::new(body);
    let auth_bytes = dec.bytes()?;
    dec.finish()?;
    Ok(auth_bytes)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslAuthenticateResponse {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub auth_bytes: Vec<u8>,
}

pub fn encode_sasl_authenticate_response(
    error_code: i16,
    error_message: Option<&str>,
    auth_bytes: &[u8],
) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i16(error_code);
    enc.put_nullable_string(error_message);
    enc.put_bytes(auth_bytes);
    enc.into_vec()
}

pub fn decode_sasl_authenticate_response(
    body: &[u8],
) -> Result<SaslAuthenticateResponse, ConnectorError> {
    let mut dec = Decoder::new(body);
    let error_code = dec.i16()?;
    let error_message = dec.nullable_string()?;
    let auth_bytes = dec.bytes()?;
    dec.finish()?;
    Ok(SaslAuthenticateResponse {
        error_code,
        error_message,
        auth_bytes,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiVersionRange {
    pub api_key: i16,
    pub min_version: i16,
    pub max_version: i16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiVersionsResponse {
    pub error_code: i16,
    pub versions: Vec<ApiVersionRange>,
}

pub fn encode_api_versions_request_body() -> Vec<u8> {
    Vec::new()
}

pub fn encode_api_versions_response(response: &ApiVersionsResponse) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i16(response.error_code);
    enc.put_i32(response.versions.len() as i32);
    for v in &response.versions {
        enc.put_i16(v.api_key);
        enc.put_i16(v.min_version);
        enc.put_i16(v.max_version);
    }
    enc.into_vec()
}

pub fn decode_api_versions_response(body: &[u8]) -> Result<ApiVersionsResponse, ConnectorError> {
    let mut dec = Decoder::new(body);
    let error_code = dec.i16()?;
    if error_code != 0 {
        return Err(broker_error(error_code, "ApiVersions"));
    }
    let n = dec.array_len()?;
    let mut versions = Vec::with_capacity(n);
    for _ in 0..n {
        versions.push(ApiVersionRange {
            api_key: dec.i16()?,
            min_version: dec.i16()?,
            max_version: dec.i16()?,
        });
    }
    dec.finish()?;
    Ok(ApiVersionsResponse {
        error_code,
        versions,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Broker {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMetadata {
    pub error_code: i16,
    pub partition: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMetadata {
    pub error_code: i16,
    pub topic: String,
    pub partitions: Vec<PartitionMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataResponse {
    pub brokers: Vec<Broker>,
    pub topics: Vec<TopicMetadata>,
}

pub fn encode_metadata_request_body(topics: Option<&[String]>) -> Vec<u8> {
    let mut enc = Encoder::new();
    match topics {
        Some(topics) => {
            enc.put_i32(topics.len() as i32);
            for topic in topics {
                enc.put_string(topic);
            }
        }
        None => enc.put_i32(0),
    }
    enc.into_vec()
}

pub fn decode_metadata_request_body(body: &[u8]) -> Result<Vec<String>, ConnectorError> {
    let mut dec = Decoder::new(body);
    let n = dec.array_len()?;
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        topics.push(dec.string()?);
    }
    dec.finish()?;
    Ok(topics)
}

pub fn encode_metadata_response(response: &MetadataResponse) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i32(response.brokers.len() as i32);
    for broker in &response.brokers {
        enc.put_i32(broker.node_id);
        enc.put_string(&broker.host);
        enc.put_i32(broker.port);
    }
    enc.put_i32(response.topics.len() as i32);
    for topic in &response.topics {
        enc.put_i16(topic.error_code);
        enc.put_string(&topic.topic);
        enc.put_i32(topic.partitions.len() as i32);
        for p in &topic.partitions {
            enc.put_i16(p.error_code);
            enc.put_i32(p.partition);
            enc.put_i32(p.leader);
            enc.put_i32(p.replicas.len() as i32);
            for &r in &p.replicas {
                enc.put_i32(r);
            }
            enc.put_i32(p.isr.len() as i32);
            for &r in &p.isr {
                enc.put_i32(r);
            }
        }
    }
    enc.into_vec()
}

pub fn decode_metadata_response(body: &[u8]) -> Result<MetadataResponse, ConnectorError> {
    let mut dec = Decoder::new(body);
    let nbrokers = dec.array_len()?;
    let mut brokers = Vec::with_capacity(nbrokers);
    for _ in 0..nbrokers {
        brokers.push(Broker {
            node_id: dec.i32()?,
            host: dec.string()?,
            port: dec.i32()?,
        });
    }
    let ntopics = dec.array_len()?;
    let mut topics = Vec::with_capacity(ntopics);
    for _ in 0..ntopics {
        let error_code = dec.i16()?;
        let topic = dec.string()?;
        let npart = dec.array_len()?;
        let mut partitions = Vec::with_capacity(npart);
        for _ in 0..npart {
            let perr = dec.i16()?;
            let partition = dec.i32()?;
            let leader = dec.i32()?;
            let nrep = dec.array_len()?;
            let mut replicas = Vec::with_capacity(nrep);
            for _ in 0..nrep {
                replicas.push(dec.i32()?);
            }
            let nisr = dec.array_len()?;
            let mut isr = Vec::with_capacity(nisr);
            for _ in 0..nisr {
                isr.push(dec.i32()?);
            }
            partitions.push(PartitionMetadata {
                error_code: perr,
                partition,
                leader,
                replicas,
                isr,
            });
        }
        topics.push(TopicMetadata {
            error_code,
            topic,
            partitions,
        });
    }
    dec.finish()?;
    Ok(MetadataResponse { brokers, topics })
}

pub fn encode_list_offsets_request_body(topic: &str, partition: i32, timestamp: i64) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i32(-1); // replica_id
    enc.put_i32(1);
    enc.put_string(topic);
    enc.put_i32(1);
    enc.put_i32(partition);
    enc.put_i64(timestamp);
    enc.put_i32(1); // max_num_offsets
    enc.into_vec()
}

pub fn decode_list_offsets_request_body(body: &[u8]) -> Result<(String, i32, i64), ConnectorError> {
    let mut dec = Decoder::new(body);
    let _replica = dec.i32()?;
    if dec.array_len()? != 1 {
        return Err(protocol_err("expected one topic in ListOffsets request"));
    }
    let topic = dec.string()?;
    if dec.array_len()? != 1 {
        return Err(protocol_err(
            "expected one partition in ListOffsets request",
        ));
    }
    let partition = dec.i32()?;
    let timestamp = dec.i64()?;
    let _max_num_offsets = dec.i32()?;
    dec.finish()?;
    Ok((topic, partition, timestamp))
}

pub fn encode_list_offsets_response(
    topic: &str,
    partition: i32,
    error_code: i16,
    offsets: &[i64],
) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i32(1);
    enc.put_string(topic);
    enc.put_i32(1);
    enc.put_i32(partition);
    enc.put_i16(error_code);
    enc.put_i32(offsets.len() as i32);
    for &offset in offsets {
        enc.put_i64(offset);
    }
    enc.into_vec()
}

pub fn decode_list_offsets_response(
    body: &[u8],
    topic: &str,
    partition: i32,
) -> Result<i64, ConnectorError> {
    let mut dec = Decoder::new(body);
    let ntopics = dec.array_len()?;
    for _ in 0..ntopics {
        let t = dec.string()?;
        let npart = dec.array_len()?;
        for _ in 0..npart {
            let p = dec.i32()?;
            let error_code = dec.i16()?;
            let noff = dec.array_len()?;
            let mut offsets = Vec::with_capacity(noff);
            for _ in 0..noff {
                offsets.push(dec.i64()?);
            }
            if t == topic && p == partition {
                if error_code != 0 {
                    return Err(broker_error(error_code, "ListOffsets"));
                }
                return offsets
                    .first()
                    .copied()
                    .ok_or_else(|| protocol_err("ListOffsets returned no offsets"));
            }
        }
    }
    Err(protocol_err(format!(
        "ListOffsets response missing {topic}[{partition}]"
    )))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRequest {
    pub acks: i16,
    pub timeout_ms: i32,
    pub topic: String,
    pub partition: i32,
    pub records: Vec<u8>,
}

pub fn encode_produce_request_body(request: &ProduceRequest) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_nullable_string(None); // transactional_id (v3)
    enc.put_i16(request.acks);
    enc.put_i32(request.timeout_ms);
    enc.put_i32(1);
    enc.put_string(&request.topic);
    enc.put_i32(1);
    enc.put_i32(request.partition);
    enc.put_bytes(&request.records);
    enc.into_vec()
}

pub fn decode_produce_request_body(body: &[u8]) -> Result<ProduceRequest, ConnectorError> {
    let mut dec = Decoder::new(body);
    let _txn = dec.nullable_string()?;
    let acks = dec.i16()?;
    let timeout_ms = dec.i32()?;
    if dec.array_len()? != 1 {
        return Err(protocol_err("expected one topic in Produce request"));
    }
    let topic = dec.string()?;
    if dec.array_len()? != 1 {
        return Err(protocol_err("expected one partition in Produce request"));
    }
    let partition = dec.i32()?;
    let records = dec.bytes()?;
    dec.finish()?;
    Ok(ProduceRequest {
        acks,
        timeout_ms,
        topic,
        partition,
        records,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResult {
    pub base_offset: i64,
    pub log_append_time_ms: i64,
}

pub fn encode_produce_response(
    topic: &str,
    partition: i32,
    error_code: i16,
    result: &ProduceResult,
) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i32(0); // throttle_time_ms
    enc.put_i32(1);
    enc.put_string(topic);
    enc.put_i32(1);
    enc.put_i32(partition);
    enc.put_i16(error_code);
    enc.put_i64(result.base_offset);
    enc.put_i64(result.log_append_time_ms);
    enc.into_vec()
}

pub fn decode_produce_response(
    body: &[u8],
    topic: &str,
    partition: i32,
) -> Result<ProduceResult, ConnectorError> {
    let mut dec = Decoder::new(body);
    let _throttle = dec.i32()?;
    let ntopics = dec.array_len()?;
    for _ in 0..ntopics {
        let t = dec.string()?;
        let npart = dec.array_len()?;
        for _ in 0..npart {
            let p = dec.i32()?;
            let error_code = dec.i16()?;
            let base_offset = dec.i64()?;
            let log_append_time_ms = dec.i64()?;
            if t == topic && p == partition {
                if error_code != 0 {
                    return Err(broker_error(error_code, "Produce"));
                }
                return Ok(ProduceResult {
                    base_offset,
                    log_append_time_ms,
                });
            }
        }
    }
    Err(protocol_err(format!(
        "Produce response missing {topic}[{partition}]"
    )))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
}

pub fn encode_fetch_request_body(request: &FetchRequest) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i32(-1); // replica_id
    enc.put_i32(request.max_wait_ms);
    enc.put_i32(request.min_bytes);
    enc.put_i32(request.max_bytes);
    enc.put_i8(request.isolation_level);
    enc.put_i32(1);
    enc.put_string(&request.topic);
    enc.put_i32(1);
    enc.put_i32(request.partition);
    enc.put_i64(request.offset);
    enc.put_i32(request.max_bytes);
    enc.into_vec()
}

pub fn decode_fetch_request_body(body: &[u8]) -> Result<FetchRequest, ConnectorError> {
    let mut dec = Decoder::new(body);
    let _replica = dec.i32()?;
    let max_wait_ms = dec.i32()?;
    let min_bytes = dec.i32()?;
    let max_bytes = dec.i32()?;
    let isolation_level = dec.i8()?;
    if dec.array_len()? != 1 {
        return Err(protocol_err("expected one topic in Fetch request"));
    }
    let topic = dec.string()?;
    if dec.array_len()? != 1 {
        return Err(protocol_err("expected one partition in Fetch request"));
    }
    let partition = dec.i32()?;
    let offset = dec.i64()?;
    let _partition_max_bytes = dec.i32()?;
    dec.finish()?;
    Ok(FetchRequest {
        topic,
        partition,
        offset,
        max_wait_ms,
        min_bytes,
        max_bytes,
        isolation_level,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResult {
    pub high_watermark: i64,
    pub records: Vec<KafkaRecord>,
}

pub fn encode_fetch_response(
    topic: &str,
    partition: i32,
    error_code: i16,
    high_watermark: i64,
    records: &[u8],
) -> Vec<u8> {
    let mut enc = Encoder::new();
    enc.put_i32(0); // throttle_time_ms
    enc.put_i32(1);
    enc.put_string(topic);
    enc.put_i32(1);
    enc.put_i32(partition);
    enc.put_i16(error_code);
    enc.put_i64(high_watermark);
    enc.put_i64(high_watermark); // last_stable_offset
    enc.put_i32(-1); // aborted_transactions = null
    enc.put_bytes(records);
    enc.into_vec()
}

pub fn decode_fetch_response(
    body: &[u8],
    topic: &str,
    partition: i32,
) -> Result<FetchResult, ConnectorError> {
    decode_fetch_response_limited(body, topic, partition, MAX_KAFKA_FRAME_BYTES)
}

pub fn decode_fetch_response_limited(
    body: &[u8],
    topic: &str,
    partition: i32,
    max_record_bytes: usize,
) -> Result<FetchResult, ConnectorError> {
    let mut dec = Decoder::new(body);
    let _throttle = dec.i32()?;
    let ntopics = dec.array_len()?;
    for _ in 0..ntopics {
        let t = dec.string()?;
        let npart = dec.array_len()?;
        for _ in 0..npart {
            let p = dec.i32()?;
            let error_code = dec.i16()?;
            let high_watermark = dec.i64()?;
            let _last_stable = dec.i64()?;
            match dec.nullable_array_len()? {
                Some(n) => {
                    for _ in 0..n {
                        let _producer_id = dec.i64()?;
                        let _first_offset = dec.i64()?;
                    }
                }
                None => {}
            }
            let record_set = dec.bytes()?;
            if t == topic && p == partition {
                if error_code != 0 {
                    return Err(broker_error(error_code, "Fetch"));
                }
                let records = decode_record_batches_limited(&record_set, max_record_bytes)?;
                return Ok(FetchResult {
                    high_watermark,
                    records,
                });
            }
        }
    }
    Err(protocol_err(format!(
        "Fetch response missing {topic}[{partition}]"
    )))
}

/// One decoded Kafka record (v2 record batch).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaRecord {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Vec<u8>)>,
}

/// Encodes one v2 record batch. Timestamps are passed explicitly for deterministic output.
pub fn encode_record_batch(
    records: &[KafkaRecord],
    base_offset: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    base_timestamp: i64,
    max_timestamp: i64,
) -> Vec<u8> {
    if records.is_empty() {
        return Vec::new();
    }
    let mut batch = Encoder::new();
    batch.put_i64(base_offset);
    let length_pos = batch.as_slice().len();
    batch.put_i32(0); // batch_length placeholder
    batch.put_i32(-1); // partition_leader_epoch
    batch.put_i8(2); // magic
    let crc_pos = batch.as_slice().len();
    batch.put_i32(0); // crc placeholder
    batch.put_i16(0); // attributes
    batch.put_i32(records.len() as i32 - 1); // last_offset_delta
    batch.put_i64(base_timestamp);
    batch.put_i64(max_timestamp);
    batch.put_i64(producer_id);
    batch.put_i16(producer_epoch);
    batch.put_i32(base_sequence);
    batch.put_i32(records.len() as i32); // records count (int32)
    for (idx, record) in records.iter().enumerate() {
        let mut rec = Encoder::new();
        rec.put_i8(0); // attributes
        rec.put_varlong(record.timestamp - base_timestamp);
        rec.put_varint(idx as i32);
        match &record.key {
            Some(key) => {
                rec.put_varint(key.len() as i32);
                rec.put_raw(key);
            }
            None => rec.put_varint(-1),
        }
        match &record.value {
            Some(value) => {
                rec.put_varint(value.len() as i32);
                rec.put_raw(value);
            }
            None => rec.put_varint(-1),
        }
        rec.put_varint(record.headers.len() as i32);
        for (key, value) in &record.headers {
            let key_bytes = key.as_bytes();
            rec.put_varint(key_bytes.len() as i32);
            rec.put_raw(key_bytes);
            rec.put_varint(value.len() as i32);
            rec.put_raw(value);
        }
        let rec_bytes = rec.into_vec();
        batch.put_varint(rec_bytes.len() as i32);
        batch.put_raw(&rec_bytes);
    }
    let mut bytes = batch.into_vec();
    let total = bytes.len();
    let batch_length = (total - 12) as i32;
    bytes[length_pos..length_pos + 4].copy_from_slice(&batch_length.to_be_bytes());
    let crc = crc32c(&bytes[crc_pos + 4..]);
    bytes[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_be_bytes());
    bytes
}

/// Decodes one or more concatenated v2 record batches.
pub fn decode_record_batches(bytes: &[u8]) -> Result<Vec<KafkaRecord>, ConnectorError> {
    decode_record_batches_limited(bytes, MAX_KAFKA_FRAME_BYTES)
}

/// Decodes one or more concatenated v2 record batches, rejecting key/value/header or encoded
/// record payloads larger than `max_record_bytes`. Compression codecs are rejected explicitly.
pub fn decode_record_batches_limited(
    bytes: &[u8],
    max_record_bytes: usize,
) -> Result<Vec<KafkaRecord>, ConnectorError> {
    let mut dec = Decoder::new(bytes);
    let mut records = Vec::new();
    while dec.remaining() > 0 {
        if dec.remaining() < 12 {
            return Err(protocol_err("truncated Kafka record batch header"));
        }
        let base_offset = dec.i64()?;
        let batch_length = dec.i32()?;
        if batch_length < 49 || dec.remaining() < batch_length as usize {
            return Err(protocol_err(format!(
                "invalid Kafka record batch length {batch_length}"
            )));
        }
        let batch_bytes = dec.take(batch_length as usize)?;
        // header after base_offset/length: leaderEpoch(4) magic(1) crc(4) ...
        let mut bd = Decoder::new(batch_bytes);
        let _leader_epoch = bd.i32()?;
        let magic = bd.i8()?;
        if magic != 2 {
            return Err(protocol_err(format!(
                "unsupported Kafka record batch magic {magic}"
            )));
        }
        let crc = bd.i32()? as u32;
        let crc_data_start = 4 + 1 + 4;
        let computed = crc32c(&batch_bytes[crc_data_start..]);
        if computed != crc {
            return Err(protocol_err("Kafka record batch CRC32C mismatch"));
        }
        let attributes = bd.i16()?;
        let compression = attributes & 0x07;
        if compression != 0 {
            return Err(protocol_err(format!(
                "unsupported Kafka record batch compression codec {compression}"
            )));
        }
        let _last_offset_delta = bd.i32()?;
        let base_timestamp = bd.i64()?;
        let _max_timestamp = bd.i64()?;
        let _producer_id = bd.i64()?;
        let _producer_epoch = bd.i16()?;
        let _base_sequence = bd.i32()?;
        let count = bd.i32()?;
        if count < 0 || count as usize > MAX_ARRAY_LEN {
            return Err(protocol_err(format!("invalid Kafka record count {count}")));
        }
        for _ in 0..count {
            let rec_len = bd.varint()?;
            if rec_len < 0 {
                return Err(protocol_err("negative Kafka record length"));
            }
            if rec_len as usize > max_record_bytes {
                return Err(protocol_err(format!(
                    "Kafka record size {} exceeds limit {max_record_bytes}",
                    rec_len
                )));
            }
            let rec_bytes = bd.take(rec_len as usize)?;
            let mut rd = Decoder::new(rec_bytes);
            let _rec_attrs = rd.i8()?;
            let ts_delta = rd.varlong()?;
            let offset_delta = rd.varint()?;
            let key = read_varint_bytes(&mut rd)?;
            let value = read_varint_bytes(&mut rd)?;
            if key.as_ref().is_some_and(|b| b.len() > max_record_bytes)
                || value.as_ref().is_some_and(|b| b.len() > max_record_bytes)
            {
                return Err(protocol_err(format!(
                    "Kafka record key/value exceeds limit {max_record_bytes}"
                )));
            }
            let nheaders = rd.varint()?;
            if nheaders < 0 || nheaders as usize > MAX_ARRAY_LEN {
                return Err(protocol_err("invalid Kafka record header count"));
            }
            let mut headers = Vec::with_capacity(nheaders as usize);
            for _ in 0..nheaders {
                let key_bytes = read_varint_bytes(&mut rd)?
                    .ok_or_else(|| protocol_err("null Kafka record header key"))?;
                let value = read_varint_bytes(&mut rd)?.unwrap_or_default();
                if key_bytes.len() > max_record_bytes || value.len() > max_record_bytes {
                    return Err(protocol_err(format!(
                        "Kafka record header exceeds limit {max_record_bytes}"
                    )));
                }
                let key = String::from_utf8(key_bytes)
                    .map_err(|_| protocol_err("Kafka record header key is not UTF-8"))?;
                headers.push((key, value));
            }
            rd.finish()?;
            records.push(KafkaRecord {
                offset: base_offset + offset_delta as i64,
                timestamp: base_timestamp + ts_delta,
                key,
                value,
                headers,
            });
        }
        bd.finish()?;
    }
    Ok(records)
}

fn read_varint_bytes(dec: &mut Decoder<'_>) -> Result<Option<Vec<u8>>, ConnectorError> {
    let len = dec.varint()?;
    if len < 0 {
        return Ok(None);
    }
    Ok(Some(dec.take(len as usize)?.to_vec()))
}
