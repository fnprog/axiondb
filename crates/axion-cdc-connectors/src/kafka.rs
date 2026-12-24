//! Kafka-compatible streaming source, producer, and changefeed sink over blocking `std::net`.
//!
//! This is a focused non-flexible protocol subset:
//! ApiVersions v0, Metadata v0, ListOffsets v0, Produce v3, Fetch v4 with v2 record batches,
//! SaslHandshake v1 and SaslAuthenticate v0 (PLAIN, SCRAM-SHA-256). TLS uses rustls with
//! CA/SNI/client-certificate configuration. It speaks the same framing as Kafka brokers and
//! ships with in-crate mock-broker tests.

use std::collections::BTreeMap;
use std::net::TcpStream;
use std::path::Path;
use std::time::Duration;

use axion_hal::{Environment, IoError};
use axion_schema::{ChangeEvent, ChangeSink, SchemaError, TableEngine};

use crate::auth::{
    generate_nonce, scram_client_final, scram_client_first, scram_verify_server_final,
};
use crate::error::ConnectorError;
use crate::http::{RetryPolicy, RetryTrace};
use crate::kafka_protocol::{
    broker_error, decode_api_versions_response, decode_fetch_response_limited,
    decode_list_offsets_response, decode_metadata_response, decode_produce_response,
    decode_response, decode_sasl_authenticate_response, decode_sasl_handshake_response,
    encode_api_versions_request_body, encode_fetch_request_body, encode_list_offsets_request_body,
    encode_metadata_request_body, encode_produce_request_body, encode_record_batch, encode_request,
    encode_sasl_authenticate_request_body, encode_sasl_handshake_request_body,
    is_retriable_error_code, read_frame_limited, write_frame_limited, ApiVersionsResponse,
    FetchRequest, FetchResult, KafkaRecord, MetadataResponse, ProduceRequest, ProduceResult,
    API_API_VERSIONS, API_FETCH, API_LIST_OFFSETS, API_METADATA, API_PRODUCE,
    API_SASL_AUTHENTICATE, API_SASL_HANDSHAKE, MAX_KAFKA_FRAME_BYTES,
};
use crate::mapping::{parse_source_record, SourceMapping};
use crate::source::{
    handle_record_error, process_source_record, ChangeSource, IngestOptions, IngestReport,
};
use crate::state::SourceCheckpoint;
use crate::tls::{connect_tls, host_from_addr, ReadWrite, TlsClientConfig};

pub const DEFAULT_KAFKA_MAX_RECORD_BYTES: usize = 1_048_576;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaSaslMechanism {
    Plain,
    ScramSha256,
}

impl KafkaSaslMechanism {
    pub fn as_str(self) -> &'static str {
        match self {
            KafkaSaslMechanism::Plain => "PLAIN",
            KafkaSaslMechanism::ScramSha256 => "SCRAM-SHA-256",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSaslConfig {
    pub mechanism: KafkaSaslMechanism,
    pub username: String,
    pub password: String,
}

impl KafkaSaslConfig {
    pub fn plain(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            mechanism: KafkaSaslMechanism::Plain,
            username: username.into(),
            password: password.into(),
        }
    }

    pub fn scram_sha_256(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            mechanism: KafkaSaslMechanism::ScramSha256,
            username: username.into(),
            password: password.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaClientConfig {
    /// One or more `host:port` brokers; the first is used for bootstrap requests.
    pub brokers: Vec<String>,
    pub client_id: String,
    pub timeout: Duration,
    pub retry: RetryPolicy,
    pub sleep_enabled: bool,
    /// Produce acks (-1/0/1); defaults to 1.
    pub acks: i16,
    pub produce_timeout_ms: i32,
    pub tls: Option<TlsClientConfig>,
    pub sasl: Option<KafkaSaslConfig>,
    /// Maximum Kafka frame payload (request/response) size in bytes.
    pub max_frame_bytes: usize,
    /// Maximum size of an individual record key/value/header/encoded record in bytes.
    pub max_record_bytes: usize,
}

impl KafkaClientConfig {
    pub fn new(broker: impl Into<String>) -> Self {
        Self {
            brokers: vec![broker.into()],
            client_id: "axion-cdc".to_string(),
            timeout: Duration::from_millis(500),
            retry: RetryPolicy::default(),
            sleep_enabled: false,
            acks: 1,
            produce_timeout_ms: 5_000,
            tls: None,
            sasl: None,
            max_frame_bytes: MAX_KAFKA_FRAME_BYTES,
            max_record_bytes: DEFAULT_KAFKA_MAX_RECORD_BYTES,
        }
    }

    pub fn with_brokers(mut self, brokers: Vec<String>) -> Self {
        self.brokers = brokers;
        self
    }

    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_sleep(mut self, sleep_enabled: bool) -> Self {
        self.sleep_enabled = sleep_enabled;
        self
    }

    pub fn with_acks(mut self, acks: i16) -> Self {
        self.acks = acks;
        self
    }

    pub fn with_produce_timeout_ms(mut self, timeout_ms: i32) -> Self {
        self.produce_timeout_ms = timeout_ms;
        self
    }

    pub fn with_tls(mut self, tls: TlsClientConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    pub fn with_tls_ca_pem(mut self, ca_pem: impl Into<Vec<u8>>) -> Self {
        let mut tls = self.tls.take().unwrap_or_default();
        tls.ca_pem = Some(ca_pem.into());
        self.tls = Some(tls);
        self
    }

    pub fn with_tls_server_name(mut self, server_name: impl Into<String>) -> Self {
        let mut tls = self.tls.take().unwrap_or_default();
        tls.server_name = Some(server_name.into());
        self.tls = Some(tls);
        self
    }

    pub fn with_tls_insecure_skip_verify(mut self, insecure: bool) -> Self {
        let mut tls = self.tls.take().unwrap_or_default();
        tls.insecure_skip_verify = insecure;
        self.tls = Some(tls);
        self
    }

    pub fn with_sasl(mut self, sasl: KafkaSaslConfig) -> Self {
        self.sasl = Some(sasl);
        self
    }

    pub fn with_sasl_plain(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.sasl = Some(KafkaSaslConfig::plain(username, password));
        self
    }

    pub fn with_sasl_scram_sha_256(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.sasl = Some(KafkaSaslConfig::scram_sha_256(username, password));
        self
    }

    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes.max(1).min(MAX_KAFKA_FRAME_BYTES);
        self
    }

    pub fn with_max_record_bytes(mut self, max_record_bytes: usize) -> Self {
        self.max_record_bytes = max_record_bytes.max(1);
        self
    }
}

/// Blocking Kafka protocol client. Every request uses a short-lived TCP connection, and the
/// configured `RetryPolicy` covers transport errors plus retriable broker error codes.
pub struct KafkaClient {
    config: KafkaClientConfig,
    next_correlation: i32,
    last_trace: RetryTrace,
    metadata: Option<MetadataResponse>,
}

impl KafkaClient {
    pub fn new(config: KafkaClientConfig) -> Self {
        Self {
            config,
            next_correlation: 1,
            last_trace: RetryTrace::default(),
            metadata: None,
        }
    }

    pub fn config(&self) -> &KafkaClientConfig {
        &self.config
    }

    pub fn last_trace(&self) -> &RetryTrace {
        &self.last_trace
    }

    fn bootstrap_broker(&self) -> Result<String, ConnectorError> {
        self.config
            .brokers
            .iter()
            .find(|b| !b.trim().is_empty())
            .cloned()
            .ok_or_else(|| ConnectorError::Config("no Kafka bootstrap broker configured".into()))
    }

    fn open_stream(&self, addr: &str) -> Result<Box<dyn ReadWrite>, ConnectorError> {
        let tcp = TcpStream::connect(addr)?;
        tcp.set_read_timeout(Some(self.config.timeout))?;
        tcp.set_write_timeout(Some(self.config.timeout))?;
        match &self.config.tls {
            Some(tls) => connect_tls(tcp, tls, host_from_addr(addr)),
            None => Ok(Box::new(tcp)),
        }
    }

    fn request_on_stream(
        &mut self,
        stream: &mut dyn ReadWrite,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<Vec<u8>, ConnectorError> {
        let corr = self.next_correlation;
        self.next_correlation = self.next_correlation.wrapping_add(1);
        if self.next_correlation <= 0 {
            self.next_correlation = 1;
        }
        let payload = encode_request(api_key, api_version, corr, &self.config.client_id, body);
        let max = self.config.max_frame_bytes;
        write_frame_limited(stream, &payload, max)?;
        let response = read_frame_limited(stream, max)?.ok_or_else(|| {
            ConnectorError::Io("Kafka broker closed connection before response".to_string())
        })?;
        let (resp_corr, resp_body) = decode_response(&response)?;
        if resp_corr != corr {
            return Err(ConnectorError::Protocol(format!(
                "Kafka correlation id mismatch: expected {corr}, got {resp_corr}"
            )));
        }
        Ok(resp_body)
    }

    fn sasl_roundtrip(
        &mut self,
        stream: &mut dyn ReadWrite,
        auth_bytes: &[u8],
    ) -> Result<Vec<u8>, ConnectorError> {
        let body = encode_sasl_authenticate_request_body(auth_bytes);
        let resp = self.request_on_stream(stream, API_SASL_AUTHENTICATE, 0, &body)?;
        let parsed = decode_sasl_authenticate_response(&resp)?;
        if parsed.error_code != 0 {
            let message = parsed
                .error_message
                .unwrap_or_else(|| "Kafka SASL authentication failed".to_string());
            return Err(ConnectorError::Broker {
                code: parsed.error_code,
                message,
            });
        }
        Ok(parsed.auth_bytes)
    }

    fn authenticate_sasl(
        &mut self,
        stream: &mut dyn ReadWrite,
        sasl: &KafkaSaslConfig,
    ) -> Result<(), ConnectorError> {
        let mechanism = sasl.mechanism.as_str();
        let body = encode_sasl_handshake_request_body(mechanism);
        let resp = self.request_on_stream(stream, API_SASL_HANDSHAKE, 1, &body)?;
        let mechanisms = decode_sasl_handshake_response(&resp)?;
        if !mechanisms.iter().any(|m| m == mechanism) {
            return Err(ConnectorError::Protocol(format!(
                "Kafka broker does not support SASL mechanism {mechanism} (offered {mechanisms:?})"
            )));
        }
        match sasl.mechanism {
            KafkaSaslMechanism::Plain => {
                let mut auth =
                    Vec::with_capacity(1 + sasl.username.len() + 1 + sasl.password.len());
                auth.push(0);
                auth.extend_from_slice(sasl.username.as_bytes());
                auth.push(0);
                auth.extend_from_slice(sasl.password.as_bytes());
                let reply = self.sasl_roundtrip(stream, &auth)?;
                if !reply.is_empty() {
                    return Err(ConnectorError::Protocol(
                        "unexpected Kafka PLAIN SASL challenge data".to_string(),
                    ));
                }
            }
            KafkaSaslMechanism::ScramSha256 => {
                let nonce = generate_nonce()?;
                let (client_first, bare) =
                    scram_client_first(&sasl.username, &nonce).map_err(|e| {
                        ConnectorError::Protocol(format!("SCRAM client-first error: {e}"))
                    })?;
                let server_first_bytes = self.sasl_roundtrip(stream, client_first.as_bytes())?;
                let server_first = std::str::from_utf8(&server_first_bytes).map_err(|_| {
                    ConnectorError::Protocol("Kafka SCRAM server-first is not UTF-8".to_string())
                })?;
                let finish =
                    scram_client_final(&sasl.password, &bare, server_first).map_err(|e| {
                        ConnectorError::Protocol(format!("Kafka SCRAM challenge error: {e}"))
                    })?;
                let server_final_bytes =
                    self.sasl_roundtrip(stream, finish.client_final.as_bytes())?;
                let server_final = std::str::from_utf8(&server_final_bytes).map_err(|_| {
                    ConnectorError::Protocol("Kafka SCRAM server-final is not UTF-8".to_string())
                })?;
                scram_verify_server_final(&finish.expected_server_final, server_final).map_err(
                    |e| {
                        ConnectorError::Protocol(format!(
                            "Kafka SCRAM server verification failed: {e}"
                        ))
                    },
                )?;
            }
        }
        Ok(())
    }

    fn send_once(
        &mut self,
        addr: &str,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<Vec<u8>, ConnectorError> {
        let mut stream = self.open_stream(addr)?;
        if let Some(sasl) = self.config.sasl.clone() {
            self.authenticate_sasl(stream.as_mut(), &sasl)?;
        }
        self.request_on_stream(stream.as_mut(), api_key, api_version, body)
    }

    fn retryable(err: &ConnectorError) -> bool {
        match err {
            ConnectorError::Io(_) => true,
            ConnectorError::Broker { code, .. } => is_retriable_error_code(*code),
            _ => false,
        }
    }

    fn backoff(&mut self, trace: &mut RetryTrace, attempts: u32) {
        let delay = self.config.retry.delay_after_failed_attempt(attempts);
        trace.delays.push(delay);
        if self.config.sleep_enabled && delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
    }

    fn finish_err<T>(
        &mut self,
        trace: RetryTrace,
        err: ConnectorError,
        retryable: bool,
    ) -> Result<T, ConnectorError> {
        let attempts = trace.attempts;
        let last = err.to_string();
        self.last_trace = trace;
        if retryable {
            Err(ConnectorError::RetryExhausted { attempts, last })
        } else {
            Err(err)
        }
    }

    fn request_at<T>(
        &mut self,
        addr: &str,
        api_key: i16,
        api_version: i16,
        body: &[u8],
        parse: impl Fn(&[u8]) -> Result<T, ConnectorError>,
    ) -> Result<T, ConnectorError> {
        let mut trace = RetryTrace::default();
        let max = self.config.retry.max_attempts.max(1);
        loop {
            trace.attempts += 1;
            let result = self
                .send_once(addr, api_key, api_version, body)
                .and_then(|resp| parse(&resp));
            match result {
                Ok(value) => {
                    trace.last_error = None;
                    self.last_trace = trace;
                    return Ok(value);
                }
                Err(err) => {
                    let retryable = Self::retryable(&err);
                    trace.last_error = Some(err.to_string());
                    if retryable && trace.attempts < max {
                        let attempts = trace.attempts;
                        self.backoff(&mut trace, attempts);
                        continue;
                    }
                    return self.finish_err(trace, err, retryable);
                }
            }
        }
    }

    fn find_leader_in(
        meta: &MetadataResponse,
        topic: &str,
        partition: i32,
    ) -> Result<Option<String>, ConnectorError> {
        let Some(t) = meta.topics.iter().find(|t| t.topic == topic) else {
            return Ok(None);
        };
        if t.error_code != 0 {
            return Err(broker_error(t.error_code, "Metadata"));
        }
        let Some(p) = t.partitions.iter().find(|p| p.partition == partition) else {
            return Ok(None);
        };
        if p.error_code != 0 {
            return Err(broker_error(p.error_code, "Metadata"));
        }
        let Some(b) = meta.brokers.iter().find(|b| b.node_id == p.leader) else {
            return Ok(None);
        };
        Ok(Some(format!("{}:{}", b.host, b.port)))
    }

    fn resolve_leader(&mut self, topic: &str, partition: i32) -> Result<String, ConnectorError> {
        if let Some(meta) = self.metadata.clone() {
            if let Ok(Some(addr)) = Self::find_leader_in(&meta, topic, partition) {
                return Ok(addr);
            }
        }
        let topics = vec![topic.to_string()];
        let meta = self.metadata(Some(&topics))?;
        match Self::find_leader_in(&meta, topic, partition)? {
            Some(addr) => Ok(addr),
            None => Err(ConnectorError::Protocol(format!(
                "Kafka metadata has no leader for {topic}[{partition}]"
            ))),
        }
    }

    fn request_for_partition<T>(
        &mut self,
        topic: &str,
        partition: i32,
        api_key: i16,
        api_version: i16,
        body: &[u8],
        parse: impl Fn(&[u8]) -> Result<T, ConnectorError>,
    ) -> Result<T, ConnectorError> {
        let mut trace = RetryTrace::default();
        let max = self.config.retry.max_attempts.max(1);
        loop {
            trace.attempts += 1;
            let result = match self.resolve_leader(topic, partition) {
                Ok(addr) => self
                    .send_once(&addr, api_key, api_version, body)
                    .and_then(|resp| parse(&resp)),
                Err(err) => Err(err),
            };
            match result {
                Ok(value) => {
                    trace.last_error = None;
                    self.last_trace = trace;
                    return Ok(value);
                }
                Err(err) => {
                    let retryable = Self::retryable(&err);
                    trace.last_error = Some(err.to_string());
                    if retryable && trace.attempts < max {
                        let attempts = trace.attempts;
                        self.backoff(&mut trace, attempts);
                        continue;
                    }
                    return self.finish_err(trace, err, retryable);
                }
            }
        }
    }

    pub fn api_versions(&mut self) -> Result<ApiVersionsResponse, ConnectorError> {
        let addr = self.bootstrap_broker()?;
        let body = encode_api_versions_request_body();
        let result = self.request_at(
            &addr,
            API_API_VERSIONS,
            0,
            &body,
            decode_api_versions_response,
        )?;
        Ok(result)
    }

    pub fn metadata(
        &mut self,
        topics: Option<&[String]>,
    ) -> Result<MetadataResponse, ConnectorError> {
        let addr = self.bootstrap_broker()?;
        let body = encode_metadata_request_body(topics);
        let meta = self.request_at(&addr, API_METADATA, 0, &body, decode_metadata_response)?;
        self.metadata = Some(meta.clone());
        Ok(meta)
    }

    pub fn list_offset(
        &mut self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<i64, ConnectorError> {
        let body = encode_list_offsets_request_body(topic, partition, timestamp);
        let topic_owned = topic.to_string();
        self.request_for_partition(topic, partition, API_LIST_OFFSETS, 0, &body, move |resp| {
            decode_list_offsets_response(resp, &topic_owned, partition)
        })
    }

    pub fn produce_batch(
        &mut self,
        topic: &str,
        partition: i32,
        records: &[u8],
    ) -> Result<ProduceResult, ConnectorError> {
        let body = encode_produce_request_body(&ProduceRequest {
            acks: self.config.acks,
            timeout_ms: self.config.produce_timeout_ms,
            topic: topic.to_string(),
            partition,
            records: records.to_vec(),
        });
        let topic_owned = topic.to_string();
        self.request_for_partition(topic, partition, API_PRODUCE, 3, &body, move |resp| {
            decode_produce_response(resp, &topic_owned, partition)
        })
    }

    pub fn fetch(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_wait_ms: i32,
        min_bytes: i32,
        max_bytes: i32,
    ) -> Result<FetchResult, ConnectorError> {
        let body = encode_fetch_request_body(&FetchRequest {
            topic: topic.to_string(),
            partition,
            offset,
            max_wait_ms,
            min_bytes,
            max_bytes,
            isolation_level: 0,
        });
        let topic_owned = topic.to_string();
        let max_record_bytes = self.config.max_record_bytes;
        self.request_for_partition(topic, partition, API_FETCH, 4, &body, move |resp| {
            decode_fetch_response_limited(resp, &topic_owned, partition, max_record_bytes)
        })
    }
}

/// Kafka producer with deterministic record batch encoding, retries, and idempotence hooks.
pub struct KafkaProducer {
    client: KafkaClient,
    producer_id: i64,
    producer_epoch: i16,
    next_sequence: BTreeMap<(String, i32), i32>,
}

impl KafkaProducer {
    pub fn new(client: KafkaClient) -> Self {
        Self {
            client,
            producer_id: -1,
            producer_epoch: -1,
            next_sequence: BTreeMap::new(),
        }
    }

    /// Enables the idempotent-producer batch fields (producer id/epoch and per-partition sequence).
    /// This is a hook: the caller supplies ids (e.g. from InitProducerId elsewhere).
    pub fn with_producer_id(mut self, producer_id: i64, producer_epoch: i16) -> Self {
        self.producer_id = producer_id;
        self.producer_epoch = producer_epoch;
        self
    }

    pub fn client(&self) -> &KafkaClient {
        &self.client
    }

    pub fn client_mut(&mut self) -> &mut KafkaClient {
        &mut self.client
    }

    pub fn last_trace(&self) -> &RetryTrace {
        self.client.last_trace()
    }

    pub fn next_sequence(&self, topic: &str, partition: i32) -> Option<i32> {
        self.next_sequence
            .get(&(topic.to_string(), partition))
            .copied()
    }

    /// Encodes `records` into one v2 record batch and produces it, retrying via the client's
    /// retry policy. The same batch bytes/sequence are reused across retries.
    pub fn produce_records(
        &mut self,
        topic: &str,
        partition: i32,
        records: &[KafkaRecord],
    ) -> Result<ProduceResult, ConnectorError> {
        if records.is_empty() {
            return Ok(ProduceResult {
                base_offset: 0,
                log_append_time_ms: -1,
            });
        }
        let max_record = self.client.config().max_record_bytes;
        for record in records {
            let mut total = 0usize;
            if let Some(key) = &record.key {
                if key.len() > max_record {
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka record key size {} exceeds limit {max_record}",
                        key.len()
                    )));
                }
                total = total.saturating_add(key.len());
            }
            if let Some(value) = &record.value {
                if value.len() > max_record {
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka record value size {} exceeds limit {max_record}",
                        value.len()
                    )));
                }
                total = total.saturating_add(value.len());
            }
            for (name, value) in &record.headers {
                let size = name.len().saturating_add(value.len());
                if size > max_record {
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka record header size {size} exceeds limit {max_record}"
                    )));
                }
                total = total.saturating_add(size);
            }
            if total > max_record {
                return Err(ConnectorError::Protocol(format!(
                    "Kafka record size {total} exceeds limit {max_record}"
                )));
            }
        }
        let key = (topic.to_string(), partition);
        let idempotent = self.producer_id >= 0;
        let base_sequence = if idempotent {
            self.next_sequence.get(&key).copied().unwrap_or(0)
        } else {
            -1
        };
        let epoch = if idempotent { self.producer_epoch } else { -1 };
        let base_timestamp = records.iter().map(|r| r.timestamp).min().unwrap_or(0);
        let max_timestamp = records.iter().map(|r| r.timestamp).max().unwrap_or(0);
        let batch = encode_record_batch(
            records,
            0,
            if idempotent { self.producer_id } else { -1 },
            epoch,
            base_sequence,
            base_timestamp,
            max_timestamp,
        );
        if batch.len() > self.client.config().max_frame_bytes {
            return Err(ConnectorError::Protocol(format!(
                "Kafka record batch size {} exceeds frame limit {}",
                batch.len(),
                self.client.config().max_frame_bytes
            )));
        }
        let result = self.client.produce_batch(topic, partition, &batch)?;
        if idempotent {
            let seq = self.next_sequence.entry(key).or_insert(0);
            let count = i32::try_from(records.len()).map_err(|_| {
                ConnectorError::Config("too many records in one Kafka batch".into())
            })?;
            *seq = seq.saturating_add(count);
        }
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaStartOffset {
    Earliest,
    Latest,
    Offset(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSourceConfig {
    pub client: KafkaClientConfig,
    pub topic: String,
    pub partition: i32,
    pub start_offset: KafkaStartOffset,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
}

impl KafkaSourceConfig {
    pub fn new(broker: impl Into<String>, topic: impl Into<String>, partition: i32) -> Self {
        Self {
            client: KafkaClientConfig::new(broker),
            topic: topic.into(),
            partition,
            start_offset: KafkaStartOffset::Earliest,
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 1_048_576,
        }
    }

    pub fn with_client(mut self, client: KafkaClientConfig) -> Self {
        self.client = client;
        self
    }

    pub fn with_start_offset(mut self, start_offset: KafkaStartOffset) -> Self {
        self.start_offset = start_offset;
        self
    }

    pub fn with_max_wait_ms(mut self, max_wait_ms: i32) -> Self {
        self.max_wait_ms = max_wait_ms;
        self
    }

    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.client.retry = retry;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.client.timeout = timeout;
        self
    }

    pub fn with_sleep(mut self, sleep_enabled: bool) -> Self {
        self.client.sleep_enabled = sleep_enabled;
        self
    }
}

fn kafka_token(topic: &str, partition: i32, offset: i64) -> String {
    format!("kafka:{topic}:{partition}:{offset}")
}

fn parse_kafka_token(token: &str, topic: &str, partition: i32) -> Result<i64, ConnectorError> {
    let raw = token
        .strip_prefix("kafka:")
        .ok_or_else(|| ConnectorError::Config(format!("invalid Kafka resume token \"{token}\"")))?;
    let (prefix, offset_raw) = raw
        .rsplit_once(':')
        .ok_or_else(|| ConnectorError::Config(format!("invalid Kafka resume token \"{token}\"")))?;
    let (topic_raw, partition_raw) = prefix
        .rsplit_once(':')
        .ok_or_else(|| ConnectorError::Config(format!("invalid Kafka resume token \"{token}\"")))?;
    let parsed_partition = partition_raw
        .parse::<i32>()
        .map_err(|_| ConnectorError::Config(format!("invalid Kafka resume token \"{token}\"")))?;
    let offset = offset_raw
        .parse::<i64>()
        .map_err(|_| ConnectorError::Config(format!("invalid Kafka resume token \"{token}\"")))?;
    if topic_raw != topic || parsed_partition != partition {
        return Err(ConnectorError::Config(format!(
            "Kafka checkpoint is for {topic_raw}[{parsed_partition}], configured for {topic}[{partition}]"
        )));
    }
    if offset < 0 {
        return Err(ConnectorError::Config(format!(
            "invalid negative Kafka offset in token \"{token}\""
        )));
    }
    Ok(offset)
}

/// Consumes JSON source records from one Kafka topic partition.
pub struct KafkaSource {
    pub config: KafkaSourceConfig,
    client: KafkaClient,
}

impl KafkaSource {
    pub fn new(config: KafkaSourceConfig) -> Self {
        let client = KafkaClient::new(config.client.clone());
        Self { config, client }
    }

    pub fn last_trace(&self) -> &RetryTrace {
        self.client.last_trace()
    }

    pub fn client(&self) -> &KafkaClient {
        &self.client
    }

    pub fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        self.poll_impl(engine, mapping, checkpoint_path, options)
    }

    fn poll_impl<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        let topic = self.config.topic.clone();
        let partition = self.config.partition;
        let mut checkpoint = match SourceCheckpoint::load(checkpoint_path)? {
            Some(checkpoint) => checkpoint,
            None => {
                let start = match self.config.start_offset {
                    KafkaStartOffset::Offset(offset) => offset,
                    KafkaStartOffset::Earliest => self.client.list_offset(&topic, partition, -2)?,
                    KafkaStartOffset::Latest => self.client.list_offset(&topic, partition, -1)?,
                };
                SourceCheckpoint::new(kafka_token(&topic, partition, start))
            }
        };
        let mut next_offset = if checkpoint.token.is_empty() {
            match self.config.start_offset {
                KafkaStartOffset::Offset(offset) => offset,
                KafkaStartOffset::Earliest => self.client.list_offset(&topic, partition, -2)?,
                KafkaStartOffset::Latest => self.client.list_offset(&topic, partition, -1)?,
            }
        } else {
            parse_kafka_token(&checkpoint.token, &topic, partition)?
        };
        let fetch = self.client.fetch(
            &topic,
            partition,
            next_offset,
            self.config.max_wait_ms,
            self.config.min_bytes,
            self.config.max_bytes,
        )?;
        let mut report = IngestReport::default();
        let mut record_line = 0u64;
        for record in fetch.records {
            if record.offset < next_offset {
                continue;
            }
            record_line += 1;
            let value = match &record.value {
                Some(value) => value,
                None => {
                    // Tombstone records carry no JSON payload; skip them.
                    next_offset = record.offset + 1;
                    continue;
                }
            };
            let text = match std::str::from_utf8(value) {
                Ok(text) => text,
                Err(_) => {
                    let err = ConnectorError::malformed(
                        record_line,
                        "Kafka record value is not valid UTF-8",
                    );
                    match handle_record_error(err, record_line, &mut report, options.strict) {
                        Ok(()) => {
                            next_offset = record.offset + 1;
                            continue;
                        }
                        Err(err) => {
                            checkpoint.token = kafka_token(&topic, partition, record.offset);
                            let _ = checkpoint.save(checkpoint_path);
                            return Err(err);
                        }
                    }
                }
            };
            let mut source_record = match parse_source_record(text) {
                Ok(record) => record,
                Err(err) => {
                    match handle_record_error(err, record_line, &mut report, options.strict) {
                        Ok(()) => {
                            next_offset = record.offset + 1;
                            continue;
                        }
                        Err(err) => {
                            checkpoint.token = kafka_token(&topic, partition, record.offset);
                            let _ = checkpoint.save(checkpoint_path);
                            return Err(err);
                        }
                    }
                }
            };
            if source_record.id.is_none() {
                source_record.id = Some(format!("kafka:{topic}:{partition}:{}", record.offset));
            }
            if let Err(err) = process_source_record(
                engine,
                mapping,
                &mut checkpoint,
                &mut report,
                record_line,
                &source_record,
                options.strict,
            ) {
                checkpoint.token = kafka_token(&topic, partition, record.offset);
                let _ = checkpoint.save(checkpoint_path);
                return Err(err);
            }
            next_offset = record.offset + 1;
        }
        checkpoint.token = kafka_token(&topic, partition, next_offset);
        checkpoint.save(checkpoint_path)?;
        report.token = checkpoint.token.clone();
        Ok(report)
    }
}

impl ChangeSource for KafkaSource {
    fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        self.poll_impl(engine, mapping, checkpoint_path, options)
    }
}

/// Produces AxionDB `ChangeEvent`s as Kafka records (key = row key bytes, value = event JSON).
pub struct KafkaSink {
    producer: KafkaProducer,
    topic: String,
    partition: i32,
    timestamp_ms: i64,
}

impl KafkaSink {
    pub fn new(client: KafkaClient, topic: impl Into<String>, partition: i32) -> Self {
        Self {
            producer: KafkaProducer::new(client),
            topic: topic.into(),
            partition,
            timestamp_ms: 0,
        }
    }

    pub fn from_producer(
        producer: KafkaProducer,
        topic: impl Into<String>,
        partition: i32,
    ) -> Self {
        Self {
            producer,
            topic: topic.into(),
            partition,
            timestamp_ms: 0,
        }
    }

    pub fn with_timestamp_ms(mut self, timestamp_ms: i64) -> Self {
        self.timestamp_ms = timestamp_ms;
        self
    }

    pub fn producer(&self) -> &KafkaProducer {
        &self.producer
    }

    pub fn producer_mut(&mut self) -> &mut KafkaProducer {
        &mut self.producer
    }

    pub fn last_trace(&self) -> &RetryTrace {
        self.producer.last_trace()
    }

    pub fn emit_events(&mut self, events: &[ChangeEvent]) -> Result<ProduceResult, ConnectorError> {
        if events.is_empty() {
            return Ok(ProduceResult {
                base_offset: 0,
                log_append_time_ms: -1,
            });
        }
        let records: Vec<KafkaRecord> = events
            .iter()
            .map(|event| KafkaRecord {
                offset: 0,
                timestamp: self.timestamp_ms,
                key: Some(event.row_key.clone()),
                value: Some(event.to_json().into_bytes()),
                headers: Vec::new(),
            })
            .collect();
        self.producer
            .produce_records(&self.topic, self.partition, &records)
    }
}

impl ChangeSink for KafkaSink {
    fn emit(&mut self, events: &[ChangeEvent]) -> Result<(), SchemaError> {
        self.emit_events(events)
            .map(|_| ())
            .map_err(|err| SchemaError::Io(IoError::Other(err.to_string())))
    }
}
