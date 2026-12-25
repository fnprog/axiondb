//! Kafka-compatible streaming source, producer, and changefeed sink over blocking `std::net`.
//!
//! This is a focused non-flexible protocol subset:
//! ApiVersions v0, Metadata v0, ListOffsets v0, Produce v3, Fetch v4 with v2 record batches,
//! SaslHandshake v1 and SaslAuthenticate v0 (PLAIN, SCRAM-SHA-256). TLS uses rustls with
//! CA/SNI/client-certificate configuration. It speaks the same framing as Kafka brokers and
//! ships with in-crate mock-broker tests.

use std::collections::{BTreeMap, BTreeSet};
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
    broker_error, decode_add_partitions_to_txn_response, decode_api_versions_response,
    decode_consumer_assignment, decode_consumer_subscription, decode_fetch_response_with_limits,
    decode_find_coordinator_response, decode_heartbeat_response, decode_init_producer_id_response,
    decode_join_group_response, decode_leave_group_response, decode_list_offsets_response,
    decode_metadata_response, decode_offset_commit_response, decode_offset_fetch_response,
    decode_produce_response, decode_response, decode_sasl_authenticate_response,
    decode_sasl_handshake_response, decode_simple_txn_response, decode_sync_group_response,
    encode_add_offsets_to_txn_request_body, encode_add_partitions_to_txn_request_body,
    encode_api_versions_request_body, encode_consumer_assignment, encode_consumer_subscription,
    encode_end_txn_request_body, encode_fetch_request_body, encode_find_coordinator_request_body,
    encode_heartbeat_request_body, encode_init_producer_id_request_body,
    encode_join_group_request_body, encode_leave_group_request_body,
    encode_list_offsets_request_body, encode_metadata_request_body, encode_offset_commit_request_body,
    encode_offset_fetch_request_body, encode_produce_request_body,
    encode_record_batch_with_compression, encode_request,
    encode_sasl_authenticate_request_body, encode_sasl_handshake_request_body,
    encode_sync_group_request_body, is_retriable_error_code,
    read_frame_limited, write_frame_limited, ApiVersionsResponse, Coordinator, FetchRequest,
    FetchResult, JoinGroupMember, JoinGroupProtocol, JoinGroupRequest, KafkaCompression, KafkaRecord,
    MetadataResponse, OffsetCommitPartition, OffsetCommitRequest, OffsetFetchRequest, ProduceRequest,
    ProduceResult, SyncGroupRequest, API_ADD_OFFSETS_TO_TXN, API_ADD_PARTITIONS_TO_TXN,
    API_API_VERSIONS, API_END_TXN, API_FETCH, API_FIND_COORDINATOR, API_HEARTBEAT,
    API_INIT_PRODUCER_ID, API_JOIN_GROUP, API_LEAVE_GROUP, API_LIST_OFFSETS, API_METADATA,
    API_OFFSET_COMMIT, API_OFFSET_FETCH, API_PRODUCE, API_SASL_AUTHENTICATE, API_SASL_HANDSHAKE,
    API_SYNC_GROUP, CONSUMER_PROTOCOL_RANGE, CONSUMER_PROTOCOL_TYPE, ERROR_COORDINATOR_LOAD_IN_PROGRESS,
    ERROR_COORDINATOR_NOT_AVAILABLE, ERROR_ILLEGAL_GENERATION, ERROR_NOT_COORDINATOR,
    ERROR_REBALANCE_IN_PROGRESS, ERROR_UNKNOWN_MEMBER_ID, MAX_KAFKA_FRAME_BYTES,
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
    /// Producer record-batch compression codec.
    pub compression: KafkaCompression,
    /// Maximum decompressed record-batch payload accepted from a fetch.
    pub max_decompressed_bytes: usize,
    /// Optional transactional id for idempotent/transactional produce (Produce v3).
    pub transactional_id: Option<String>,
    /// Transaction timeout passed to InitProducerId.
    pub transaction_timeout_ms: i32,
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
            compression: KafkaCompression::None,
            max_decompressed_bytes: MAX_KAFKA_FRAME_BYTES,
            transactional_id: None,
            transaction_timeout_ms: 60_000,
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

    pub fn with_compression(mut self, compression: KafkaCompression) -> Self {
        self.compression = compression;
        self
    }

    pub fn with_compression_name(self, name: &str) -> Result<Self, ConnectorError> {
        Ok(self.with_compression(KafkaCompression::parse(name)?))
    }

    pub fn with_max_decompressed_bytes(mut self, max_decompressed_bytes: usize) -> Self {
        self.max_decompressed_bytes = max_decompressed_bytes.max(1);
        self
    }

    pub fn with_transactional_id(mut self, transactional_id: impl Into<String>) -> Self {
        self.transactional_id = Some(transactional_id.into());
        self
    }

    pub fn with_transaction_timeout_ms(mut self, timeout_ms: i32) -> Self {
        self.transaction_timeout_ms = timeout_ms.max(1);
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
    /// Reused authenticated connection for the last broker address. SASL/TLS handshakes run
    /// once per connection instead of once per request.
    conn: Option<(String, Box<dyn ReadWrite>)>,
}

impl KafkaClient {
    pub fn new(config: KafkaClientConfig) -> Self {
        Self {
            config,
            next_correlation: 1,
            last_trace: RetryTrace::default(),
            metadata: None,
            conn: None,
        }
    }

    pub fn disconnect(&mut self) {
        self.conn = None;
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
        let reused = matches!(&self.conn, Some((a, _)) if a == addr);
        let mut stream = if reused {
            self.conn.take().expect("reused connection present").1
        } else {
            self.conn = None;
            let mut stream = self.open_stream(addr)?;
            if let Some(sasl) = self.config.sasl.clone() {
                self.authenticate_sasl(stream.as_mut(), &sasl)?;
            }
            stream
        };
        match self.request_on_stream(stream.as_mut(), api_key, api_version, body) {
            Ok(resp) => {
                self.conn = Some((addr.to_string(), stream));
                Ok(resp)
            }
            Err(err) => {
                // Drop the connection on any transport/protocol error so the next attempt
                // reconnects and re-authenticates cleanly.
                Err(err)
            }
        }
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
            transactional_id: self.config.transactional_id.clone(),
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
        let max_decompressed = self.config.max_decompressed_bytes;
        self.request_for_partition(topic, partition, API_FETCH, 4, &body, move |resp| {
            decode_fetch_response_with_limits(
                resp,
                &topic_owned,
                partition,
                max_record_bytes,
                max_decompressed,
            )
        })
    }

    pub fn find_coordinator(&mut self, key: &str) -> Result<Coordinator, ConnectorError> {
        let addr = self.bootstrap_broker()?;
        let body = encode_find_coordinator_request_body(key);
        self.request_at(
            &addr,
            API_FIND_COORDINATOR,
            0,
            &body,
            decode_find_coordinator_response,
        )
    }

    pub fn join_group(
        &mut self,
        addr: &str,
        request: &JoinGroupRequest,
    ) -> Result<crate::kafka_protocol::JoinGroupResponse, ConnectorError> {
        let body = encode_join_group_request_body(request);
        self.request_at(addr, API_JOIN_GROUP, 0, &body, decode_join_group_response)
    }

    pub fn sync_group(
        &mut self,
        addr: &str,
        request: &SyncGroupRequest,
    ) -> Result<Vec<u8>, ConnectorError> {
        let body = encode_sync_group_request_body(request);
        self.request_at(addr, API_SYNC_GROUP, 0, &body, decode_sync_group_response)
    }

    pub fn heartbeat(
        &mut self,
        addr: &str,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
    ) -> Result<(), ConnectorError> {
        let body = encode_heartbeat_request_body(group_id, generation_id, member_id);
        self.request_at(addr, API_HEARTBEAT, 0, &body, decode_heartbeat_response)
    }

    pub fn leave_group(
        &mut self,
        addr: &str,
        group_id: &str,
        member_id: &str,
    ) -> Result<(), ConnectorError> {
        let body = encode_leave_group_request_body(group_id, member_id);
        self.request_at(addr, API_LEAVE_GROUP, 0, &body, decode_leave_group_response)
    }

    pub fn offset_fetch(
        &mut self,
        addr: &str,
        request: &OffsetFetchRequest,
    ) -> Result<crate::kafka_protocol::OffsetFetchResponse, ConnectorError> {
        let body = encode_offset_fetch_request_body(request);
        self.request_at(addr, API_OFFSET_FETCH, 1, &body, decode_offset_fetch_response)
    }

    pub fn offset_commit(
        &mut self,
        addr: &str,
        request: &OffsetCommitRequest,
    ) -> Result<crate::kafka_protocol::OffsetCommitResponse, ConnectorError> {
        let body = encode_offset_commit_request_body(request);
        self.request_at(addr, API_OFFSET_COMMIT, 2, &body, decode_offset_commit_response)
    }

    pub fn init_producer_id(&mut self) -> Result<(i64, i16), ConnectorError> {
        let addr = self.bootstrap_broker()?;
        let transactional_id = self.config.transactional_id.clone();
        let timeout_ms = self.config.transaction_timeout_ms;
        let body =
            encode_init_producer_id_request_body(transactional_id.as_deref(), timeout_ms);
        self.request_at(
            &addr,
            API_INIT_PRODUCER_ID,
            0,
            &body,
            decode_init_producer_id_response,
        )
    }

    pub fn add_partitions_to_txn(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        topic: &str,
        partition: i32,
    ) -> Result<(), ConnectorError> {
        let addr = self.bootstrap_broker()?;
        let topics = vec![(topic.to_string(), vec![partition])];
        let body = encode_add_partitions_to_txn_request_body(
            transactional_id,
            producer_id,
            producer_epoch,
            &topics,
        );
        self.request_at(
            &addr,
            API_ADD_PARTITIONS_TO_TXN,
            0,
            &body,
            decode_add_partitions_to_txn_response,
        )
    }

    pub fn add_offsets_to_txn(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        group_id: &str,
    ) -> Result<(), ConnectorError> {
        let addr = self.bootstrap_broker()?;
        let body = encode_add_offsets_to_txn_request_body(
            transactional_id,
            producer_id,
            producer_epoch,
            group_id,
        );
        self.request_at(&addr, API_ADD_OFFSETS_TO_TXN, 0, &body, |resp| {
            decode_simple_txn_response(resp, "AddOffsetsToTxn")
        })
    }

    pub fn end_txn(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        committed: bool,
    ) -> Result<(), ConnectorError> {
        let addr = self.bootstrap_broker()?;
        let body = encode_end_txn_request_body(
            transactional_id,
            producer_id,
            producer_epoch,
            committed,
        );
        self.request_at(&addr, API_END_TXN, 0, &body, |resp| {
            decode_simple_txn_response(resp, "EndTxn")
        })
    }
}

/// Kafka producer with deterministic record batch encoding, compression, retries,
/// idempotence hooks, and minimal transactional hooks.
pub struct KafkaProducer {
    client: KafkaClient,
    producer_id: i64,
    producer_epoch: i16,
    next_sequence: BTreeMap<(String, i32), i32>,
    transactional_id: Option<String>,
    transaction_active: bool,
    transaction_partitions: std::collections::BTreeSet<(String, i32)>,
}

impl KafkaProducer {
    pub fn new(client: KafkaClient) -> Self {
        let transactional_id = client.config().transactional_id.clone();
        Self {
            client,
            producer_id: -1,
            producer_epoch: -1,
            next_sequence: BTreeMap::new(),
            transactional_id,
            transaction_active: false,
            transaction_partitions: std::collections::BTreeSet::new(),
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

    pub fn transactional_id(&self) -> Option<&str> {
        self.transactional_id.as_deref()
    }

    pub fn transaction_active(&self) -> bool {
        self.transaction_active
    }

    /// Calls InitProducerId for the configured transactional id and resets per-partition
    /// idempotent sequences for the returned epoch.
    pub fn init_transactions(&mut self) -> Result<(), ConnectorError> {
        if self.transactional_id.is_none() {
            return Err(ConnectorError::Config(
                "Kafka transactional operations require transactional_id".into(),
            ));
        }
        if self.transaction_active {
            return Err(ConnectorError::Protocol(
                "cannot initialize Kafka transactions while a transaction is active".into(),
            ));
        }
        let (producer_id, producer_epoch) = self.client.init_producer_id()?;
        self.producer_id = producer_id;
        self.producer_epoch = producer_epoch;
        self.next_sequence.clear();
        Ok(())
    }

    pub fn begin_transaction(&mut self) -> Result<(), ConnectorError> {
        if self.transactional_id.is_none() {
            return Err(ConnectorError::Config(
                "Kafka transactional operations require transactional_id".into(),
            ));
        }
        if self.transaction_active {
            return Err(ConnectorError::Protocol(
                "Kafka transaction is already active".into(),
            ));
        }
        if self.producer_id < 0 {
            self.init_transactions()?;
        }
        self.transaction_partitions.clear();
        self.transaction_active = true;
        Ok(())
    }

    pub fn add_offsets_to_transaction(&mut self, group_id: &str) -> Result<(), ConnectorError> {
        if !self.transaction_active {
            return Err(ConnectorError::Config(
                "Kafka add_offsets_to_transaction requires an active transaction".into(),
            ));
        }
        let txn = self.transactional_id.clone().unwrap();
        match self.client.add_offsets_to_txn(
            &txn,
            self.producer_id,
            self.producer_epoch,
            group_id,
        ) {
            Ok(()) => Ok(()),
            Err(err) => {
                let _ = self.abort_transaction();
                Err(err)
            }
        }
    }

    /// Commits the active transaction with EndTxn(committed=true). If the commit request fails,
    /// an EndTxn(committed=false) abort is attempted before returning the original error.
    pub fn commit_transaction(&mut self) -> Result<(), ConnectorError> {
        if !self.transaction_active {
            return Err(ConnectorError::Config(
                "Kafka commit_transaction requires an active transaction".into(),
            ));
        }
        let txn = self.transactional_id.clone().unwrap();
        let result =
            self.client
                .end_txn(&txn, self.producer_id, self.producer_epoch, true);
        self.transaction_active = false;
        self.transaction_partitions.clear();
        match result {
            Ok(()) => Ok(()),
            Err(err) => {
                let _ = self
                    .client
                    .end_txn(&txn, self.producer_id, self.producer_epoch, false);
                Err(err)
            }
        }
    }

    pub fn abort_transaction(&mut self) -> Result<(), ConnectorError> {
        if !self.transaction_active {
            return Err(ConnectorError::Config(
                "Kafka abort_transaction requires an active transaction".into(),
            ));
        }
        let txn = self.transactional_id.clone().unwrap();
        let result =
            self.client
                .end_txn(&txn, self.producer_id, self.producer_epoch, false);
        self.transaction_active = false;
        self.transaction_partitions.clear();
        result
    }

    /// Encodes `records` into one v2 record batch and produces it, retrying via the client's
    /// retry policy. The same batch bytes/sequence are reused across retries. If transactional
    /// mode is configured, `begin_transaction` must be active; a failed produce/add-partition
    /// operation aborts the transaction (best-effort EndTxn abort) and returns the error.
    pub fn produce_records(
        &mut self,
        topic: &str,
        partition: i32,
        records: &[KafkaRecord],
    ) -> Result<ProduceResult, ConnectorError> {
        if self.transactional_id.is_some() && !self.transaction_active {
            return Err(ConnectorError::Config(
                "Kafka transactional producer requires begin_transaction before produce".into(),
            ));
        }
        if records.is_empty() {
            return Ok(ProduceResult {
                base_offset: 0,
                log_append_time_ms: -1,
            });
        }
        let outcome = (|| -> Result<ProduceResult, ConnectorError> {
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
        if self.transaction_active && !self.transaction_partitions.contains(&key) {
            let txn = self.transactional_id.clone().unwrap();
            if let Err(err) = self.client.add_partitions_to_txn(
                &txn,
                self.producer_id,
                self.producer_epoch,
                topic,
                partition,
            ) {
                let _ = self.abort_transaction();
                return Err(err);
            }
            self.transaction_partitions.insert(key.clone());
        }
        let idempotent = self.producer_id >= 0;
        let base_sequence = if idempotent {
            self.next_sequence.get(&key).copied().unwrap_or(0)
        } else {
            -1
        };
        let epoch = if idempotent { self.producer_epoch } else { -1 };
        let base_timestamp = records.iter().map(|r| r.timestamp).min().unwrap_or(0);
        let max_timestamp = records.iter().map(|r| r.timestamp).max().unwrap_or(0);
        let compression = self.client.config().compression;
        let batch = encode_record_batch_with_compression(
            records,
            0,
            if idempotent { self.producer_id } else { -1 },
            epoch,
            base_sequence,
            base_timestamp,
            max_timestamp,
            compression,
        )?;
        if batch.len() > self.client.config().max_frame_bytes {
            return Err(ConnectorError::Protocol(format!(
                "Kafka record batch size {} exceeds frame limit {}",
                batch.len(),
                self.client.config().max_frame_bytes
            )));
        }
        let result = match self.client.produce_batch(topic, partition, &batch) {
            Ok(result) => result,
            Err(err) => {
                if self.transaction_active {
                    let _ = self.abort_transaction();
                }
                return Err(err);
            }
        };
        if idempotent {
            let seq = self.next_sequence.entry(key).or_insert(0);
            let count = i32::try_from(records.len()).map_err(|_| {
                ConnectorError::Config("too many records in one Kafka batch".into())
            })?;
            *seq = seq.saturating_add(count);
        }
            Ok(result)
        })();
        if outcome.is_err() && self.transaction_active {
            let _ = self.abort_transaction();
        }
        outcome
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatStatus {
    Ok,
    Rejoin,
}

fn broker_code(err: &ConnectorError) -> Option<i16> {
    match err {
        ConnectorError::Broker { code, .. } => Some(*code),
        _ => None,
    }
}

/// Minimal Kafka consumer-group member state machine.
///
/// Supports single-topic subscriptions with deterministic range/round-robin style partition
/// assignment by the elected leader, stable broker-issued member ids, generation tracking,
/// rejoin on rebalance/unknown-member/illegal-generation, coordinator refresh on coordinator
/// errors, broker offset fetch/commit, and LeaveGroup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaConsumerGroup {
    group_id: String,
    member_id: String,
    generation_id: i32,
    leader_id: String,
    session_timeout_ms: i32,
    assignment: Vec<(String, Vec<i32>)>,
    coordinator_addr: Option<String>,
    needs_rejoin: bool,
}

impl KafkaConsumerGroup {
    pub fn new(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            member_id: String::new(),
            generation_id: -1,
            leader_id: String::new(),
            session_timeout_ms: 10_000,
            assignment: Vec::new(),
            coordinator_addr: None,
            needs_rejoin: true,
        }
    }

    pub fn with_session_timeout_ms(mut self, session_timeout_ms: i32) -> Self {
        self.session_timeout_ms = session_timeout_ms.max(1);
        self
    }

    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    pub fn generation_id(&self) -> i32 {
        self.generation_id
    }

    pub fn assignment(&self) -> &[(String, Vec<i32>)] {
        &self.assignment
    }

    pub fn assigned_partitions(&self, topic: &str) -> Vec<i32> {
        let mut partitions = self
            .assignment
            .iter()
            .find(|(t, _)| t == topic)
            .map(|(_, p)| p.clone())
            .unwrap_or_default();
        partitions.sort_unstable();
        partitions
    }

    pub fn needs_rejoin(&self) -> bool {
        self.needs_rejoin
    }

    fn refresh_coordinator(&mut self, client: &mut KafkaClient) -> Result<String, ConnectorError> {
        let coordinator = client.find_coordinator(&self.group_id)?;
        let addr = coordinator.addr();
        self.coordinator_addr = Some(addr.clone());
        Ok(addr)
    }

    fn coordinator_request<T>(
        &mut self,
        client: &mut KafkaClient,
        mut f: impl FnMut(&mut KafkaClient, &str) -> Result<T, ConnectorError>,
    ) -> Result<T, ConnectorError> {
        let mut refreshes = 0u32;
        loop {
            let addr = match &self.coordinator_addr {
                Some(addr) => addr.clone(),
                None => self.refresh_coordinator(client)?,
            };
            match f(client, &addr) {
                Err(ConnectorError::Broker { code, message })
                    if matches!(
                        code,
                        ERROR_NOT_COORDINATOR
                            | ERROR_COORDINATOR_LOAD_IN_PROGRESS
                            | ERROR_COORDINATOR_NOT_AVAILABLE
                    ) =>
                {
                    if refreshes < 2 {
                        self.coordinator_addr = None;
                        refreshes += 1;
                        continue;
                    }
                    return Err(ConnectorError::Broker { code, message });
                }
                other => return other,
            }
        }
    }

    fn build_assignments(
        &self,
        client: &mut KafkaClient,
        members: &[JoinGroupMember],
        fallback_topic: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, ConnectorError> {
        let mut sorted: Vec<&JoinGroupMember> = members.iter().collect();
        sorted.sort_by(|a, b| a.member_id.cmp(&b.member_id));
        if sorted.is_empty() {
            return Err(ConnectorError::Protocol(
                "JoinGroup leader received no group members".into(),
            ));
        }
        let mut subscriptions: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut all_topics: BTreeSet<String> = BTreeSet::new();
        for member in &sorted {
            let topics = decode_consumer_subscription(&member.metadata)?;
            let set: BTreeSet<String> = topics.into_iter().collect();
            for topic in &set {
                all_topics.insert(topic.clone());
            }
            subscriptions.insert(member.member_id.clone(), set);
        }
        if all_topics.is_empty() {
            all_topics.insert(fallback_topic.to_string());
        }
        let topic_list: Vec<String> = all_topics.iter().cloned().collect();
        let metadata = client.metadata(Some(&topic_list))?;
        let mut assignments: BTreeMap<String, BTreeMap<String, Vec<i32>>> = sorted
            .iter()
            .map(|m| (m.member_id.clone(), BTreeMap::new()))
            .collect();
        for topic in &topic_list {
            let topic_meta = metadata
                .topics
                .iter()
                .find(|t| &t.topic == topic)
                .ok_or_else(|| {
                    ConnectorError::Protocol(format!(
                        "Kafka metadata missing topic {topic} during group assignment"
                    ))
                })?;
            if topic_meta.error_code != 0 {
                return Err(broker_error(topic_meta.error_code, "Metadata"));
            }
            let mut partitions: Vec<i32> =
                topic_meta.partitions.iter().map(|p| p.partition).collect();
            partitions.sort_unstable();
            partitions.dedup();
            let candidates: Vec<String> = sorted
                .iter()
                .filter(|m| {
                    subscriptions
                        .get(&m.member_id)
                        .is_some_and(|s| s.contains(topic))
                })
                .map(|m| m.member_id.clone())
                .collect();
            if candidates.is_empty() {
                continue;
            }
            for (idx, partition) in partitions.into_iter().enumerate() {
                let member = &candidates[idx % candidates.len()];
                assignments
                    .get_mut(member)
                    .expect("assignment member present")
                    .entry(topic.clone())
                    .or_default()
                    .push(partition);
            }
        }
        let mut out = Vec::with_capacity(sorted.len());
        for member in &sorted {
            let map = &assignments[&member.member_id];
            let list: Vec<(String, Vec<i32>)> = map
                .iter()
                .map(|(topic, partitions)| (topic.clone(), partitions.clone()))
                .collect();
            out.push((member.member_id.clone(), encode_consumer_assignment(&list)));
        }
        Ok(out)
    }

    /// Joins the group (and syncs the assignment). Stores the broker-issued member id for reuse
    /// across heartbeats and subsequent polls; UNKNOWN_MEMBER_ID clears it and retries with an
    /// empty member id.
    pub fn ensure_joined(
        &mut self,
        client: &mut KafkaClient,
        topic: &str,
    ) -> Result<Vec<(String, Vec<i32>)>, ConnectorError> {
        let mut attempts = 0u32;
        loop {
            attempts += 1;
            if attempts > 4 {
                return Err(ConnectorError::Protocol(
                    "Kafka consumer group join exceeded retry limit after rebalance errors".into(),
                ));
            }
            let request = JoinGroupRequest {
                group_id: self.group_id.clone(),
                session_timeout_ms: self.session_timeout_ms,
                member_id: self.member_id.clone(),
                protocol_type: CONSUMER_PROTOCOL_TYPE.to_string(),
                protocols: vec![JoinGroupProtocol {
                    name: CONSUMER_PROTOCOL_RANGE.to_string(),
                    metadata: encode_consumer_subscription(&[topic.to_string()]),
                }],
            };
            let response = match self
                .coordinator_request(client, |c, addr| c.join_group(addr, &request))
            {
                Ok(response) => response,
                Err(err) => {
                    if let Some(code) = broker_code(&err) {
                        if matches!(
                            code,
                            ERROR_UNKNOWN_MEMBER_ID
                                | ERROR_ILLEGAL_GENERATION
                                | ERROR_REBALANCE_IN_PROGRESS
                        ) {
                            if code == ERROR_UNKNOWN_MEMBER_ID {
                                self.member_id.clear();
                            }
                            self.generation_id = -1;
                            self.needs_rejoin = true;
                            continue;
                        }
                    }
                    return Err(err);
                }
            };
            if response.member_id.is_empty() || response.generation_id < 0 {
                return Err(ConnectorError::Protocol(
                    "JoinGroup returned empty member id or negative generation".into(),
                ));
            }
            self.member_id = response.member_id.clone();
            self.generation_id = response.generation_id;
            self.leader_id = response.leader_id.clone();
            let assignments = if response.leader_id == response.member_id {
                self.build_assignments(client, &response.members, topic)?
            } else {
                Vec::new()
            };
            let sync_request = SyncGroupRequest {
                group_id: self.group_id.clone(),
                generation_id: self.generation_id,
                member_id: self.member_id.clone(),
                assignments,
            };
            match self.coordinator_request(client, |c, addr| c.sync_group(addr, &sync_request)) {
                Ok(bytes) => {
                    let assignment = decode_consumer_assignment(&bytes)?;
                    self.assignment = assignment;
                    self.needs_rejoin = false;
                    return Ok(self.assignment.clone());
                }
                Err(err) => {
                    if let Some(code) = broker_code(&err) {
                        if matches!(
                            code,
                            ERROR_UNKNOWN_MEMBER_ID
                                | ERROR_ILLEGAL_GENERATION
                                | ERROR_REBALANCE_IN_PROGRESS
                        ) {
                            if code == ERROR_UNKNOWN_MEMBER_ID {
                                self.member_id.clear();
                            }
                            self.generation_id = -1;
                            self.needs_rejoin = true;
                            continue;
                        }
                    }
                    return Err(err);
                }
            }
        }
    }

    pub fn heartbeat(
        &mut self,
        client: &mut KafkaClient,
    ) -> Result<HeartbeatStatus, ConnectorError> {
        if self.member_id.is_empty() || self.generation_id < 0 {
            self.needs_rejoin = true;
            return Ok(HeartbeatStatus::Rejoin);
        }
        let group_id = self.group_id.clone();
        let member_id = self.member_id.clone();
        let generation_id = self.generation_id;
        match self.coordinator_request(client, |c, addr| {
            c.heartbeat(addr, &group_id, generation_id, &member_id)
        }) {
            Ok(()) => Ok(HeartbeatStatus::Ok),
            Err(err) => {
                if let Some(code) = broker_code(&err) {
                    if matches!(
                        code,
                        ERROR_UNKNOWN_MEMBER_ID
                            | ERROR_ILLEGAL_GENERATION
                            | ERROR_REBALANCE_IN_PROGRESS
                    ) {
                        if code == ERROR_UNKNOWN_MEMBER_ID {
                            self.member_id.clear();
                        }
                        self.generation_id = -1;
                        self.needs_rejoin = true;
                        return Ok(HeartbeatStatus::Rejoin);
                    }
                }
                Err(err)
            }
        }
    }

    pub fn fetch_offsets(
        &mut self,
        client: &mut KafkaClient,
        topic: &str,
        partitions: &[i32],
    ) -> Result<BTreeMap<(String, i32), i64>, ConnectorError> {
        let mut out = BTreeMap::new();
        if partitions.is_empty() {
            return Ok(out);
        }
        let request = OffsetFetchRequest {
            group_id: self.group_id.clone(),
            topics: vec![(topic.to_string(), partitions.to_vec())],
        };
        let response = self.coordinator_request(client, |c, addr| c.offset_fetch(addr, &request))?;
        for topic_entry in &response.topics {
            for partition in &topic_entry.partitions {
                if partition.error_code != 0 {
                    return Err(broker_error(
                        partition.error_code,
                        &format!(
                            "OffsetFetch {}[{}]",
                            topic_entry.topic, partition.partition
                        ),
                    ));
                }
                if partition.offset >= 0 {
                    out.insert(
                        (topic_entry.topic.clone(), partition.partition),
                        partition.offset,
                    );
                }
            }
        }
        Ok(out)
    }

    /// Commits offsets for the group. Returns `Ok(true)` if the broker reported that the group
    /// must rejoin (rebalance/illegal generation/unknown member).
    pub fn commit_offsets(
        &mut self,
        client: &mut KafkaClient,
        offsets: &BTreeMap<(String, i32), i64>,
    ) -> Result<bool, ConnectorError> {
        if offsets.is_empty() {
            return Ok(false);
        }
        let mut by_topic: BTreeMap<String, Vec<OffsetCommitPartition>> = BTreeMap::new();
        for ((topic, partition), offset) in offsets {
            by_topic
                .entry(topic.clone())
                .or_default()
                .push(OffsetCommitPartition {
                    partition: *partition,
                    offset: *offset,
                    metadata: None,
                });
        }
        let request = OffsetCommitRequest {
            group_id: self.group_id.clone(),
            generation_id: self.generation_id,
            member_id: self.member_id.clone(),
            retention_time_ms: -1,
            topics: by_topic.into_iter().collect(),
        };
        let mut coordinator_retries = 0u32;
        loop {
            let response = match self.coordinator_request(client, |c, addr| {
                c.offset_commit(addr, &request)
            }) {
                Ok(response) => response,
                Err(err) => return Err(err),
            };
            match response.first_error() {
                None => return Ok(false),
                Some((code, topic, partition)) => {
                    if matches!(
                        code,
                        ERROR_NOT_COORDINATOR
                            | ERROR_COORDINATOR_LOAD_IN_PROGRESS
                            | ERROR_COORDINATOR_NOT_AVAILABLE
                    ) {
                        if coordinator_retries < 2 {
                            self.coordinator_addr = None;
                            coordinator_retries += 1;
                            continue;
                        }
                        return Err(broker_error(code, "OffsetCommit coordinator"));
                    }
                    if matches!(
                        code,
                        ERROR_ILLEGAL_GENERATION
                            | ERROR_UNKNOWN_MEMBER_ID
                            | ERROR_REBALANCE_IN_PROGRESS
                    ) {
                        if code == ERROR_UNKNOWN_MEMBER_ID {
                            self.member_id.clear();
                        }
                        self.generation_id = -1;
                        self.needs_rejoin = true;
                        return Ok(true);
                    }
                    return Err(broker_error(
                        code,
                        &format!("OffsetCommit {topic}[{partition}]"),
                    ));
                }
            }
        }
    }

    pub fn leave(&mut self, client: &mut KafkaClient) -> Result<(), ConnectorError> {
        let result = if self.member_id.is_empty() {
            Ok(())
        } else {
            let group_id = self.group_id.clone();
            let member_id = self.member_id.clone();
            self.coordinator_request(client, |c, addr| {
                c.leave_group(addr, &group_id, &member_id)
            })
        };
        self.member_id.clear();
        self.generation_id = -1;
        self.assignment.clear();
        self.needs_rejoin = true;
        result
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
    /// Optional consumer group id. When set, the source joins the group, consumes every
    /// partition deterministically assigned to it for `topic`, and commits offsets to the broker.
    pub group_id: Option<String>,
    pub session_timeout_ms: i32,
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
            group_id: None,
            session_timeout_ms: 10_000,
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

    pub fn with_group_id(mut self, group_id: impl Into<String>) -> Self {
        self.group_id = Some(group_id.into());
        self
    }

    pub fn with_session_timeout_ms(mut self, session_timeout_ms: i32) -> Self {
        self.session_timeout_ms = session_timeout_ms.max(1);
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

fn format_kafka_group_token(topic: &str, offsets: &BTreeMap<i32, i64>) -> String {
    let mut token = format!("kafka-group:{topic}");
    for (partition, offset) in offsets {
        token.push_str(&format!(":{partition}={offset}"));
    }
    token
}

fn parse_kafka_group_token(
    token: &str,
    topic: &str,
) -> Result<BTreeMap<i32, i64>, ConnectorError> {
    let mut offsets = BTreeMap::new();
    if token.is_empty() {
        return Ok(offsets);
    }
    if let Some(rest) = token.strip_prefix("kafka-group:") {
        let mut parts = rest.split(':');
        let token_topic = parts.next().unwrap_or("");
        if token_topic != topic {
            return Err(ConnectorError::Config(format!(
                "Kafka group checkpoint is for topic {token_topic}, configured for {topic}"
            )));
        }
        for part in parts {
            let (partition_raw, offset_raw) = part.split_once('=').ok_or_else(|| {
                ConnectorError::Config(format!("invalid Kafka group resume token \"{token}\""))
            })?;
            let partition = partition_raw.parse::<i32>().map_err(|_| {
                ConnectorError::Config(format!("invalid Kafka group resume token \"{token}\""))
            })?;
            let offset = offset_raw.parse::<i64>().map_err(|_| {
                ConnectorError::Config(format!("invalid Kafka group resume token \"{token}\""))
            })?;
            if partition < 0 || offset < 0 {
                return Err(ConnectorError::Config(format!(
                    "invalid negative Kafka partition/offset in token \"{token}\""
                )));
            }
            if offsets.insert(partition, offset).is_some() {
                return Err(ConnectorError::Config(format!(
                    "duplicate Kafka partition {partition} in token \"{token}\""
                )));
            }
        }
        return Ok(offsets);
    }
    // Accept a legacy single-partition checkpoint token in group mode.
    if let Some(raw) = token.strip_prefix("kafka:") {
        let (topic_partition, offset_raw) = raw.rsplit_once(':').ok_or_else(|| {
            ConnectorError::Config(format!("invalid Kafka resume token \"{token}\""))
        })?;
        let (topic_raw, partition_raw) = topic_partition.rsplit_once(':').ok_or_else(|| {
            ConnectorError::Config(format!("invalid Kafka resume token \"{token}\""))
        })?;
        if topic_raw != topic {
            return Err(ConnectorError::Config(format!(
                "Kafka checkpoint is for topic {topic_raw}, configured for {topic}"
            )));
        }
        let partition = partition_raw.parse::<i32>().map_err(|_| {
            ConnectorError::Config(format!("invalid Kafka resume token \"{token}\""))
        })?;
        let offset = offset_raw.parse::<i64>().map_err(|_| {
            ConnectorError::Config(format!("invalid Kafka resume token \"{token}\""))
        })?;
        if partition < 0 || offset < 0 {
            return Err(ConnectorError::Config(format!(
                "invalid negative Kafka offset in token \"{token}\""
            )));
        }
        offsets.insert(partition, offset);
        return Ok(offsets);
    }
    Err(ConnectorError::Config(format!(
        "invalid Kafka group resume token \"{token}\""
    )))
}

fn ingest_kafka_record<E: Environment>(
    engine: &mut TableEngine<E>,
    mapping: &SourceMapping,
    checkpoint: &mut SourceCheckpoint,
    report: &mut IngestReport,
    record_line: u64,
    topic: &str,
    partition: i32,
    record: &KafkaRecord,
    options: &IngestOptions,
) -> Result<(), ConnectorError> {
    let value = match &record.value {
        Some(value) => value,
        None => return Ok(()), // Tombstone records carry no JSON payload; skip them.
    };
    let text = match std::str::from_utf8(value) {
        Ok(text) => text,
        Err(_) => {
            let err = ConnectorError::malformed(
                record_line,
                "Kafka record value is not valid UTF-8",
            );
            return handle_record_error(err, record_line, report, options.strict);
        }
    };
    let mut source_record = match parse_source_record(text) {
        Ok(record) => record,
        Err(err) => return handle_record_error(err, record_line, report, options.strict),
    };
    if source_record.id.is_none() {
        source_record.id = Some(format!("kafka:{topic}:{partition}:{}", record.offset));
    }
    process_source_record(
        engine,
        mapping,
        checkpoint,
        report,
        record_line,
        &source_record,
        options.strict,
    )
}

/// Consumes JSON source records from one Kafka topic (one fixed partition, or all
/// deterministically assigned partitions when a consumer group is configured).
pub struct KafkaSource {
    pub config: KafkaSourceConfig,
    client: KafkaClient,
    group: Option<KafkaConsumerGroup>,
}

impl KafkaSource {
    pub fn new(config: KafkaSourceConfig) -> Self {
        let client = KafkaClient::new(config.client.clone());
        let group = config.group_id.as_ref().map(|group_id| {
            KafkaConsumerGroup::new(group_id).with_session_timeout_ms(config.session_timeout_ms)
        });
        Self {
            config,
            client,
            group,
        }
    }

    pub fn last_trace(&self) -> &RetryTrace {
        self.client.last_trace()
    }

    pub fn client(&self) -> &KafkaClient {
        &self.client
    }

    pub fn consumer_group(&self) -> Option<&KafkaConsumerGroup> {
        self.group.as_ref()
    }

    pub fn leave_group(&mut self) -> Result<(), ConnectorError> {
        match self.group.as_mut() {
            Some(group) => group.leave(&mut self.client),
            None => Ok(()),
        }
    }

    pub fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        if self.group.is_some() {
            self.poll_group_impl(engine, mapping, checkpoint_path, options)
        } else {
            self.poll_single_impl(engine, mapping, checkpoint_path, options)
        }
    }

    fn resolve_start_offset(
        &mut self,
        topic: &str,
        partition: i32,
    ) -> Result<i64, ConnectorError> {
        match self.config.start_offset {
            KafkaStartOffset::Offset(offset) => Ok(offset),
            KafkaStartOffset::Earliest => self.client.list_offset(topic, partition, -2),
            KafkaStartOffset::Latest => self.client.list_offset(topic, partition, -1),
        }
    }

    fn poll_single_impl<E: Environment>(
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
                let start = self.resolve_start_offset(&topic, partition)?;
                SourceCheckpoint::new(kafka_token(&topic, partition, start))
            }
        };
        let mut next_offset = if checkpoint.token.is_empty() {
            self.resolve_start_offset(&topic, partition)?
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
        for record in &fetch.records {
            if record.offset < next_offset {
                continue;
            }
            record_line += 1;
            match ingest_kafka_record(
                engine,
                mapping,
                &mut checkpoint,
                &mut report,
                record_line,
                &topic,
                partition,
                record,
                options,
            ) {
                Ok(()) => next_offset = record.offset + 1,
                Err(err) => {
                    checkpoint.token = kafka_token(&topic, partition, record.offset);
                    let _ = checkpoint.save(checkpoint_path);
                    return Err(err);
                }
            }
        }
        checkpoint.token = kafka_token(&topic, partition, next_offset);
        checkpoint.save(checkpoint_path)?;
        report.token = checkpoint.token.clone();
        Ok(report)
    }

    fn poll_group_impl<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        let topic = self.config.topic.clone();
        let start_offset = self.config.start_offset;
        let max_wait_ms = self.config.max_wait_ms;
        let min_bytes = self.config.min_bytes;
        let max_bytes = self.config.max_bytes;
        let client = &mut self.client;
        let group = self
            .group
            .as_mut()
            .ok_or_else(|| ConnectorError::Config("Kafka group state missing".into()))?;
        if group.group_id().trim().is_empty() {
            return Err(ConnectorError::Config(
                "Kafka consumer group id must not be empty".into(),
            ));
        }
        if group.needs_rejoin() {
            group.ensure_joined(client, &topic)?;
        }
        if matches!(group.heartbeat(client)?, HeartbeatStatus::Rejoin) {
            group.ensure_joined(client, &topic)?;
        }
        let assigned = group.assigned_partitions(&topic);
        let mut checkpoint =
            SourceCheckpoint::load(checkpoint_path)?.unwrap_or_else(|| SourceCheckpoint::new(""));
        let mut local_offsets = parse_kafka_group_token(&checkpoint.token, &topic)?;
        let mut report = IngestReport::default();
        if assigned.is_empty() {
            let token = format_kafka_group_token(&topic, &local_offsets);
            checkpoint.token = token.clone();
            checkpoint.save(checkpoint_path)?;
            report.token = token;
            return Ok(report);
        }
        let committed = group.fetch_offsets(client, &topic, &assigned)?;
        for partition in &assigned {
            let start = match committed.get(&(topic.clone(), *partition)).copied() {
                Some(offset) if offset >= 0 => offset,
                _ => match local_offsets.get(partition).copied() {
                    Some(offset) => offset,
                    None => match start_offset {
                        KafkaStartOffset::Offset(offset) => offset,
                        KafkaStartOffset::Earliest => {
                            client.list_offset(&topic, *partition, -2)?
                        }
                        KafkaStartOffset::Latest => {
                            client.list_offset(&topic, *partition, -1)?
                        }
                    },
                },
            };
            local_offsets.insert(*partition, start);
        }
        let mut fatal: Option<ConnectorError> = None;
        let mut record_line = 0u64;
        for partition in &assigned {
            let mut next_offset = local_offsets[partition];
            let fetch = match client.fetch(
                &topic,
                *partition,
                next_offset,
                max_wait_ms,
                min_bytes,
                max_bytes,
            ) {
                Ok(fetch) => fetch,
                Err(err) => {
                    fatal = Some(err);
                    break;
                }
            };
            for record in &fetch.records {
                if record.offset < next_offset {
                    continue;
                }
                record_line += 1;
                match ingest_kafka_record(
                    engine,
                    mapping,
                    &mut checkpoint,
                    &mut report,
                    record_line,
                    &topic,
                    *partition,
                    record,
                    options,
                ) {
                    Ok(()) => next_offset = record.offset + 1,
                    Err(err) => {
                        local_offsets.insert(*partition, record.offset);
                        fatal = Some(err);
                        break;
                    }
                }
            }
            if fatal.is_some() {
                break;
            }
            local_offsets.insert(*partition, next_offset);
        }
        let token = format_kafka_group_token(&topic, &local_offsets);
        checkpoint.token = token.clone();
        let save_result = checkpoint.save(checkpoint_path);
        let mut commit_map = BTreeMap::new();
        for partition in &assigned {
            if let Some(offset) = local_offsets.get(partition).copied() {
                commit_map.insert((topic.clone(), *partition), offset);
            }
        }
        let commit_result = group.commit_offsets(client, &commit_map);
        report.token = token;
        if let Some(err) = fatal {
            return Err(err);
        }
        save_result?;
        match commit_result? {
            true => {
                // Broker reported rebalance/generation loss; next poll rejoins before fetching.
            }
            false => {}
        }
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
        self.poll(engine, mapping, checkpoint_path, options)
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
