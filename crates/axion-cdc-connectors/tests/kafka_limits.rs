use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use axion_cdc_connectors::kafka_protocol::*;
use axion_cdc_connectors::{
    ConnectorError, IngestOptions, KafkaClient, KafkaClientConfig, KafkaProducer, KafkaSource,
    KafkaSourceConfig, KafkaStartOffset, RetryPolicy, SourceCheckpoint, SourceMapping,
};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{TableEngine, Value};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_cdc_kafka_limits_{}_{}_{}",
            label,
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create_items(engine: &mut TableEngine<SimEnv>) {
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT DEFAULT 0);")
        .unwrap();
}

fn row_values(engine: &TableEngine<SimEnv>) -> Vec<Vec<Value>> {
    let mut rows = engine.scan_table("items").unwrap();
    rows.sort_by_key(|row| match &row[0] {
        Value::Int(v) => *v,
        _ => 0,
    });
    rows
}

fn json_record(id: i64, name: &str, qty: i64) -> Vec<u8> {
    format!(r#"{{"op":"upsert","data":{{"id":{id},"name":"{name}","qty":{qty}}}}}"#).into_bytes()
}

// ---------------------------------------------------------------------------
// Mock broker: compression, group coordinator, transactions
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct MockMember {
    metadata: Vec<u8>,
    assignment: Vec<u8>,
}

#[derive(Clone, Default)]
struct MockGroup {
    generation: i32,
    members: BTreeMap<String, MockMember>,
    leader: String,
    rebalance_pending: bool,
}

#[derive(Clone)]
struct MockProducer {
    id: i64,
    epoch: i16,
    transactional_id: Option<String>,
}

struct KafkaMockState {
    addr: SocketAddr,
    log: Vec<String>,
    records: BTreeMap<(String, i32), Vec<KafkaRecord>>,
    fetch_codec: KafkaCompression,
    raw_fetch: BTreeMap<(String, i32), Vec<u8>>,
    groups: BTreeMap<String, MockGroup>,
    committed: BTreeMap<(String, String, i32), i64>,
    next_member: u64,
    not_coordinator_once: bool,
    fail_produce: usize,
    fail_produce_code: i16,
    fail_add_partitions: Option<i16>,
    fail_end_txn_commit: bool,
    fail_commit_once: Option<i16>,
    next_producer_id: i64,
    producer: Option<MockProducer>,
    txn_partitions: BTreeSet<(String, i32)>,
}

impl Default for KafkaMockState {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:0".parse().unwrap(),
            log: Vec::new(),
            records: BTreeMap::new(),
            fetch_codec: KafkaCompression::None,
            raw_fetch: BTreeMap::new(),
            groups: BTreeMap::new(),
            committed: BTreeMap::new(),
            next_member: 0,
            not_coordinator_once: false,
            fail_produce: 0,
            fail_produce_code: 0,
            fail_add_partitions: None,
            fail_end_txn_commit: false,
            fail_commit_once: None,
            next_producer_id: 100,
            producer: None,
            txn_partitions: BTreeSet::new(),
        }
    }
}

struct KafkaLimitsMock {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    state: Arc<Mutex<KafkaMockState>>,
    handle: Option<JoinHandle<()>>,
}

impl KafkaLimitsMock {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let mut initial = KafkaMockState::default();
        initial.addr = addr;
        let state = Arc::new(Mutex::new(initial));
        let state_thread = state.clone();
        let handle = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                        let state = state_thread.clone();
                        thread::spawn(move || {
                            kafka_limits_conn(&mut stream, &state);
                        });
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            state,
            handle: Some(handle),
        }
    }

    fn push_record(&self, topic: &str, partition: i32, value: &[u8]) {
        let mut state = self.state.lock().unwrap();
        let records = state.records.entry((topic.to_string(), partition)).or_default();
        let offset = records.len() as i64;
        records.push(KafkaRecord {
            offset,
            timestamp: 1000 + offset,
            key: None,
            value: Some(value.to_vec()),
            headers: Vec::new(),
        });
    }

    fn log(&self) -> Vec<String> {
        self.state.lock().unwrap().log.clone()
    }

    fn records(&self, topic: &str, partition: i32) -> Vec<KafkaRecord> {
        self.state
            .lock()
            .unwrap()
            .records
            .get(&(topic.to_string(), partition))
            .cloned()
            .unwrap_or_default()
    }

    fn set_fetch_codec(&self, codec: KafkaCompression) {
        self.state.lock().unwrap().fetch_codec = codec;
    }

    fn set_raw_fetch(&self, topic: &str, partition: i32, bytes: Vec<u8>) {
        self.state
            .lock()
            .unwrap()
            .raw_fetch
            .insert((topic.to_string(), partition), bytes);
    }

    fn set_not_coordinator_once(&self) {
        self.state.lock().unwrap().not_coordinator_once = true;
    }

    fn set_fail_produce(&self, times: usize, code: i16) {
        let mut state = self.state.lock().unwrap();
        state.fail_produce = times;
        state.fail_produce_code = code;
    }

    fn set_fail_add_partitions(&self, code: i16) {
        self.state.lock().unwrap().fail_add_partitions = Some(code);
    }

    fn set_fail_end_txn_commit(&self, fail: bool) {
        self.state.lock().unwrap().fail_end_txn_commit = fail;
    }

    fn set_fail_commit_once(&self, code: i16) {
        self.state.lock().unwrap().fail_commit_once = Some(code);
    }

    fn force_rebalance_extra_member(&self, group: &str, member_id: &str, metadata: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        let g = state.groups.entry(group.to_string()).or_default();
        g.members.insert(
            member_id.to_string(),
            MockMember {
                metadata,
                assignment: Vec::new(),
            },
        );
        g.rebalance_pending = true;
    }

    fn forget_group_members(&self, group: &str) {
        let mut state = self.state.lock().unwrap();
        if let Some(g) = state.groups.get_mut(group) {
            g.members.clear();
            g.leader.clear();
        }
    }

    fn committed(&self, group: &str, topic: &str, partition: i32) -> Option<i64> {
        self.state
            .lock()
            .unwrap()
            .committed
            .get(&(group.to_string(), topic.to_string(), partition))
            .copied()
    }

    fn add_partitions_logged(&self) -> Vec<(String, i32)> {
        let state = self.state.lock().unwrap();
        state.txn_partitions.iter().cloned().collect()
    }
}

impl Drop for KafkaLimitsMock {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn encode_join_error(code: i16) -> Vec<u8> {
    encode_join_group_response(&JoinGroupResponse {
        error_code: code,
        generation_id: -1,
        group_protocol: String::new(),
        leader_id: String::new(),
        member_id: String::new(),
        members: Vec::new(),
    })
}

fn kafka_limits_conn(stream: &mut TcpStream, state: &Arc<Mutex<KafkaMockState>>) {
    loop {
        let payload = match read_frame(stream) {
            Ok(Some(payload)) => payload,
            _ => return,
        };
        let request = match decode_request(&payload) {
            Ok(request) => request,
            Err(_) => return,
        };
        let mut st = state.lock().unwrap();
        let addr = st.addr;
        let response_body = match (request.api_key, request.api_version) {
            (API_API_VERSIONS, 0) => encode_api_versions_response(&ApiVersionsResponse {
                error_code: 0,
                versions: vec![
                    ApiVersionRange {
                        api_key: API_PRODUCE,
                        min_version: 0,
                        max_version: 3,
                    },
                    ApiVersionRange {
                        api_key: API_FETCH,
                        min_version: 0,
                        max_version: 4,
                    },
                    ApiVersionRange {
                        api_key: API_LIST_OFFSETS,
                        min_version: 0,
                        max_version: 2,
                    },
                    ApiVersionRange {
                        api_key: API_METADATA,
                        min_version: 0,
                        max_version: 1,
                    },
                    ApiVersionRange {
                        api_key: API_FIND_COORDINATOR,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_JOIN_GROUP,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_SYNC_GROUP,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_HEARTBEAT,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_LEAVE_GROUP,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_OFFSET_FETCH,
                        min_version: 0,
                        max_version: 1,
                    },
                    ApiVersionRange {
                        api_key: API_OFFSET_COMMIT,
                        min_version: 0,
                        max_version: 2,
                    },
                    ApiVersionRange {
                        api_key: API_INIT_PRODUCER_ID,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_ADD_PARTITIONS_TO_TXN,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_ADD_OFFSETS_TO_TXN,
                        min_version: 0,
                        max_version: 0,
                    },
                    ApiVersionRange {
                        api_key: API_END_TXN,
                        min_version: 0,
                        max_version: 0,
                    },
                ],
            }),
            (API_FIND_COORDINATOR, 0) => {
                let key = match decode_find_coordinator_request_body(&request.body) {
                    Ok(k) => k,
                    Err(_) => return,
                };
                st.log.push(format!("find_coordinator {key}"));
                encode_find_coordinator_response(
                    0,
                    &Coordinator {
                        node_id: 0,
                        host: addr.ip().to_string(),
                        port: addr.port() as i32,
                    },
                )
            }
            (API_METADATA, 0) => {
                let requested = match decode_metadata_request_body(&request.body) {
                    Ok(t) => t,
                    Err(_) => return,
                };
                st.log.push(format!("metadata {requested:?}"));
                let mut topic_names = requested.clone();
                if topic_names.is_empty() {
                    for (topic, _) in st.records.keys() {
                        if !topic_names.iter().any(|t| t == topic) {
                            topic_names.push(topic.clone());
                        }
                    }
                }
                let topics = topic_names
                    .into_iter()
                    .map(|topic| TopicMetadata {
                        error_code: 0,
                        topic,
                        partitions: vec![
                            PartitionMetadata {
                                error_code: 0,
                                partition: 0,
                                leader: 0,
                                replicas: vec![0],
                                isr: vec![0],
                            },
                            PartitionMetadata {
                                error_code: 0,
                                partition: 1,
                                leader: 0,
                                replicas: vec![0],
                                isr: vec![0],
                            },
                        ],
                    })
                    .collect();
                encode_metadata_response(&MetadataResponse {
                    brokers: vec![Broker {
                        node_id: 0,
                        host: addr.ip().to_string(),
                        port: addr.port() as i32,
                    }],
                    topics,
                })
            }
            (API_LIST_OFFSETS, 0) => {
                let (topic, partition, timestamp) =
                    match decode_list_offsets_request_body(&request.body) {
                        Ok(parsed) => parsed,
                        Err(_) => return,
                    };
                st.log
                    .push(format!("list_offsets {topic}[{partition}] ts={timestamp}"));
                let len = st
                    .records
                    .get(&(topic.clone(), partition))
                    .map(|v| v.len() as i64)
                    .unwrap_or(0);
                let offset = if timestamp == -2 {
                    0
                } else if timestamp == -1 {
                    len
                } else {
                    timestamp.min(len)
                };
                encode_list_offsets_response(&topic, partition, 0, &[offset])
            }
            (API_PRODUCE, 3) => {
                let produce = match decode_produce_request_body(&request.body) {
                    Ok(produce) => produce,
                    Err(_) => return,
                };
                let header_id = |range: std::ops::Range<usize>, default: i64| -> i64 {
                    if produce.records.len() >= range.end {
                        i64::from_be_bytes(
                            produce.records[range].try_into().unwrap(),
                        )
                    } else {
                        default
                    }
                };
                let producer_id = header_id(43..51, -1);
                let producer_epoch = if produce.records.len() >= 53 {
                    i16::from_be_bytes(produce.records[51..53].try_into().unwrap())
                } else {
                    -1
                };
                let base_sequence = if produce.records.len() >= 57 {
                    i32::from_be_bytes(produce.records[53..57].try_into().unwrap())
                } else {
                    -1
                };
                st.log.push(format!(
                    "produce {}[{}] txn={} pid={} epoch={} seq={}",
                    produce.topic,
                    produce.partition,
                    produce.transactional_id.as_deref().unwrap_or("-"),
                    producer_id,
                    producer_epoch,
                    base_sequence
                ));
                if st.fail_produce > 0 {
                    st.fail_produce -= 1;
                    let code = st.fail_produce_code;
                    encode_produce_response(
                        &produce.topic,
                        produce.partition,
                        code,
                        &ProduceResult {
                            base_offset: -1,
                            log_append_time_ms: -1,
                        },
                    )
                } else {
                    let records = match decode_record_batches_with_limits(
                        &produce.records,
                        8 * 1024 * 1024,
                        8 * 1024 * 1024,
                    ) {
                        Ok(records) => records,
                        Err(err) => {
                            st.log.push(format!("produce_decode_error {err}"));
                            return;
                        }
                    };
                    let key = (produce.topic.clone(), produce.partition);
                    let existing = st.records.entry(key).or_default();
                    let base = existing.len() as i64;
                    for (idx, mut record) in records.into_iter().enumerate() {
                        record.offset = base + idx as i64;
                        existing.push(record);
                    }
                    encode_produce_response(
                        &produce.topic,
                        produce.partition,
                        0,
                        &ProduceResult {
                            base_offset: base,
                            log_append_time_ms: -1,
                        },
                    )
                }
            }
            (API_FETCH, 4) => {
                let fetch = match decode_fetch_request_body(&request.body) {
                    Ok(fetch) => fetch,
                    Err(_) => return,
                };
                st.log.push(format!(
                    "fetch {}[{}] offset={}",
                    fetch.topic, fetch.partition, fetch.offset
                ));
                let key = (fetch.topic.clone(), fetch.partition);
                let all = st.records.get(&key).cloned().unwrap_or_default();
                let high_watermark = all.len() as i64;
                let batch = if let Some(raw) = st.raw_fetch.get(&key) {
                    raw.clone()
                } else {
                    let batch_records: Vec<KafkaRecord> = all
                        .into_iter()
                        .filter(|r| r.offset >= fetch.offset)
                        .collect();
                    if batch_records.is_empty() {
                        Vec::new()
                    } else {
                        let base = batch_records[0].offset;
                        let min_ts = batch_records.iter().map(|r| r.timestamp).min().unwrap_or(0);
                        let max_ts = batch_records.iter().map(|r| r.timestamp).max().unwrap_or(0);
                        encode_record_batch_with_compression(
                            &batch_records,
                            base,
                            -1,
                            -1,
                            -1,
                            min_ts,
                            max_ts,
                            st.fetch_codec,
                        )
                        .unwrap()
                    }
                };
                encode_fetch_response(&fetch.topic, fetch.partition, 0, high_watermark, &batch)
            }
            (API_JOIN_GROUP, 0) => {
                let req = match decode_join_group_request_body(&request.body) {
                    Ok(req) => req,
                    Err(_) => return,
                };
                if st.not_coordinator_once {
                    st.not_coordinator_once = false;
                    st.log.push(format!("join {} NOT_COORDINATOR", req.group_id));
                    encode_join_error(ERROR_NOT_COORDINATOR)
                } else {
                    let metadata = req
                        .protocols
                        .first()
                        .map(|p| p.metadata.clone())
                        .unwrap_or_default();
                    let group = st.groups.entry(req.group_id.clone()).or_default();
                    let member_id = if req.member_id.is_empty() {
                        st.next_member += 1;
                        format!("member-{}", st.next_member)
                    } else if group.members.contains_key(&req.member_id) {
                        req.member_id.clone()
                    } else {
                        st.log.push(format!(
                            "join {} UNKNOWN_MEMBER_ID {}",
                            req.group_id, req.member_id
                        ));
                        return_response(
                            stream,
                            request.correlation_id,
                            &encode_join_error(ERROR_UNKNOWN_MEMBER_ID),
                        );
                        continue;
                    };
                    last_join_member(&mut st, &member_id);
                    let group = st.groups.get_mut(&req.group_id).unwrap();
                    group
                        .members
                        .entry(member_id.clone())
                        .or_insert_with(MockMember::default)
                        .metadata = metadata;
                    group.generation += 1;
                    group.rebalance_pending = false;
                    let leader = group.members.keys().next().cloned().unwrap_or_default();
                    group.leader = leader.clone();
                    let members: Vec<JoinGroupMember> = group
                        .members
                        .iter()
                        .map(|(id, m)| JoinGroupMember {
                            member_id: id.clone(),
                            metadata: m.metadata.clone(),
                        })
                        .collect();
                    let generation = group.generation;
                    st.log.push(format!(
                        "join {} member={} gen={} leader={} members={}",
                        req.group_id,
                        member_id,
                        generation,
                        leader,
                        members.len()
                    ));
                    encode_join_group_response(&JoinGroupResponse {
                        error_code: 0,
                        generation_id: generation,
                        group_protocol: CONSUMER_PROTOCOL_RANGE.to_string(),
                        leader_id: leader,
                        member_id,
                        members,
                    })
                }
            }
            (API_SYNC_GROUP, 0) => {
                let req = match decode_sync_group_request_body(&request.body) {
                    Ok(req) => req,
                    Err(_) => return,
                };
                let Some(group) = st.groups.get_mut(&req.group_id) else {
                    return_response(
                        stream,
                        request.correlation_id,
                        &encode_sync_group_response(ERROR_UNKNOWN_MEMBER_ID, &[]),
                    );
                    continue;
                };
                if !group.members.contains_key(&req.member_id) {
                    return_response(
                        stream,
                        request.correlation_id,
                        &encode_sync_group_response(ERROR_UNKNOWN_MEMBER_ID, &[]),
                    );
                    continue;
                }
                if req.generation_id != group.generation {
                    return_response(
                        stream,
                        request.correlation_id,
                        &encode_sync_group_response(ERROR_ILLEGAL_GENERATION, &[]),
                    );
                    continue;
                }
                for (member_id, assignment) in &req.assignments {
                    if let Some(member) = group.members.get_mut(member_id) {
                        member.assignment = assignment.clone();
                    }
                }
                let assignment = group
                    .members
                    .get(&req.member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default();
                st.log.push(format!(
                    "sync {} member={} gen={} assignments={}",
                    req.group_id,
                    req.member_id,
                    req.generation_id,
                    req.assignments.len()
                ));
                encode_sync_group_response(0, &assignment)
            }
            (API_HEARTBEAT, 0) => {
                let (group_id, generation, member_id) =
                    match decode_heartbeat_request_body(&request.body) {
                        Ok(parsed) => parsed,
                        Err(_) => return,
                    };
                let code = match st.groups.get(&group_id) {
                    None => ERROR_UNKNOWN_MEMBER_ID,
                    Some(group) if !group.members.contains_key(&member_id) => {
                        ERROR_UNKNOWN_MEMBER_ID
                    }
                    Some(group) if group.rebalance_pending => ERROR_REBALANCE_IN_PROGRESS,
                    Some(group) if generation != group.generation => ERROR_ILLEGAL_GENERATION,
                    Some(_) => 0,
                };
                st.log.push(format!(
                    "heartbeat {group_id} member={member_id} gen={generation} code={code}"
                ));
                encode_heartbeat_response(code)
            }
            (API_LEAVE_GROUP, 0) => {
                let (group_id, member_id) = match decode_leave_group_request_body(&request.body) {
                    Ok(parsed) => parsed,
                    Err(_) => return,
                };
                if let Some(group) = st.groups.get_mut(&group_id) {
                    group.members.remove(&member_id);
                }
                st.log.push(format!("leave {group_id} member={member_id}"));
                encode_leave_group_response(0)
            }
            (API_OFFSET_FETCH, 1) => {
                let req = match decode_offset_fetch_request_body(&request.body) {
                    Ok(req) => req,
                    Err(_) => return,
                };
                st.log.push(format!("offset_fetch {}", req.group_id));
                let topics = req
                    .topics
                    .into_iter()
                    .map(|(topic, partitions)| {
                        let partitions = partitions
                            .into_iter()
                            .map(|partition| OffsetFetchPartition {
                                partition,
                                offset: st
                                    .committed
                                    .get(&(req.group_id.clone(), topic.clone(), partition))
                                    .copied()
                                    .unwrap_or(-1),
                                metadata: None,
                                error_code: 0,
                            })
                            .collect();
                        OffsetFetchTopic { topic, partitions }
                    })
                    .collect();
                encode_offset_fetch_response(&OffsetFetchResponse {
                    error_code: 0,
                    topics,
                })
            }
            (API_OFFSET_COMMIT, 2) => {
                let req = match decode_offset_commit_request_body(&request.body) {
                    Ok(req) => req,
                    Err(_) => return,
                };
                let mut results = Vec::new();
                let forced = st.fail_commit_once.take();
                let membership_error = match st.groups.get(&req.group_id) {
                    None => Some(ERROR_UNKNOWN_MEMBER_ID),
                    Some(group) if !group.members.contains_key(&req.member_id) => {
                        Some(ERROR_UNKNOWN_MEMBER_ID)
                    }
                    Some(group) if group.generation != req.generation_id => {
                        Some(ERROR_ILLEGAL_GENERATION)
                    }
                    Some(_) => None,
                };
                let mut summary = Vec::new();
                for (topic, partitions) in &req.topics {
                    for partition in partitions {
                        let error_code = if let Some(code) = forced {
                            code
                        } else if let Some(code) = membership_error {
                            code
                        } else {
                            st.committed.insert(
                                (
                                    req.group_id.clone(),
                                    topic.clone(),
                                    partition.partition,
                                ),
                                partition.offset,
                            );
                            summary.push(format!("{topic}[{}]={}", partition.partition, partition.offset));
                            0
                        };
                        results.push(OffsetCommitPartitionResult {
                            topic: topic.clone(),
                            partition: partition.partition,
                            error_code,
                        });
                    }
                }
                st.log.push(format!(
                    "offset_commit {} member={} gen={} [{}]",
                    req.group_id,
                    req.member_id,
                    req.generation_id,
                    summary.join(",")
                ));
                encode_offset_commit_response(&OffsetCommitResponse { results })
            }
            (API_INIT_PRODUCER_ID, 0) => {
                let (txn, timeout) = match decode_init_producer_id_request_body(&request.body) {
                    Ok(parsed) => parsed,
                    Err(_) => return,
                };
                let (id, epoch) = match st.producer.take() {
                    Some(prev) => (prev.id, prev.epoch.wrapping_add(1)),
                    None => (st.next_producer_id, 0),
                };
                st.producer = Some(MockProducer {
                    id,
                    epoch,
                    transactional_id: txn.clone(),
                });
                st.log.push(format!(
                    "init_producer_id txn={} timeout={timeout} pid={id} epoch={epoch}",
                    txn.as_deref().unwrap_or("-")
                ));
                encode_init_producer_id_response(0, id, epoch)
            }
            (API_ADD_PARTITIONS_TO_TXN, 0) => {
                let (txn, pid, epoch, topics) =
                    match decode_add_partitions_to_txn_request_body(&request.body) {
                        Ok(parsed) => parsed,
                        Err(_) => return,
                    };
                let forced = st.fail_add_partitions.take();
                let matches_producer = st.producer.as_ref().is_some_and(|p| {
                    p.id == pid
                        && p.epoch == epoch
                        && p.transactional_id.as_deref() == Some(txn.as_str())
                });
                let code = if let Some(code) = forced {
                    code
                } else if !matches_producer {
                    ERROR_INVALID_PRODUCER_EPOCH
                } else {
                    for (topic, partitions) in &topics {
                        for partition in partitions {
                            st.txn_partitions.insert((topic.clone(), *partition));
                        }
                    }
                    0
                };
                st.log.push(format!(
                    "add_partitions txn={txn} pid={pid} epoch={epoch} code={code}"
                ));
                let encoded: Vec<(String, Vec<(i32, i16)>)> = topics
                    .into_iter()
                    .map(|(topic, partitions)| {
                        (
                            topic,
                            partitions.into_iter().map(|p| (p, code)).collect(),
                        )
                    })
                    .collect();
                encode_add_partitions_to_txn_response(&encoded)
            }
            (API_ADD_OFFSETS_TO_TXN, 0) => {
                let (txn, pid, epoch, group_id) =
                    match decode_add_offsets_to_txn_request_body(&request.body) {
                        Ok(parsed) => parsed,
                        Err(_) => return,
                    };
                let matches_producer = st.producer.as_ref().is_some_and(|p| {
                    p.id == pid
                        && p.epoch == epoch
                        && p.transactional_id.as_deref() == Some(txn.as_str())
                });
                let code = if matches_producer {
                    0
                } else {
                    ERROR_INVALID_PRODUCER_EPOCH
                };
                st.log.push(format!(
                    "add_offsets txn={txn} pid={pid} epoch={epoch} group={group_id} code={code}"
                ));
                encode_simple_txn_response(code)
            }
            (API_END_TXN, 0) => {
                let (txn, pid, epoch, committed) =
                    match decode_end_txn_request_body(&request.body) {
                        Ok(parsed) => parsed,
                        Err(_) => return,
                    };
                let matches_producer = st.producer.as_ref().is_some_and(|p| {
                    p.id == pid
                        && p.epoch == epoch
                        && p.transactional_id.as_deref() == Some(txn.as_str())
                });
                let code = if !matches_producer {
                    ERROR_INVALID_PRODUCER_EPOCH
                } else if committed && st.fail_end_txn_commit {
                    ERROR_INVALID_TXN_STATE
                } else {
                    0
                };
                st.log.push(format!(
                    "end_txn txn={txn} pid={pid} epoch={epoch} committed={committed} code={code}"
                ));
                encode_simple_txn_response(code)
            }
            _ => return,
        };
        return_response(stream, request.correlation_id, &response_body);
    }
}

fn last_join_member(state: &mut KafkaMockState, member_id: &str) {
    state.log.push(format!("joined_member {member_id}"));
}

fn return_response(stream: &mut TcpStream, correlation_id: i32, body: &[u8]) {
    let _ = write_frame(stream, &encode_response(correlation_id, body));
}

// ---------------------------------------------------------------------------
// Compression tests
// ---------------------------------------------------------------------------

fn sample_records() -> Vec<KafkaRecord> {
    vec![
        KafkaRecord {
            offset: 0,
            timestamp: 100,
            key: Some(b"k1".to_vec()),
            value: Some(b"hello compressed world hello compressed world".to_vec()),
            headers: vec![("h".into(), b"v".to_vec())],
        },
        KafkaRecord {
            offset: 1,
            timestamp: 105,
            key: None,
            value: None,
            headers: Vec::new(),
        },
    ]
}

fn recompute_crc(bytes: &mut [u8]) {
    let crc = crc32c(&bytes[21..]);
    bytes[17..21].copy_from_slice(&crc.to_be_bytes());
}

#[test]
fn kafka_compression_protocol_roundtrip_corrupt_malformed_and_oversize() {
    let records = sample_records();
    for codec in [
        KafkaCompression::None,
        KafkaCompression::Gzip,
        KafkaCompression::Snappy,
    ] {
        let batch = encode_record_batch_with_compression(
            &records, 7, -1, -1, -1, 100, 105, codec,
        )
        .unwrap();
        assert_eq!(i16::from(batch[22] & 0x07), codec.codec_id());
        let decoded = decode_record_batches(&batch).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].offset, 7);
        assert_eq!(decoded[1].offset, 8);
        assert_eq!(decoded[0].value, records[0].value);
        assert_eq!(decoded[0].headers, records[0].headers);
        assert_eq!(decoded[1].value, None);
        let canonical = encode_record_batch_with_compression(
            &records, 7, -1, -1, -1, 100, 105, codec,
        )
        .unwrap();
        assert_eq!(batch, canonical, "deterministic encode for {codec:?}");
        assert!(KafkaCompression::parse(codec.as_str()).unwrap() == codec);
    }
    assert!(matches!(
        KafkaCompression::parse("lz4"),
        Err(ConnectorError::Config(_))
    ));

    // Unsupported codec id (lz4=3) with valid CRC is rejected explicitly.
    let mut unsupported = encode_record_batch(&records, 0, -1, -1, -1, 100, 105);
    unsupported[22] = (unsupported[22] & !0x07) | 3;
    recompute_crc(&mut unsupported);
    let err = decode_record_batches(&unsupported).unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)));
    assert!(err.to_string().contains("compression"), "{err}");

    // Corrupt gzip compressed payload without CRC update fails CRC verification.
    let gzip_batch = encode_record_batch_with_compression(
        &records, 0, -1, -1, -1, 100, 105, KafkaCompression::Gzip,
    )
    .unwrap();
    let mut crc_bad = gzip_batch.clone();
    let mid = crc_bad.len() / 2;
    crc_bad[mid] ^= 0xFF;
    let err = decode_record_batches(&crc_bad).unwrap_err();
    assert!(err.to_string().contains("CRC32C"), "{err}");

    // Corrupt gzip payload with a recomputed valid CRC fails decompression.
    let mut gzip_bad = gzip_batch.clone();
    gzip_bad[61] ^= 0xFF;
    recompute_crc(&mut gzip_bad);
    let err = decode_record_batches(&gzip_bad).unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)));
    assert!(err.to_string().contains("gzip"), "{err}");

    // Corrupt snappy payload with a recomputed valid CRC fails snappy decompression.
    let snappy_batch = encode_record_batch_with_compression(
        &records, 0, -1, -1, -1, 100, 105, KafkaCompression::Snappy,
    )
    .unwrap();
    let mut snappy_bad = snappy_batch.clone();
    snappy_bad[61] ^= 0xFF; // xerial magic byte
    recompute_crc(&mut snappy_bad);
    let err = decode_record_batches(&snappy_bad).unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)));
    assert!(err.to_string().contains("snappy"), "{err}");

    // Raw snappy (without xerial framing) is also accepted.
    let uncompressed = encode_record_batch(&records, 0, -1, -1, -1, 100, 105);
    let inner = &uncompressed[61..];
    let raw_compressed = snap::raw::Encoder::new().compress_vec(inner).unwrap();
    let mut raw_batch = uncompressed[..61].to_vec();
    raw_batch[22] = (raw_batch[22] & !0x07) | 2;
    raw_batch.extend_from_slice(&raw_compressed);
    let len = (raw_batch.len() - 12) as i32;
    raw_batch[8..12].copy_from_slice(&len.to_be_bytes());
    recompute_crc(&mut raw_batch);
    let decoded = decode_record_batches(&raw_batch).unwrap();
    assert_eq!(decoded.len(), 2);

    // Decompressed-size caps reject both gzip and snappy bomb/oversize payloads.
    let big_records = vec![KafkaRecord {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(vec![b'a'; 512]),
        headers: Vec::new(),
    }];
    for codec in [KafkaCompression::Gzip, KafkaCompression::Snappy] {
        let batch = encode_record_batch_with_compression(
            &big_records, 0, -1, -1, -1, 1, 1, codec,
        )
        .unwrap();
        assert!(batch.len() < 512, "{codec:?} should compress highly repetitive payload");
        let err = decode_record_batches_with_limits(&batch, 1024, 32).unwrap_err();
        assert!(matches!(err, ConnectorError::Protocol(_)));
        assert!(err.to_string().contains("decompressed size exceeds limit"), "{err}");
    }

    // Truncated compressed records / malformed batch lengths are protocol errors.
    assert!(decode_record_batches(&gzip_batch[..gzip_batch.len() - 5]).is_err());
    assert!(decode_record_batches(&snappy_batch[..20]).is_err());
}

#[test]
fn kafka_mock_compressed_produce_fetch_corrupt_and_oversize_source() {
    let mock = KafkaLimitsMock::start();
    let client_config = KafkaClientConfig::new(mock.addr.to_string())
        .with_retry(RetryPolicy::new(2, 5, 20))
        .with_timeout(Duration::from_millis(1000));

    // Producer compression gzip: mock decodes the batch before storing.
    let mut gzip_producer = KafkaProducer::new(KafkaClient::new(
        client_config
            .clone()
            .with_compression(KafkaCompression::Gzip),
    ));
    gzip_producer
        .produce_records(
            "events",
            0,
            &[
                KafkaRecord {
                    offset: 0,
                    timestamp: 1,
                    key: None,
                    value: Some(json_record(1, "apple", 5)),
                    headers: Vec::new(),
                },
                KafkaRecord {
                    offset: 1,
                    timestamp: 2,
                    key: None,
                    value: Some(json_record(2, "pear", 7)),
                    headers: Vec::new(),
                },
            ],
        )
        .unwrap();
    // Producer compression snappy on another partition.
    let mut snappy_producer = KafkaProducer::new(KafkaClient::new(
        client_config
            .clone()
            .with_compression(KafkaCompression::Snappy),
    ));
    snappy_producer
        .produce_records(
            "events",
            1,
            &[KafkaRecord {
                offset: 0,
                timestamp: 3,
                key: None,
                value: Some(json_record(3, "plum", 9)),
                headers: Vec::new(),
            }],
        )
        .unwrap();
    assert_eq!(mock.records("events", 0).len(), 2);
    assert_eq!(mock.records("events", 1).len(), 1);
    assert!(!mock.log().iter().any(|l| l == "produce_decode_error"));

    // Fetch with snappy compression and ingest through KafkaSource.
    mock.set_fetch_codec(KafkaCompression::Snappy);
    let dir = TempDir::new("compressed_source");
    let checkpoint = dir.0.join("events.checkpoint");
    let mut engine =
        TableEngine::open(&mut SimEnv::new(9301, FaultConfig::lossless()), "compressed").unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("items");
    let mut source = KafkaSource::new(
        KafkaSourceConfig::new(mock.addr.to_string(), "events", 0)
            .with_client(client_config.clone())
            .with_start_offset(KafkaStartOffset::Earliest)
            .with_timeout(Duration::from_millis(1000)),
    );
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap();
    assert_eq!(report.applied, 2);
    assert_eq!(report.token, "kafka:events:0:2");
    assert_eq!(row_values(&engine).len(), 2);

    // Gzip fetch + compressed oversize source rejected by max_decompressed_bytes.
    let long_name = "x".repeat(400);
    let long_json = json_record(9, &long_name, 1);
    mock.push_record("oversize", 0, &long_json);
    mock.set_fetch_codec(KafkaCompression::Gzip);
    let oversized_checkpoint = dir.0.join("oversize.checkpoint");
    let mut oversized_source = KafkaSource::new(
        KafkaSourceConfig::new(mock.addr.to_string(), "oversize", 0)
            .with_client(
                client_config
                    .clone()
                    .with_max_decompressed_bytes(32),
            )
            .with_start_offset(KafkaStartOffset::Earliest)
            .with_timeout(Duration::from_millis(1000)),
    );
    let err = oversized_source
        .poll(
            &mut engine,
            &mapping,
            &oversized_checkpoint,
            &IngestOptions::default(),
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert!(err.to_string().contains("decompressed size exceeds limit"), "{err}");
    assert!(!oversized_checkpoint.exists());

    // Raw fetch corruption: CRC mismatch and decompression failure with valid CRC.
    let records = vec![KafkaRecord {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(json_record(1, "x", 1)),
        headers: Vec::new(),
    }];
    let valid = encode_record_batch_with_compression(
        &records, 0, -1, -1, -1, 1, 1, KafkaCompression::Gzip,
    )
    .unwrap();
    let mut crc_bad = valid.clone();
    crc_bad[61] ^= 0x01;
    mock.set_raw_fetch("raw", 0, crc_bad);
    let mut client = KafkaClient::new(client_config.clone());
    let err = client
        .fetch("raw", 0, 0, 0, 1, 1024)
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert!(err.to_string().contains("CRC32C"), "{err}");

    let mut decompress_bad = valid.clone();
    decompress_bad[61] ^= 0xFF;
    recompute_crc(&mut decompress_bad);
    mock.set_raw_fetch("raw", 0, decompress_bad);
    let err = client
        .fetch("raw", 0, 0, 0, 1, 1024)
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert!(err.to_string().contains("gzip"), "{err}");
}

// ---------------------------------------------------------------------------
// Consumer group tests
// ---------------------------------------------------------------------------

#[test]
fn kafka_group_join_commit_resume_leave_and_coordinator_refresh() {
    let mock = KafkaLimitsMock::start();
    mock.push_record("events", 0, &json_record(1, "apple", 5));
    mock.push_record("events", 1, &json_record(2, "pear", 7));
    mock.set_not_coordinator_once();
    let dir = TempDir::new("group_resume");
    let checkpoint = dir.0.join("group.checkpoint");
    let mut engine =
        TableEngine::open(&mut SimEnv::new(9310, FaultConfig::lossless()), "group1").unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("items");
    let config = KafkaSourceConfig::new(mock.addr.to_string(), "events", 0)
        .with_client(
            KafkaClientConfig::new(mock.addr.to_string())
                .with_retry(RetryPolicy::new(2, 5, 20))
                .with_timeout(Duration::from_millis(1000)),
        )
        .with_group_id("group-a")
        .with_session_timeout_ms(5000)
        .with_start_offset(KafkaStartOffset::Earliest);
    let mut source = KafkaSource::new(config.clone());
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap();
    assert_eq!(report.applied, 2);
    assert_eq!(report.token, "kafka-group:events:0=1:1=1");
    assert_eq!(row_values(&engine).len(), 2);
    assert_eq!(mock.committed("group-a", "events", 0), Some(1));
    assert_eq!(mock.committed("group-a", "events", 1), Some(1));
    let log = mock.log();
    assert!(
        log.iter().filter(|l| l.starts_with("find_coordinator group-a")).count() >= 2,
        "NOT_COORDINATOR should trigger coordinator refresh: {log:?}"
    );
    assert!(log.iter().any(|l| l.starts_with("join group-a member=member-") && l.contains("gen=1")));
    assert!(log.iter().any(|l| l.starts_with("sync group-a member=member-")));
    assert!(log.iter().any(|l| l.starts_with("heartbeat group-a")));
    assert!(log.iter().any(|l| l.contains("offset_commit group-a") && l.contains("events[0]=1")));
    assert!(log.iter().any(|l| l.contains("offset_commit group-a") && l.contains("events[1]=1")));
    let saved = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    assert_eq!(saved.token, "kafka-group:events:0=1:1=1");
    let member_before = source.consumer_group().unwrap().member_id().to_string();
    assert!(!member_before.is_empty());
    assert_eq!(
        source.consumer_group().unwrap().assigned_partitions("events"),
        vec![0, 1]
    );

    // New records, leave the group, then a fresh source with no local checkpoint resumes the
    // committed broker offsets for the same group on a fresh engine.
    mock.push_record("events", 0, &json_record(3, "plum", 9));
    mock.push_record("events", 1, &json_record(4, "kiwi", 1));
    source.leave_group().unwrap();
    assert!(mock
        .log()
        .iter()
        .any(|l| l.starts_with("leave group-a member=")));
    let fresh_checkpoint = dir.0.join("fresh.checkpoint");
    let mut fresh_engine =
        TableEngine::open(&mut SimEnv::new(9311, FaultConfig::lossless()), "group2").unwrap();
    create_items(&mut fresh_engine);
    let mut fresh_source = KafkaSource::new(config);
    let report = fresh_source
        .poll(
            &mut fresh_engine,
            &mapping,
            &fresh_checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 2);
    assert_eq!(report.token, "kafka-group:events:0=2:1=2");
    assert_eq!(row_values(&fresh_engine).len(), 2);
    assert_eq!(mock.committed("group-a", "events", 0), Some(2));
    assert_eq!(mock.committed("group-a", "events", 1), Some(2));
    let log = mock.log();
    let fetch_lines: Vec<&String> = log.iter().rev().filter(|l| l.starts_with("fetch events")).take(2).collect();
    assert!(fetch_lines.iter().any(|l| l.contains("fetch events[0] offset=1")), "{fetch_lines:?}");
    assert!(fetch_lines.iter().any(|l| l.contains("fetch events[1] offset=1")), "{fetch_lines:?}");
}

#[test]
fn kafka_group_rebalance_revokes_partition_and_unknown_member_rejoins() {
    let mock = KafkaLimitsMock::start();
    mock.push_record("events", 0, &json_record(1, "apple", 5));
    mock.push_record("events", 1, &json_record(2, "pear", 7));
    let dir = TempDir::new("group_rebalance");
    let checkpoint = dir.0.join("group.checkpoint");
    let mut engine =
        TableEngine::open(&mut SimEnv::new(9320, FaultConfig::lossless()), "group_reb").unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("items");
    let config = KafkaSourceConfig::new(mock.addr.to_string(), "events", 0)
        .with_client(
            KafkaClientConfig::new(mock.addr.to_string())
                .with_retry(RetryPolicy::new(2, 5, 20))
                .with_timeout(Duration::from_millis(1000)),
        )
        .with_group_id("group-b")
        .with_start_offset(KafkaStartOffset::Earliest);
    let mut source = KafkaSource::new(config.clone());
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap();
    assert_eq!(report.applied, 2);
    assert_eq!(source.consumer_group().unwrap().assigned_partitions("events"), vec![0, 1]);
    let old_member = source.consumer_group().unwrap().member_id().to_string();

    // Add a phantom member; next heartbeat reports REBALANCE_IN_PROGRESS. Re-join splits
    // partitions deterministically: this member keeps partition 0 and revokes partition 1.
    mock.force_rebalance_extra_member(
        "group-b",
        "zzz-extra",
        encode_consumer_subscription(&["events".to_string()]),
    );
    mock.push_record("events", 0, &json_record(3, "plum", 9));
    mock.push_record("events", 1, &json_record(4, "kiwi", 1));
    let marker = mock.log().len();
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(source.consumer_group().unwrap().assigned_partitions("events"), vec![0]);
    assert_eq!(mock.committed("group-b", "events", 0), Some(2));
    // Revoked partition's committed offset stays at the previous value, not advanced to 2.
    assert_eq!(mock.committed("group-b", "events", 1), Some(1));
    let log = mock.log();
    let after: Vec<&String> = log[marker..].iter().collect();
    assert!(after.iter().any(|l| l.contains("code=27")), "heartbeat rebalance: {after:?}");
    assert!(after.iter().any(|l| l.contains("fetch events[0] offset=1")), "{after:?}");
    assert!(!after.iter().any(|l| l.contains("fetch events[1]")), "{after:?}");
    let rows = row_values(&engine);
    assert!(rows.iter().any(|r| r[0] == Value::Int(3)));
    assert!(!rows.iter().any(|r| r[0] == Value::Int(4)));

    // Forget group members (simulates session expiry/unknown member). Heartbeat gets
    // UNKNOWN_MEMBER_ID, the member id is cleared, JoinGroup issues a new id, and the source
    // resumes committed offsets (partition 0 at 2, partition 1 at 1) applying the pending record.
    mock.forget_group_members("group-b");
    let marker = mock.log().len();
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.token, "kafka-group:events:0=2:1=2");
    let new_member = source.consumer_group().unwrap().member_id().to_string();
    assert_ne!(old_member, new_member);
    assert_eq!(source.consumer_group().unwrap().assigned_partitions("events"), vec![0, 1]);
    let log = mock.log();
    let after: Vec<&String> = log[marker..].iter().collect();
    assert!(after.iter().any(|l| l.contains("code=25")), "unknown member heartbeat: {after:?}");
    assert!(
        after.iter().any(|l| l.starts_with("join group-b member=member-") && l.contains("members=1")),
        "{after:?}"
    );
    assert!(after.iter().any(|l| l.contains("fetch events[1] offset=1")), "{after:?}");
    let rows = row_values(&engine);
    assert!(rows.iter().any(|r| r[0] == Value::Int(4)));

    // One-shot commit coordinator error refreshes coordinator and retries OffsetCommit.
    mock.push_record("events", 0, &json_record(5, "fig", 2));
    mock.set_fail_commit_once(ERROR_NOT_COORDINATOR);
    let marker = mock.log().len();
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &IngestOptions::default())
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(mock.committed("group-b", "events", 0), Some(3));
    let log = mock.log();
    let after: Vec<&String> = log[marker..].iter().collect();
    assert!(
        after.iter().filter(|l| l.starts_with("offset_commit group-b")).count() >= 2,
        "{after:?}"
    );
}

// ---------------------------------------------------------------------------
// Transaction tests
// ---------------------------------------------------------------------------

#[test]
fn kafka_transactions_init_commit_abort_and_abort_on_error() {
    let mock = KafkaLimitsMock::start();
    let config = KafkaClientConfig::new(mock.addr.to_string())
        .with_retry(RetryPolicy::new(1, 5, 20))
        .with_timeout(Duration::from_millis(1000))
        .with_transactional_id("tx-1");
    let mut producer = KafkaProducer::new(KafkaClient::new(config));
    assert_eq!(producer.transactional_id(), Some("tx-1"));
    let err = producer
        .produce_records(
            "events",
            0,
            &[KafkaRecord {
                offset: 0,
                timestamp: 1,
                key: None,
                value: Some(b"{}".to_vec()),
                headers: Vec::new(),
            }],
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Config(_)), "{err:?}");

    producer.begin_transaction().unwrap();
    assert!(producer.transaction_active());
    producer
        .produce_records(
            "events",
            0,
            &[
                KafkaRecord {
                    offset: 0,
                    timestamp: 1,
                    key: None,
                    value: Some(b"one".to_vec()),
                    headers: Vec::new(),
                },
                KafkaRecord {
                    offset: 1,
                    timestamp: 2,
                    key: None,
                    value: Some(b"two".to_vec()),
                    headers: Vec::new(),
                },
            ],
        )
        .unwrap();
    assert_eq!(producer.next_sequence("events", 0), Some(2));
    producer.add_offsets_to_transaction("group-tx").unwrap();
    assert_eq!(
        mock.add_partitions_logged(),
        vec![("events".to_string(), 0)]
    );
    producer.commit_transaction().unwrap();
    assert!(!producer.transaction_active());
    assert_eq!(mock.records("events", 0).len(), 2);

    let log = mock.log();
    assert!(log.iter().any(|l| l.starts_with("init_producer_id txn=tx-1")));
    assert!(log.iter().any(|l| l.starts_with("add_partitions txn=tx-1 pid=100 epoch=0")));
    assert!(log.iter().any(|l| l.contains("produce events[0] txn=tx-1 pid=100 epoch=0 seq=0")));
    assert!(log.iter().any(|l| l.starts_with("add_offsets txn=tx-1 pid=100 epoch=0 group=group-tx")));
    assert!(log.iter().any(|l| l.contains("end_txn txn=tx-1 pid=100 epoch=0 committed=true code=0")));
    assert_eq!(
        log.iter().filter(|l| l.starts_with("init_producer_id ")).count(),
        1
    );

    // Second transaction reuses producer id/epoch and advances idempotent sequence; abort sends
    // EndTxn(committed=false).
    producer.begin_transaction().unwrap();
    producer
        .produce_records(
            "events",
            0,
            &[KafkaRecord {
                offset: 0,
                timestamp: 3,
                key: None,
                value: Some(b"three".to_vec()),
                headers: Vec::new(),
            }],
        )
        .unwrap();
    assert_eq!(producer.next_sequence("events", 0), Some(3));
    producer.abort_transaction().unwrap();
    assert!(!producer.transaction_active());
    let log = mock.log();
    assert!(log.iter().any(|l| l.contains("produce events[0] txn=tx-1 pid=100 epoch=0 seq=2")));
    assert!(log.iter().any(|l| l.contains("end_txn txn=tx-1 pid=100 epoch=0 committed=false code=0")));
    assert_eq!(
        log.iter().filter(|l| l.starts_with("init_producer_id ")).count(),
        1
    );

    // Produce failure aborts the transaction.
    producer.begin_transaction().unwrap();
    mock.set_fail_produce(1, 10);
    let err = producer
        .produce_records(
            "events",
            0,
            &[KafkaRecord {
                offset: 0,
                timestamp: 4,
                key: None,
                value: Some(b"fail".to_vec()),
                headers: Vec::new(),
            }],
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Broker { code: 10, .. }), "{err:?}");
    assert!(!producer.transaction_active());
    assert!(mock
        .log()
        .iter()
        .rev()
        .any(|l| l.contains("end_txn txn=tx-1") && l.contains("committed=false")));

    // AddPartitionsToTxn failure aborts the transaction.
    producer.begin_transaction().unwrap();
    mock.set_fail_add_partitions(ERROR_INVALID_TXN_STATE);
    let err = producer
        .produce_records(
            "events",
            1,
            &[KafkaRecord {
                offset: 0,
                timestamp: 5,
                key: None,
                value: Some(b"fail-add".to_vec()),
                headers: Vec::new(),
            }],
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Broker { code: 48, .. }), "{err:?}");
    assert!(!producer.transaction_active());
    let log = mock.log();
    let tail: Vec<&String> = log.iter().rev().take(2).collect();
    assert!(tail.iter().any(|l| l.contains("end_txn") && l.contains("committed=false")), "{tail:?}");

    // Commit failure (EndTxn error) attempts abort and returns the original error.
    producer.begin_transaction().unwrap();
    producer
        .produce_records(
            "events",
            0,
            &[KafkaRecord {
                offset: 0,
                timestamp: 6,
                key: None,
                value: Some(b"commit-fail".to_vec()),
                headers: Vec::new(),
            }],
        )
        .unwrap();
    mock.set_fail_end_txn_commit(true);
    let err = producer.commit_transaction().unwrap_err();
    assert!(matches!(err, ConnectorError::Broker { code: 48, .. }), "{err:?}");
    assert!(!producer.transaction_active());
    mock.set_fail_end_txn_commit(false);
    let log = mock.log();
    let tail: Vec<&String> = log.iter().rev().take(2).collect();
    assert!(tail.iter().any(|l| l.contains("end_txn") && l.contains("committed=true") && l.contains("code=48")), "{tail:?}");
    assert!(tail.iter().any(|l| l.contains("end_txn") && l.contains("committed=false") && l.contains("code=0")), "{tail:?}");
}

#[test]
fn kafka_group_and_txn_protocol_malformed_and_metadata_roundtrip() {
    let subscription = encode_consumer_subscription(&["events".to_string()]);
    assert_eq!(
        decode_consumer_subscription(&subscription).unwrap(),
        vec!["events".to_string()]
    );
    let assignment = encode_consumer_assignment(&[("events".to_string(), vec![1, 0])]);
    assert_eq!(
        decode_consumer_assignment(&assignment).unwrap(),
        vec![("events".to_string(), vec![0, 1])]
    );
    // Unsupported consumer metadata versions and truncated payloads are protocol errors.
    let mut bad_subscription = subscription.clone();
    bad_subscription[0..2].copy_from_slice(&7i16.to_be_bytes());
    assert!(matches!(
        decode_consumer_subscription(&bad_subscription),
        Err(ConnectorError::Protocol(_))
    ));
    let mut bad_assignment = assignment.clone();
    bad_assignment[0..2].copy_from_slice(&1i16.to_be_bytes());
    assert!(matches!(
        decode_consumer_assignment(&bad_assignment),
        Err(ConnectorError::Protocol(_))
    ));
    assert!(decode_consumer_subscription(&subscription[..3]).is_err());
    assert!(decode_consumer_assignment(&[]).is_err());

    // Truncated coordinator/txn responses/requests are rejected with Protocol errors.
    assert!(decode_join_group_response(&[]).is_err());
    assert!(decode_join_group_request_body(&[0, 1]).is_err());
    assert!(decode_sync_group_response(&[0]).is_err());
    assert!(decode_heartbeat_response(&[]).is_err());
    assert!(decode_offset_fetch_response(&[0, 0, 0]).is_err());
    assert!(decode_offset_commit_response(&[0, 0, 0, 1]).is_err());
    assert!(decode_find_coordinator_response(&[0, 0]).is_err());
    assert!(decode_init_producer_id_response(&[0, 0, 0, 0, 0, 0]).is_err());
    assert!(decode_add_partitions_to_txn_response(&[0, 0, 0, 0]).is_err());
    assert!(decode_simple_txn_response(&[0, 0], "EndTxn").is_err());
    assert!(decode_end_txn_request_body(&[0, 0]).is_err());
    let err = decode_simple_txn_response(
        &{
            let mut b = 0i32.to_be_bytes().to_vec();
            b.extend_from_slice(&ERROR_INVALID_TXN_STATE.to_be_bytes());
            b
        },
        "EndTxn",
    )
    .unwrap_err();
    assert!(matches!(err, ConnectorError::Broker { code: 48, .. }));

    // Malformed broker group response through KafkaClient surfaces as Protocol error.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            for _ in 0..2 {
                let Ok(Some(payload)) = read_frame(&mut stream) else {
                    break;
                };
                let Ok(request) = decode_request(&payload) else {
                    break;
                };
                let body = if request.api_key == API_FIND_COORDINATOR {
                    encode_find_coordinator_response(
                        0,
                        &Coordinator {
                            node_id: 0,
                            host: "127.0.0.1".to_string(),
                            port: addr.port() as i32,
                        },
                    )
                } else {
                    vec![0u8, 1, 2] // truncated response
                };
                if write_frame(&mut stream, &encode_response(request.correlation_id, &body)).is_err() {
                    break;
                }
            }
        }
    });
    let mut client = KafkaClient::new(
        KafkaClientConfig::new(addr.to_string())
            .with_retry(RetryPolicy::new(1, 1, 1))
            .with_timeout(Duration::from_millis(500)),
    );
    let mut group = axion_cdc_connectors::KafkaConsumerGroup::new("g");
    let err = group
        .ensure_joined(&mut client, "events")
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    let _ = handle.join();
}
