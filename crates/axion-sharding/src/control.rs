//! Networked Raft metadata control plane over std TCP.
//!
//! Each node runs the deterministic `axion-consensus` Raft state machine over an
//! `OsEnv` data directory: the Raft log, hard state, compacted log, and
//! `InstallSnapshot` payload are persisted by `axion-consensus` (WAL + atomic
//! meta/snapshot files). Committed log entries apply to a deterministic
//! [`ClusterMetadata`] state machine containing cluster membership, the versioned
//! shard routing table, coordinator 2PC intents/decisions, and the transaction-id
//! high-water mark.
//!
//! Bounded scope (documented in `docs/facade.md`): this is a real network Raft
//! group for **metadata/coordinator state** with quorum writes, quorum-confirmed
//! read barriers, leader election/failover, persisted logs/snapshots, catch-up,
//! and fail-closed quorum loss. Active voter membership in `RaftConfig` is fixed
//! at process startup (membership commands replicate metadata/placement only);
//! there is no online joint-consensus reconfiguration here (that lives in
//! `axion-ha`). The control-plane wire protocol uses optional shared-token auth
//! and fails closed on non-loopback binds without a token. With the optional
//! `tls` feature, configuring a server/client rustls config makes both listener
//! and peer/client transports TLS-only (no plaintext fallback) on top of the
//! token check.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axion_consensus::{LogEntry, NodeId, RaftConfig, RaftMessage, RaftNode, Role};
use axion_hal::OsEnv;
#[cfg(feature = "tls")]
use rustls::{ClientConfig, ServerConfig};

use crate::routing::RoutingTable;
#[cfg(feature = "tls")]
use crate::stream::server_name_for;
use crate::stream::Stream;

const FRAME_MAGIC: &[u8; 4] = b"AXCP";
const FRAME_VERSION: u8 = 1;
const KIND_PEER: u8 = 1;
const KIND_CLIENT: u8 = 2;
const KIND_REPLY: u8 = 3;
const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
const MAX_TOKEN_BYTES: usize = 512;
const MAX_PENDING_REQUESTS: usize = 2048;
const MAX_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;
const META_MAGIC: u32 = 0x4158_4D43; // "AXMC"
const META_VERSION: u32 = 1;

/// Coordinator 2PC intent/decision state replicated in the control-plane journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IntentStatus {
    Preparing = 0,
    Commit = 1,
    Abort = 2,
}

impl IntentStatus {
    fn from_u8(value: u8) -> Result<Self, String> {
        match value {
            0 => Ok(IntentStatus::Preparing),
            1 => Ok(IntentStatus::Commit),
            2 => Ok(IntentStatus::Abort),
            other => Err(format!("unknown intent status {other}")),
        }
    }
}

/// Metadata/placement membership record (not the active Raft voter set).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberInfo {
    pub id: NodeId,
    pub addr: String,
    pub voter: bool,
}

/// Replicated coordinator intent/decision payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalIntent {
    pub txn_id: u64,
    pub status: IntentStatus,
    pub payload: Vec<u8>,
}

/// Replicated control-plane metadata.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClusterMetadata {
    pub members: BTreeMap<NodeId, MemberInfo>,
    pub routing: Option<RoutingTable>,
    pub intents: BTreeMap<u64, JournalIntent>,
    /// Last allocated transaction id (0 when none allocated).
    pub high_water: u64,
    /// Monotonic revision incremented on every metadata mutation.
    pub revision: u64,
}

/// Commands replicated through the control-plane Raft log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlCommand {
    Noop,
    UpsertMember(MemberInfo),
    RemoveMember(NodeId),
    SetRoutingTable(RoutingTable),
    PutIntent(JournalIntent),
    DeleteIntent(u64),
    AllocateTxnId,
}

impl ControlCommand {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            ControlCommand::Noop => out.push(0),
            ControlCommand::UpsertMember(member) => {
                out.push(1);
                out.extend_from_slice(&member.id.to_le_bytes());
                out.push(u8::from(member.voter));
                put_str(&mut out, &member.addr);
            }
            ControlCommand::RemoveMember(id) => {
                out.push(2);
                out.extend_from_slice(&id.to_le_bytes());
            }
            ControlCommand::SetRoutingTable(table) => {
                out.push(3);
                let bytes = table.encode();
                put_bytes(&mut out, &bytes);
            }
            ControlCommand::PutIntent(intent) => {
                out.push(4);
                out.extend_from_slice(&intent.txn_id.to_le_bytes());
                out.push(intent.status as u8);
                put_bytes(&mut out, &intent.payload);
            }
            ControlCommand::DeleteIntent(txn_id) => {
                out.push(5);
                out.extend_from_slice(&txn_id.to_le_bytes());
            }
            ControlCommand::AllocateTxnId => out.push(6),
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(bytes);
        let tag = r.u8()?;
        let cmd = match tag {
            0 => ControlCommand::Noop,
            1 => {
                let id = r.u64()?;
                let voter = r.u8()? != 0;
                let addr = r.string()?;
                ControlCommand::UpsertMember(MemberInfo { id, addr, voter })
            }
            2 => ControlCommand::RemoveMember(r.u64()?),
            3 => {
                let raw = r.bytes()?;
                let table = RoutingTable::decode(raw)?;
                ControlCommand::SetRoutingTable(table)
            }
            4 => {
                let txn_id = r.u64()?;
                let status = IntentStatus::from_u8(r.u8()?)?;
                let payload = r.bytes()?.to_vec();
                ControlCommand::PutIntent(JournalIntent {
                    txn_id,
                    status,
                    payload,
                })
            }
            5 => ControlCommand::DeleteIntent(r.u64()?),
            6 => ControlCommand::AllocateTxnId,
            other => return Err(format!("unknown control command tag {other}")),
        };
        if !r.finished() {
            return Err("trailing bytes in control command".to_string());
        }
        Ok(cmd)
    }
}

impl ClusterMetadata {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&META_MAGIC.to_le_bytes());
        out.extend_from_slice(&META_VERSION.to_le_bytes());
        out.extend_from_slice(&self.revision.to_le_bytes());
        out.extend_from_slice(&self.high_water.to_le_bytes());
        out.extend_from_slice(&(self.members.len() as u32).to_le_bytes());
        for member in self.members.values() {
            out.extend_from_slice(&member.id.to_le_bytes());
            out.push(u8::from(member.voter));
            put_str(&mut out, &member.addr);
        }
        match &self.routing {
            Some(table) => {
                out.push(1);
                put_bytes(&mut out, &table.encode());
            }
            None => out.push(0),
        }
        out.extend_from_slice(&(self.intents.len() as u32).to_le_bytes());
        for intent in self.intents.values() {
            out.extend_from_slice(&intent.txn_id.to_le_bytes());
            out.push(intent.status as u8);
            put_bytes(&mut out, &intent.payload);
        }
        let crc = axion_hal::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 4 + 4 + 8 + 8 + 4 + 1 + 4 + 4 {
            return Err("cluster metadata snapshot too small".to_string());
        }
        let body_len = bytes.len() - 4;
        let stored = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
        if axion_hal::crc32c(&bytes[..body_len]) != stored {
            return Err("cluster metadata snapshot CRC32C mismatch".to_string());
        }
        let mut r = Reader::new(&bytes[..body_len]);
        let magic = r.u32()?;
        if magic != META_MAGIC {
            return Err("invalid cluster metadata magic".to_string());
        }
        let version = r.u32()?;
        if version != META_VERSION {
            return Err(format!("unsupported cluster metadata version {version}"));
        }
        let revision = r.u64()?;
        let high_water = r.u64()?;
        let member_count = r.u32()? as usize;
        if member_count > 100_000 {
            return Err("cluster metadata member count too large".to_string());
        }
        let mut members = BTreeMap::new();
        for _ in 0..member_count {
            let id = r.u64()?;
            let voter = r.u8()? != 0;
            let addr = r.string()?;
            if members.insert(id, MemberInfo { id, addr, voter }).is_some() {
                return Err("duplicate member in cluster metadata".to_string());
            }
        }
        let routing = match r.u8()? {
            0 => None,
            1 => Some(RoutingTable::decode(r.bytes()?)?),
            other => return Err(format!("invalid routing presence flag {other}")),
        };
        let intent_count = r.u32()? as usize;
        if intent_count > 100_000 {
            return Err("cluster metadata intent count too large".to_string());
        }
        let mut intents = BTreeMap::new();
        for _ in 0..intent_count {
            let txn_id = r.u64()?;
            let status = IntentStatus::from_u8(r.u8()?)?;
            let payload = r.bytes()?.to_vec();
            if intents
                .insert(
                    txn_id,
                    JournalIntent {
                        txn_id,
                        status,
                        payload,
                    },
                )
                .is_some()
            {
                return Err("duplicate intent in cluster metadata".to_string());
            }
        }
        if !r.finished() {
            return Err("trailing bytes in cluster metadata snapshot".to_string());
        }
        Ok(Self {
            members,
            routing,
            intents,
            high_water,
            revision,
        })
    }
}

/// Result of applying a command, exposed to clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedMetadata {
    pub index: u64,
    pub term: u64,
    pub metadata: ClusterMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlRequest {
    GetStatus,
    GetMetadata,
    Propose(ControlCommand),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlReply {
    Status(ControlStatus),
    Metadata(AppliedMetadata),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlResponse {
    Ok(ControlReply),
    NotLeader {
        leader_id: Option<NodeId>,
        leader_addr: Option<String>,
        term: u64,
    },
    Error(String),
}

/// Point-in-time local diagnostic status of a control-plane node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlStatus {
    pub node_id: NodeId,
    pub addr: String,
    pub role: String,
    pub term: u64,
    pub epoch: u64,
    pub leader_id: Option<NodeId>,
    pub leader_addr: Option<String>,
    pub commit_index: u64,
    pub applied_index: u64,
    pub last_log_index: u64,
    pub snapshot_index: u64,
    pub needs_log_repair: bool,
    pub quorum: usize,
    pub metadata_revision: u64,
    pub routing_version: Option<u64>,
    pub high_water: u64,
    pub intent_count: usize,
    pub member_count: usize,
}

#[derive(Debug, Clone)]
pub struct ControlPlaneConfig {
    pub node_id: NodeId,
    pub listen_addr: String,
    /// Known peer addresses keyed by node id. Self is inserted automatically if absent.
    pub peers: BTreeMap<NodeId, String>,
    pub data_dir: PathBuf,
    pub token: Option<String>,
    /// Optional rustls server identity for the listener; must be paired with
    /// `tls_client`. When set, the listener is TLS-only.
    #[cfg(feature = "tls")]
    pub tls_server: Option<Arc<ServerConfig>>,
    /// Optional rustls client config for outbound peer RPCs and the node's own
    /// client; must be paired with `tls_server`.
    #[cfg(feature = "tls")]
    pub tls_client: Option<Arc<ClientConfig>>,
    /// Optional TLS SNI/verification name override for all outbound peer RPCs.
    #[cfg(feature = "tls")]
    pub tls_server_name: Option<String>,
    /// 0 selects rank-derived defaults (200ms base + 130ms per sorted rank).
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub snapshot_after_entries: u64,
}

impl ControlPlaneConfig {
    pub fn new(
        node_id: NodeId,
        listen_addr: impl Into<String>,
        data_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            node_id,
            listen_addr: listen_addr.into(),
            peers: BTreeMap::new(),
            data_dir: data_dir.into(),
            token: None,
            #[cfg(feature = "tls")]
            tls_server: None,
            #[cfg(feature = "tls")]
            tls_client: None,
            #[cfg(feature = "tls")]
            tls_server_name: None,
            election_timeout_min_ms: 0,
            election_timeout_max_ms: 0,
            heartbeat_interval_ms: 20,
            snapshot_after_entries: 32,
        }
    }

    pub fn with_peer(mut self, id: NodeId, addr: impl Into<String>) -> Self {
        self.peers.insert(id, addr.into());
        self
    }

    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.token = token;
        self
    }

    /// Enables TLS-only control-plane listener and outbound/client transport.
    #[cfg(feature = "tls")]
    pub fn with_tls(
        mut self,
        server: Arc<ServerConfig>,
        client: Arc<ClientConfig>,
        server_name: Option<String>,
    ) -> Self {
        self.tls_server = Some(server);
        self.tls_client = Some(client);
        self.tls_server_name = server_name;
        self
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.node_id == 0 {
            return Err("control plane node_id must be > 0".to_string());
        }
        if self.listen_addr.trim().is_empty() {
            return Err("control plane listen_addr must not be empty".to_string());
        }
        if self.data_dir.as_os_str().is_empty() {
            return Err("control plane data_dir must not be empty".to_string());
        }
        if let Some(token) = &self.token {
            if token.is_empty() || token.len() > MAX_TOKEN_BYTES {
                return Err(format!(
                    "control plane token must be 1..={MAX_TOKEN_BYTES} bytes"
                ));
            }
        }
        let mut addrs = std::collections::BTreeSet::new();
        for (id, addr) in &self.peers {
            if *id == 0 {
                return Err("control plane peer id must be > 0".to_string());
            }
            if addr.trim().is_empty() {
                return Err(format!("control plane peer {id} address is empty"));
            }
            if !addrs.insert(addr.clone()) {
                return Err(format!("duplicate control plane peer address {addr}"));
            }
        }
        let min = self.election_timeout_min_ms;
        let max = self.election_timeout_max_ms;
        if (min == 0) != (max == 0) {
            return Err("election timeouts must both be 0 (auto) or both > 0".to_string());
        }
        if min > 0 && (max < min || min < 10) {
            return Err("control plane election timeout invalid (require max >= min >= 10ms)".to_string());
        }
        if self.heartbeat_interval_ms == 0 || self.heartbeat_interval_ms > 60_000 {
            return Err("control plane heartbeat_interval_ms must be 1..=60000".to_string());
        }
        if self.snapshot_after_entries == 0 {
            return Err("control plane snapshot_after_entries must be > 0".to_string());
        }
        #[cfg(feature = "tls")]
        {
            if self.tls_server.is_some() != self.tls_client.is_some() {
                return Err(
                    "control plane TLS requires both tls_server and tls_client config".to_string(),
                );
            }
            if let Some(name) = &self.tls_server_name {
                if name.trim().is_empty() {
                    return Err("control plane tls_server_name must not be empty".to_string());
                }
            }
        }
        let loopback = is_loopback_addr(&self.listen_addr);
        if !loopback && self.token.is_none() {
            return Err(format!(
                "refusing to bind non-loopback control plane listener {} without a token (control plane has no TLS)",
                self.listen_addr
            ));
        }
        for (id, addr) in &self.peers {
            if !is_loopback_addr(addr) && self.token.is_none() {
                return Err(format!(
                    "refusing non-loopback control plane peer {id} ({addr}) without a token"
                ));
            }
        }
        Ok(())
    }
}

fn is_loopback_addr(addr: &str) -> bool {
    let host = if let Some(rest) = addr.strip_prefix('[') {
        rest.split(']').next().unwrap_or(rest)
    } else {
        addr.rsplit_once(':').map(|(h, _)| h).unwrap_or(addr)
    };
    host.eq_ignore_ascii_case("localhost")
        || host == "::1"
        || host.parse::<std::net::IpAddr>().map_or(false, |ip| ip.is_loopback())
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn put_str(out: &mut Vec<u8>, text: &str) {
    put_bytes(out, text.as_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }
    fn finished(&self) -> bool {
        self.pos == self.bytes.len()
    }
    fn bytes_exact(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| "read overflow".to_string())?;
        if end > self.bytes.len() {
            return Err("truncated control message".to_string());
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.bytes_exact(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(
            self.bytes_exact(4)?.try_into().unwrap(),
        ))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(
            self.bytes_exact(8)?.try_into().unwrap(),
        ))
    }
    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.u32()? as usize;
        if len > MAX_PAYLOAD_BYTES {
            return Err("control message payload too large".to_string());
        }
        self.bytes_exact(len)
    }
    fn string(&mut self) -> Result<String, String> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| "control message string is not UTF-8".to_string())
    }
}

impl ControlRequest {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            ControlRequest::GetStatus => out.push(0),
            ControlRequest::GetMetadata => out.push(1),
            ControlRequest::Propose(cmd) => {
                out.push(2);
                let bytes = cmd.encode();
                put_bytes(&mut out, &bytes);
            }
        }
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(bytes);
        let tag = r.u8()?;
        let req = match tag {
            0 => ControlRequest::GetStatus,
            1 => ControlRequest::GetMetadata,
            2 => {
                let raw = r.bytes()?;
                ControlRequest::Propose(ControlCommand::decode(raw)?)
            }
            other => return Err(format!("unknown control request tag {other}")),
        };
        if !r.finished() {
            return Err("trailing bytes in control request".to_string());
        }
        Ok(req)
    }
}

impl ControlResponse {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            ControlResponse::Ok(reply) => {
                out.push(0);
                match reply {
                    ControlReply::Status(status) => {
                        out.push(0);
                        put_str(&mut out, &status.addr);
                        out.extend_from_slice(&status.node_id.to_le_bytes());
                        put_str(&mut out, &status.role);
                        out.extend_from_slice(&status.term.to_le_bytes());
                        out.extend_from_slice(&status.epoch.to_le_bytes());
                        put_opt_u64(&mut out, status.leader_id);
                        put_opt_str(&mut out, status.leader_addr.as_deref());
                        out.extend_from_slice(&status.commit_index.to_le_bytes());
                        out.extend_from_slice(&status.applied_index.to_le_bytes());
                        out.extend_from_slice(&status.last_log_index.to_le_bytes());
                        out.extend_from_slice(&status.snapshot_index.to_le_bytes());
                        out.push(u8::from(status.needs_log_repair));
                        out.extend_from_slice(&(status.quorum as u64).to_le_bytes());
                        out.extend_from_slice(&status.metadata_revision.to_le_bytes());
                        put_opt_u64(&mut out, status.routing_version);
                        out.extend_from_slice(&status.high_water.to_le_bytes());
                        out.extend_from_slice(&(status.intent_count as u64).to_le_bytes());
                        out.extend_from_slice(&(status.member_count as u64).to_le_bytes());
                    }
                    ControlReply::Metadata(applied) => {
                        out.push(1);
                        out.extend_from_slice(&applied.index.to_le_bytes());
                        out.extend_from_slice(&applied.term.to_le_bytes());
                        let meta = applied.metadata.encode();
                        put_bytes(&mut out, &meta);
                    }
                }
            }
            ControlResponse::NotLeader {
                leader_id,
                leader_addr,
                term,
            } => {
                out.push(1);
                put_opt_u64(&mut out, *leader_id);
                put_opt_str(&mut out, leader_addr.as_deref());
                out.extend_from_slice(&term.to_le_bytes());
            }
            ControlResponse::Error(msg) => {
                out.push(2);
                put_str(&mut out, msg);
            }
        }
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(bytes);
        let tag = r.u8()?;
        let resp = match tag {
            0 => match r.u8()? {
                0 => {
                    let addr = r.string()?;
                    let node_id = r.u64()?;
                    let role = r.string()?;
                    let term = r.u64()?;
                    let epoch = r.u64()?;
                    let leader_id = get_opt_u64(&mut r)?;
                    let leader_addr = get_opt_str(&mut r)?;
                    let commit_index = r.u64()?;
                    let applied_index = r.u64()?;
                    let last_log_index = r.u64()?;
                    let snapshot_index = r.u64()?;
                    let needs_log_repair = r.u8()? != 0;
                    let quorum = r.u64()? as usize;
                    let metadata_revision = r.u64()?;
                    let routing_version = get_opt_u64(&mut r)?;
                    let high_water = r.u64()?;
                    let intent_count = r.u64()? as usize;
                    let member_count = r.u64()? as usize;
                    ControlResponse::Ok(ControlReply::Status(ControlStatus {
                        node_id,
                        addr,
                        role,
                        term,
                        epoch,
                        leader_id,
                        leader_addr,
                        commit_index,
                        applied_index,
                        last_log_index,
                        snapshot_index,
                        needs_log_repair,
                        quorum,
                        metadata_revision,
                        routing_version,
                        high_water,
                        intent_count,
                        member_count,
                    }))
                }
                1 => {
                    let index = r.u64()?;
                    let term = r.u64()?;
                    let raw = r.bytes()?;
                    let metadata = ClusterMetadata::decode(raw)?;
                    ControlResponse::Ok(ControlReply::Metadata(AppliedMetadata {
                        index,
                        term,
                        metadata,
                    }))
                }
                other => return Err(format!("unknown control reply tag {other}")),
            },
            1 => ControlResponse::NotLeader {
                leader_id: get_opt_u64(&mut r)?,
                leader_addr: get_opt_str(&mut r)?,
                term: r.u64()?,
            },
            2 => ControlResponse::Error(r.string()?),
            other => return Err(format!("unknown control response tag {other}")),
        };
        if !r.finished() {
            return Err("trailing bytes in control response".to_string());
        }
        Ok(resp)
    }
}

fn put_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        None => out.push(0),
    }
}

fn put_opt_str(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(v) => {
            out.push(1);
            put_str(out, v);
        }
        None => out.push(0),
    }
}

fn get_opt_u64(r: &mut Reader<'_>) -> Result<Option<u64>, String> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(r.u64()?)),
        other => Err(format!("invalid option tag {other}")),
    }
}

fn get_opt_str(r: &mut Reader<'_>) -> Result<Option<String>, String> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(r.string()?)),
        other => Err(format!("invalid option tag {other}")),
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let len = a.len().max(b.len());
    for i in 0..len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= (x ^ y) as usize;
    }
    diff == 0
}

fn write_frame<W: Write>(
    stream: &mut W,
    kind: u8,
    token: &[u8],
    body: &[u8],
) -> io::Result<()> {
    if token.len() > MAX_TOKEN_BYTES || body.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "frame too large"));
    }
    let mut header = [0u8; 16];
    header[..4].copy_from_slice(FRAME_MAGIC);
    header[4] = FRAME_VERSION;
    header[5] = kind;
    header[6] = 0;
    header[7] = 0;
    header[8..12].copy_from_slice(&(token.len() as u32).to_le_bytes());
    header[12..16].copy_from_slice(&(body.len() as u32).to_le_bytes());
    stream.write_all(&header)?;
    if !token.is_empty() {
        stream.write_all(token)?;
    }
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    stream.flush()
}

fn read_frame<R: Read>(stream: &mut R) -> io::Result<Option<(u8, Vec<u8>, Vec<u8>)>> {
    let mut header = [0u8; 16];
    let mut got = 0usize;
    while got < header.len() {
        match stream.read(&mut header[got..]) {
            Ok(0) if got == 0 => return Ok(None),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated control frame header",
                ))
            }
            Ok(n) => got += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    if &header[..4] != FRAME_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad control frame magic",
        ));
    }
    if header[4] != FRAME_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported control frame version",
        ));
    }
    let kind = header[5];
    let token_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    let body_len = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;
    if token_len > MAX_TOKEN_BYTES || body_len > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control frame exceeds size limit",
        ));
    }
    let mut token = vec![0u8; token_len];
    if token_len > 0 {
        stream.read_exact(&mut token)?;
    }
    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        stream.read_exact(&mut body)?;
    }
    Ok(Some((kind, token, body)))
}

/// TCP error returned by [`ControlPlaneClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlError {
    NotLeader {
        leader_id: Option<NodeId>,
        leader_addr: Option<String>,
        term: u64,
    },
    Unavailable(String),
    Protocol(String),
    Server(String),
}

impl std::fmt::Display for ControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ControlError::NotLeader {
                leader_id,
                leader_addr,
                term,
            } => write!(
                f,
                "control plane has no leader (term {term}, hint id={leader_id:?} addr={leader_addr:?})"
            ),
            ControlError::Unavailable(msg) => write!(f, "control plane unavailable: {msg}"),
            ControlError::Protocol(msg) => write!(f, "control plane protocol error: {msg}"),
            ControlError::Server(msg) => write!(f, "control plane rejected request: {msg}"),
        }
    }
}

impl std::error::Error for ControlError {}

/// Coordinator journal adapter used by `SqlShardCluster` to route 2PC intents,
/// decisions, high-water allocation, and routing-table updates through the
/// networked control plane instead of only local mirrored directories.
pub trait RemoteCoordinator: Send + Sync {
    fn allocate_txn_id(&self) -> Result<u64, String>;
    fn put_intent(
        &self,
        txn_id: u64,
        status: IntentStatus,
        payload: &[u8],
    ) -> Result<(), String>;
    fn delete_intent(&self, txn_id: u64) -> Result<(), String>;
    fn load_intents(&self) -> Result<Vec<JournalIntent>, String>;
    fn set_routing(&self, routing: &RoutingTable) -> Result<(), String>;
    fn current_routing(&self) -> Result<Option<RoutingTable>, String>;
    fn high_water(&self) -> Result<u64, String>;
}

/// Blocking TCP client for the control-plane coordinator/client APIs.
pub struct ControlPlaneClient {
    addrs: Vec<String>,
    token: Option<String>,
    timeout: Duration,
    cached_leader: Mutex<Option<String>>,
    #[cfg(feature = "tls")]
    tls_client: Option<Arc<ClientConfig>>,
    #[cfg(feature = "tls")]
    tls_server_name: Option<String>,
}

impl Clone for ControlPlaneClient {
    fn clone(&self) -> Self {
        let cached = self
            .cached_leader
            .lock()
            .ok()
            .and_then(|guard| guard.clone());
        Self {
            addrs: self.addrs.clone(),
            token: self.token.clone(),
            timeout: self.timeout,
            cached_leader: Mutex::new(cached),
            #[cfg(feature = "tls")]
            tls_client: self.tls_client.clone(),
            #[cfg(feature = "tls")]
            tls_server_name: self.tls_server_name.clone(),
        }
    }
}

impl std::fmt::Debug for ControlPlaneClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneClient")
            .field("addrs", &self.addrs)
            .field("token_configured", &self.token.is_some())
            .field("timeout_ms", &self.timeout.as_millis())
            .field("tls_configured", &self.tls_configured())
            .finish()
    }
}

impl ControlPlaneClient {
    pub fn new(addrs: Vec<String>, token: Option<String>, timeout: Duration) -> Result<Self, String> {
        let mut deduped = Vec::new();
        for addr in addrs {
            if addr.trim().is_empty() {
                return Err("control plane client address must not be empty".to_string());
            }
            if !deduped.contains(&addr) {
                deduped.push(addr);
            }
        }
        if deduped.is_empty() {
            return Err("control plane client requires at least one address".to_string());
        }
        if timeout.is_zero() {
            return Err("control plane client timeout must be > 0".to_string());
        }
        Ok(Self {
            addrs: deduped,
            token,
            timeout,
            cached_leader: Mutex::new(None),
            #[cfg(feature = "tls")]
            tls_client: None,
            #[cfg(feature = "tls")]
            tls_server_name: None,
        })
    }

    #[cfg(feature = "tls")]
    pub fn with_tls(mut self, client: Arc<ClientConfig>, server_name: Option<String>) -> Self {
        self.tls_client = Some(client);
        self.tls_server_name = server_name;
        self
    }

    fn tls_configured(&self) -> bool {
        #[cfg(feature = "tls")]
        {
            self.tls_client.is_some()
        }
        #[cfg(not(feature = "tls"))]
        {
            false
        }
    }

    fn wrap_client_stream(
        &self,
        tcp: TcpStream,
        addr: &str,
    ) -> Result<Stream, ControlError> {
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls_client {
            let name = server_name_for(addr, self.tls_server_name.as_deref());
            return Stream::client(tcp, tls, name).map_err(ControlError::Protocol);
        }
        let _ = addr;
        Ok(Stream::plain(tcp))
    }

    fn request_once(&self, addr: &str, req: &ControlRequest) -> Result<ControlResponse, ControlError> {
        let tcp = connect_addr(addr, self.timeout).map_err(ControlError::Unavailable)?;
        let _ = tcp.set_read_timeout(Some(self.timeout));
        let _ = tcp.set_write_timeout(Some(self.timeout));
        let mut stream = self.wrap_client_stream(tcp, addr)?;
        let body = req.encode();
        write_frame(
            &mut stream,
            KIND_CLIENT,
            self.token.as_deref().unwrap_or("").as_bytes(),
            &body,
        )
        .map_err(|e| ControlError::Unavailable(format!("send {addr}: {e}")))?;
        let Some((kind, _token, reply_body)) =
            read_frame(&mut stream).map_err(|e| ControlError::Unavailable(format!("recv {addr}: {e}")))?
        else {
            return Err(ControlError::Unavailable(format!(
                "connection closed by {addr}"
            )));
        };
        if kind != KIND_REPLY {
            return Err(ControlError::Protocol(format!(
                "unexpected reply frame kind {kind}"
            )));
        }
        ControlResponse::decode(&reply_body).map_err(ControlError::Protocol)
    }

    pub fn request(&self, req: ControlRequest) -> Result<ControlReply, ControlError> {
        let mut candidates = Vec::new();
        if let Ok(guard) = self.cached_leader.lock() {
            if let Some(addr) = guard.clone() {
                candidates.push(addr);
            }
        }
        for addr in &self.addrs {
            if !candidates.contains(addr) {
                candidates.push(addr.clone());
            }
        }
        let mut last_not_leader: Option<ControlError> = None;
        let mut last_error: Option<ControlError> = None;
        let max_attempts = self.addrs.len().saturating_add(8);
        for _ in 0..max_attempts {
            if candidates.is_empty() {
                break;
            }
            let addr = candidates.remove(0);
            match self.request_once(&addr, &req) {
                Ok(ControlResponse::Ok(reply)) => {
                    if let Ok(mut guard) = self.cached_leader.lock() {
                        *guard = Some(addr);
                    }
                    return Ok(reply);
                }
                Ok(ControlResponse::NotLeader {
                    leader_addr,
                    leader_id,
                    term,
                }) => {
                    if let Ok(mut guard) = self.cached_leader.lock() {
                        if leader_addr.is_some() {
                            *guard = leader_addr.clone();
                        }
                    }
                    if let Some(addr) = leader_addr.clone() {
                        if candidates.first() != Some(&addr) {
                            candidates.retain(|a| a != &addr);
                            candidates.insert(0, addr);
                        }
                    }
                    last_not_leader = Some(ControlError::NotLeader {
                        leader_id,
                        leader_addr,
                        term,
                    });
                }
                Ok(ControlResponse::Error(msg)) => return Err(ControlError::Server(msg)),
                Err(err) => last_error = Some(err),
            }
        }
        if let Some(err) = last_not_leader {
            return Err(err);
        }
        Err(last_error
            .unwrap_or_else(|| ControlError::Unavailable("no control plane node responded".to_string())))
    }

    pub fn status(&self) -> Result<ControlStatus, ControlError> {
        match self.request(ControlRequest::GetStatus)? {
            ControlReply::Status(status) => Ok(status),
            other => Err(ControlError::Protocol(format!(
                "unexpected status reply {other:?}"
            ))),
        }
    }

    pub fn metadata(&self) -> Result<ClusterMetadata, ControlError> {
        self.applied_metadata(ControlRequest::GetMetadata)
            .map(|applied| applied.metadata)
    }

    pub fn applied_metadata(
        &self,
        req: ControlRequest,
    ) -> Result<AppliedMetadata, ControlError> {
        match self.request(req)? {
            ControlReply::Metadata(applied) => Ok(applied),
            other => Err(ControlError::Protocol(format!(
                "unexpected metadata reply {other:?}"
            ))),
        }
    }

    pub fn propose(&self, cmd: ControlCommand) -> Result<AppliedMetadata, ControlError> {
        self.applied_metadata(ControlRequest::Propose(cmd))
    }

    pub fn propose_metadata(
        &self,
        cmd: ControlCommand,
    ) -> Result<ClusterMetadata, ControlError> {
        self.propose(cmd).map(|a| a.metadata)
    }

    pub fn allocate_txn_id(&self) -> Result<u64, ControlError> {
        let meta = self.propose_metadata(ControlCommand::AllocateTxnId)?;
        Ok(meta.high_water)
    }

    pub fn put_intent(
        &self,
        txn_id: u64,
        status: IntentStatus,
        payload: &[u8],
    ) -> Result<ClusterMetadata, ControlError> {
        self.propose_metadata(ControlCommand::PutIntent(JournalIntent {
            txn_id,
            status,
            payload: payload.to_vec(),
        }))
    }

    pub fn delete_intent(&self, txn_id: u64) -> Result<ClusterMetadata, ControlError> {
        self.propose_metadata(ControlCommand::DeleteIntent(txn_id))
    }

    pub fn set_routing_table(&self, table: RoutingTable) -> Result<ClusterMetadata, ControlError> {
        self.propose_metadata(ControlCommand::SetRoutingTable(table))
    }

    pub fn upsert_member(&self, member: MemberInfo) -> Result<ClusterMetadata, ControlError> {
        self.propose_metadata(ControlCommand::UpsertMember(member))
    }

    pub fn remove_member(&self, id: NodeId) -> Result<ClusterMetadata, ControlError> {
        self.propose_metadata(ControlCommand::RemoveMember(id))
    }

    pub fn request_status_at(addr: &str, token: Option<&str>, timeout: Duration) -> Result<ControlStatus, ControlError> {
        let client = Self::new(vec![addr.to_string()], token.map(str::to_string), timeout)
            .map_err(ControlError::Protocol)?;
        client.status()
    }

    #[cfg(feature = "tls")]
    pub fn request_status_at_with_tls(
        addr: &str,
        token: Option<&str>,
        timeout: Duration,
        tls_client: Arc<ClientConfig>,
        tls_server_name: Option<String>,
    ) -> Result<ControlStatus, ControlError> {
        let client = Self::new(vec![addr.to_string()], token.map(str::to_string), timeout)
            .map_err(ControlError::Protocol)?
            .with_tls(tls_client, tls_server_name);
        client.status()
    }
}

impl RemoteCoordinator for ControlPlaneClient {
    fn allocate_txn_id(&self) -> Result<u64, String> {
        ControlPlaneClient::allocate_txn_id(self).map_err(|e| e.to_string())
    }

    fn put_intent(
        &self,
        txn_id: u64,
        status: IntentStatus,
        payload: &[u8],
    ) -> Result<(), String> {
        ControlPlaneClient::put_intent(self, txn_id, status, payload)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn delete_intent(&self, txn_id: u64) -> Result<(), String> {
        ControlPlaneClient::delete_intent(self, txn_id)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn load_intents(&self) -> Result<Vec<JournalIntent>, String> {
        let meta = self.metadata().map_err(|e| e.to_string())?;
        Ok(meta.intents.into_values().collect())
    }

    fn set_routing(&self, routing: &RoutingTable) -> Result<(), String> {
        ControlPlaneClient::set_routing_table(self, routing.clone())
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn current_routing(&self) -> Result<Option<RoutingTable>, String> {
        let meta = self.metadata().map_err(|e| e.to_string())?;
        Ok(meta.routing)
    }

    fn high_water(&self) -> Result<u64, String> {
        let meta = self.metadata().map_err(|e| e.to_string())?;
        Ok(meta.high_water)
    }
}

fn connect_addr(addr: &str, timeout: Duration) -> Result<TcpStream, String> {
    let mut last = format!("no addresses resolved for {addr}");
    let addrs = addr
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr}: {e}"))?;
    for sock in addrs {
        match TcpStream::connect_timeout(&sock, timeout) {
            Ok(stream) => return Ok(stream),
            Err(err) => last = format!("connect {sock}: {err}"),
        }
    }
    Err(last)
}

enum PendingKind {
    Propose,
    Read,
}

struct PendingRequest {
    reply: mpsc::SyncSender<ControlResponse>,
    kind: PendingKind,
    created: Instant,
}

struct ClientEnvelope {
    req: ControlRequest,
    reply: mpsc::SyncSender<ControlResponse>,
}

struct NormalizedConfig {
    node_id: NodeId,
    listeners_addr: String,
    peers: BTreeMap<NodeId, String>,
    token: Option<String>,
    snapshot_after_entries: u64,
    quorum: usize,
}

struct Worker {
    node: RaftNode<OsEnv>,
    env: OsEnv,
    meta: ClusterMetadata,
    applied: u64,
    pending: BTreeMap<u64, PendingRequest>,
    cfg: NormalizedConfig,
    inbox_rx: mpsc::Receiver<(NodeId, RaftMessage)>,
    client_rx: mpsc::Receiver<ClientEnvelope>,
    outbound_tx: mpsc::Sender<(NodeId, RaftMessage)>,
    status_slot: Arc<Mutex<Option<ControlStatus>>>,
    shutdown: Arc<AtomicBool>,
    leader_hint: Option<NodeId>,
    barrier_term: u64,
    fatal: Option<String>,
}

impl Worker {
    fn apply_committed(&mut self) {
        // An InstallSnapshot received from the leader advances the Raft log
        // baseline; materialize its metadata state before applying any suffix
        // entries, otherwise the worker's metadata would stay stale forever.
        if let Some((snap_index, snap_data)) = self.node.take_pending_snapshot() {
            match ClusterMetadata::decode(&snap_data) {
                Ok(meta) => {
                    self.meta = meta;
                    self.applied = snap_index;
                }
                Err(err) => {
                    self.fatal = Some(format!(
                        "corrupt control plane snapshot at index {snap_index}: {err}"
                    ));
                    self.fail_pending(&format!(
                        "control plane fatal error: {}",
                        self.fatal.clone().unwrap()
                    ));
                    return;
                }
            }
            let stale: Vec<u64> = self
                .pending
                .keys()
                .copied()
                .filter(|idx| *idx <= snap_index)
                .collect();
            for idx in stale {
                if let Some(pending) = self.pending.remove(&idx) {
                    pending.kind_reply(ControlResponse::Error(
                        "control plane installed a snapshot past this pending request"
                            .to_string(),
                    ));
                }
            }
        }
        let entries: Vec<LogEntry> = self
            .node
            .committed_entries_since(self.applied)
            .to_vec();
        for entry in entries {
            let cmd = match ControlCommand::decode(&entry.command) {
                Ok(cmd) => cmd,
                Err(err) => {
                    self.fatal = Some(format!(
                        "corrupt committed control command at index {}: {err}",
                        entry.index
                    ));
                    self.fail_pending(&format!("control plane fatal error: {}", self.fatal.clone().unwrap()));
                    return;
                }
            };
            let changed = apply_command(&mut self.meta, cmd);
            if changed {
                self.meta.revision += 1;
            }
            self.applied = entry.index;
            if let Some(pending) = self.pending.remove(&entry.index) {
                pending.kind_reply(ControlResponse::Ok(ControlReply::Metadata(
                    AppliedMetadata {
                        index: entry.index,
                        term: entry.term,
                        metadata: self.meta.clone(),
                    },
                )));
            }
        }
        if self.applied > self.node.snapshot_index()
            && self.applied <= self.node.commit_index()
            && self.applied.saturating_sub(self.node.snapshot_index())
                >= self.cfg.snapshot_after_entries
        {
            let snap_index = self.applied;
            let snap = self.meta.encode();
            if let Err(err) = self.node.compact_log(&mut self.env, snap_index, snap) {
                self.fatal = Some(format!("compact control log at {snap_index}: {err}"));
                self.fail_pending("control plane snapshot compaction failed");
            }
        }
    }

    fn fail_pending(&mut self, _reason: &str) {
        let pending = std::mem::take(&mut self.pending);
        let leader_addr = self
            .leader_hint
            .and_then(|id| self.cfg.peers.get(&id).cloned());
        for (_, req) in pending {
            let _ = req.reply.send(ControlResponse::NotLeader {
                leader_id: self.leader_hint,
                leader_addr: leader_addr.clone(),
                term: self.node.current_term(),
            });
        }
    }

    fn reply_not_leader(&mut self, reply: mpsc::SyncSender<ControlResponse>) {
        let leader_addr = self
            .leader_hint
            .and_then(|id| self.cfg.peers.get(&id).cloned());
        let _ = reply.send(ControlResponse::NotLeader {
            leader_id: self.leader_hint,
            leader_addr,
            term: self.node.current_term(),
        });
    }

    fn status(&self) -> ControlStatus {
        let role = match self.node.role() {
            Role::Leader => "leader",
            Role::Follower => "follower",
            Role::Candidate => "candidate",
        };
        let leader_id = if self.node.role() == Role::Leader {
            Some(self.cfg.node_id)
        } else {
            self.leader_hint
        };
        let leader_addr = leader_id.and_then(|id| self.cfg.peers.get(&id).cloned());
        ControlStatus {
            node_id: self.cfg.node_id,
            addr: self.cfg.listeners_addr.clone(),
            role: role.to_string(),
            term: self.node.current_term(),
            epoch: self.node.current_term(),
            leader_id,
            leader_addr,
            commit_index: self.node.commit_index(),
            applied_index: self.applied,
            last_log_index: self.node.last_log_index(),
            snapshot_index: self.node.snapshot_index(),
            needs_log_repair: self.node.needs_log_repair(),
            quorum: self.cfg.quorum,
            metadata_revision: self.meta.revision,
            routing_version: self.meta.routing.as_ref().map(|r| r.version()),
            high_water: self.meta.high_water,
            intent_count: self.meta.intents.len(),
            member_count: self.meta.members.len(),
        }
    }

    fn publish_status(&self) {
        let status = self.status();
        if let Ok(mut slot) = self.status_slot.lock() {
            *slot = Some(status);
        }
    }

    fn send_outbound(&self, outbound: Vec<(NodeId, RaftMessage)>) {
        for (to, msg) in outbound {
            let _ = self.outbound_tx.send((to, msg));
        }
    }

    fn validate_command(&self, cmd: &ControlCommand) -> Result<(), String> {
        match cmd {
            ControlCommand::Noop
            | ControlCommand::RemoveMember(_)
            | ControlCommand::DeleteIntent(_)
            | ControlCommand::AllocateTxnId => Ok(()),
            ControlCommand::UpsertMember(member) => {
                if member.id == 0 {
                    return Err("member id must be > 0".to_string());
                }
                if member.addr.is_empty() || member.addr.len() > 512 {
                    return Err("member addr must be 1..=512 bytes".to_string());
                }
                Ok(())
            }
            ControlCommand::SetRoutingTable(table) => {
                if let Some(current) = &self.meta.routing {
                    if table.version() < current.version()
                        || (table.version() == current.version() && table != current)
                    {
                        return Err(format!(
                            "routing table version {} conflicts with current version {}",
                            table.version(),
                            current.version()
                        ));
                    }
                }
                if table.shard_count() == 0 || table.shard_count() > 1024 {
                    return Err("routing table shard count out of range".to_string());
                }
                Ok(())
            }
            ControlCommand::PutIntent(intent) => {
                if intent.txn_id == 0 {
                    return Err("intent txn_id must be > 0".to_string());
                }
                if intent.payload.len() > MAX_PAYLOAD_BYTES {
                    return Err(format!(
                        "intent payload exceeds maximum of {MAX_PAYLOAD_BYTES} bytes"
                    ));
                }
                Ok(())
            }
        }
    }

    fn handle_client(&mut self, envelope: ClientEnvelope) {
        if let Some(err) = &self.fatal {
            let _ = envelope
                .reply
                .send(ControlResponse::Error(format!("control plane fatal: {err}")));
            return;
        }
        match envelope.req {
            ControlRequest::GetStatus => {
                let _ = envelope
                    .reply
                    .send(ControlResponse::Ok(ControlReply::Status(self.status())));
            }
            ControlRequest::GetMetadata => {
                if self.node.role() != Role::Leader {
                    self.reply_not_leader(envelope.reply);
                    return;
                }
                if self.pending.len() >= MAX_PENDING_REQUESTS {
                    let _ = envelope.reply.send(ControlResponse::Error(
                        "control plane pending request queue full".to_string(),
                    ));
                    return;
                }
                match self
                    .node
                    .propose(&mut self.env, ControlCommand::Noop.encode())
                {
                    Ok(Some(index)) => {
                        self.pending.insert(
                            index,
                            PendingRequest {
                                reply: envelope.reply,
                                kind: PendingKind::Read,
                                created: Instant::now(),
                            },
                        );
                    }
                    Ok(None) => self.reply_not_leader(envelope.reply),
                    Err(err) => {
                        let _ = envelope.reply.send(ControlResponse::Error(format!(
                            "propose read barrier: {err}"
                        )));
                    }
                }
            }
            ControlRequest::Propose(cmd) => {
                if let Err(err) = self.validate_command(&cmd) {
                    let _ = envelope.reply.send(ControlResponse::Error(err));
                    return;
                }
                if self.node.role() != Role::Leader {
                    self.reply_not_leader(envelope.reply);
                    return;
                }
                if self.pending.len() >= MAX_PENDING_REQUESTS {
                    let _ = envelope.reply.send(ControlResponse::Error(
                        "control plane pending request queue full".to_string(),
                    ));
                    return;
                }
                match self.node.propose(&mut self.env, cmd.encode()) {
                    Ok(Some(index)) => {
                        self.pending.insert(
                            index,
                            PendingRequest {
                                reply: envelope.reply,
                                kind: PendingKind::Propose,
                                created: Instant::now(),
                            },
                        );
                    }
                    Ok(None) => self.reply_not_leader(envelope.reply),
                    Err(err) => {
                        let _ = envelope.reply.send(ControlResponse::Error(format!(
                            "propose control command: {err}"
                        )));
                    }
                }
            }
        }
    }
}

impl PendingRequest {
    fn kind_reply(self, response: ControlResponse) {
        let _ = self.kind;
        let _ = self.reply.send(response);
    }
}

fn apply_command(meta: &mut ClusterMetadata, cmd: ControlCommand) -> bool {
    match cmd {
        ControlCommand::Noop => false,
        ControlCommand::UpsertMember(member) => {
            meta.members.insert(member.id, member);
            true
        }
        ControlCommand::RemoveMember(id) => meta.members.remove(&id).is_some(),
        ControlCommand::SetRoutingTable(table) => {
            if meta.routing.as_ref() == Some(&table) {
                false
            } else {
                meta.routing = Some(table);
                true
            }
        }
        ControlCommand::PutIntent(intent) => {
            meta.high_water = meta.high_water.max(intent.txn_id);
            meta.intents.insert(intent.txn_id, intent);
            true
        }
        ControlCommand::DeleteIntent(txn_id) => meta.intents.remove(&txn_id).is_some(),
        ControlCommand::AllocateTxnId => {
            meta.high_water = meta.high_water.saturating_add(1);
            true
        }
    }
}

fn normalized_config(
    config: &ControlPlaneConfig,
    actual_addr: String,
) -> Result<(NormalizedConfig, RaftConfig, u64), String> {
    let mut peers = config.peers.clone();
    peers.insert(config.node_id, actual_addr.clone());
    let mut ids: Vec<NodeId> = peers.keys().copied().collect();
    ids.sort_unstable();
    ids.dedup();
    let rank = ids
        .iter()
        .position(|id| *id == config.node_id)
        .ok_or_else(|| "control plane self node id missing from peers".to_string())?;
    let (min_ms, max_ms) = if config.election_timeout_min_ms == 0 {
        let min = 250u64.saturating_add((rank as u64).saturating_mul(130));
        (min, min.saturating_add(100))
    } else {
        (
            config.election_timeout_min_ms,
            config.election_timeout_max_ms,
        )
    };
    let ns = |ms: u64| ms.saturating_mul(1_000_000);
    let mut raft_cfg = RaftConfig::new(config.node_id, ids.clone());
    raft_cfg.election_timeout_min = ns(min_ms);
    raft_cfg.election_timeout_max = ns(max_ms);
    raft_cfg.heartbeat_interval = ns(config.heartbeat_interval_ms);
    let quorum = ids.len() / 2 + 1;
    Ok((
        NormalizedConfig {
            node_id: config.node_id,
            listeners_addr: actual_addr,
            peers,
            token: config.token.clone(),
            snapshot_after_entries: config.snapshot_after_entries,
            quorum,
        },
        raft_cfg,
        ns(config.heartbeat_interval_ms),
    ))
}

/// Running networked control-plane node (Raft metadata/journal group over TCP).
pub struct ControlPlaneNode {
    addr: SocketAddr,
    node_id: NodeId,
    token: Option<String>,
    #[cfg(feature = "tls")]
    tls_client: Option<Arc<ClientConfig>>,
    #[cfg(feature = "tls")]
    tls_server_name: Option<String>,
    shutdown: Arc<AtomicBool>,
    status_slot: Arc<Mutex<Option<ControlStatus>>>,
    listener_thread: Option<JoinHandle<()>>,
    worker_thread: Option<JoinHandle<()>>,
    sender_thread: Option<JoinHandle<()>>,
    stopped: bool,
}

impl std::fmt::Debug for ControlPlaneNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneNode")
            .field("node_id", &self.node_id)
            .field("addr", &self.addr)
            .field("token_configured", &self.token.is_some())
            .field("tls_configured", &self.tls_configured())
            .field("status", &self.status())
            .finish()
    }
}

impl ControlPlaneNode {
    pub fn start(
        config: ControlPlaneConfig,
        shutdown: Arc<AtomicBool>,
    ) -> Result<Self, String> {
        config.validate()?;
        let listener = TcpListener::bind(&config.listen_addr)
            .map_err(|e| format!("bind control plane {}: {e}", config.listen_addr))?;
        Self::start_on(config, listener, shutdown)
    }

    pub fn start_on(
        config: ControlPlaneConfig,
        listener: TcpListener,
        shutdown: Arc<AtomicBool>,
    ) -> Result<Self, String> {
        config.validate()?;
        let addr = listener
            .local_addr()
            .map_err(|e| format!("control plane local_addr: {e}"))?;
        let actual_addr = addr.to_string();
        let (ncfg, raft_cfg, _heartbeat_ns) = normalized_config(&config, actual_addr.clone())?;
        let mut env = OsEnv::new(config.data_dir.clone()).map_err(|e| {
            format!(
                "open control plane data dir {}: {e}",
                config.data_dir.display()
            )
        })?;
        let node = RaftNode::open(&mut env, "control", raft_cfg)
            .map_err(|e| format!("open control plane raft state: {e}"))?;
        let snapshot_index = node.snapshot_index();
        let meta = if snapshot_index > 0 {
            if node.snapshot_data().is_empty() {
                return Err("control plane snapshot metadata is missing".to_string());
            }
            ClusterMetadata::decode(node.snapshot_data())?
        } else {
            ClusterMetadata::default()
        };
        let _ = listener.set_nonblocking(true);
        let (inbox_tx, inbox_rx) = mpsc::channel::<(NodeId, RaftMessage)>();
        let (client_tx, client_rx) = mpsc::channel::<ClientEnvelope>();
        let (outbound_tx, outbound_rx) = mpsc::channel::<(NodeId, RaftMessage)>();
        let status_slot = Arc::new(Mutex::new(None));

        let listener_shutdown = Arc::clone(&shutdown);
        let listener_token = ncfg.token.clone();
        let listener_cfg = ncfg.peers.clone();
        #[cfg(feature = "tls")]
        let listener_tls = config.tls_server.clone();
        let listener_thread = thread::Builder::new()
            .name("axion-cluster-control-listen".to_string())
            .spawn(move || {
                listener_loop(
                    listener,
                    listener_token,
                    listener_cfg,
                    #[cfg(feature = "tls")]
                    listener_tls,
                    inbox_tx,
                    client_tx,
                    listener_shutdown,
                )
            })
            .map_err(|e| format!("spawn control plane listener: {e}"))?;

        let sender_shutdown = Arc::clone(&shutdown);
        let sender_token = ncfg.token.clone();
        let sender_peers = ncfg.peers.clone();
        let sender_local_id = ncfg.node_id;
        #[cfg(feature = "tls")]
        let sender_tls = config.tls_client.clone();
        #[cfg(feature = "tls")]
        let sender_tls_name = config.tls_server_name.clone();
        let sender_thread = thread::Builder::new()
            .name("axion-cluster-control-send".to_string())
            .spawn(move || {
                sender_loop(
                    outbound_rx,
                    sender_local_id,
                    sender_peers,
                    sender_token,
                    #[cfg(feature = "tls")]
                    sender_tls,
                    #[cfg(feature = "tls")]
                    sender_tls_name,
                    sender_shutdown,
                )
            })
            .map_err(|e| format!("spawn control plane sender: {e}"))?;

        let worker = Worker {
            node,
            env,
            meta,
            applied: snapshot_index,
            pending: BTreeMap::new(),
            cfg: ncfg,
            inbox_rx,
            client_rx,
            outbound_tx,
            status_slot: Arc::clone(&status_slot),
            shutdown: Arc::clone(&shutdown),
            leader_hint: None,
            barrier_term: 0,
            fatal: None,
        };
        let worker_thread = thread::Builder::new()
            .name("axion-cluster-control-worker".to_string())
            .spawn(move || worker_loop(worker))
            .map_err(|e| format!("spawn control plane worker: {e}"))?;

        Ok(Self {
            addr,
            node_id: config.node_id,
            token: config.token,
            #[cfg(feature = "tls")]
            tls_client: config.tls_client,
            #[cfg(feature = "tls")]
            tls_server_name: config.tls_server_name,
            shutdown,
            status_slot,
            listener_thread: Some(listener_thread),
            worker_thread: Some(worker_thread),
            sender_thread: Some(sender_thread),
            stopped: false,
        })
    }

    fn tls_configured(&self) -> bool {
        #[cfg(feature = "tls")]
        {
            self.tls_client.is_some()
        }
        #[cfg(not(feature = "tls"))]
        {
            false
        }
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn status(&self) -> Option<ControlStatus> {
        self.status_slot
            .lock()
            .ok()
            .and_then(|guard| guard.clone())
    }

    pub fn client(&self) -> Result<ControlPlaneClient, String> {
        let client = ControlPlaneClient::new(
            vec![self.addr.to_string()],
            self.token.clone(),
            Duration::from_secs(5),
        )?;
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls_client {
            return Ok(client.with_tls(Arc::clone(tls), self.tls_server_name.clone()));
        }
        Ok(client)
    }

    /// Gracefully stops accepting, drains the worker, compacts a final metadata
    /// snapshot when possible, and joins all node threads. Idempotent.
    pub fn stop(&mut self) {
        if self.stopped {
            return;
        }
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(100));
        if let Some(handle) = self.listener_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.worker_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.sender_thread.take() {
            let _ = handle.join();
        }
        self.stopped = true;
    }
}

impl Drop for ControlPlaneNode {
    fn drop(&mut self) {
        self.stop();
    }
}

fn listener_loop(
    listener: TcpListener,
    token: Option<String>,
    peers: BTreeMap<NodeId, String>,
    #[cfg(feature = "tls")] tls_server: Option<Arc<ServerConfig>>,
    inbox_tx: mpsc::Sender<(NodeId, RaftMessage)>,
    client_tx: mpsc::Sender<ClientEnvelope>,
    shutdown: Arc<AtomicBool>,
) {
    while !shutdown.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _peer)) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let token = token.clone();
                let peers = peers.clone();
                let inbox_tx = inbox_tx.clone();
                let client_tx = client_tx.clone();
                let shutdown = Arc::clone(&shutdown);
                #[cfg(feature = "tls")]
                let tls_server = tls_server.clone();
                let _ = thread::Builder::new()
                    .name("axion-cluster-control-conn".to_string())
                    .spawn(move || {
                        handle_connection(
                            stream,
                            token,
                            peers,
                            #[cfg(feature = "tls")]
                            tls_server,
                            inbox_tx,
                            client_tx,
                            shutdown,
                        )
                    });
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

fn handle_connection(
    stream: TcpStream,
    token: Option<String>,
    peers: BTreeMap<NodeId, String>,
    #[cfg(feature = "tls")] tls_server: Option<Arc<ServerConfig>>,
    inbox_tx: mpsc::Sender<(NodeId, RaftMessage)>,
    client_tx: mpsc::Sender<ClientEnvelope>,
    shutdown: Arc<AtomicBool>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_nodelay(true);
    #[cfg(feature = "tls")]
    let mut stream = match tls_server.as_ref() {
        Some(tls) => match Stream::server(stream, tls) {
            Ok(stream) => stream,
            Err(_) => return,
        },
        None => Stream::plain(stream),
    };
    #[cfg(not(feature = "tls"))]
    let mut stream = Stream::plain(stream);
    let frame = match read_frame(&mut stream) {
        Ok(Some(frame)) => frame,
        _ => return,
    };
    let (kind, supplied_token, body) = frame;
    if let Some(expected) = token.as_deref() {
        if !constant_time_eq(supplied_token.as_slice(), expected.as_bytes()) {
            let reply = ControlResponse::Error("control plane authentication failed".to_string());
            let _ = write_frame(&mut stream, KIND_REPLY, b"", &reply.encode());
            return;
        }
    }
    match kind {
        KIND_PEER => {
            if body.len() < 8 {
                return;
            }
            let from = u64::from_le_bytes(body[..8].try_into().unwrap());
            let Some(_) = peers.get(&from) else {
                return;
            };
            let Ok(msg) = RaftMessage::decode(&body[8..]) else {
                return;
            };
            if inbox_tx.send((from, msg)).is_ok() {
                let _ = write_frame(&mut stream, KIND_REPLY, b"", &[0]);
            }
        }
        KIND_CLIENT => {
            let response = match ControlRequest::decode(&body) {
                Ok(req) => {
                    let (tx, rx) = mpsc::sync_channel(1);
                    if client_tx.send(ClientEnvelope { req, reply: tx }).is_err() {
                        ControlResponse::Error("control plane node stopped".to_string())
                    } else {
                        let mut waited = Duration::ZERO;
                        let step = Duration::from_millis(50);
                        let max_wait = Duration::from_secs(8);
                        loop {
                            match rx.recv_timeout(step) {
                                Ok(resp) => break resp,
                                Err(mpsc::RecvTimeoutError::Timeout) => {
                                    waited += step;
                                    if shutdown.load(Ordering::SeqCst) || waited >= max_wait {
                                        break ControlResponse::Error(
                                            "control plane request timed out waiting for quorum"
                                                .to_string(),
                                        );
                                    }
                                }
                                Err(mpsc::RecvTimeoutError::Disconnected) => {
                                    break ControlResponse::Error(
                                        "control plane worker stopped".to_string(),
                                    )
                                }
                            }
                        }
                    }
                }
                Err(err) => ControlResponse::Error(format!("invalid control request: {err}")),
            };
            let _ = write_frame(&mut stream, KIND_REPLY, b"", &response.encode());
        }
        _ => {
            let reply = ControlResponse::Error("unknown control frame kind".to_string());
            let _ = write_frame(&mut stream, KIND_REPLY, b"", &reply.encode());
        }
    }
}

fn sender_loop(
    outbound_rx: mpsc::Receiver<(NodeId, RaftMessage)>,
    local_id: NodeId,
    peers: BTreeMap<NodeId, String>,
    token: Option<String>,
    #[cfg(feature = "tls")] tls_client: Option<Arc<ClientConfig>>,
    #[cfg(feature = "tls")] tls_server_name: Option<String>,
    shutdown: Arc<AtomicBool>,
) {
    while !shutdown.load(Ordering::SeqCst) {
        let Ok((to, msg)) = outbound_rx.recv_timeout(Duration::from_millis(50)) else {
            continue;
        };
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        if to == local_id {
            continue;
        }
        let Some(addr) = peers.get(&to) else {
            continue;
        };
        let _ = send_peer_message(
            local_id,
            addr,
            &msg,
            token.as_deref(),
            #[cfg(feature = "tls")]
            tls_client.as_ref(),
            #[cfg(feature = "tls")]
            tls_server_name.as_deref(),
        );
    }
}

fn send_peer_message(
    from: NodeId,
    addr: &str,
    msg: &RaftMessage,
    token: Option<&str>,
    #[cfg(feature = "tls")] tls_client: Option<&Arc<ClientConfig>>,
    #[cfg(feature = "tls")] tls_server_name: Option<&str>,
) -> Result<(), String> {
    let mut body = Vec::with_capacity(8 + 64);
    body.extend_from_slice(&from.to_le_bytes());
    body.extend_from_slice(&msg.encode());
    let tcp = connect_addr(addr, Duration::from_millis(120))?;
    let _ = tcp.set_read_timeout(Some(Duration::from_millis(500)));
    let _ = tcp.set_write_timeout(Some(Duration::from_millis(500)));
    #[cfg(feature = "tls")]
    let mut stream = match tls_client {
        Some(tls) => Stream::client(tcp, tls, server_name_for(addr, tls_server_name))?,
        None => Stream::plain(tcp),
    };
    #[cfg(not(feature = "tls"))]
    let mut stream = Stream::plain(tcp);
    write_frame(
        &mut stream,
        KIND_PEER,
        token.unwrap_or("").as_bytes(),
        &body,
    )
    .map_err(|e| format!("send peer frame: {e}"))?;
    let mut ack = [0u8; 64];
    let _ = stream.read(&mut ack);
    Ok(())
}

fn worker_loop(mut worker: Worker) {
    let poll = Duration::from_millis(2);
    let mut last_role = Role::Follower;
    let mut last_term = 0u64;
    loop {
        if worker.shutdown.load(Ordering::SeqCst) {
            break;
        }
        let iterations = 32;
        for _ in 0..iterations {
            match worker.inbox_rx.try_recv() {
                Ok((from, msg)) => {
                    let msg_term = msg.term();
                    let leader_bearing = matches!(
                        msg,
                        RaftMessage::AppendEntries { .. } | RaftMessage::InstallSnapshot { .. }
                    );
                    match worker.node.step(&mut worker.env, from, msg) {
                        Ok(outbound) => {
                            worker.send_outbound(outbound);
                            if worker.node.role() == Role::Leader {
                                worker.leader_hint = Some(worker.cfg.node_id);
                            } else if leader_bearing && worker.node.role() != Role::Candidate {
                                if worker.node.current_term() <= msg_term.max(worker.node.current_term()) {
                                    worker.leader_hint = Some(from);
                                }
                            }
                        }
                        Err(err) => {
                            worker.fatal = Some(format!("raft step failed: {err}"));
                        }
                    }
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    worker.fatal = Some("control plane inbox disconnected".to_string());
                    break;
                }
            }
        }
        while let Ok(envelope) = worker.client_rx.try_recv() {
            worker.handle_client(envelope);
        }
        match worker.node.tick(&mut worker.env) {
            Ok(outbound) => worker.send_outbound(outbound),
            Err(err) => worker.fatal = Some(format!("raft tick failed: {err}")),
        }
        let role = worker.node.role();
        let term = worker.node.current_term();
        if role == Role::Leader {
            worker.leader_hint = Some(worker.cfg.node_id);
            if worker.barrier_term != term {
                match worker.node.propose(&mut worker.env, ControlCommand::Noop.encode()) {
                    Ok(Some(_)) => worker.barrier_term = term,
                    Ok(None) => {}
                    Err(err) => worker.fatal = Some(format!("leader barrier propose failed: {err}")),
                }
            }
        } else {
            if last_role == Role::Leader || last_term != term {
                worker.fail_pending("leadership lost");
            }
            if role == Role::Candidate && last_role != Role::Candidate {
                worker.leader_hint = None;
            }
        }
        worker.apply_committed();
        let now = Instant::now();
        let stale: Vec<u64> = worker
            .pending
            .iter()
            .filter(|(_, p)| now.duration_since(p.created) >= Duration::from_secs(12))
            .map(|(idx, _)| *idx)
            .collect();
        for idx in stale {
            if let Some(p) = worker.pending.remove(&idx) {
                let _ = p.reply.send(ControlResponse::Error(
                    "control plane request expired waiting for quorum".to_string(),
                ));
            }
        }
        worker.publish_status();
        last_role = role;
        last_term = term;
        if worker.fatal.is_some() {
            thread::sleep(poll);
            continue;
        }
        thread::sleep(poll);
    }
    if worker.applied > worker.node.snapshot_index()
        && worker.applied <= worker.node.commit_index()
    {
        let snap_index = worker.applied;
        let snap = worker.meta.encode();
        let _ = worker.node.compact_log(&mut worker.env, snap_index, snap);
    }
    worker.publish_status();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_snapshot_roundtrip() {
        let mut meta = ClusterMetadata::default();
        meta.high_water = 7;
        meta.members.insert(
            1,
            MemberInfo {
                id: 1,
                addr: "127.0.0.1:7001".to_string(),
                voter: true,
            },
        );
        meta.routing = Some(RoutingTable::uniform(3));
        meta.intents.insert(
            4,
            JournalIntent {
                txn_id: 4,
                status: IntentStatus::Commit,
                payload: b"ops".to_vec(),
            },
        );
        meta.revision = 3;
        let bytes = meta.encode();
        assert_eq!(ClusterMetadata::decode(&bytes).unwrap(), meta);
        let mut corrupt = bytes.clone();
        corrupt[5] ^= 1;
        assert!(ClusterMetadata::decode(&corrupt).is_err());
    }

    #[test]
    fn command_roundtrip_and_validation() {
        let cmds = vec![
            ControlCommand::Noop,
            ControlCommand::UpsertMember(MemberInfo {
                id: 2,
                addr: "127.0.0.1:9000".to_string(),
                voter: true,
            }),
            ControlCommand::RemoveMember(2),
            ControlCommand::SetRoutingTable(RoutingTable::uniform(2)),
            ControlCommand::PutIntent(JournalIntent {
                txn_id: 9,
                status: IntentStatus::Preparing,
                payload: vec![1, 2, 3],
            }),
            ControlCommand::DeleteIntent(9),
            ControlCommand::AllocateTxnId,
        ];
        for cmd in cmds {
            assert_eq!(ControlCommand::decode(&cmd.encode()).unwrap(), cmd);
        }
    }

    #[test]
    fn config_validation_rejects_non_loopback_without_token() {
        let cfg = ControlPlaneConfig::new(1, "0.0.0.0:7000", "/tmp/axion-control-cfg-test");
        assert!(cfg.validate().unwrap_err().contains("non-loopback"));
        let cfg = cfg.with_token(Some("secret".to_string()));
        assert!(cfg.validate().is_ok());
    }
}
