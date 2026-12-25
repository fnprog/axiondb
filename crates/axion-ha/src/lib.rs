//! Std-only synchronous primary/standby replication and fencing for AxionDB SQL.
//!
//! The primary captures exact committed WAL frames produced by `TableEngine` SQL
//! execution, appends them to its own durable HA log, streams them to standbys over
//! framed TCP, and acknowledges a SQL batch only after the configured quorum has
//! durably applied every frame. Standbys apply frames directly to their own
//! `LsmStore` under the engine mutex, persist applied-index/epoch metadata for
//! crash-safe resume, serve read-only SQL via `axion-pgwire`, and can be promoted
//! with a majority vote or an explicit operator-forced epoch bump.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::time::Duration;

pub mod at_rest;
pub mod primary;
pub mod proto;
pub mod standby;
pub mod state;
pub mod tls;

pub use at_rest::HaEncryption;
pub use primary::HaPrimary;
pub use proto::{NodeStatus, VoteReply};
pub use standby::HaStandby;
pub use state::{LogEntry, NodeState, SnapshotMeta};
pub use tls::{load_client_config, load_server_config, HaStream, HaTls, HaTlsConfig};

/// Opaque auxiliary replicated state (for example the deterministic graph snapshot/WAL).
/// Snapshot export/install runs on bootstrap; frames are applied in HA log order and must
/// be idempotent (the HA layer may resend a frame after a crash before state persistence).
pub trait HaAuxState: Send + Sync {
    fn export_aux_snapshot(&self) -> Result<Vec<u8>, String>;
    fn install_aux_snapshot(&self, bytes: &[u8]) -> Result<(), String>;
    fn apply_aux_frame(&self, payload: &[u8]) -> Result<(), String>;
}

pub const AUX_PAYLOAD_MAGIC: &[u8; 4] = b"AXHX";
const AUX_PAYLOAD_VERSION: u8 = 1;

pub(crate) fn encode_aux_payload(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.extend_from_slice(AUX_PAYLOAD_MAGIC);
    out.push(AUX_PAYLOAD_VERSION);
    out.extend_from_slice(payload);
    out
}

pub(crate) fn decode_aux_payload(payload: &[u8]) -> Result<Option<&[u8]>, HaError> {
    if payload.len() < 5 || &payload[..4] != AUX_PAYLOAD_MAGIC {
        return Ok(None);
    }
    if payload[4] != AUX_PAYLOAD_VERSION {
        return Err(HaError::Corrupt(format!(
            "unsupported auxiliary HA payload version {}",
            payload[4]
        )));
    }
    Ok(Some(&payload[5..]))
}

use axion_hal::crc32c;

pub(crate) fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

#[derive(Debug)]
pub enum HaError {
    Io(String),
    Protocol(String),
    Corrupt(String),
    InvalidArgument(String),
    Fenced(String),
    Quorum(String),
    Rejected(String),
    Timeout(String),
}

impl std::fmt::Display for HaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HaError::Io(m) => write!(f, "HA I/O error: {m}"),
            HaError::Protocol(m) => write!(f, "HA protocol error: {m}"),
            HaError::Corrupt(m) => write!(f, "HA state corruption: {m}"),
            HaError::InvalidArgument(m) => write!(f, "invalid HA argument: {m}"),
            HaError::Fenced(m) => write!(f, "HA primary fenced: {m}"),
            HaError::Quorum(m) => write!(f, "HA quorum failure: {m}"),
            HaError::Rejected(m) => write!(f, "HA request rejected: {m}"),
            HaError::Timeout(m) => write!(f, "HA timeout: {m}"),
        }
    }
}

impl std::error::Error for HaError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HaPeer {
    pub id: String,
    pub addr: String,
}

/// A cluster member: voter members count toward quorum/election; standby
/// members replicate read-only data but never grant votes or count toward
/// write quorum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HaMember {
    pub id: String,
    pub addr: String,
    pub voter: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HaMembership {
    pub version: u64,
    pub members: Vec<HaMember>,
}

/// Active joint-consensus configuration: both `old_members` and `new_members`
/// must reach a majority (including during the joint phase) before the final
/// `new_members` configuration is committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JointMembership {
    pub version: u64,
    pub old_members: Vec<HaMember>,
    pub new_members: Vec<HaMember>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipLogPhase {
    Joint,
    Final,
    /// Committed rollback of an active joint configuration back to `old_members`.
    /// Only treated as committed after old+new majorities acknowledge it.
    Abort,
}

/// Durable log record payload for a membership transition. Stored in the
/// normal HA log payload with a dedicated magic so it preserves exact ordering
/// with WAL frames without changing the framed log/wire layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipLogRecord {
    pub phase: MembershipLogPhase,
    pub version: u64,
    pub old_members: Vec<HaMember>,
    pub new_members: Vec<HaMember>,
}

/// Returns the committed membership from state, falling back to the static
/// `ha_peers` config for legacy state files (membership_version == 0).
pub fn effective_members(peers: &[HaPeer], state: &crate::state::NodeState) -> Vec<HaMember> {
    if state.membership_version == 0 && state.members.is_empty() {
        peers
            .iter()
            .map(|p| HaMember {
                id: p.id.clone(),
                addr: p.addr.clone(),
                voter: true,
            })
            .collect()
    } else {
        state.members.clone()
    }
}

fn merge_members(a: &[HaMember], b: &[HaMember]) -> Vec<HaMember> {
    let mut out = Vec::new();
    for m in a.iter().chain(b.iter()) {
        if !out.iter().any(|x: &HaMember| x.id == m.id) {
            out.push(m.clone());
        }
    }
    out
}

/// All members a node should accept/track in the active configuration
/// (committed config, or the union of old+new during a joint phase).
pub fn active_members(peers: &[HaPeer], state: &crate::state::NodeState) -> Vec<HaMember> {
    let committed = effective_members(peers, state);
    match &state.joint_membership {
        Some(j) => merge_members(&j.old_members, &j.new_members),
        None => committed,
    }
}

pub fn candidate_is_voter(peers: &[HaPeer], state: &crate::state::NodeState, id: &str) -> bool {
    if let Some(j) = &state.joint_membership {
        member_is_voter(&j.old_members, id) && member_is_voter(&j.new_members, id)
    } else {
        member_is_voter(&effective_members(peers, state), id)
    }
}

pub fn node_is_any_voter(peers: &[HaPeer], state: &crate::state::NodeState, id: &str) -> bool {
    member_is_voter(&active_members(peers, state), id)
}

/// Computes quorum requirements from a membership list and optional explicit
/// standby ACK count. At least 2 voters are required; `sync_replicas` may raise
/// but never lower the majority requirement.
pub fn quorum_from_members(
    members: &[HaMember],
    sync_replicas: Option<usize>,
) -> Result<QuorumConfig, HaError> {
    let mut ids = BTreeSet::new();
    let mut addrs = BTreeSet::new();
    for m in members {
        if m.id.is_empty() || m.id.len() > 128 || m.addr.is_empty() {
            return Err(HaError::InvalidArgument(
                "HA member id (1..=128 bytes) and addr must not be empty".to_string(),
            ));
        }
        if !ids.insert(m.id.clone()) {
            return Err(HaError::InvalidArgument(format!(
                "duplicate HA member id {}",
                m.id
            )));
        }
        if !addrs.insert(m.addr.clone()) {
            return Err(HaError::InvalidArgument(format!(
                "duplicate HA member addr {}",
                m.addr
            )));
        }
    }
    let voters = members.iter().filter(|m| m.voter).count();
    if voters < 2 {
        return Err(HaError::InvalidArgument(
            "HA membership requires at least 2 voter members".to_string(),
        ));
    }
    let majority = voters / 2 + 1;
    let voter_standbys = voters - 1;
    let sync = sync_replicas.unwrap_or(majority - 1);
    let required_total = 1usize
        .checked_add(sync)
        .ok_or_else(|| HaError::InvalidArgument("too many sync replicas".to_string()))?;
    if sync > voter_standbys {
        return Err(HaError::InvalidArgument(format!(
            "sync_replicas {sync} exceeds voter standby count {voter_standbys}"
        )));
    }
    if required_total < majority {
        return Err(HaError::InvalidArgument(format!(
            "required acknowledgements {required_total} is below majority {majority}; refusing unsafe sync_replicas {sync}"
        )));
    }
    Ok(QuorumConfig {
        voters,
        majority,
        required_total,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HaRole {
    Primary { promote: bool, force_promote: bool },
    Standby,
}

#[derive(Clone)]
pub struct HaConfig {
    pub node_id: String,
    pub role: HaRole,
    /// Address this node binds for HA replication/vote/status RPCs.
    pub listen: String,
    /// Static voter set including this node.
    pub peers: Vec<HaPeer>,
    /// Number of standby acknowledgements required per commit batch.
    /// Defaults to majority - 1 (including the primary itself as one copy).
    pub sync_replicas: Option<usize>,
    /// Shared secret token for all HA RPCs (empty allows unauthenticated loopback).
    pub token: Option<String>,
    pub io_timeout: Duration,
    pub quorum_timeout: Duration,
    pub reconnect_delay: Duration,
    pub probe_interval: Duration,
    /// Primary/standby data directory containing the LSM files.
    pub state_dir: std::path::PathBuf,
    /// Optional preferred primary HA address for a standby. If omitted or
    /// unreachable, standbys discover the highest-epoch primary from `peers`.
    pub primary_addr: Option<String>,
    /// Server certificate chain PEM for the HA listener (enables TLS when set).
    pub tls_cert: Option<std::path::PathBuf>,
    /// Server private key PEM for the HA listener.
    pub tls_key: Option<std::path::PathBuf>,
    /// CA PEM used to verify peer certificates.
    pub tls_ca: Option<std::path::PathBuf>,
    /// Require mTLS client authentication (requires tls_ca and client identity).
    pub tls_require: bool,
    /// Client certificate chain PEM presented on outbound HA connections.
    pub tls_client_cert: Option<std::path::PathBuf>,
    /// Client private key PEM presented on outbound HA connections.
    pub tls_client_key: Option<std::path::PathBuf>,
    /// Optional TLS server name/SNI override for outbound verification.
    pub tls_server_name: Option<String>,
    /// Automatic HA log compaction trigger by retained entry count (0 disables).
    pub compact_after_entries: usize,
    /// Automatic HA log compaction trigger by log bytes (0 disables).
    pub compact_after_bytes: u64,
    /// Opt-in automatic primary election/failover for standby (and lease
    /// renewal/fencing for primary). Requires at least 3 voters.
    pub auto_election: bool,
    /// Standby election timeout after losing primary contact.
    pub election_timeout: Duration,
    /// Leader heartbeat/lease-renewal interval.
    pub heartbeat_interval: Duration,
    /// Leader lease duration; an auto primary fences itself when it cannot
    /// renew a majority lease within this bound.
    pub leader_lease: Duration,
    /// Optional bounded-staleness read guard for standby SQL reads: wait for
    /// fresh primary contact and zero known lag, failing when older than this.
    pub read_max_staleness: Option<Duration>,
    /// Optional authenticated at-rest encryption for HA state/log/snapshot files.
    /// None preserves legacy plaintext HA data directories.
    pub encryption: Option<HaEncryption>,
}

impl std::fmt::Debug for HaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HaConfig")
            .field("node_id", &self.node_id)
            .field("role", &self.role)
            .field("listen", &self.listen)
            .field("peers", &self.peers)
            .field("sync_replicas", &self.sync_replicas)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("io_timeout", &self.io_timeout)
            .field("quorum_timeout", &self.quorum_timeout)
            .field("reconnect_delay", &self.reconnect_delay)
            .field("probe_interval", &self.probe_interval)
            .field("state_dir", &self.state_dir)
            .field("primary_addr", &self.primary_addr)
            .field("tls_enabled", &self.tls_settings().enabled())
            .field("tls_require", &self.tls_require)
            .field("tls_cert", &self.tls_cert)
            .field("tls_key_configured", &self.tls_key.is_some())
            .field("tls_ca", &self.tls_ca)
            .field("tls_client_cert", &self.tls_client_cert)
            .field("tls_client_key_configured", &self.tls_client_key.is_some())
            .field("tls_server_name", &self.tls_server_name)
            .field("compact_after_entries", &self.compact_after_entries)
            .field("compact_after_bytes", &self.compact_after_bytes)
            .field("auto_election", &self.auto_election)
            .field("election_timeout", &self.election_timeout)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("leader_lease", &self.leader_lease)
            .field("read_max_staleness", &self.read_max_staleness)
            .field("encrypted", &self.encryption.is_some())
            .field(
                "encryption_algorithm",
                &self
                    .encryption
                    .as_ref()
                    .map(|e| e.algorithm().config_name()),
            )
            .finish()
    }
}

impl HaConfig {
    pub fn new(
        node_id: impl Into<String>,
        role: HaRole,
        listen: impl Into<String>,
        peers: Vec<HaPeer>,
        state_dir: impl Into<std::path::PathBuf>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            role,
            listen: listen.into(),
            peers,
            sync_replicas: None,
            token: None,
            io_timeout: Duration::from_secs(5),
            quorum_timeout: Duration::from_secs(5),
            reconnect_delay: Duration::from_millis(200),
            probe_interval: Duration::from_millis(250),
            state_dir: state_dir.into(),
            primary_addr: None,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
            tls_require: false,
            tls_client_cert: None,
            tls_client_key: None,
            tls_server_name: None,
            compact_after_entries: 1024,
            compact_after_bytes: 64 * 1024 * 1024,
            auto_election: false,
            election_timeout: Duration::from_millis(1500),
            heartbeat_interval: Duration::from_millis(100),
            leader_lease: Duration::from_millis(800),
            read_max_staleness: None,
            encryption: None,
        }
    }

    pub fn with_auto_election(
        mut self,
        election_timeout: Duration,
        heartbeat_interval: Duration,
        leader_lease: Duration,
    ) -> Self {
        self.auto_election = true;
        self.election_timeout = election_timeout;
        self.heartbeat_interval = heartbeat_interval;
        self.leader_lease = leader_lease;
        self
    }

    pub fn with_read_max_staleness(mut self, max: Option<Duration>) -> Self {
        self.read_max_staleness = max;
        self
    }

    /// Sets the server certificate/key and CA PEM paths for HA TLS.
    pub fn with_tls(
        mut self,
        cert: impl Into<std::path::PathBuf>,
        key: impl Into<std::path::PathBuf>,
        ca: impl Into<std::path::PathBuf>,
    ) -> Self {
        self.tls_cert = Some(cert.into());
        self.tls_key = Some(key.into());
        self.tls_ca = Some(ca.into());
        self
    }

    pub fn with_tls_require_client_auth(mut self, require: bool) -> Self {
        self.tls_require = require;
        self
    }

    pub fn with_tls_client_identity(
        mut self,
        cert: impl Into<std::path::PathBuf>,
        key: impl Into<std::path::PathBuf>,
    ) -> Self {
        self.tls_client_cert = Some(cert.into());
        self.tls_client_key = Some(key.into());
        self
    }

    pub fn with_tls_server_name(mut self, name: impl Into<String>) -> Self {
        self.tls_server_name = Some(name.into());
        self
    }

    pub fn with_compaction(mut self, after_entries: usize, after_bytes: u64) -> Self {
        self.compact_after_entries = after_entries;
        self.compact_after_bytes = after_bytes;
        self
    }

    /// Enables authenticated encryption at rest for HA metadata/log/snapshot files.
    pub fn with_encryption(
        mut self,
        key: [u8; 32],
        algorithm: axion_crypto::CryptoAlgorithm,
    ) -> Self {
        self.encryption = Some(HaEncryption::new(key, algorithm));
        self
    }

    pub fn tls_settings(&self) -> HaTlsConfig {
        HaTlsConfig {
            cert: self.tls_cert.clone(),
            key: self.tls_key.clone(),
            ca: self.tls_ca.clone(),
            require: self.tls_require,
            client_cert: self.tls_client_cert.clone(),
            client_key: self.tls_client_key.clone(),
            server_name: self.tls_server_name.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuorumConfig {
    pub voters: usize,
    pub majority: usize,
    pub required_total: usize,
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let n = a.len().max(b.len());
    for i in 0..n {
        let x = *a.get(i).unwrap_or(&0);
        let y = *b.get(i).unwrap_or(&0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

pub fn validate_quorum(cfg: &HaConfig) -> Result<QuorumConfig, HaError> {
    if cfg.node_id.is_empty() || cfg.node_id.len() > 128 {
        return Err(HaError::InvalidArgument(
            "node_id must be 1..=128 bytes".to_string(),
        ));
    }
    if cfg.listen.is_empty() {
        return Err(HaError::InvalidArgument(
            "HA listen address must not be empty".to_string(),
        ));
    }
    if let Some(token) = &cfg.token {
        if token.len() > 512 {
            return Err(HaError::InvalidArgument(
                "HA token exceeds 512 bytes".to_string(),
            ));
        }
    }
    if cfg.auto_election {
        if cfg.peers.len() < 3 {
            return Err(HaError::InvalidArgument(
                "auto_election requires at least 3 voters for a majority quorum; a 2-node cluster needs an external arbiter or operator-forced promotion (--ha-force-promote)".to_string(),
            ));
        }
        if cfg.election_timeout.is_zero()
            || cfg.heartbeat_interval.is_zero()
            || cfg.leader_lease.is_zero()
        {
            return Err(HaError::InvalidArgument(
                "auto_election timeouts must be non-zero".to_string(),
            ));
        }
        if cfg.heartbeat_interval >= cfg.leader_lease {
            return Err(HaError::InvalidArgument(
                "heartbeat_interval_ms must be smaller than leader_lease_ms".to_string(),
            ));
        }
        if cfg.election_timeout < cfg.leader_lease + cfg.heartbeat_interval {
            return Err(HaError::InvalidArgument(
                "election_timeout_ms must be >= leader_lease_ms + heartbeat_interval_ms to prevent split brain".to_string(),
            ));
        }
    }
    if let Some(max) = cfg.read_max_staleness {
        if max.is_zero() {
            return Err(HaError::InvalidArgument(
                "read_max_staleness_ms must be non-zero".to_string(),
            ));
        }
    }
    if cfg.peers.len() < 2 {
        return Err(HaError::InvalidArgument(
            "HA requires at least 2 configured voters (primary + standby)".to_string(),
        ));
    }
    let mut ids = BTreeSet::new();
    let mut addrs = BTreeSet::new();
    for peer in &cfg.peers {
        if peer.id.is_empty() || peer.addr.is_empty() {
            return Err(HaError::InvalidArgument(
                "HA peer id and addr must not be empty".to_string(),
            ));
        }
        if !ids.insert(peer.id.clone()) {
            return Err(HaError::InvalidArgument(format!(
                "duplicate HA peer id {}",
                peer.id
            )));
        }
        if !addrs.insert(peer.addr.clone()) {
            return Err(HaError::InvalidArgument(format!(
                "duplicate HA peer addr {}",
                peer.addr
            )));
        }
    }
    if !ids.contains(&cfg.node_id) {
        return Err(HaError::InvalidArgument(format!(
            "HA peers must include this node id {}",
            cfg.node_id
        )));
    }
    let voters = cfg.peers.len();
    let majority = voters / 2 + 1;
    let standbys = voters - 1;
    let sync = cfg.sync_replicas.unwrap_or(majority - 1);
    let required_total = 1usize
        .checked_add(sync)
        .ok_or_else(|| HaError::InvalidArgument("too many sync replicas".to_string()))?;
    if sync > standbys {
        return Err(HaError::InvalidArgument(format!(
            "sync_replicas {sync} exceeds standby count {standbys}"
        )));
    }
    if required_total < majority {
        return Err(HaError::InvalidArgument(format!(
            "required acknowledgements {required_total} is below majority {majority}; refusing unsafe sync_replicas {sync}"
        )));
    }
    Ok(QuorumConfig {
        voters,
        majority,
        required_total,
    })
}

pub(crate) fn bind_ha_listener(addr: &str) -> Result<std::net::TcpListener, HaError> {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        match std::net::TcpListener::bind(addr) {
            Ok(listener) => return Ok(listener),
            Err(err)
                if err.kind() == std::io::ErrorKind::AddrInUse
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(err) => {
                return Err(HaError::Io(format!("bind HA listener {addr}: {err}")));
            }
        }
    }
}

pub(crate) fn connect_stream(
    addr: &str,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<HaStream, HaError> {
    let stream = proto::connect_with_timeout(addr, timeout)
        .map_err(|e| HaError::Io(format!("connect to {addr}: {e}")))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    match tls {
        Some(tls) => tls.connect(stream, addr),
        None => Ok(tls::plain_stream(stream)),
    }
}

/// Sends a plaintext status RPC to an HA listener and returns the decoded status.
pub fn query_status(addr: &str, token: &str, timeout: Duration) -> Result<NodeStatus, HaError> {
    query_status_tls(addr, token, timeout, None)
}

/// Sends a status RPC over TLS when `tls` is configured (no plaintext fallback).
pub fn query_status_tls(
    addr: &str,
    token: &str,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<NodeStatus, HaError> {
    let mut stream = connect_stream(addr, timeout, tls)?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    let mut body = Vec::new();
    proto::Enc(&mut body).str(token);
    proto::write_frame(&mut stream, proto::MSG_STATUS, &body)
        .map_err(|e| HaError::Io(format!("send status to {addr}: {e}")))?;
    let (tag, reply) = proto::read_frame(&mut stream)
        .map_err(|e| HaError::Io(format!("read status from {addr}: {e}")))?;
    match tag {
        proto::MSG_STATUS_OK => proto::decode_status_reply(&reply).map_err(HaError::Protocol),
        proto::MSG_ERROR => {
            let (code, msg) = proto::decode_error(&reply).map_err(HaError::Protocol)?;
            Err(HaError::Rejected(format!("status error {code}: {msg}")))
        }
        other => Err(HaError::Protocol(format!(
            "unexpected status reply tag {other:#x}"
        ))),
    }
}

/// Status probe that also tells a standby which unfenced primary/epoch is
/// probing it, so the standby adopts the epoch, resets its election deadline,
/// and replies with the updated epoch. Falls back to legacy `MSG_STATUS` when
/// an older peer rejects the unknown message tag.
pub(crate) fn query_status_hint_tls(
    addr: &str,
    token: &str,
    timeout: Duration,
    tls: Option<&HaTls>,
    leader_id: &str,
    leader_epoch: u64,
) -> Result<NodeStatus, HaError> {
    let attempt = (|| -> Result<NodeStatus, HaError> {
        let mut stream = connect_stream(addr, timeout, tls)?;
        stream
            .set_read_timeout(Some(timeout))
            .map_err(|e| HaError::Io(e.to_string()))?;
        stream
            .set_write_timeout(Some(timeout))
            .map_err(|e| HaError::Io(e.to_string()))?;
        let mut body = Vec::new();
        {
            let mut enc = proto::Enc(&mut body);
            enc.str(token);
            enc.str(leader_id);
            enc.u64(leader_epoch);
        }
        proto::write_frame(&mut stream, proto::MSG_STATUS_HINT, &body)
            .map_err(|e| HaError::Io(format!("send status hint to {addr}: {e}")))?;
        let (tag, reply) = proto::read_frame(&mut stream)
            .map_err(|e| HaError::Io(format!("read status hint from {addr}: {e}")))?;
        match tag {
            proto::MSG_STATUS_OK => proto::decode_status_reply(&reply).map_err(HaError::Protocol),
            proto::MSG_ERROR => {
                let (code, msg) = proto::decode_error(&reply).map_err(HaError::Protocol)?;
                Err(HaError::Rejected(format!(
                    "status hint error {code}: {msg}"
                )))
            }
            other => Err(HaError::Protocol(format!(
                "unexpected status hint reply tag {other:#x}"
            ))),
        }
    })();
    match attempt {
        Err(HaError::Rejected(msg)) if msg.contains("error 1:") => {
            query_status_tls(addr, token, timeout, tls)
        }
        other => other,
    }
}

pub(crate) fn send_vote(
    addr: &str,
    req: &proto::VoteRequest,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<VoteReply, HaError> {
    let mut stream = connect_stream(addr, timeout, tls)?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    proto::write_frame(&mut stream, proto::MSG_VOTE, &proto::encode_vote(req))
        .map_err(|e| HaError::Io(format!("send vote to {addr}: {e}")))?;
    let (tag, reply) = proto::read_frame(&mut stream)
        .map_err(|e| HaError::Io(format!("read vote from {addr}: {e}")))?;
    match tag {
        proto::MSG_VOTE_OK => proto::decode_vote_reply(&reply).map_err(HaError::Protocol),
        proto::MSG_ERROR => {
            let (code, msg) = proto::decode_error(&reply).map_err(HaError::Protocol)?;
            Err(HaError::Rejected(format!("vote error {code}: {msg}")))
        }
        other => Err(HaError::Protocol(format!(
            "unexpected vote reply tag {other:#x}"
        ))),
    }
}

pub(crate) fn validate_membership_config(
    members: &[HaMember],
    auto_election: bool,
    sync_replicas: Option<usize>,
) -> Result<QuorumConfig, HaError> {
    let q = quorum_from_members(members, sync_replicas)?;
    if auto_election && q.voters < 3 {
        return Err(HaError::InvalidArgument(
            "auto_election requires at least 3 voter members".to_string(),
        ));
    }
    Ok(q)
}

/// Returns the committed quorum and, during a joint phase, the new-config
/// quorum that must also be satisfied. Both old and new quorums are validated.
pub(crate) fn state_quorums(
    peers: &[HaPeer],
    state: &crate::state::NodeState,
    auto_election: bool,
    sync_replicas: Option<usize>,
) -> Result<(QuorumConfig, Option<QuorumConfig>), HaError> {
    let committed = validate_membership_config(
        &effective_members(peers, state),
        auto_election,
        sync_replicas,
    )?;
    match &state.joint_membership {
        Some(joint) => {
            if joint.version <= state.membership_version {
                return Err(HaError::Corrupt(format!(
                    "joint membership version {} <= committed {}",
                    joint.version, state.membership_version
                )));
            }
            if joint.old_members != effective_members(peers, state) {
                return Err(HaError::Corrupt(
                    "joint membership old configuration does not match committed membership"
                        .to_string(),
                ));
            }
            let new = validate_membership_config(&joint.new_members, auto_election, sync_replicas)?;
            Ok((committed, Some(new)))
        }
        None => Ok((committed, None)),
    }
}

pub(crate) fn member_is_voter(members: &[HaMember], id: &str) -> bool {
    members.iter().any(|m| m.id == id && m.voter)
}

fn send_membership_rpc(
    addr: &str,
    tag: u8,
    frame: &proto::MembershipFrame,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<proto::MembershipReply, HaError> {
    let mut stream = connect_stream(addr, timeout, tls)?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    proto::write_frame(&mut stream, tag, &proto::encode_membership_frame(frame))
        .map_err(|e| HaError::Io(format!("send membership rpc to {addr}: {e}")))?;
    let (reply_tag, reply) = proto::read_frame(&mut stream)
        .map_err(|e| HaError::Io(format!("read membership rpc from {addr}: {e}")))?;
    match reply_tag {
        proto::MSG_MEMBERSHIP_OK => {
            proto::decode_membership_reply(&reply).map_err(HaError::Protocol)
        }
        proto::MSG_ERROR => {
            let (code, msg) = proto::decode_error(&reply).map_err(HaError::Protocol)?;
            Err(HaError::Rejected(format!("membership error {code}: {msg}")))
        }
        other => Err(HaError::Protocol(format!(
            "unexpected membership reply tag {other:#x}"
        ))),
    }
}

pub(crate) fn send_membership_prepare(
    addr: &str,
    frame: &proto::MembershipFrame,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<proto::MembershipReply, HaError> {
    send_membership_rpc(addr, proto::MSG_MEMBERSHIP_PREPARE, frame, timeout, tls)
}

pub(crate) fn send_membership_commit(
    addr: &str,
    frame: &proto::MembershipFrame,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<proto::MembershipReply, HaError> {
    send_membership_rpc(addr, proto::MSG_MEMBERSHIP_COMMIT, frame, timeout, tls)
}

pub(crate) fn send_transfer(
    addr: &str,
    req: &proto::TransferRequest,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<proto::TransferReply, HaError> {
    let mut stream = connect_stream(addr, timeout, tls)?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    proto::write_frame(
        &mut stream,
        proto::MSG_TRANSFER,
        &proto::encode_transfer(req),
    )
    .map_err(|e| HaError::Io(format!("send transfer to {addr}: {e}")))?;
    let (tag, reply) = proto::read_frame(&mut stream)
        .map_err(|e| HaError::Io(format!("read transfer from {addr}: {e}")))?;
    match tag {
        proto::MSG_TRANSFER_OK => proto::decode_transfer_reply(&reply).map_err(HaError::Protocol),
        proto::MSG_ERROR => {
            let (code, msg) = proto::decode_error(&reply).map_err(HaError::Protocol)?;
            Err(HaError::Rejected(format!("transfer error {code}: {msg}")))
        }
        other => Err(HaError::Protocol(format!(
            "unexpected transfer reply tag {other:#x}"
        ))),
    }
}

fn send_reconfig(
    addr: &str,
    req: &proto::ReconfigRequest,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<NodeStatus, HaError> {
    let mut stream = connect_stream(addr, timeout, tls)?;
    stream
        .set_read_timeout(Some(timeout.max(Duration::from_secs(10))))
        .map_err(|e| HaError::Io(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    proto::write_frame(
        &mut stream,
        proto::MSG_RECONFIG,
        &proto::encode_reconfig(req),
    )
    .map_err(|e| HaError::Io(format!("send reconfig to {addr}: {e}")))?;
    let (tag, reply) = proto::read_frame(&mut stream)
        .map_err(|e| HaError::Io(format!("read reconfig from {addr}: {e}")))?;
    match tag {
        proto::MSG_RECONFIG_OK => proto::decode_status_reply(&reply).map_err(HaError::Protocol),
        proto::MSG_ERROR => {
            let (code, msg) = proto::decode_error(&reply).map_err(HaError::Protocol)?;
            Err(HaError::Rejected(format!("reconfig error {code}: {msg}")))
        }
        other => Err(HaError::Protocol(format!(
            "unexpected reconfig reply tag {other:#x}"
        ))),
    }
}

/// Sends an authenticated add-member reconfiguration RPC to a running primary.
pub fn reconfig_add_member(
    addr: &str,
    token: &str,
    timeout: Duration,
    tls: Option<&HaTls>,
    member_id: &str,
    member_addr: &str,
    voter: bool,
) -> Result<NodeStatus, HaError> {
    send_reconfig(
        addr,
        &proto::ReconfigRequest {
            token: token.to_string(),
            op: proto::RECONFIG_ADD,
            id: member_id.to_string(),
            addr: member_addr.to_string(),
            voter,
        },
        timeout,
        tls,
    )
}

/// Sends an authenticated remove-member reconfiguration RPC to a running primary.
pub fn reconfig_remove_member(
    addr: &str,
    token: &str,
    timeout: Duration,
    tls: Option<&HaTls>,
    member_id: &str,
) -> Result<NodeStatus, HaError> {
    send_reconfig(
        addr,
        &proto::ReconfigRequest {
            token: token.to_string(),
            op: proto::RECONFIG_REMOVE,
            id: member_id.to_string(),
            addr: String::new(),
            voter: false,
        },
        timeout,
        tls,
    )
}

/// Sends an authenticated drain request (quiesce/fence primary so standbys can elect).
pub fn reconfig_drain(
    addr: &str,
    token: &str,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<NodeStatus, HaError> {
    send_reconfig(
        addr,
        &proto::ReconfigRequest {
            token: token.to_string(),
            op: proto::RECONFIG_DRAIN,
            id: String::new(),
            addr: String::new(),
            voter: false,
        },
        timeout,
        tls,
    )
}

/// Sends an authenticated targeted leadership transfer request to a primary.
pub fn reconfig_promote_other(
    addr: &str,
    token: &str,
    timeout: Duration,
    tls: Option<&HaTls>,
    target_id: &str,
) -> Result<NodeStatus, HaError> {
    send_reconfig(
        addr,
        &proto::ReconfigRequest {
            token: token.to_string(),
            op: proto::RECONFIG_TRANSFER,
            id: target_id.to_string(),
            addr: String::new(),
            voter: false,
        },
        timeout,
        tls,
    )
}

pub(crate) fn send_prevote(
    addr: &str,
    req: &proto::VoteRequest,
    timeout: Duration,
    tls: Option<&HaTls>,
) -> Result<VoteReply, HaError> {
    let mut stream = connect_stream(addr, timeout, tls)?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HaError::Io(e.to_string()))?;
    proto::write_frame(&mut stream, proto::MSG_PREVOTE, &proto::encode_vote(req))
        .map_err(|e| HaError::Io(format!("send pre-vote to {addr}: {e}")))?;
    let (tag, reply) = proto::read_frame(&mut stream)
        .map_err(|e| HaError::Io(format!("read pre-vote from {addr}: {e}")))?;
    match tag {
        proto::MSG_VOTE_OK => proto::decode_vote_reply(&reply).map_err(HaError::Protocol),
        proto::MSG_ERROR => {
            let (code, msg) = proto::decode_error(&reply).map_err(HaError::Protocol)?;
            Err(HaError::Rejected(format!("pre-vote error {code}: {msg}")))
        }
        other => Err(HaError::Protocol(format!(
            "unexpected pre-vote reply tag {other:#x}"
        ))),
    }
}

fn parse_wal_frames(
    name: &str,
    bytes: &[u8],
    min_lsn: u64,
    max_lsn: u64,
    out: &mut Vec<(u64, Vec<u8>)>,
) -> Result<(), HaError> {
    if bytes.len() < 8 {
        return Ok(());
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if magic != 0x4158_5746 || version != 1 {
        return Err(HaError::Corrupt(format!(
            "unexpected WAL header in {name}: magic={magic:#x} version={version}"
        )));
    }
    let mut pos = 8usize;
    while pos + 20 <= bytes.len() {
        let frame_magic = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
        if frame_magic != 0x4158_574C {
            return Err(HaError::Corrupt(format!(
                "unexpected WAL frame magic in {name} at {pos}"
            )));
        }
        let lsn = u64::from_le_bytes(bytes[pos + 4..pos + 12].try_into().unwrap());
        let len = u32::from_le_bytes(bytes[pos + 12..pos + 16].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(bytes[pos + 16..pos + 20].try_into().unwrap());
        let Some(end) = pos.checked_add(20).and_then(|n| n.checked_add(len)) else {
            break;
        };
        if end > bytes.len() {
            break;
        }
        let payload = &bytes[pos + 20..end];
        let mut crc_input = Vec::with_capacity(16 + payload.len());
        crc_input.extend_from_slice(&bytes[pos..pos + 4]);
        crc_input.extend_from_slice(&bytes[pos + 4..pos + 12]);
        crc_input.extend_from_slice(&bytes[pos + 12..pos + 16]);
        crc_input.extend_from_slice(payload);
        if crc32c(&crc_input) != crc {
            return Err(HaError::Corrupt(format!(
                "WAL CRC mismatch in {name} at lsn {lsn}"
            )));
        }
        if lsn > min_lsn && lsn <= max_lsn {
            out.push((lsn, payload.to_vec()));
        }
        pos = end;
    }
    Ok(())
}

/// Reads LSM WAL files in `dir` matching `{prefix}.wal.*`, returning complete valid
/// records with `min_lsn < lsn <= max_lsn`, in ascending LSN order.
pub(crate) fn scan_wal_frames(
    dir: &Path,
    prefix: &str,
    min_lsn: u64,
    max_lsn: u64,
) -> Result<Vec<(u64, Vec<u8>)>, HaError> {
    let mut files = Vec::new();
    let entries =
        fs::read_dir(dir).map_err(|e| HaError::Io(format!("read_dir {}: {e}", dir.display())))?;
    let file_prefix = format!("{prefix}.wal.");
    for entry in entries {
        let entry = entry.map_err(|e| HaError::Io(e.to_string()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(suffix) = name.strip_prefix(&file_prefix) {
            if suffix.len() == 16 && suffix.chars().all(|c| c.is_ascii_hexdigit()) {
                files.push((suffix.to_string(), entry.path()));
            }
        }
    }
    files.sort();
    let mut out = Vec::new();
    for (name, path) in files {
        let bytes = fs::read(&path)
            .map_err(|e| HaError::Io(format!("read WAL {}: {e}", path.display())))?;
        parse_wal_frames(&name, &bytes, min_lsn, max_lsn, &mut out)?;
    }
    out.sort_by_key(|(lsn, _)| *lsn);
    Ok(out)
}

/// Environment-generic WAL tail scan used by HA crash recovery so encrypted WAL
/// files are read through `EncryptedEnv` instead of bypassing the environment.
pub(crate) fn scan_wal_frames_env<E: axion_hal::Environment>(
    env: &mut E,
    prefix: &str,
    min_lsn: u64,
    max_lsn: u64,
) -> Result<Vec<(u64, Vec<u8>)>, HaError> {
    use axion_hal::StorageFile;
    let file_prefix = format!("{prefix}.wal.");
    let mut files = Vec::new();
    for path in env.list_files() {
        let name = path.rsplit('/').next().unwrap_or(&path).to_string();
        if let Some(suffix) = name.strip_prefix(&file_prefix) {
            if suffix.len() == 16 && suffix.chars().all(|c| c.is_ascii_hexdigit()) {
                files.push((suffix.to_string(), path));
            }
        }
    }
    files.sort();
    let mut out = Vec::new();
    for (name, path) in files {
        let file = env
            .open_file(&path)
            .map_err(|e| HaError::Corrupt(format!("open WAL {path} through environment: {e}")))?;
        let len = file
            .len()
            .map_err(|e| HaError::Corrupt(format!("stat WAL {path}: {e}")))?;
        let len_usize =
            usize::try_from(len).map_err(|_| HaError::Corrupt(format!("WAL {path} too large")))?;
        let mut bytes = vec![0u8; len_usize];
        if len_usize > 0 {
            file.read_exact_at(0, &mut bytes)
                .map_err(|e| HaError::Corrupt(format!("read WAL {path}: {e}")))?;
        }
        parse_wal_frames(&name, &bytes, min_lsn, max_lsn, &mut out)?;
    }
    out.sort_by_key(|(lsn, _)| *lsn);
    Ok(out)
}
