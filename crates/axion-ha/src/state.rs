//! Durable HA node metadata and append-only replication log.
//!
//! Uses std only (edge crate). Files are atomically replaced with fsync so a crash
//! leaves either the previous or the next state, never a truncated mix.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use axion_hal::crc32c;

use crate::at_rest::*;
use crate::HaError;

pub const STATE_FILE_NAME: &str = ".axion-ha-state";
pub const LOG_FILE_NAME: &str = ".axion-ha-log";
pub const SNAPSHOT_FILE_NAME: &str = ".axion-ha-snapshot";

const STATE_MAGIC: u32 = 0x4158_4841; // AXHA
const STATE_VERSION: u32 = 5;
const LOG_MAGIC: u32 = 0x4158_484C; // AXHL
const LOG_VERSION: u32 = 1;
const MEMBERSHIP_LOG_MAGIC: &[u8; 4] = b"AXHM";
const MEMBERSHIP_LOG_VERSION: u8 = 1;
const SNAPSHOT_MAGIC: u32 = 0x4158_4853; // AXHS
const SNAPSHOT_VERSION: u32 = 1;
const SNAPSHOT_HEADER_LEN: usize = 56;

pub const ROLE_PRIMARY: u8 = 1;
pub const ROLE_STANDBY: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingApply {
    pub index: u64,
    pub epoch: u64,
    pub lsn: u64,
    pub log_epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SnapshotMeta {
    pub index: u64,
    pub lsn: u64,
    pub log_epoch: u64,
    pub bytes: u64,
    pub crc32c: u32,
    pub state_checksum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeState {
    pub node_id: String,
    pub role: u8,
    pub epoch: u64,
    pub voted_for: String,
    pub fenced_primary: bool,
    pub force_single: bool,
    pub base_index: u64,
    pub base_lsn: u64,
    pub base_log_epoch: u64,
    pub last_index: u64,
    pub last_log_epoch: u64,
    pub local_lsn: u64,
    pub pending: Option<PendingApply>,
    pub snapshot: Option<SnapshotMeta>,
    pub compactions: u64,
    /// Term/epoch for which a leader lease was last durably recorded.
    pub lease_epoch: u64,
    /// Wall-clock lease expiry recorded for diagnostics/restart fencing.
    /// Restart always reacquires leadership/quorum before writing.
    pub lease_expires_at_ms: u64,
    /// Committed dynamic membership version (0 = legacy static config peers).
    pub membership_version: u64,
    /// Committed dynamic membership; empty when membership_version == 0.
    pub members: Vec<crate::HaMember>,
    /// Durable prepared (not yet committed) membership change version/config.
    /// Legacy v4 preflight marker and standbys' pending final config.
    pub pending_membership: Option<(u64, Vec<crate::HaMember>)>,
    /// Durable active joint-consensus configuration (state v5); while set,
    /// quorum requires majorities of both old and new voter sets.
    pub joint_membership: Option<crate::JointMembership>,
}

impl NodeState {
    pub fn new(node_id: impl Into<String>, role: u8, epoch: u64, local_lsn: u64) -> Self {
        Self {
            node_id: node_id.into(),
            role,
            epoch,
            voted_for: String::new(),
            fenced_primary: false,
            force_single: false,
            base_index: 0,
            base_lsn: local_lsn,
            base_log_epoch: 0,
            last_index: 0,
            last_log_epoch: 0,
            local_lsn,
            pending: None,
            snapshot: None,
            compactions: 0,
            lease_epoch: 0,
            lease_expires_at_ms: 0,
            membership_version: 0,
            members: Vec::new(),
            pending_membership: None,
            joint_membership: None,
        }
    }
}

/// Encodes a membership transition payload for the HA replication log.
pub fn encode_membership_log_payload(record: &crate::MembershipLogRecord) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(MEMBERSHIP_LOG_MAGIC);
    out.push(MEMBERSHIP_LOG_VERSION);
    out.push(match record.phase {
        crate::MembershipLogPhase::Joint => 1,
        crate::MembershipLogPhase::Final => 2,
        crate::MembershipLogPhase::Abort => 3,
    });
    put_u64(&mut out, record.version);
    put_members(&mut out, &record.old_members);
    put_members(&mut out, &record.new_members);
    out
}

/// Returns None for ordinary WAL frame payloads; errors on a corrupted record
/// that starts with the membership magic.
pub fn decode_membership_log_payload(
    payload: &[u8],
) -> Result<Option<crate::MembershipLogRecord>, HaError> {
    if payload.len() < MEMBERSHIP_LOG_MAGIC.len()
        || &payload[..MEMBERSHIP_LOG_MAGIC.len()] != MEMBERSHIP_LOG_MAGIC
    {
        return Ok(None);
    }
    let mut c = Cursor::new(payload);
    let _magic = c.take(MEMBERSHIP_LOG_MAGIC.len())?;
    if c.u8()? != MEMBERSHIP_LOG_VERSION {
        return Err(HaError::Corrupt(
            "unsupported HA membership log record version".to_string(),
        ));
    }
    let phase = match c.u8()? {
        1 => crate::MembershipLogPhase::Joint,
        2 => crate::MembershipLogPhase::Final,
        3 => crate::MembershipLogPhase::Abort,
        other => {
            return Err(HaError::Corrupt(format!(
                "unknown HA membership log phase {other}"
            )))
        }
    };
    let version = c.u64()?;
    let old_members = c.members()?;
    let new_members = c.members()?;
    c.finish()?;
    Ok(Some(crate::MembershipLogRecord {
        phase,
        version,
        old_members,
        new_members,
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub index: u64,
    pub epoch: u64,
    pub primary_lsn: u64,
    pub payload: Vec<u8>,
}

fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}
fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}
fn put_str(buf: &mut Vec<u8>, s: &str) {
    put_u32(buf, s.len() as u32);
    buf.extend_from_slice(s.as_bytes());
}
fn put_members(buf: &mut Vec<u8>, members: &[crate::HaMember]) {
    put_u32(buf, members.len() as u32);
    for m in members {
        put_str(buf, &m.id);
        put_str(buf, &m.addr);
        buf.push(if m.voter { 1 } else { 0 });
    }
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], HaError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| HaError::Corrupt("length overflow".to_string()))?;
        if end > self.buf.len() {
            return Err(HaError::Corrupt("truncated HA state".to_string()));
        }
        let out = &self.buf[self.pos..end];
        self.pos = end;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, HaError> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, HaError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, HaError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn string(&mut self) -> Result<String, HaError> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| HaError::Corrupt("non-UTF-8 HA state string".to_string()))
    }
    fn members(&mut self) -> Result<Vec<crate::HaMember>, HaError> {
        let count = self.u32()? as usize;
        if count > 4096 {
            return Err(HaError::Corrupt("HA membership list too large".to_string()));
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(crate::HaMember {
                id: self.string()?,
                addr: self.string()?,
                voter: self.u8()? != 0,
            });
        }
        Ok(out)
    }
    fn finish(&self) -> Result<(), HaError> {
        if self.pos != self.buf.len() {
            return Err(HaError::Corrupt("trailing HA state bytes".to_string()));
        }
        Ok(())
    }
}

fn encode_state(state: &NodeState) -> Vec<u8> {
    let mut body = Vec::new();
    put_u32(&mut body, STATE_MAGIC);
    put_u32(&mut body, STATE_VERSION);
    put_str(&mut body, &state.node_id);
    body.push(state.role);
    put_u64(&mut body, state.epoch);
    put_str(&mut body, &state.voted_for);
    let mut flags = 0u8;
    if state.fenced_primary {
        flags |= 1;
    }
    if state.force_single {
        flags |= 2;
    }
    body.push(flags);
    put_u64(&mut body, state.base_index);
    put_u64(&mut body, state.base_lsn);
    put_u64(&mut body, state.base_log_epoch);
    put_u64(&mut body, state.last_index);
    put_u64(&mut body, state.last_log_epoch);
    put_u64(&mut body, state.local_lsn);
    match &state.pending {
        Some(p) => {
            body.push(1);
            put_u64(&mut body, p.index);
            put_u64(&mut body, p.epoch);
            put_u64(&mut body, p.lsn);
            put_u64(&mut body, p.log_epoch);
        }
        None => body.push(0),
    }
    match &state.snapshot {
        Some(snap) => {
            body.push(1);
            put_u64(&mut body, snap.index);
            put_u64(&mut body, snap.lsn);
            put_u64(&mut body, snap.log_epoch);
            put_u64(&mut body, snap.bytes);
            put_u32(&mut body, snap.crc32c);
            put_u64(&mut body, snap.state_checksum);
        }
        None => body.push(0),
    }
    put_u64(&mut body, state.compactions);
    put_u64(&mut body, state.lease_epoch);
    put_u64(&mut body, state.lease_expires_at_ms);
    put_u64(&mut body, state.membership_version);
    put_members(&mut body, &state.members);
    match &state.pending_membership {
        Some((version, members)) => {
            body.push(1);
            put_u64(&mut body, *version);
            put_members(&mut body, members);
        }
        None => body.push(0),
    }
    match &state.joint_membership {
        Some(j) => {
            body.push(1);
            put_u64(&mut body, j.version);
            put_members(&mut body, &j.old_members);
            put_members(&mut body, &j.new_members);
        }
        None => body.push(0),
    }
    let crc = crc32c(&body);
    put_u32(&mut body, crc);
    body
}

fn decode_state(bytes: &[u8]) -> Result<NodeState, HaError> {
    if bytes.len() < 8 {
        return Err(HaError::Corrupt("HA state file too short".to_string()));
    }
    let body_len = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if crc32c(&bytes[..body_len]) != stored_crc {
        return Err(HaError::Corrupt("HA state CRC mismatch".to_string()));
    }
    let mut c = Cursor::new(&bytes[..body_len]);
    if c.u32()? != STATE_MAGIC {
        return Err(HaError::Corrupt("bad HA state magic".to_string()));
    }
    let version = c.u32()?;
    if version == 0 || version > STATE_VERSION {
        return Err(HaError::Corrupt("unsupported HA state version".to_string()));
    }
    let node_id = c.string()?;
    let role = c.u8()?;
    let epoch = c.u64()?;
    let voted_for = c.string()?;
    let flags = c.u8()?;
    if flags & !3 != 0 {
        return Err(HaError::Corrupt("unknown HA state flags".to_string()));
    }
    let base_index = c.u64()?;
    let base_lsn = c.u64()?;
    let base_log_epoch = c.u64()?;
    let last_index = c.u64()?;
    let last_log_epoch = c.u64()?;
    let local_lsn = c.u64()?;
    let pending = if c.u8()? == 1 {
        Some(PendingApply {
            index: c.u64()?,
            epoch: c.u64()?,
            lsn: c.u64()?,
            log_epoch: c.u64()?,
        })
    } else {
        None
    };
    let (snapshot, compactions) = if version >= 2 {
        let snapshot = if c.u8()? == 1 {
            Some(SnapshotMeta {
                index: c.u64()?,
                lsn: c.u64()?,
                log_epoch: c.u64()?,
                bytes: c.u64()?,
                crc32c: c.u32()?,
                state_checksum: c.u64()?,
            })
        } else {
            None
        };
        (snapshot, c.u64()?)
    } else {
        (None, 0)
    };
    let (lease_epoch, lease_expires_at_ms) = if version >= 3 {
        (c.u64()?, c.u64()?)
    } else {
        (0, 0)
    };
    let (membership_version, members, pending_membership) = if version >= 4 {
        let mv = c.u64()?;
        let ms = c.members()?;
        let pending = if c.u8()? == 1 {
            let pv = c.u64()?;
            let pm = c.members()?;
            Some((pv, pm))
        } else {
            None
        };
        (mv, ms, pending)
    } else {
        (0, Vec::new(), None)
    };
    let joint_membership = if version >= 5 {
        if c.u8()? == 1 {
            let jv = c.u64()?;
            let old_members = c.members()?;
            let new_members = c.members()?;
            Some(crate::JointMembership {
                version: jv,
                old_members,
                new_members,
            })
        } else {
            None
        }
    } else {
        None
    };
    c.finish()?;
    Ok(NodeState {
        node_id,
        role,
        epoch,
        voted_for,
        fenced_primary: flags & 1 != 0,
        force_single: flags & 2 != 0,
        base_index,
        base_lsn,
        base_log_epoch,
        last_index,
        last_log_epoch,
        local_lsn,
        pending,
        snapshot,
        compactions,
        lease_epoch,
        lease_expires_at_ms,
        membership_version,
        members,
        pending_membership,
        joint_membership,
    })
}

pub fn state_path(state_dir: &Path) -> PathBuf {
    state_dir.join(STATE_FILE_NAME)
}

pub fn log_path(state_dir: &Path) -> PathBuf {
    state_dir.join(LOG_FILE_NAME)
}

pub fn snapshot_file_path(state_dir: &Path) -> PathBuf {
    state_dir.join(SNAPSHOT_FILE_NAME)
}

fn plaintext_for_domain<'a>(
    domain: &[u8],
    bytes: &'a [u8],
    encryption: Option<&HaEncryption>,
) -> Result<std::borrow::Cow<'a, [u8]>, HaError> {
    match encryption {
        Some(enc) => {
            if !is_encrypted_ha_bytes(bytes) {
                let kind = if domain == DOMAIN_STATE {
                    "state"
                } else if domain == DOMAIN_SNAPSHOT {
                    "snapshot"
                } else {
                    "log"
                };
                return Err(HaError::Corrupt(format!(
                    "HA {kind} file is plaintext but HA encryption is configured (downgrade refused)"
                )));
            }
            Ok(std::borrow::Cow::Owned(decrypt_ha_blob(
                domain, enc, bytes,
            )?))
        }
        None => {
            if is_encrypted_ha_bytes(bytes) {
                let kind = if domain == DOMAIN_STATE {
                    "state"
                } else if domain == DOMAIN_SNAPSHOT {
                    "snapshot"
                } else {
                    "log"
                };
                return Err(HaError::Corrupt(format!(
                    "HA {kind} file is encrypted; configure the matching HA/data key"
                )));
            }
            Ok(std::borrow::Cow::Borrowed(bytes))
        }
    }
}

pub fn load_state(state_dir: &Path) -> Result<Option<NodeState>, HaError> {
    load_state_with_encryption(state_dir, None)
}

pub fn load_state_with_encryption(
    state_dir: &Path,
    encryption: Option<&HaEncryption>,
) -> Result<Option<NodeState>, HaError> {
    let path = state_path(state_dir);
    match fs::read(&path) {
        Ok(bytes) => {
            let plain = plaintext_for_domain(DOMAIN_STATE, &bytes, encryption)?;
            Ok(Some(decode_state(&plain)?))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(HaError::Io(format!(
            "failed to read HA state {}: {err}",
            path.display()
        ))),
    }
}

fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    {
        if let Ok(f) = File::open(dir) {
            let _ = f.sync_all();
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

pub fn write_atomic(dir: &Path, path: &Path, bytes: &[u8]) -> Result<(), HaError> {
    fs::create_dir_all(dir)
        .map_err(|e| HaError::Io(format!("failed to create {}: {e}", dir.display())))?;
    let tmp = dir.join(format!(
        ".tmp-{}-{}-{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("ha"),
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|e| HaError::Io(format!("failed to create {}: {e}", tmp.display())))?;
        f.write_all(bytes)
            .map_err(|e| HaError::Io(format!("failed to write {}: {e}", tmp.display())))?;
        f.sync_all()
            .map_err(|e| HaError::Io(format!("failed to sync {}: {e}", tmp.display())))?;
    }
    fs::rename(&tmp, path)
        .map_err(|e| HaError::Io(format!("failed to rename {}: {e}", path.display())))?;
    sync_dir(dir);
    Ok(())
}

pub fn save_state(state_dir: &Path, state: &NodeState) -> Result<(), HaError> {
    save_state_with_encryption(state_dir, state, None)
}

pub fn save_state_with_encryption(
    state_dir: &Path,
    state: &NodeState,
    encryption: Option<&HaEncryption>,
) -> Result<(), HaError> {
    let plain = encode_state(state);
    let bytes = match encryption {
        Some(enc) => encrypt_ha_blob(DOMAIN_STATE, enc, &plain)?,
        None => plain,
    };
    write_atomic(state_dir, &state_path(state_dir), &bytes)
}

fn encode_log_record(entry: &LogEntry) -> Result<Vec<u8>, HaError> {
    let payload_len = u32::try_from(entry.payload.len())
        .map_err(|_| HaError::InvalidArgument("replication frame too large".to_string()))?;
    let body_len = 8usize
        .checked_add(8)
        .and_then(|n| n.checked_add(8))
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(entry.payload.len()))
        .ok_or_else(|| HaError::InvalidArgument("log record length overflow".to_string()))?;
    let total_len = u32::try_from(body_len)
        .map_err(|_| HaError::InvalidArgument("log record too large".to_string()))?;
    let mut out = Vec::with_capacity(8 + body_len);
    out.extend_from_slice(&total_len.to_le_bytes());
    out.extend_from_slice(&[0u8; 4]);
    let crc_start = out.len();
    out.extend_from_slice(&entry.index.to_le_bytes());
    out.extend_from_slice(&entry.epoch.to_le_bytes());
    out.extend_from_slice(&entry.primary_lsn.to_le_bytes());
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&entry.payload);
    let crc = crc32c(&out[crc_start..]);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    Ok(out)
}

pub fn append_log(path: &Path, entries: &[LogEntry]) -> Result<(), HaError> {
    append_log_with_encryption(path, entries, None)
}

pub fn append_log_with_encryption(
    path: &Path,
    entries: &[LogEntry],
    encryption: Option<&HaEncryption>,
) -> Result<(), HaError> {
    let mut f = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| HaError::Io(format!("failed to open HA log {}: {e}", path.display())))?;
    let len = f
        .metadata()
        .map_err(|e| HaError::Io(format!("failed to stat HA log: {e}")))?
        .len();
    match encryption {
        None => {
            if len == 0 {
                let mut header = Vec::with_capacity(8);
                put_u32(&mut header, LOG_MAGIC);
                put_u32(&mut header, LOG_VERSION);
                f.write_all(&header)
                    .map_err(|e| HaError::Io(format!("failed to write HA log header: {e}")))?;
            }
            f.seek(SeekFrom::End(0))
                .map_err(|e| HaError::Io(format!("failed to seek HA log: {e}")))?;
            let mut batch = Vec::new();
            for entry in entries {
                batch.extend_from_slice(&encode_log_record(entry)?);
            }
            f.write_all(&batch)
                .map_err(|e| HaError::Io(format!("failed to append HA log: {e}")))?;
            f.sync_all()
                .map_err(|e| HaError::Io(format!("failed to sync HA log: {e}")))?;
            Ok(())
        }
        Some(enc) => {
            let header = if len == 0 {
                encode_encrypted_log_header(enc)?
            } else {
                let mut existing = vec![0u8; HEADER_MAX_LEN];
                f.read_exact(&mut existing[..8])
                    .map_err(|e| HaError::Io(format!("failed to read HA log header: {e}")))?;
                let cipher = u16::from_le_bytes(existing[6..8].try_into().unwrap());
                let nonce_len = match cipher {
                    1 => axion_crypto::NONCE_SIZE,
                    2 => axion_crypto::AES_GCM_NONCE_SIZE,
                    other => {
                        return Err(HaError::Corrupt(format!(
                            "unsupported HA encrypted-file cipher id {other}"
                        )))
                    }
                };
                let header_len = 8 + nonce_len + axion_crypto::AEAD_TAG_SIZE;
                f.read_exact(&mut existing[8..header_len])
                    .map_err(|e| HaError::Io(format!("failed to read HA log header: {e}")))?;
                let (header, parsed_len) =
                    decode_encrypted_log_header(enc, &existing[..header_len])?;
                if parsed_len != header_len {
                    return Err(HaError::Corrupt(
                        "HA encrypted log header length mismatch".to_string(),
                    ));
                }
                header
            };
            if len == 0 {
                f.write_all(&header)
                    .map_err(|e| HaError::Io(format!("failed to write HA log header: {e}")))?;
            }
            f.seek(SeekFrom::End(0))
                .map_err(|e| HaError::Io(format!("failed to seek HA log: {e}")))?;
            let record_algorithm = encrypted_log_header_algorithm(&header)?;
            let record_enc = enc.with_algorithm(record_algorithm);
            let mut offset = if len == 0 { header.len() as u64 } else { len };
            let mut batch = Vec::new();
            for entry in entries {
                let plain = encode_log_record(entry)?;
                let record = encrypt_log_record(&record_enc, &header, offset, &plain)?;
                offset = offset.saturating_add(record.len() as u64);
                batch.extend_from_slice(&record);
            }
            f.write_all(&batch)
                .map_err(|e| HaError::Io(format!("failed to append HA log: {e}")))?;
            f.sync_all()
                .map_err(|e| HaError::Io(format!("failed to sync HA log: {e}")))?;
            Ok(())
        }
    }
}

const HEADER_MAX_LEN: usize = 8 + axion_crypto::NONCE_SIZE + axion_crypto::AEAD_TAG_SIZE;

pub fn reset_log(path: &Path) -> Result<(), HaError> {
    reset_log_with_encryption(path, None)
}

pub fn reset_log_with_encryption(
    path: &Path,
    encryption: Option<&HaEncryption>,
) -> Result<(), HaError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let header = match encryption {
        Some(enc) => encode_encrypted_log_header(enc)?,
        None => {
            let mut header = Vec::with_capacity(8);
            put_u32(&mut header, LOG_MAGIC);
            put_u32(&mut header, LOG_VERSION);
            header
        }
    };
    write_atomic(parent, path, &header)
}

pub fn write_log_atomic(path: &Path, entries: &[LogEntry]) -> Result<(), HaError> {
    write_log_atomic_with_encryption(path, entries, None)
}

fn encode_log_bytes(
    entries: &[LogEntry],
    encryption: Option<&HaEncryption>,
) -> Result<Vec<u8>, HaError> {
    match encryption {
        None => {
            let mut out = Vec::with_capacity(8);
            put_u32(&mut out, LOG_MAGIC);
            put_u32(&mut out, LOG_VERSION);
            for entry in entries {
                out.extend_from_slice(&encode_log_record(entry)?);
            }
            Ok(out)
        }
        Some(enc) => {
            let header = encode_encrypted_log_header(enc)?;
            let mut out = Vec::new();
            out.extend_from_slice(&header);
            let mut offset = header.len() as u64;
            for entry in entries {
                let plain = encode_log_record(entry)?;
                let record = encrypt_log_record(enc, &header, offset, &plain)?;
                offset = offset.saturating_add(record.len() as u64);
                out.extend_from_slice(&record);
            }
            Ok(out)
        }
    }
}

pub fn write_log_atomic_with_encryption(
    path: &Path,
    entries: &[LogEntry],
    encryption: Option<&HaEncryption>,
) -> Result<(), HaError> {
    let out = encode_log_bytes(entries, encryption)?;
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    write_atomic(parent, path, &out)
}

pub fn log_file_len(path: &Path) -> u64 {
    fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

pub fn encode_snapshot_file(meta: &SnapshotMeta, payload: &[u8]) -> Result<Vec<u8>, HaError> {
    if meta.bytes != payload.len() as u64 {
        return Err(HaError::InvalidArgument(
            "snapshot metadata length mismatch".to_string(),
        ));
    }
    if crc32c(payload) != meta.crc32c {
        return Err(HaError::Corrupt(
            "snapshot payload CRC mismatch".to_string(),
        ));
    }
    let mut header = Vec::with_capacity(SNAPSHOT_HEADER_LEN);
    put_u32(&mut header, SNAPSHOT_MAGIC);
    put_u32(&mut header, SNAPSHOT_VERSION);
    put_u64(&mut header, meta.index);
    put_u64(&mut header, meta.lsn);
    put_u64(&mut header, meta.log_epoch);
    put_u64(&mut header, meta.bytes);
    put_u64(&mut header, meta.state_checksum);
    let header_crc = crc32c(&header);
    put_u32(&mut header, header_crc);
    put_u32(&mut header, meta.crc32c);
    debug_assert_eq!(header.len(), SNAPSHOT_HEADER_LEN);
    let mut out = header;
    out.extend_from_slice(payload);
    Ok(out)
}

pub fn decode_snapshot_file(bytes: &[u8]) -> Result<(SnapshotMeta, Vec<u8>), HaError> {
    if bytes.len() < SNAPSHOT_HEADER_LEN {
        return Err(HaError::Corrupt("HA snapshot file too short".to_string()));
    }
    let mut c = Cursor::new(&bytes[..48]);
    if c.u32()? != SNAPSHOT_MAGIC {
        return Err(HaError::Corrupt("bad HA snapshot magic".to_string()));
    }
    if c.u32()? != SNAPSHOT_VERSION {
        return Err(HaError::Corrupt(
            "unsupported HA snapshot version".to_string(),
        ));
    }
    let index = c.u64()?;
    let lsn = c.u64()?;
    let log_epoch = c.u64()?;
    let len = c.u64()?;
    let state_checksum = c.u64()?;
    let stored_header_crc = u32::from_le_bytes(bytes[48..52].try_into().unwrap());
    if crc32c(&bytes[..48]) != stored_header_crc {
        return Err(HaError::Corrupt(
            "HA snapshot header CRC mismatch".to_string(),
        ));
    }
    let stored_payload_crc = u32::from_le_bytes(bytes[52..56].try_into().unwrap());
    let payload = &bytes[SNAPSHOT_HEADER_LEN..];
    if payload.len() as u64 != len {
        return Err(HaError::Corrupt(
            "HA snapshot payload length mismatch".to_string(),
        ));
    }
    if crc32c(payload) != stored_payload_crc {
        return Err(HaError::Corrupt(
            "HA snapshot payload CRC mismatch".to_string(),
        ));
    }
    Ok((
        SnapshotMeta {
            index,
            lsn,
            log_epoch,
            bytes: len,
            crc32c: stored_payload_crc,
            state_checksum,
        },
        payload.to_vec(),
    ))
}

pub fn write_snapshot_file(
    state_dir: &Path,
    meta: &SnapshotMeta,
    payload: &[u8],
) -> Result<(), HaError> {
    write_snapshot_file_with_encryption(state_dir, meta, payload, None)
}

pub fn write_snapshot_file_with_encryption(
    state_dir: &Path,
    meta: &SnapshotMeta,
    payload: &[u8],
    encryption: Option<&HaEncryption>,
) -> Result<(), HaError> {
    let plain = encode_snapshot_file(meta, payload)?;
    let bytes = match encryption {
        Some(enc) => encrypt_ha_blob(DOMAIN_SNAPSHOT, enc, &plain)?,
        None => plain,
    };
    write_atomic(state_dir, &snapshot_file_path(state_dir), &bytes)
}

pub fn read_snapshot_file(state_dir: &Path) -> Result<Option<(SnapshotMeta, Vec<u8>)>, HaError> {
    read_snapshot_file_with_encryption(state_dir, None)
}

pub fn read_snapshot_file_with_encryption(
    state_dir: &Path,
    encryption: Option<&HaEncryption>,
) -> Result<Option<(SnapshotMeta, Vec<u8>)>, HaError> {
    let path = snapshot_file_path(state_dir);
    match fs::read(&path) {
        Ok(bytes) => {
            let plain = plaintext_for_domain(DOMAIN_SNAPSHOT, &bytes, encryption)?;
            Ok(Some(decode_snapshot_file(&plain)?))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(HaError::Io(format!(
            "failed to read HA snapshot {}: {err}",
            path.display()
        ))),
    }
}

pub fn remove_snapshot_file(state_dir: &Path) -> Result<(), HaError> {
    let path = snapshot_file_path(state_dir);
    match fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(HaError::Io(format!(
            "failed to remove HA snapshot {}: {err}",
            path.display()
        ))),
    }
}

pub fn read_log(path: &Path) -> Result<Vec<LogEntry>, HaError> {
    read_log_with_encryption(path, None)
}

fn decode_log_record_into(
    body: &[u8],
    entries: &mut Vec<LogEntry>,
    context: &str,
) -> Result<(), HaError> {
    if body.len() < 28 {
        return Err(HaError::Corrupt(format!(
            "HA log record too short in {context}"
        )));
    }
    let index = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let epoch = u64::from_le_bytes(body[8..16].try_into().unwrap());
    let primary_lsn = u64::from_le_bytes(body[16..24].try_into().unwrap());
    let payload_len = u32::from_le_bytes(body[24..28].try_into().unwrap()) as usize;
    if 28 + payload_len != body.len() {
        return Err(HaError::Corrupt(format!(
            "HA log payload length mismatch in {context}"
        )));
    }
    let payload = &body[28..];
    let is_membership = decode_membership_log_payload(payload)?.is_some();
    if let Some(prev) = entries.last() {
        if index != prev.index + 1 {
            return Err(HaError::Corrupt(format!(
                "HA log index gap: {} -> {index}",
                prev.index
            )));
        }
        if is_membership {
            if primary_lsn != prev.primary_lsn {
                return Err(HaError::Corrupt(format!(
                    "HA membership log record advanced LSN: {} -> {primary_lsn}",
                    prev.primary_lsn
                )));
            }
        } else if primary_lsn != prev.primary_lsn + 1 {
            return Err(HaError::Corrupt(format!(
                "HA log LSN gap: {} -> {primary_lsn}",
                prev.primary_lsn
            )));
        }
    }
    entries.push(LogEntry {
        index,
        epoch,
        primary_lsn,
        payload: payload.to_vec(),
    });
    Ok(())
}

fn decode_plaintext_log_record<'a>(
    bytes: &'a [u8],
    pos: usize,
    context: &str,
) -> Result<(&'a [u8], usize), HaError> {
    if pos + 8 > bytes.len() {
        return Err(HaError::Corrupt(format!(
            "HA log record is truncated in {context}"
        )));
    }
    let total_len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
    let stored_crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
    let end = pos
        .checked_add(8)
        .and_then(|n| n.checked_add(total_len))
        .ok_or_else(|| HaError::Corrupt("HA log record length overflow".to_string()))?;
    if end > bytes.len() {
        return Err(HaError::Corrupt(format!(
            "HA log record is truncated in {context}"
        )));
    }
    let body = &bytes[pos + 8..end];
    if crc32c(body) != stored_crc {
        return Err(HaError::Corrupt(format!(
            "HA log CRC mismatch at offset {pos}"
        )));
    }
    Ok((body, end))
}

pub fn read_log_with_encryption(
    path: &Path,
    encryption: Option<&HaEncryption>,
) -> Result<Vec<LogEntry>, HaError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => {
            return Err(HaError::Io(format!(
                "failed to read HA log {}: {err}",
                path.display()
            )))
        }
    };
    match encryption {
        Some(enc) => {
            if bytes.is_empty() {
                return Err(HaError::Corrupt(
                    "HA encrypted log header is missing/truncated".to_string(),
                ));
            }
            if !is_encrypted_ha_bytes(&bytes) {
                return Err(HaError::Corrupt(
                    "HA log file is plaintext but HA encryption is configured (downgrade refused)"
                        .to_string(),
                ));
            }
            let (header, header_len) = decode_encrypted_log_header(enc, &bytes)?;
            let mut pos = header_len;
            let mut entries = Vec::new();
            while pos < bytes.len() {
                let offset = pos as u64;
                let (plain, used) = decrypt_log_record(enc, &header, offset, &bytes[pos..])?;
                let (body, plain_end) = decode_plaintext_log_record(&plain, 0, "encrypted HA log")?;
                if plain_end != plain.len() {
                    return Err(HaError::Corrupt(
                        "trailing bytes in encrypted HA log record".to_string(),
                    ));
                }
                decode_log_record_into(body, &mut entries, "encrypted HA log")?;
                pos += used;
            }
            if pos != bytes.len() {
                return Err(HaError::Corrupt(
                    "trailing bytes in encrypted HA log".to_string(),
                ));
            }
            Ok(entries)
        }
        None => {
            if is_encrypted_ha_bytes(&bytes) {
                return Err(HaError::Corrupt(
                    "HA log file is encrypted; configure the matching HA/data key".to_string(),
                ));
            }
            if bytes.is_empty() {
                return Ok(Vec::new());
            }
            if bytes.len() < 8 {
                return Err(HaError::Corrupt("HA log header truncated".to_string()));
            }
            let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
            let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
            if magic != LOG_MAGIC || version != LOG_VERSION {
                return Err(HaError::Corrupt(format!(
                    "bad HA log header magic={magic:#x} version={version}"
                )));
            }
            let mut pos = 8usize;
            let mut valid_end = 8usize;
            let mut entries = Vec::new();
            while pos < bytes.len() {
                if pos + 8 > bytes.len() {
                    break;
                }
                let total_len =
                    u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                let end = match pos.checked_add(8).and_then(|n| n.checked_add(total_len)) {
                    Some(end) => end,
                    None => {
                        return Err(HaError::Corrupt(
                            "HA log record length overflow".to_string(),
                        ))
                    }
                };
                if end > bytes.len() {
                    break;
                }
                let (body, _) = decode_plaintext_log_record(&bytes, pos, "HA log")?;
                decode_log_record_into(body, &mut entries, "HA log")?;
                pos = end;
                valid_end = end;
            }
            if valid_end < bytes.len() {
                let f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(path)
                    .map_err(|e| HaError::Io(format!("failed to open HA log: {e}")))?;
                f.set_len(valid_end as u64)
                    .map_err(|e| HaError::Io(format!("failed to truncate torn HA log: {e}")))?;
                f.sync_all()
                    .map_err(|e| HaError::Io(format!("failed to sync truncated HA log: {e}")))?;
            }
            Ok(entries)
        }
    }
}

/// True when `name` is one of the durable HA files supported by offline rekey.
pub fn is_ha_file_name(name: &str) -> bool {
    name == STATE_FILE_NAME || name == LOG_FILE_NAME || name == SNAPSHOT_FILE_NAME
}

/// Re-encrypts a durable HA file under a new key/cipher, validating plaintext
/// structure before returning the encoded bytes. Used by offline data-dir rekey.
pub fn reencrypt_ha_file_bytes(
    name: &str,
    bytes: &[u8],
    old: Option<&HaEncryption>,
    new: Option<&HaEncryption>,
) -> Result<Vec<u8>, HaError> {
    match name {
        STATE_FILE_NAME => {
            let plain = plaintext_for_domain(DOMAIN_STATE, bytes, old)?;
            decode_state(&plain)?;
            Ok(match new {
                Some(enc) => encrypt_ha_blob(DOMAIN_STATE, enc, &plain)?,
                None => plain.into_owned(),
            })
        }
        SNAPSHOT_FILE_NAME => {
            let plain = plaintext_for_domain(DOMAIN_SNAPSHOT, bytes, old)?;
            decode_snapshot_file(&plain)?;
            Ok(match new {
                Some(enc) => encrypt_ha_blob(DOMAIN_SNAPSHOT, enc, &plain)?,
                None => plain.into_owned(),
            })
        }
        LOG_FILE_NAME => {
            // Decode through the same encrypted/plaintext path, then re-encode.
            let tmp_entries = match old {
                Some(enc) => {
                    if bytes.is_empty() || !is_encrypted_ha_bytes(bytes) {
                        return Err(HaError::Corrupt(
                            "HA log source is not encrypted/valid".to_string(),
                        ));
                    }
                    // Parse using an in-memory equivalent of read_log_with_encryption.
                    let (header, header_len) = decode_encrypted_log_header(enc, bytes)?;
                    let mut pos = header_len;
                    let mut entries = Vec::new();
                    while pos < bytes.len() {
                        let (plain, used) =
                            decrypt_log_record(enc, &header, pos as u64, &bytes[pos..])?;
                        let (body, plain_end) =
                            decode_plaintext_log_record(&plain, 0, "encrypted HA log")?;
                        if plain_end != plain.len() {
                            return Err(HaError::Corrupt(
                                "trailing bytes in encrypted HA log record".to_string(),
                            ));
                        }
                        decode_log_record_into(body, &mut entries, "encrypted HA log")?;
                        pos += used;
                    }
                    if pos != bytes.len() {
                        return Err(HaError::Corrupt(
                            "trailing bytes in encrypted HA log".to_string(),
                        ));
                    }
                    entries
                }
                None => {
                    if is_encrypted_ha_bytes(bytes) {
                        return Err(HaError::Corrupt(
                            "HA log file is encrypted; configure the matching HA key".to_string(),
                        ));
                    }
                    if bytes.is_empty() {
                        Vec::new()
                    } else {
                        if bytes.len() < 8 {
                            return Err(HaError::Corrupt("HA log header truncated".to_string()));
                        }
                        let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
                        let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
                        if magic != LOG_MAGIC || version != LOG_VERSION {
                            return Err(HaError::Corrupt(format!(
                                "bad HA log header magic={magic:#x} version={version}"
                            )));
                        }
                        let mut pos = 8usize;
                        let mut entries = Vec::new();
                        while pos < bytes.len() {
                            let (body, end) = decode_plaintext_log_record(bytes, pos, "HA log")?;
                            decode_log_record_into(body, &mut entries, "HA log")?;
                            pos = end;
                        }
                        entries
                    }
                }
            };
            encode_log_bytes(&tmp_entries, new)
        }
        other => Err(HaError::InvalidArgument(format!(
            "not an HA metadata/log/snapshot file: {other}"
        ))),
    }
}
