//! Framed TCP protocol for synchronous primary/standby replication, voting, and status.

use std::io::{self, Read, Write};
use std::time::Duration;

use crate::HaMember;

pub const PROTOCOL_VERSION: u16 = 5;
pub const MAX_FRAME_LEN: usize = 128 * 1024 * 1024;

pub const MSG_JOIN: u8 = 0x01;
pub const MSG_VOTE: u8 = 0x02;
pub const MSG_STATUS: u8 = 0x03;
pub const MSG_ACK: u8 = 0x04;
pub const MSG_HEARTBEAT: u8 = 0x05;
pub const MSG_RECONFIG: u8 = 0x06;
pub const MSG_MEMBERSHIP_PREPARE: u8 = 0x07;
pub const MSG_MEMBERSHIP_COMMIT: u8 = 0x08;
pub const MSG_TRANSFER: u8 = 0x09;
pub const MSG_PREVOTE: u8 = 0x0a;
/// Status probe that also advertises the probing primary id/epoch so standbys
/// adopt the term/leader and reset election timers (backward compatible: old
/// peers reject it with a normal error and the prober falls back to MSG_STATUS).
pub const MSG_STATUS_HINT: u8 = 0x0b;
pub const MSG_HELLO_OK: u8 = 0x81;
pub const MSG_ENTRY: u8 = 0x82;
pub const MSG_VOTE_OK: u8 = 0x83;
pub const MSG_STATUS_OK: u8 = 0x84;
pub const MSG_SNAPSHOT_START: u8 = 0x85;
pub const MSG_SNAPSHOT_CHUNK: u8 = 0x86;
pub const MSG_SNAPSHOT_END: u8 = 0x87;
pub const MSG_RECONFIG_OK: u8 = 0x88;
pub const MSG_MEMBERSHIP_OK: u8 = 0x89;
pub const MSG_TRANSFER_OK: u8 = 0x8a;
pub const MSG_AUX_START: u8 = 0x8b;
pub const MSG_AUX_CHUNK: u8 = 0x8c;
pub const MSG_AUX_END: u8 = 0x8d;
pub const MSG_ERROR: u8 = 0x7f;
pub const SNAPSHOT_CHUNK_LEN: usize = 64 * 1024;
pub const MAX_SNAPSHOT_BYTES: u64 = 512 * 1024 * 1024;
pub const MAX_AUX_SNAPSHOT_BYTES: u64 = 256 * 1024 * 1024;

pub const ERR_BAD_REQUEST: u16 = 1;
pub const ERR_UNAUTHORIZED: u16 = 2;
pub const ERR_VERSION: u16 = 3;
pub const ERR_FENCED: u16 = 4;
pub const ERR_HIGHER_EPOCH: u16 = 5;
pub const ERR_RESNAPSHOT: u16 = 6;
pub const ERR_NOT_PRIMARY: u16 = 7;
pub const ERR_UNKNOWN_NODE: u16 = 8;
pub const ERR_INTERNAL: u16 = 9;
pub const ERR_NOT_MEMBER: u16 = 10;
pub const ERR_QUORUM: u16 = 11;

pub const RECONFIG_ADD: u8 = 1;
pub const RECONFIG_REMOVE: u8 = 2;
pub const RECONFIG_DRAIN: u8 = 3;
pub const RECONFIG_TRANSFER: u8 = 4;

pub fn write_frame<W: Write>(w: &mut W, tag: u8, body: &[u8]) -> io::Result<()> {
    let len = body
        .len()
        .checked_add(1)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "HA frame too large"))?;
    if len as usize > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HA frame exceeds limit",
        ));
    }
    let mut header = [0u8; 5];
    header[0..4].copy_from_slice(&len.to_le_bytes());
    header[4] = tag;
    w.write_all(&header)?;
    w.write_all(body)?;
    w.flush()
}

pub fn read_frame<R: Read>(r: &mut R) -> io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    r.read_exact(&mut hdr)?;
    let len = u32::from_le_bytes(hdr) as usize;
    if len < 1 || len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid HA frame length {len}"),
        ));
    }
    let mut tag = [0u8; 1];
    r.read_exact(&mut tag)?;
    let mut body = vec![0u8; len - 1];
    if !body.is_empty() {
        r.read_exact(&mut body)?;
    }
    Ok((tag[0], body))
}

pub struct Enc<'a>(pub &'a mut Vec<u8>);
impl Enc<'_> {
    pub fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    pub fn u16(&mut self, v: u16) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    pub fn str(&mut self, s: &str) {
        self.u32(s.len() as u32);
        self.0.extend_from_slice(s.as_bytes());
    }
    pub fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.0.extend_from_slice(b);
    }
}

pub struct Dec<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> Dec<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    pub fn len(&self) -> usize {
        self.buf.len()
    }
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| "length overflow".to_string())?;
        if end > self.buf.len() {
            return Err("truncated HA frame".to_string());
        }
        let out = &self.buf[self.pos..end];
        self.pos = end;
        Ok(out)
    }
    pub fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16, String> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn str(&mut self) -> Result<String, String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| "non-UTF-8 string".to_string())
    }
    pub fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }
    pub fn finish(&self) -> Result<(), String> {
        if self.pos != self.buf.len() {
            return Err("trailing bytes in HA frame".to_string());
        }
        Ok(())
    }
}

pub fn encode_members(e: &mut Enc, members: &[HaMember]) {
    e.u32(members.len() as u32);
    for m in members {
        e.str(&m.id);
        e.str(&m.addr);
        e.u8(if m.voter { 1 } else { 0 });
    }
}

pub fn decode_members(d: &mut Dec) -> Result<Vec<HaMember>, String> {
    let count = d.u32()? as usize;
    if count > 4096 {
        return Err("HA membership list too large".to_string());
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(HaMember {
            id: d.str()?,
            addr: d.str()?,
            voter: d.u8()? != 0,
        });
    }
    Ok(out)
}

pub fn encode_joint(e: &mut Enc, joint: &Option<crate::JointMembership>) {
    match joint {
        Some(j) => {
            e.u8(1);
            e.u64(j.version);
            encode_members(e, &j.old_members);
            encode_members(e, &j.new_members);
        }
        None => e.u8(0),
    }
}

pub fn decode_joint(d: &mut Dec) -> Result<Option<crate::JointMembership>, String> {
    if d.u8()? == 0 {
        return Ok(None);
    }
    Ok(Some(crate::JointMembership {
        version: d.u64()?,
        old_members: decode_members(d)?,
        new_members: decode_members(d)?,
    }))
}

pub fn encode_error(code: u16, msg: &str) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(code);
    e.str(msg);
    b
}

pub fn decode_error(body: &[u8]) -> Result<(u16, String), String> {
    let mut d = Dec::new(body);
    let code = d.u16()?;
    let msg = d.str()?;
    d.finish()?;
    Ok((code, msg))
}

#[derive(Debug, Clone)]
pub struct RemoteError {
    pub code: u16,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct JoinRequest {
    pub token: String,
    pub node_id: String,
    pub epoch: u64,
    pub last_index: u64,
    pub local_lsn: u64,
    pub last_log_epoch: u64,
}

pub fn encode_join(req: &JoinRequest) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(PROTOCOL_VERSION);
    e.str(&req.token);
    e.str(&req.node_id);
    e.u64(req.epoch);
    e.u64(req.last_index);
    e.u64(req.local_lsn);
    e.u64(req.last_log_epoch);
    b
}

pub fn decode_join(body: &[u8]) -> Result<JoinRequest, String> {
    let mut d = Dec::new(body);
    let ver = d.u16()?;
    if ver != PROTOCOL_VERSION {
        return Err(format!("unsupported HA protocol version {ver}"));
    }
    let req = JoinRequest {
        token: d.str()?,
        node_id: d.str()?,
        epoch: d.u64()?,
        last_index: d.u64()?,
        local_lsn: d.u64()?,
        last_log_epoch: d.u64()?,
    };
    d.finish()?;
    Ok(req)
}

#[derive(Debug, Clone)]
pub struct JoinReply {
    pub epoch: u64,
    pub baseline_index: u64,
    pub baseline_log_epoch: u64,
    pub baseline_lsn: u64,
    pub primary_id: String,
}

pub fn encode_join_reply(r: &JoinReply) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u64(r.epoch);
    e.u64(r.baseline_index);
    e.u64(r.baseline_log_epoch);
    e.u64(r.baseline_lsn);
    e.str(&r.primary_id);
    b
}

pub fn decode_join_reply(body: &[u8]) -> Result<JoinReply, String> {
    let mut d = Dec::new(body);
    let r = JoinReply {
        epoch: d.u64()?,
        baseline_index: d.u64()?,
        baseline_log_epoch: d.u64()?,
        baseline_lsn: d.u64()?,
        primary_id: d.str()?,
    };
    d.finish()?;
    Ok(r)
}

#[derive(Debug, Clone)]
pub struct VoteRequest {
    pub token: String,
    pub candidate_id: String,
    pub target_epoch: u64,
    pub last_index: u64,
    pub last_log_epoch: u64,
}

pub fn encode_vote(req: &VoteRequest) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(PROTOCOL_VERSION);
    e.str(&req.token);
    e.str(&req.candidate_id);
    e.u64(req.target_epoch);
    e.u64(req.last_index);
    e.u64(req.last_log_epoch);
    b
}

pub fn decode_vote(body: &[u8]) -> Result<VoteRequest, String> {
    let mut d = Dec::new(body);
    let ver = d.u16()?;
    if ver != PROTOCOL_VERSION {
        return Err(format!("unsupported HA protocol version {ver}"));
    }
    let req = VoteRequest {
        token: d.str()?,
        candidate_id: d.str()?,
        target_epoch: d.u64()?,
        last_index: d.u64()?,
        last_log_epoch: d.u64()?,
    };
    d.finish()?;
    Ok(req)
}

#[derive(Debug, Clone)]
pub struct VoteReply {
    pub granted: bool,
    pub epoch: u64,
    pub last_index: u64,
    pub last_log_epoch: u64,
    pub local_lsn: u64,
    pub voter_id: String,
    pub reason: String,
}

pub fn encode_vote_reply(r: &VoteReply) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u8(if r.granted { 1 } else { 0 });
    e.u64(r.epoch);
    e.u64(r.last_index);
    e.u64(r.last_log_epoch);
    e.u64(r.local_lsn);
    e.str(&r.voter_id);
    e.str(&r.reason);
    b
}

pub fn decode_vote_reply(body: &[u8]) -> Result<VoteReply, String> {
    let mut d = Dec::new(body);
    let r = VoteReply {
        granted: d.u8()? != 0,
        epoch: d.u64()?,
        last_index: d.u64()?,
        last_log_epoch: d.u64()?,
        local_lsn: d.u64()?,
        voter_id: d.str()?,
        reason: d.str()?,
    };
    d.finish()?;
    Ok(r)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryFrame {
    pub index: u64,
    pub epoch: u64,
    pub primary_lsn: u64,
    pub payload: Vec<u8>,
}

pub fn encode_entry(e: &EntryFrame) -> Vec<u8> {
    let mut b = Vec::new();
    let mut enc = Enc(&mut b);
    enc.u64(e.index);
    enc.u64(e.epoch);
    enc.u64(e.primary_lsn);
    enc.bytes(&e.payload);
    b
}

pub fn decode_entry(body: &[u8]) -> Result<EntryFrame, String> {
    let mut d = Dec::new(body);
    let e = EntryFrame {
        index: d.u64()?,
        epoch: d.u64()?,
        primary_lsn: d.u64()?,
        payload: d.bytes()?,
    };
    d.finish()?;
    Ok(e)
}

#[derive(Debug, Clone, Copy)]
pub struct AckFrame {
    pub epoch: u64,
    pub last_index: u64,
    pub local_lsn: u64,
}

pub fn encode_ack(a: &AckFrame) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u64(a.epoch);
    e.u64(a.last_index);
    e.u64(a.local_lsn);
    b
}

pub fn decode_ack(body: &[u8]) -> Result<AckFrame, String> {
    let mut d = Dec::new(body);
    let a = AckFrame {
        epoch: d.u64()?,
        last_index: d.u64()?,
        local_lsn: d.u64()?,
    };
    d.finish()?;
    Ok(a)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeartbeatFrame {
    pub epoch: u64,
    pub leader_id: String,
    pub last_index: u64,
    pub last_log_epoch: u64,
    pub local_lsn: u64,
    pub membership_version: u64,
    pub members: Vec<HaMember>,
    pub joint_membership: Option<crate::JointMembership>,
}

pub fn encode_heartbeat(h: &HeartbeatFrame) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(PROTOCOL_VERSION);
    e.u64(h.epoch);
    e.str(&h.leader_id);
    e.u64(h.last_index);
    e.u64(h.last_log_epoch);
    e.u64(h.local_lsn);
    e.u64(h.membership_version);
    encode_members(&mut e, &h.members);
    encode_joint(&mut e, &h.joint_membership);
    b
}

pub fn decode_heartbeat(body: &[u8]) -> Result<HeartbeatFrame, String> {
    let mut d = Dec::new(body);
    let ver = d.u16()?;
    if ver != PROTOCOL_VERSION {
        return Err(format!("unsupported HA protocol version {ver}"));
    }
    let h = HeartbeatFrame {
        epoch: d.u64()?,
        leader_id: d.str()?,
        last_index: d.u64()?,
        last_log_epoch: d.u64()?,
        local_lsn: d.u64()?,
        membership_version: d.u64()?,
        members: decode_members(&mut d)?,
        joint_membership: decode_joint(&mut d)?,
    };
    d.finish()?;
    Ok(h)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeStatus {
    pub node_id: String,
    pub role: u8,
    pub epoch: u64,
    pub fenced: bool,
    pub fenced_reason: String,
    pub force_single: bool,
    pub base_index: u64,
    pub base_lsn: u64,
    pub last_index: u64,
    pub last_log_epoch: u64,
    pub local_lsn: u64,
    pub last_error: String,
    pub log_entries: u64,
    pub log_bytes: u64,
    pub compactions: u64,
    pub snapshot_index: u64,
    pub snapshot_lsn: u64,
    pub read_only: bool,
    pub auto_election: bool,
    pub applied_index: u64,
    pub applied_lsn: u64,
    pub primary_last_index: u64,
    pub primary_last_lsn: u64,
    pub primary_contact_age_ms: Option<u64>,
    pub lag_entries: u64,
    pub lease_valid: bool,
    pub lease_epoch: u64,
    pub lease_expires_in_ms: u64,
    pub elections_started: u64,
    pub failovers: u64,
    pub membership_version: u64,
    pub members: Vec<HaMember>,
    pub joint_membership: Option<crate::JointMembership>,
}

impl NodeStatus {
    pub fn role_str(&self) -> &'static str {
        if self.role == crate::state::ROLE_PRIMARY {
            "primary"
        } else if self.role == crate::state::ROLE_STANDBY {
            "standby"
        } else {
            "unknown"
        }
    }
}

pub fn encode_status_reply(s: &NodeStatus) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.str(&s.node_id);
    e.u8(s.role);
    e.u64(s.epoch);
    e.u8(if s.fenced { 1 } else { 0 });
    e.str(&s.fenced_reason);
    e.u8(if s.force_single { 1 } else { 0 });
    e.u64(s.base_index);
    e.u64(s.base_lsn);
    e.u64(s.last_index);
    e.u64(s.last_log_epoch);
    e.u64(s.local_lsn);
    e.str(&s.last_error);
    e.u64(s.log_entries);
    e.u64(s.log_bytes);
    e.u64(s.compactions);
    e.u64(s.snapshot_index);
    e.u64(s.snapshot_lsn);
    e.u8(if s.read_only { 1 } else { 0 });
    e.u8(if s.auto_election { 1 } else { 0 });
    e.u64(s.applied_index);
    e.u64(s.applied_lsn);
    e.u64(s.primary_last_index);
    e.u64(s.primary_last_lsn);
    match s.primary_contact_age_ms {
        Some(age) => {
            e.u8(1);
            e.u64(age);
        }
        None => e.u8(0),
    }
    e.u64(s.lag_entries);
    e.u8(if s.lease_valid { 1 } else { 0 });
    e.u64(s.lease_epoch);
    e.u64(s.lease_expires_in_ms);
    e.u64(s.elections_started);
    e.u64(s.failovers);
    e.u64(s.membership_version);
    encode_members(&mut e, &s.members);
    encode_joint(&mut e, &s.joint_membership);
    b
}

pub fn decode_status_reply(body: &[u8]) -> Result<NodeStatus, String> {
    let mut d = Dec::new(body);
    let s = NodeStatus {
        node_id: d.str()?,
        role: d.u8()?,
        epoch: d.u64()?,
        fenced: d.u8()? != 0,
        fenced_reason: d.str()?,
        force_single: d.u8()? != 0,
        base_index: d.u64()?,
        base_lsn: d.u64()?,
        last_index: d.u64()?,
        last_log_epoch: d.u64()?,
        local_lsn: d.u64()?,
        last_error: d.str()?,
        log_entries: d.u64()?,
        log_bytes: d.u64()?,
        compactions: d.u64()?,
        snapshot_index: d.u64()?,
        snapshot_lsn: d.u64()?,
        read_only: d.u8()? != 0,
        auto_election: d.u8()? != 0,
        applied_index: d.u64()?,
        applied_lsn: d.u64()?,
        primary_last_index: d.u64()?,
        primary_last_lsn: d.u64()?,
        primary_contact_age_ms: if d.u8()? == 1 { Some(d.u64()?) } else { None },
        lag_entries: d.u64()?,
        lease_valid: d.u8()? != 0,
        lease_epoch: d.u64()?,
        lease_expires_in_ms: d.u64()?,
        elections_started: d.u64()?,
        failovers: d.u64()?,
        membership_version: d.u64()?,
        members: decode_members(&mut d)?,
        joint_membership: decode_joint(&mut d)?,
    };
    d.finish()?;
    Ok(s)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotStart {
    pub epoch: u64,
    pub base_index: u64,
    pub base_lsn: u64,
    pub base_log_epoch: u64,
    pub total_len: u64,
    pub crc32c: u32,
    pub state_checksum: u64,
    pub primary_id: String,
}

pub fn encode_snapshot_start(s: &SnapshotStart) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(PROTOCOL_VERSION);
    e.u64(s.epoch);
    e.u64(s.base_index);
    e.u64(s.base_lsn);
    e.u64(s.base_log_epoch);
    e.u64(s.total_len);
    e.u32(s.crc32c);
    e.u64(s.state_checksum);
    e.str(&s.primary_id);
    b
}

pub fn decode_snapshot_start(body: &[u8]) -> Result<SnapshotStart, String> {
    let mut d = Dec::new(body);
    let ver = d.u16()?;
    if ver != PROTOCOL_VERSION {
        return Err(format!("unsupported HA protocol version {ver}"));
    }
    let s = SnapshotStart {
        epoch: d.u64()?,
        base_index: d.u64()?,
        base_lsn: d.u64()?,
        base_log_epoch: d.u64()?,
        total_len: d.u64()?,
        crc32c: d.u32()?,
        state_checksum: d.u64()?,
        primary_id: d.str()?,
    };
    d.finish()?;
    Ok(s)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotChunk {
    pub offset: u64,
    pub crc32c: u32,
    pub data: Vec<u8>,
}

pub fn encode_snapshot_chunk(c: &SnapshotChunk) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u64(c.offset);
    e.u32(c.crc32c);
    e.bytes(&c.data);
    b
}

pub fn decode_snapshot_chunk(body: &[u8]) -> Result<SnapshotChunk, String> {
    let mut d = Dec::new(body);
    let c = SnapshotChunk {
        offset: d.u64()?,
        crc32c: d.u32()?,
        data: d.bytes()?,
    };
    d.finish()?;
    Ok(c)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotEnd {
    pub base_index: u64,
    pub total_len: u64,
    pub crc32c: u32,
}

pub fn encode_snapshot_end(e: &SnapshotEnd) -> Vec<u8> {
    let mut b = Vec::new();
    let mut enc = Enc(&mut b);
    enc.u64(e.base_index);
    enc.u64(e.total_len);
    enc.u32(e.crc32c);
    b
}

pub fn decode_snapshot_end(body: &[u8]) -> Result<SnapshotEnd, String> {
    let mut d = Dec::new(body);
    let e = SnapshotEnd {
        base_index: d.u64()?,
        total_len: d.u64()?,
        crc32c: d.u32()?,
    };
    d.finish()?;
    Ok(e)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconfigRequest {
    pub token: String,
    pub op: u8,
    pub id: String,
    pub addr: String,
    pub voter: bool,
}

pub fn encode_reconfig(req: &ReconfigRequest) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(PROTOCOL_VERSION);
    e.str(&req.token);
    e.u8(req.op);
    e.str(&req.id);
    e.str(&req.addr);
    e.u8(if req.voter { 1 } else { 0 });
    b
}

pub fn decode_reconfig(body: &[u8]) -> Result<ReconfigRequest, String> {
    let mut d = Dec::new(body);
    let ver = d.u16()?;
    if ver != PROTOCOL_VERSION {
        return Err(format!("unsupported HA protocol version {ver}"));
    }
    let req = ReconfigRequest {
        token: d.str()?,
        op: d.u8()?,
        id: d.str()?,
        addr: d.str()?,
        voter: d.u8()? != 0,
    };
    d.finish()?;
    Ok(req)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipFrame {
    pub token: String,
    pub version: u64,
    pub primary_id: String,
    pub members: Vec<HaMember>,
}

pub fn encode_membership_frame(req: &MembershipFrame) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(PROTOCOL_VERSION);
    e.str(&req.token);
    e.u64(req.version);
    e.str(&req.primary_id);
    encode_members(&mut e, &req.members);
    b
}

pub fn decode_membership_frame(body: &[u8]) -> Result<MembershipFrame, String> {
    let mut d = Dec::new(body);
    let ver = d.u16()?;
    if ver != PROTOCOL_VERSION {
        return Err(format!("unsupported HA protocol version {ver}"));
    }
    let req = MembershipFrame {
        token: d.str()?,
        version: d.u64()?,
        primary_id: d.str()?,
        members: decode_members(&mut d)?,
    };
    d.finish()?;
    Ok(req)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipReply {
    pub accepted: bool,
    pub version: u64,
    pub reason: String,
}

pub fn encode_membership_reply(r: &MembershipReply) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u8(if r.accepted { 1 } else { 0 });
    e.u64(r.version);
    e.str(&r.reason);
    b
}

pub fn decode_membership_reply(body: &[u8]) -> Result<MembershipReply, String> {
    let mut d = Dec::new(body);
    let r = MembershipReply {
        accepted: d.u8()? != 0,
        version: d.u64()?,
        reason: d.str()?,
    };
    d.finish()?;
    Ok(r)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferRequest {
    pub token: String,
    pub leader_id: String,
}

pub fn encode_transfer(req: &TransferRequest) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u16(PROTOCOL_VERSION);
    e.str(&req.token);
    e.str(&req.leader_id);
    b
}

pub fn decode_transfer(body: &[u8]) -> Result<TransferRequest, String> {
    let mut d = Dec::new(body);
    let ver = d.u16()?;
    if ver != PROTOCOL_VERSION {
        return Err(format!("unsupported HA protocol version {ver}"));
    }
    let r = TransferRequest {
        token: d.str()?,
        leader_id: d.str()?,
    };
    d.finish()?;
    Ok(r)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferReply {
    pub accepted: bool,
    pub message: String,
}

pub fn encode_transfer_reply(r: &TransferReply) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u8(if r.accepted { 1 } else { 0 });
    e.str(&r.message);
    b
}

pub fn decode_transfer_reply(body: &[u8]) -> Result<TransferReply, String> {
    let mut d = Dec::new(body);
    let r = TransferReply {
        accepted: d.u8()? != 0,
        message: d.str()?,
    };
    d.finish()?;
    Ok(r)
}

pub fn connect_with_timeout(addr: &str, timeout: Duration) -> io::Result<std::net::TcpStream> {
    use std::net::ToSocketAddrs;
    let mut last_err = io::Error::new(io::ErrorKind::Other, "no address resolved");
    for sockaddr in addr.to_socket_addrs()? {
        match std::net::TcpStream::connect_timeout(&sockaddr, timeout) {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            Err(err) => last_err = err,
        }
    }
    Err(last_err)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuxStart {
    pub total_len: u64,
    pub crc32c: u32,
}

pub fn encode_aux_start(s: &AuxStart) -> Vec<u8> {
    let mut b = Vec::new();
    let mut e = Enc(&mut b);
    e.u64(s.total_len);
    e.u32(s.crc32c);
    b
}

pub fn decode_aux_start(body: &[u8]) -> Result<AuxStart, String> {
    let mut d = Dec::new(body);
    let total_len = d.u64()?;
    let crc32c = d.u32()?;
    d.finish()?;
    Ok(AuxStart { total_len, crc32c })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuxEnd {
    pub total_len: u64,
    pub crc32c: u32,
}

pub fn encode_aux_end(e: &AuxEnd) -> Vec<u8> {
    let mut b = Vec::new();
    let mut enc = Enc(&mut b);
    enc.u64(e.total_len);
    enc.u32(e.crc32c);
    b
}

pub fn decode_aux_end(body: &[u8]) -> Result<AuxEnd, String> {
    let mut d = Dec::new(body);
    let total_len = d.u64()?;
    let crc32c = d.u32()?;
    d.finish()?;
    Ok(AuxEnd { total_len, crc32c })
}
