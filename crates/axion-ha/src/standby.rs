//! Read-only standby: applies replicated WAL frames exactly to its local
//! `LsmStore` under the engine mutex, persists applied/pending HA metadata for
//! crash-safe resume, answers promotion votes/status, and discovers the current
//! primary when a preferred address is stale.

use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axion_hal::{crc32c, Crc32c, Environment};
use axion_schema::TableEngine;
use axion_storage::StorageEngine;

use crate::proto::*;
use crate::state::*;
use crate::tls::{HaStream, HaTls};
use crate::{constant_time_eq, HaConfig, HaError, HaRole};

struct StandbyCore {
    state: NodeState,
    last_error: String,
}

pub(crate) struct StandbyShared {
    node_id: String,
    token: String,
    state_dir: PathBuf,
    io_timeout: Duration,
    tls: Option<HaTls>,
    core: Mutex<StandbyCore>,
}

impl StandbyShared {
    fn lock(&self) -> MutexGuard<'_, StandbyCore> {
        self.core.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn check_auth(&self, token: &str) -> Result<(), RemoteError> {
        if constant_time_eq(token.as_bytes(), self.token.as_bytes()) {
            Ok(())
        } else {
            Err(RemoteError {
                code: ERR_UNAUTHORIZED,
                message: "invalid HA token".to_string(),
            })
        }
    }

    fn status(&self) -> NodeStatus {
        let core = self.lock();
        NodeStatus {
            node_id: self.node_id.clone(),
            role: core.state.role,
            epoch: core.state.epoch,
            fenced: false,
            fenced_reason: String::new(),
            force_single: core.state.force_single,
            base_index: core.state.base_index,
            base_lsn: core.state.base_lsn,
            last_index: core.state.last_index,
            last_log_epoch: core.state.last_log_epoch,
            local_lsn: core.state.local_lsn,
            last_error: core.last_error.clone(),
            log_entries: 0,
            log_bytes: 0,
            compactions: core.state.compactions,
            snapshot_index: core.state.snapshot.map(|s| s.index).unwrap_or(0),
            snapshot_lsn: core.state.snapshot.map(|s| s.lsn).unwrap_or(0),
        }
    }

    fn vote(&self, req: &VoteRequest) -> VoteReply {
        let mut core = self.lock();
        let mut persist = false;
        let mut grant = false;
        let mut reason = String::new();
        if req.candidate_id == self.node_id {
            reason = "cannot vote for self".to_string();
        } else if req.target_epoch < core.state.epoch {
            reason = format!(
                "stale epoch {} < current {}",
                req.target_epoch, core.state.epoch
            );
        } else {
            if req.target_epoch > core.state.epoch {
                core.state.epoch = req.target_epoch;
                core.state.voted_for.clear();
                persist = true;
            }
            let voted_other = !core.state.voted_for.is_empty()
                && core.state.voted_for != req.candidate_id;
            let local_log = (core.state.last_index, core.state.last_log_epoch);
            let candidate_log = (req.last_index, req.last_log_epoch);
            if voted_other {
                reason = format!(
                    "already voted for {} in epoch {}",
                    core.state.voted_for, core.state.epoch
                );
            } else if candidate_log < local_log {
                reason = format!(
                    "candidate log {:?} behind local {:?}",
                    candidate_log, local_log
                );
            } else {
                grant = true;
                if core.state.voted_for != req.candidate_id {
                    core.state.voted_for = req.candidate_id.clone();
                    persist = true;
                }
            }
        }
        if persist {
            if let Err(err) = save_state(&self.state_dir, &core.state) {
                eprintln!("axion-ha standby: failed to persist vote state: {err}");
                grant = false;
                reason = format!("failed to persist vote state: {err}");
            }
        }
        VoteReply {
            granted: grant,
            epoch: core.state.epoch,
            last_index: core.state.last_index,
            last_log_epoch: core.state.last_log_epoch,
            local_lsn: core.state.local_lsn,
            voter_id: self.node_id.clone(),
            reason,
        }
    }

    fn adopt_primary_epoch(&self, epoch: u64, primary_id: &str) -> Result<(), HaError> {
        if epoch == 0 {
            return Err(HaError::Protocol("primary reported epoch 0".to_string()));
        }
        if primary_id.is_empty() {
            return Err(HaError::Protocol("primary reported empty id".to_string()));
        }
        let mut core = self.lock();
        if epoch < core.state.epoch {
            return Err(HaError::Protocol(format!(
                "primary reported stale epoch {epoch} < local {}",
                core.state.epoch
            )));
        }
        let mut changed = false;
        if epoch > core.state.epoch {
            core.state.epoch = epoch;
            core.state.voted_for.clear();
            changed = true;
        }
        if !core.state.voted_for.is_empty() && core.state.voted_for != primary_id {
            return Err(HaError::Protocol(format!(
                "competing primary {} in epoch {epoch}; already voted for {}",
                primary_id, core.state.voted_for
            )));
        }
        if core.state.voted_for != primary_id {
            core.state.voted_for = primary_id.to_string();
            changed = true;
        }
        if changed {
            save_state(&self.state_dir, &core.state)?;
        }
        Ok(())
    }

    fn set_error(&self, msg: String) {
        let mut core = self.lock();
        core.last_error = msg;
    }
}

fn send_error(stream: &mut HaStream, code: u16, msg: &str) {
    let _ = write_frame(stream, MSG_ERROR, &encode_error(code, msg));
}

fn handle_connection(shared: Arc<StandbyShared>, stream: TcpStream, shutdown: Arc<AtomicBool>) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(shared.io_timeout));
    let _ = stream.set_write_timeout(Some(shared.io_timeout));
    let mut stream = match &shared.tls {
        Some(tls) => match tls.accept(stream) {
            Ok(s) => s,
            Err(_) => return,
        },
        None => crate::tls::plain_stream(stream),
    };
    let (tag, body) = match read_frame(&mut stream) {
        Ok(v) => v,
        Err(_) => return,
    };
    if shutdown.load(Ordering::SeqCst) {
        return;
    }
    match tag {
        MSG_VOTE => {
            let req = match decode_vote(&body) {
                Ok(r) => r,
                Err(msg) => {
                    send_error(&mut stream, ERR_BAD_REQUEST, &msg);
                    return;
                }
            };
            if let Err(err) = shared.check_auth(&req.token) {
                send_error(&mut stream, err.code, &err.message);
                return;
            }
            let reply = shared.vote(&req);
            let _ = write_frame(&mut stream, MSG_VOTE_OK, &encode_vote_reply(&reply));
        }
        MSG_STATUS => {
            let mut dec = Dec::new(&body);
            let token = match dec.str() {
                Ok(t) => t,
                Err(msg) => {
                    send_error(&mut stream, ERR_BAD_REQUEST, &msg);
                    return;
                }
            };
            if let Err(err) = shared.check_auth(&token) {
                send_error(&mut stream, err.code, &err.message);
                return;
            }
            let status = shared.status();
            let _ = write_frame(&mut stream, MSG_STATUS_OK, &encode_status_reply(&status));
        }
        MSG_JOIN => {
            let req = match decode_join(&body) {
                Ok(r) => r,
                Err(msg) => {
                    send_error(&mut stream, ERR_BAD_REQUEST, &msg);
                    return;
                }
            };
            if let Err(err) = shared.check_auth(&req.token) {
                send_error(&mut stream, err.code, &err.message);
                return;
            }
            let status = shared.status();
            send_error(
                &mut stream,
                ERR_NOT_PRIMARY,
                &format!(
                    "node {} is a standby at epoch {}; not accepting replication joins",
                    status.node_id, status.epoch
                ),
            );
        }
        _ => send_error(&mut stream, ERR_BAD_REQUEST, "unknown HA message type"),
    }
}

enum JoinAttempt {
    Joined(HaStream, u64),
    Error(String),
}

fn receive_snapshot<E>(
    engine: &Arc<Mutex<TableEngine<E>>>,
    shared: &Arc<StandbyShared>,
    mut stream: HaStream,
    start: &SnapshotStart,
) -> Result<(), String>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    if start.total_len > MAX_SNAPSHOT_BYTES {
        return Err(format!(
            "snapshot length {} exceeds limit {MAX_SNAPSHOT_BYTES}",
            start.total_len
        ));
    }
    shared
        .adopt_primary_epoch(start.epoch, &start.primary_id)
        .map_err(|e| e.to_string())?;
    let total = start.total_len as usize;
    let mut payload = Vec::with_capacity(total);
    let mut expected_offset = 0u64;
    let mut hasher = Crc32c::new();
    loop {
        let (tag, body) = read_frame(&mut stream)
            .map_err(|e| format!("read snapshot chunk: {e}"))?;
        match tag {
            MSG_SNAPSHOT_CHUNK => {
                let chunk = decode_snapshot_chunk(&body)
                    .map_err(|e| format!("decode snapshot chunk: {e}"))?;
                if chunk.offset != expected_offset {
                    return Err(format!(
                        "snapshot chunk offset {} != expected {}",
                        chunk.offset, expected_offset
                    ));
                }
                if crc32c(&chunk.data) != chunk.crc32c {
                    return Err("snapshot chunk CRC mismatch".to_string());
                }
                let next = expected_offset
                    .checked_add(chunk.data.len() as u64)
                    .ok_or_else(|| "snapshot offset overflow".to_string())?;
                if next > start.total_len {
                    return Err("snapshot chunk exceeds advertised length".to_string());
                }
                hasher.update(&chunk.data);
                payload.extend_from_slice(&chunk.data);
                expected_offset = next;
            }
            MSG_SNAPSHOT_END => {
                let end = decode_snapshot_end(&body)
                    .map_err(|e| format!("decode snapshot end: {e}"))?;
                if end.base_index != start.base_index
                    || end.total_len != start.total_len
                    || end.crc32c != start.crc32c
                {
                    return Err("snapshot end metadata mismatch".to_string());
                }
                if payload.len() as u64 != start.total_len {
                    return Err(format!(
                        "snapshot length {} != advertised {}",
                        payload.len(),
                        start.total_len
                    ));
                }
                if hasher.finalize() != start.crc32c || crc32c(&payload) != start.crc32c {
                    return Err("snapshot payload CRC mismatch".to_string());
                }
                break;
            }
            MSG_ERROR => {
                let (code, msg) = decode_error(&body)
                    .map_err(|e| format!("primary error frame decode: {e}"))?;
                return Err(format!("primary error {code}: {msg}"));
            }
            other => return Err(format!("unexpected snapshot frame tag {other:#x}")),
        }
    }
    axion_storage::decode_snapshot_bytes(&payload, Some(start.base_lsn))
        .map_err(|e| format!("snapshot payload invalid for LSN {}: {e}", start.base_lsn))?;
    let meta = SnapshotMeta {
        index: start.base_index,
        lsn: start.base_lsn,
        log_epoch: start.base_log_epoch,
        bytes: start.total_len,
        crc32c: start.crc32c,
        state_checksum: start.state_checksum,
    };
    write_snapshot_file(&shared.state_dir, &meta, &payload)
        .map_err(|e| format!("persist HA snapshot: {e}"))?;
    {
        let mut guard = engine
            .lock()
            .map_err(|_| "engine mutex poisoned".to_string())?;
        guard
            .install_snapshot_owned(start.base_lsn, &payload)
            .map_err(|e| format!("install LSM snapshot: {e}"))?;
        let lsn = guard.store().latest_lsn();
        if lsn != start.base_lsn {
            return Err(format!(
                "installed snapshot LSN {lsn} != advertised {}",
                start.base_lsn
            ));
        }
        let checksum = guard
            .store()
            .committed_state_checksum()
            .map_err(|e| format!("post-snapshot checksum: {e}"))?;
        if checksum != start.state_checksum {
            return Err(format!(
                "installed snapshot checksum {checksum:#x} != advertised {:#x}",
                start.state_checksum
            ));
        }
    }
    let mut core = shared.lock();
    if core.state.epoch > start.epoch {
        return Err(format!(
            "standby epoch {} advanced past snapshot epoch {}",
            core.state.epoch, start.epoch
        ));
    }
    core.state.base_index = start.base_index;
    core.state.base_lsn = start.base_lsn;
    core.state.base_log_epoch = start.base_log_epoch;
    core.state.last_index = start.base_index;
    core.state.last_log_epoch = start.base_log_epoch;
    core.state.local_lsn = start.base_lsn;
    core.state.pending = None;
    core.state.snapshot = Some(meta);
    save_state(&shared.state_dir, &core.state).map_err(|e| e.to_string())?;
    core.last_error.clear();
    Ok(())
}

fn try_join_addr<E>(
    engine: &Arc<Mutex<TableEngine<E>>>,
    shared: &Arc<StandbyShared>,
    cfg: &HaConfig,
    addr: &str,
    token: &str,
) -> JoinAttempt
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    let mut stream = match crate::connect_stream(addr, cfg.io_timeout, shared.tls.as_ref()) {
        Ok(s) => s,
        Err(err) => return JoinAttempt::Error(format!("connect {addr}: {err}")),
    };
    let _ = stream.set_read_timeout(Some(cfg.io_timeout));
    let _ = stream.set_write_timeout(Some(cfg.io_timeout));
    let req = {
        let core = shared.lock();
        JoinRequest {
            token: token.to_string(),
            node_id: cfg.node_id.clone(),
            epoch: core.state.epoch,
            last_index: core.state.last_index,
            local_lsn: core.state.local_lsn,
            last_log_epoch: core.state.last_log_epoch,
        }
    };
    let join_body = encode_join(&req);
    if let Err(err) = write_frame(&mut stream, MSG_JOIN, &join_body) {
        return JoinAttempt::Error(format!("send join {addr}: {err}"));
    }
    let (tag, reply_body) = match read_frame(&mut stream) {
        Ok(v) => v,
        Err(err) => return JoinAttempt::Error(format!("read join {addr}: {err}")),
    };
    match tag {
        MSG_HELLO_OK => {
            let reply = match decode_join_reply(&reply_body) {
                Ok(r) => r,
                Err(msg) => return JoinAttempt::Error(format!("decode hello: {msg}")),
            };
            if reply.epoch < req.epoch {
                return JoinAttempt::Error(format!(
                    "primary {} reported stale epoch {} < local {}",
                    addr, reply.epoch, req.epoch
                ));
            }
            if let Err(err) = shared.adopt_primary_epoch(reply.epoch, &reply.primary_id) {
                return JoinAttempt::Error(err.to_string());
            }
            {
                let mut core = shared.lock();
                if core.state.local_lsn != reply.baseline_lsn {
                    return JoinAttempt::Error(format!(
                        "resnapshot required: standby lsn {} != primary baseline lsn {}",
                        core.state.local_lsn, reply.baseline_lsn
                    ));
                }
                if core.state.last_index == reply.baseline_index {
                    // exact resume
                } else if core.state.last_index == 0 && reply.baseline_index > 0 {
                    core.state.last_index = reply.baseline_index;
                    core.state.last_log_epoch = reply.baseline_log_epoch;
                    if let Err(err) = save_state(&shared.state_dir, &core.state) {
                        return JoinAttempt::Error(format!("persist baseline: {err}"));
                    }
                } else {
                    return JoinAttempt::Error(format!(
                        "resnapshot required: standby index {} cannot resume from primary baseline index {}",
                        core.state.last_index, reply.baseline_index
                    ));
                }
                core.last_error.clear();
            }
            JoinAttempt::Joined(stream, reply.epoch)
        }
        MSG_SNAPSHOT_START => {
            let start = match decode_snapshot_start(&reply_body) {
                Ok(s) => s,
                Err(msg) => return JoinAttempt::Error(format!("decode snapshot start: {msg}")),
            };
            match receive_snapshot(engine, shared, stream, &start) {
                Ok(()) => JoinAttempt::Error(format!(
                    "snapshot applied at index {} lsn {}; rejoining primary",
                    start.base_index, start.base_lsn
                )),
                Err(err) => JoinAttempt::Error(format!(
                    "snapshot bootstrap failed: {err}"
                )),
            }
        }
        MSG_ERROR => match decode_error(&reply_body) {
            Ok((code, msg)) => JoinAttempt::Error(format!("primary error {code}: {msg}")),
            Err(err) => JoinAttempt::Error(format!("decode primary error: {err}")),
        },
        other => JoinAttempt::Error(format!("unexpected join reply tag {other:#x}")),
    }
}

fn discover_primary(shared: &Arc<StandbyShared>, cfg: &HaConfig, token: &str) -> Option<String> {
    let timeout = cfg.io_timeout.min(Duration::from_millis(300));
    let mut best: Option<(u64, String, String)> = None;
    for peer in cfg.peers.iter().filter(|p| p.id != cfg.node_id) {
        if let Ok(status) =
            crate::query_status_tls(&peer.addr, token, timeout, shared.tls.as_ref())
        {
            if status.role == ROLE_PRIMARY && !status.fenced {
                let candidate = (status.epoch, peer.id.clone(), peer.addr.clone());
                if best
                    .as_ref()
                    .map(|(epoch, id, _)| {
                        candidate.0 > *epoch || (candidate.0 == *epoch && candidate.1 > *id)
                    })
                    .unwrap_or(true)
                {
                    best = Some(candidate);
                }
            }
        }
    }
    let _ = shared;
    best.map(|(_, _, addr)| addr)
}

fn connect_primary<E>(
    engine: &Arc<Mutex<TableEngine<E>>>,
    shared: &Arc<StandbyShared>,
    cfg: &HaConfig,
    token: &str,
) -> Result<(HaStream, u64), String>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    let mut tried = Vec::new();
    if let Some(preferred) = &cfg.primary_addr {
        tried.push(preferred.clone());
        match try_join_addr(engine, shared, cfg, preferred, token) {
            JoinAttempt::Joined(stream, epoch) => return Ok((stream, epoch)),
            JoinAttempt::Error(err) => shared.set_error(err),
        }
    }
    if let Some(addr) = discover_primary(shared, cfg, token) {
        if !tried.contains(&addr) {
            match try_join_addr(engine, shared, cfg, &addr, token) {
                JoinAttempt::Joined(stream, epoch) => return Ok((stream, epoch)),
                JoinAttempt::Error(err) => shared.set_error(err),
            }
        }
    }
    if tried.is_empty() {
        for peer in cfg.peers.iter().filter(|p| p.id != cfg.node_id) {
            match try_join_addr(engine, shared, cfg, &peer.addr, token) {
                JoinAttempt::Joined(stream, epoch) => return Ok((stream, epoch)),
                JoinAttempt::Error(err) => shared.set_error(err),
            }
        }
    }
    Err(shared.lock().last_error.clone())
}

fn apply_entry<E: Environment + Send + 'static>(
    engine: &Arc<Mutex<TableEngine<E>>>,
    shared: &Arc<StandbyShared>,
    frame: &EntryFrame,
    session_epoch: u64,
    shutdown: &AtomicBool,
) -> Result<(), HaError> {
    let mut core = shared.lock();
    if shutdown.load(Ordering::SeqCst) {
        return Ok(());
    }
    if core.state.epoch > session_epoch {
        return Err(HaError::Protocol(format!(
            "standby advanced to epoch {}; dropping old primary session epoch {session_epoch}",
            core.state.epoch
        )));
    }
    if frame.index <= core.state.last_index {
        return Ok(());
    }
    if frame.index != core.state.last_index.saturating_add(1) {
        return Err(HaError::Protocol(format!(
            "entry gap: expected index {}, got {}",
            core.state.last_index.saturating_add(1),
            frame.index
        )));
    }
    if frame.primary_lsn != core.state.local_lsn.saturating_add(1) {
        return Err(HaError::Protocol(format!(
            "resnapshot required: expected LSN {}, entry has {}",
            core.state.local_lsn.saturating_add(1),
            frame.primary_lsn
        )));
    }
    let pending = PendingApply {
        index: frame.index,
        epoch: frame.epoch,
        lsn: frame.primary_lsn,
        log_epoch: frame.epoch,
    };
    core.state.pending = Some(pending.clone());
    save_state(&shared.state_dir, &core.state)?;
    let mut guard = engine
        .lock()
        .map_err(|_| HaError::Io("engine mutex poisoned".to_string()))?;
    let before = guard.store().latest_lsn();
    if before.saturating_add(1) != frame.primary_lsn {
        drop(guard);
        core.state.pending = None;
        let _ = save_state(&shared.state_dir, &core.state);
        return Err(HaError::Protocol(format!(
            "local LSM LSN {before} does not precede entry LSN {}",
            frame.primary_lsn
        )));
    }
    let applied = match guard.store_mut().apply_replicated_wal_frame(&frame.payload) {
        Ok(lsn) => lsn,
        Err(err) => {
            drop(guard);
            core.state.pending = None;
            let _ = save_state(&shared.state_dir, &core.state);
            return Err(HaError::Io(format!("apply replicated WAL frame: {err}")));
        }
    };
    if applied != frame.primary_lsn {
        drop(guard);
        core.state.pending = None;
        let _ = save_state(&shared.state_dir, &core.state);
        return Err(HaError::Protocol(format!(
            "applied local LSN {applied} != primary LSN {}",
            frame.primary_lsn
        )));
    }
    if let Err(err) = guard.store_mut().flush() {
        drop(guard);
        core.state.pending = None;
        let _ = save_state(&shared.state_dir, &core.state);
        return Err(HaError::Io(format!("flush replicated WAL: {err}")));
    }
    drop(guard);
    core.state.last_index = pending.index;
    core.state.last_log_epoch = pending.log_epoch;
    core.state.local_lsn = pending.lsn;
    core.state.pending = None;
    if let Err(err) = save_state(&shared.state_dir, &core.state) {
        return Err(err);
    }
    core.last_error.clear();
    Ok(())
}

fn run_session<E: Environment + Send + 'static>(
    engine: &Arc<Mutex<TableEngine<E>>>,
    shared: &Arc<StandbyShared>,
    shutdown: &Arc<AtomicBool>,
    cfg: &HaConfig,
    mut stream: HaStream,
    session_epoch: u64,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
    let _ = stream.set_write_timeout(Some(cfg.io_timeout));
    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        if shared.lock().state.epoch > session_epoch {
            break;
        }
        match read_frame(&mut stream) {
            Ok((MSG_ENTRY, body)) => {
                let frame = match decode_entry(&body) {
                    Ok(f) => f,
                    Err(msg) => {
                        shared.set_error(format!("bad entry frame: {msg}"));
                        break;
                    }
                };
                if let Err(err) = apply_entry(engine, shared, &frame, session_epoch, shutdown) {
                    shared.set_error(err.to_string());
                    break;
                }
                let (state_epoch, last_index, local_lsn) = {
                    let core = shared.lock();
                    (
                        core.state.epoch,
                        core.state.last_index,
                        core.state.local_lsn,
                    )
                };
                if state_epoch > session_epoch {
                    break;
                }
                let ack = AckFrame {
                    epoch: session_epoch,
                    last_index,
                    local_lsn,
                };
                if write_frame(&mut stream, MSG_ACK, &encode_ack(&ack)).is_err() {
                    break;
                }
            }
            Ok((MSG_ERROR, body)) => {
                let msg = decode_error(&body)
                    .map(|(code, msg)| format!("primary error {code}: {msg}"))
                    .unwrap_or_else(|e| format!("primary error frame: {e}"));
                shared.set_error(msg);
                break;
            }
            Ok((other, _)) => {
                shared.set_error(format!("unexpected primary message tag {other:#x}"));
                break;
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(err) => {
                shared.set_error(format!("replication read error: {err}"));
                break;
            }
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
}

fn sleep_shutdown(shutdown: &AtomicBool, duration: Duration) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        thread::sleep(Duration::from_millis(20).min(remaining));
    }
}

fn replication_loop<E: Environment + Send + 'static>(
    engine: Arc<Mutex<TableEngine<E>>>,
    shared: Arc<StandbyShared>,
    cfg: HaConfig,
    token: String,
    shutdown: Arc<AtomicBool>,
) where
    E::File: Send,
{
    let mut backoff = cfg.reconnect_delay.max(Duration::from_millis(20));
    let max_backoff = Duration::from_secs(2).max(backoff);
    while !shutdown.load(Ordering::SeqCst) {
        match connect_primary(&engine, &shared, &cfg, &token) {
            Ok((stream, session_epoch)) => {
                backoff = cfg.reconnect_delay.max(Duration::from_millis(20));
                run_session(&engine, &shared, &shutdown, &cfg, stream, session_epoch);
            }
            Err(err) => {
                if !err.is_empty() {
                    shared.set_error(err);
                }
            }
        }
        sleep_shutdown(&shutdown, backoff);
        backoff = (backoff * 2).min(max_backoff);
    }
}

pub struct HaStandby {
    shared: Arc<StandbyShared>,
    shutdown: Arc<AtomicBool>,
    local_addr: SocketAddr,
    threads: Vec<JoinHandle<()>>,
}

impl HaStandby {
    pub fn start<E>(engine: Arc<Mutex<TableEngine<E>>>, cfg: HaConfig) -> Result<Self, HaError>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        crate::validate_quorum(&cfg)?;
        let tls = cfg.tls_settings().build()?;
        if !matches!(cfg.role, HaRole::Standby) {
            return Err(HaError::InvalidArgument(
                "HaStandby requires standby role".to_string(),
            ));
        }
        let token = cfg.token.clone().unwrap_or_default();
        std::fs::create_dir_all(&cfg.state_dir)
            .map_err(|e| HaError::Io(format!("create state dir: {e}")))?;
        let store_lsn = {
            let guard = engine
                .lock()
                .map_err(|_| HaError::Io("engine mutex poisoned".to_string()))?;
            guard.store().latest_lsn()
        };
        let mut state = match load_state(&cfg.state_dir)? {
            Some(mut s) => {
                if s.node_id.is_empty() {
                    s.node_id = cfg.node_id.clone();
                }
                if s.node_id != cfg.node_id {
                    return Err(HaError::Corrupt(format!(
                        "HA state belongs to node {} but config is {}",
                        s.node_id, cfg.node_id
                    )));
                }
                if s.role == ROLE_PRIMARY {
                    return Err(HaError::InvalidArgument(
                        "data directory is a primary; restore a fresh backup or use a new standby data directory"
                            .to_string(),
                    ));
                }
                s
            }
            None => NodeState::new(cfg.node_id.clone(), ROLE_STANDBY, 1, store_lsn),
        };
        state.role = ROLE_STANDBY;
        if state.epoch == 0 {
            state.epoch = 1;
        }
        if let Some(p) = state.pending.clone() {
            if store_lsn == p.lsn {
                state.last_index = p.index;
                state.last_log_epoch = p.log_epoch;
                state.local_lsn = p.lsn;
                state.pending = None;
            } else if store_lsn.saturating_add(1) == p.lsn {
                state.pending = None;
            } else {
                return Err(HaError::Corrupt(format!(
                    "pending apply state (lsn {}) incompatible with engine LSN {store_lsn}",
                    p.lsn
                )));
            }
        }
        if state.local_lsn != store_lsn {
            // Crash after engine snapshot install but before HA state was persisted:
            // reconcile against the durable snapshot file when it matches the engine.
            let reconciled = match read_snapshot_file(&cfg.state_dir)? {
                Some((meta, payload))
                    if meta.lsn == store_lsn && meta.index >= state.base_index =>
                {
                    axion_storage::decode_snapshot_bytes(&payload, Some(meta.lsn))
                        .map_err(|e| HaError::Corrupt(format!("snapshot payload invalid: {e}")))?;
                    let checksum = {
                        let guard = engine
                            .lock()
                            .map_err(|_| HaError::Io("engine mutex poisoned".to_string()))?;
                        guard
                            .store()
                            .committed_state_checksum()
                            .map_err(|e| HaError::Io(format!("snapshot checksum: {e}")))?
                    };
                    if checksum != meta.state_checksum {
                        return Err(HaError::Corrupt(format!(
                            "snapshot checksum {checksum:#x} does not match engine state checksum {:#x}",
                            meta.state_checksum
                        )));
                    }
                    state.base_index = meta.index;
                    state.base_lsn = meta.lsn;
                    state.base_log_epoch = meta.log_epoch;
                    state.last_index = meta.index;
                    state.last_log_epoch = meta.log_epoch;
                    state.local_lsn = meta.lsn;
                    state.snapshot = Some(meta);
                    true
                }
                _ => false,
            };
            if !reconciled {
                return Err(HaError::Corrupt(format!(
                    "standby HA state LSN {} differs from engine LSN {store_lsn}; restore a fresh backup or snapshot from the primary",
                    state.local_lsn
                )));
            }
        }
        if let Some(snap) = &state.snapshot {
            let Some((meta, _)) = read_snapshot_file(&cfg.state_dir)? else {
                return Err(HaError::Corrupt(format!(
                    "standby HA state references snapshot at index {} but snapshot file is missing",
                    snap.index
                )));
            };
            if meta != *snap
                || meta.index != state.base_index
                || meta.lsn != state.base_lsn
                || meta.log_epoch != state.base_log_epoch
            {
                return Err(HaError::Corrupt(format!(
                    "standby snapshot metadata mismatch for base index {} lsn {}",
                    state.base_index, state.base_lsn
                )));
            }
        }
        state.pending = None;
        save_state(&cfg.state_dir, &state)?;
        let shared = Arc::new(StandbyShared {
            node_id: cfg.node_id.clone(),
            token: token.clone(),
            state_dir: cfg.state_dir.clone(),
            io_timeout: cfg.io_timeout,
            tls,
            core: Mutex::new(StandbyCore {
                state,
                last_error: String::new(),
            }),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let listener = TcpListener::bind(&cfg.listen)
            .map_err(|e| HaError::Io(format!("bind HA listener {}: {e}", cfg.listen)))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| HaError::Io(format!("HA local_addr: {e}")))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| HaError::Io(format!("HA listener nonblocking: {e}")))?;
        let accept_shared = Arc::clone(&shared);
        let accept_shutdown = Arc::clone(&shutdown);
        let accept_handle = thread::spawn(move || {
            let listener = listener;
            loop {
                if accept_shutdown.load(Ordering::SeqCst) {
                    break;
                }
                match listener.accept() {
                    Ok((stream, _)) => {
                        if accept_shutdown.load(Ordering::SeqCst) {
                            let _ = stream.shutdown(Shutdown::Both);
                            break;
                        }
                        let conn_shared = Arc::clone(&accept_shared);
                        let conn_shutdown = Arc::clone(&accept_shutdown);
                        thread::spawn(move || {
                            handle_connection(conn_shared, stream, conn_shutdown)
                        });
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(15));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => thread::sleep(Duration::from_millis(15)),
                }
            }
        });
        let repl_engine = Arc::clone(&engine);
        let repl_shared = Arc::clone(&shared);
        let repl_cfg = cfg.clone();
        let repl_shutdown = Arc::clone(&shutdown);
        let repl_handle = thread::spawn(move || {
            replication_loop(repl_engine, repl_shared, repl_cfg, token, repl_shutdown);
        });
        Ok(Self {
            shared,
            shutdown,
            local_addr,
            threads: vec![accept_handle, repl_handle],
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn status(&self) -> NodeStatus {
        self.shared.status()
    }

    pub fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        self.signal_shutdown();
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Drop for HaStandby {
    fn drop(&mut self) {
        self.stop();
    }
}
