//! Synchronous primary node: captures WAL frames, appends a durable HA log,
//! streams entries to standbys, and waits for quorum acknowledgements before
//! allowing SQL results to reach clients.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axion_hal::{crc32c, Environment};
use axion_schema::TableEngine;
use axion_storage::{StorageEngine, WalFrame};

use crate::proto::*;
use crate::state::*;
use crate::tls::{HaStream, HaTls};
use crate::{constant_time_eq, HaConfig, HaError, HaRole, QuorumConfig};

struct ReplicaSession {
    conn_id: u64,
    epoch: u64,
    acked_index: u64,
    acked_lsn: u64,
    alive: bool,
    stop: Arc<AtomicBool>,
}

struct PrimaryInner {
    state: NodeState,
    entries: Vec<LogEntry>,
    sessions: BTreeMap<String, ReplicaSession>,
    next_conn_id: u64,
    fenced_reason: Option<String>,
    local_lsn: u64,
    last_error: String,
    lease_until: Option<Instant>,
    lease_epoch: u64,
    lease_persisted_ms: u64,
    lease_renewals: u64,
    transferring: Option<String>,
    membership_changing: bool,
}

pub(crate) trait SnapshotEngine: Send + Sync {
    fn compact(&self, shared: &PrimaryShared) -> Result<Option<SnapshotMeta>, HaError>;
}

struct EngineSnapshot<E: Environment> {
    engine: Arc<Mutex<TableEngine<E>>>,
}

impl<E> SnapshotEngine for EngineSnapshot<E>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    fn compact(&self, shared: &PrimaryShared) -> Result<Option<SnapshotMeta>, HaError> {
        compact_with_engine(shared, &self.engine)
    }
}

pub struct PrimaryShared {
    pub(crate) node_id: String,
    pub(crate) token: String,
    pub(crate) peers: Vec<crate::HaPeer>,
    sync_replicas: Option<usize>,
    pub(crate) quorum_timeout: Duration,
    pub(crate) io_timeout: Duration,
    pub(crate) state_dir: PathBuf,
    log_path: PathBuf,
    tls: Option<HaTls>,
    compact_after_entries: usize,
    compact_after_bytes: u64,
    auto_election: bool,
    heartbeat_interval: Duration,
    leader_lease: Duration,
    encryption: Option<crate::HaEncryption>,
    snapshot_engine: Arc<dyn SnapshotEngine>,
    aux_state: Mutex<Option<Arc<dyn crate::HaAuxState>>>,
    reconfig_lock: Mutex<()>,
    inner: Mutex<PrimaryInner>,
    cv: Condvar,
    shutdown: Arc<AtomicBool>,
}

fn is_non_lsn_payload(payload: &[u8]) -> Result<bool, HaError> {
    Ok(decode_membership_log_payload(payload)?.is_some()
        || crate::decode_aux_payload(payload)?.is_some())
}

impl PrimaryShared {
    fn lock(&self) -> MutexGuard<'_, PrimaryInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn save_locked(&self, inner: &PrimaryInner) -> Result<(), HaError> {
        save_state_with_encryption(&self.state_dir, &inner.state, self.encryption.as_ref())
    }

    fn members_locked(&self, inner: &PrimaryInner) -> Vec<crate::HaMember> {
        crate::effective_members(&self.peers, &inner.state)
    }

    fn active_members_locked(&self, inner: &PrimaryInner) -> Vec<crate::HaMember> {
        crate::active_members(&self.peers, &inner.state)
    }

    fn quorums_locked(
        &self,
        inner: &PrimaryInner,
    ) -> Result<(QuorumConfig, Option<QuorumConfig>), HaError> {
        crate::state_quorums(
            &self.peers,
            &inner.state,
            self.auto_election,
            self.sync_replicas,
        )
    }

    fn active_voter_sets(
        &self,
        inner: &PrimaryInner,
    ) -> Result<(BTreeSet<String>, Option<BTreeSet<String>>), HaError> {
        let _ = self.quorums_locked(inner)?;
        let old_members = self.members_locked(inner);
        let old_ids: BTreeSet<String> = old_members
            .iter()
            .filter(|m| m.voter)
            .map(|m| m.id.clone())
            .collect();
        let new_ids = inner.state.joint_membership.as_ref().map(|j| {
            j.new_members
                .iter()
                .filter(|m| m.voter)
                .map(|m| m.id.clone())
                .collect::<BTreeSet<String>>()
        });
        Ok((old_ids, new_ids))
    }

    fn acks_for(
        &self,
        inner: &PrimaryInner,
        voter_ids: &BTreeSet<String>,
        target_index: u64,
    ) -> usize {
        let mut count = usize::from(voter_ids.contains(&self.node_id));
        count += inner
            .sessions
            .iter()
            .filter(|(id, s)| {
                s.alive
                    && voter_ids.contains(id.as_str())
                    && s.epoch == inner.state.epoch
                    && s.acked_index >= target_index
            })
            .count();
        count
    }

    fn membership_locked(&self, inner: &PrimaryInner) -> crate::HaMembership {
        crate::HaMembership {
            version: inner.state.membership_version,
            members: self.members_locked(inner),
        }
    }

    fn lease_valid_locked(&self, inner: &PrimaryInner, now: Instant) -> bool {
        if !self.auto_election {
            return true;
        }
        inner.fenced_reason.is_none()
            && !inner.state.fenced_primary
            && inner.lease_epoch == inner.state.epoch
            && inner.lease_until.is_some_and(|until| now < until)
    }

    fn fence_primary_locked(&self, inner: &mut PrimaryInner, reason: &str) {
        if inner.fenced_reason.is_none() {
            inner.fenced_reason = Some(reason.to_string());
        }
        inner.last_error = reason.to_string();
        inner.state.fenced_primary = true;
        inner.state.lease_epoch = 0;
        inner.state.lease_expires_at_ms = 0;
        inner.lease_until = None;
        inner.lease_epoch = 0;
        if let Err(err) = self.save_locked(inner) {
            eprintln!("axion-ha primary: failed to persist fenced state: {err}");
        }
        for session in inner.sessions.values_mut() {
            session.alive = false;
            session.stop.store(true, Ordering::SeqCst);
        }
        self.cv.notify_all();
    }

    fn remove_session(&self, node_id: &str, conn_id: u64) {
        let mut inner = self.lock();
        if inner
            .sessions
            .get(node_id)
            .is_some_and(|s| s.conn_id == conn_id)
        {
            if let Some(session) = inner.sessions.remove(node_id) {
                session.stop.store(true, Ordering::SeqCst);
            }
            self.cv.notify_all();
        }
    }

    pub fn status(&self) -> NodeStatus {
        let inner = self.lock();
        let now = Instant::now();
        let lease_valid = self.lease_valid_locked(&inner, now);
        let lease_expires_in_ms = if self.auto_election {
            inner
                .lease_until
                .map(|u| {
                    u.saturating_duration_since(now)
                        .as_millis()
                        .min(u64::MAX as u128) as u64
                })
                .unwrap_or(0)
        } else {
            0
        };
        let last_index = inner.state.last_index;
        let local_lsn = inner.local_lsn;
        NodeStatus {
            node_id: self.node_id.clone(),
            role: inner.state.role,
            epoch: inner.state.epoch,
            fenced: inner.fenced_reason.is_some() || inner.state.fenced_primary,
            fenced_reason: inner.fenced_reason.clone().unwrap_or_else(|| {
                if inner.state.fenced_primary {
                    "fenced".to_string()
                } else {
                    String::new()
                }
            }),
            force_single: inner.state.force_single,
            base_index: inner.state.base_index,
            base_lsn: inner.state.base_lsn,
            last_index: inner.state.last_index,
            last_log_epoch: inner.state.last_log_epoch,
            local_lsn: inner.local_lsn,
            last_error: inner.last_error.clone(),
            log_entries: inner.entries.len() as u64,
            log_bytes: log_file_len(&self.log_path),
            compactions: inner.state.compactions,
            snapshot_index: inner.state.snapshot.map(|s| s.index).unwrap_or(0),
            snapshot_lsn: inner.state.snapshot.map(|s| s.lsn).unwrap_or(0),
            read_only: false,
            auto_election: self.auto_election,
            applied_index: last_index,
            applied_lsn: local_lsn,
            primary_last_index: last_index,
            primary_last_lsn: local_lsn,
            primary_contact_age_ms: Some(0),
            lag_entries: 0,
            lease_valid,
            lease_epoch: inner.lease_epoch,
            lease_expires_in_ms,
            elections_started: 0,
            failovers: 0,
            membership_version: inner.state.membership_version,
            members: self.members_locked(&inner),
            joint_membership: inner.state.joint_membership.clone(),
        }
    }

    pub fn check_fenced(&self) -> Result<(), HaError> {
        let inner = self.lock();
        if let Some(reason) = &inner.fenced_reason {
            return Err(HaError::Fenced(reason.clone()));
        }
        if inner.state.fenced_primary {
            return Err(HaError::Fenced("primary is fenced".to_string()));
        }
        Ok(())
    }

    /// Durably append the exact WAL frames to the HA log, stream them to standbys,
    /// and wait until the configured quorum has acknowledged the last frame.
    pub fn replicate_frames(&self, frames: &[WalFrame]) -> Result<(), HaError> {
        if frames.is_empty() {
            return Ok(());
        }
        let mut inner = self.lock();
        if let Some(reason) = &inner.fenced_reason {
            return Err(HaError::Fenced(reason.clone()));
        }
        if inner.state.fenced_primary {
            let reason = "primary is fenced".to_string();
            self.fence_primary_locked(&mut inner, &reason);
            return Err(HaError::Fenced(reason));
        }
        if let Some(target) = &inner.transferring {
            return Err(HaError::Rejected(format!(
                "primary is transferring leadership to {target}; retry on the new leader"
            )));
        }
        if inner.membership_changing {
            return Err(HaError::Rejected(
                "membership change is in progress; retry the write after it completes".to_string(),
            ));
        }
        if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
            let reason = "leader lease expired (quorum lost); refusing write".to_string();
            self.fence_primary_locked(&mut inner, &reason);
            return Err(HaError::Quorum(reason));
        }
        let mut expected_lsn = inner.local_lsn;
        for frame in frames {
            if frame.lsn != expected_lsn.saturating_add(1) {
                let reason = format!(
                    "WAL LSN discontinuity on primary: expected {}, got {} (fencing)",
                    expected_lsn.saturating_add(1),
                    frame.lsn
                );
                self.fence_primary_locked(&mut inner, &reason);
                return Err(HaError::Fenced(reason));
            }
            expected_lsn = frame.lsn;
        }
        let epoch = inner.state.epoch;
        let mut next_index = inner.state.last_index;
        let mut new_entries = Vec::with_capacity(frames.len());
        for frame in frames {
            next_index = next_index
                .checked_add(1)
                .ok_or_else(|| HaError::InvalidArgument("HA log index overflow".to_string()))?;
            new_entries.push(LogEntry {
                index: next_index,
                epoch,
                primary_lsn: frame.lsn,
                payload: frame.payload.clone(),
            });
        }
        if let Err(err) =
            append_log_with_encryption(&self.log_path, &new_entries, self.encryption.as_ref())
        {
            let reason = format!("failed to persist HA log: {err}");
            self.fence_primary_locked(&mut inner, &reason);
            return Err(HaError::Io(reason));
        }
        inner.entries.extend(new_entries);
        inner.state.last_index = next_index;
        inner.state.last_log_epoch = epoch;
        inner.state.local_lsn = frames.last().unwrap().lsn;
        inner.local_lsn = frames.last().unwrap().lsn;
        self.cv.notify_all();

        self.wait_quorum_locked(inner, next_index)
    }

    fn wait_quorum_locked(
        &self,
        mut inner: MutexGuard<'_, PrimaryInner>,
        target_index: u64,
    ) -> Result<(), HaError> {
        let (old_q, new_q) = self.quorums_locked(&inner)?;
        let (old_ids, new_ids) = self.active_voter_sets(&inner)?;
        let required_old_standbys = if inner.state.force_single {
            0
        } else {
            old_q
                .required_total
                .saturating_sub(usize::from(old_ids.contains(&self.node_id)))
        };
        let required_new_standbys = new_q.as_ref().map(|q| {
            if inner.state.force_single {
                0
            } else {
                let ids = new_ids.as_ref().unwrap();
                q.required_total
                    .saturating_sub(usize::from(ids.contains(&self.node_id)))
            }
        });
        let deadline = Instant::now() + self.quorum_timeout;
        loop {
            if let Some(reason) = &inner.fenced_reason {
                return Err(HaError::Fenced(reason.clone()));
            }
            if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                let reason = "leader lease expired while awaiting quorum (write not acknowledged; primary fenced)".to_string();
                self.fence_primary_locked(&mut inner, &reason);
                return Err(HaError::Quorum(reason));
            }
            let old_acks = inner
                .sessions
                .iter()
                .filter(|(id, s)| {
                    s.alive
                        && old_ids.contains(id.as_str())
                        && s.epoch == inner.state.epoch
                        && s.acked_index >= target_index
                })
                .count();
            let new_acks = match (&new_ids, &new_q) {
                (Some(ids), Some(_)) => inner
                    .sessions
                    .iter()
                    .filter(|(id, s)| {
                        s.alive
                            && ids.contains(id.as_str())
                            && s.epoch == inner.state.epoch
                            && s.acked_index >= target_index
                    })
                    .count(),
                _ => old_acks,
            };
            let old_ok = old_acks >= required_old_standbys;
            let new_ok = required_new_standbys
                .map(|req| new_acks >= req)
                .unwrap_or(true);
            if old_ok && new_ok {
                if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                    let reason = "leader lease expired before commit acknowledgement (write not acknowledged; primary fenced)".to_string();
                    self.fence_primary_locked(&mut inner, &reason);
                    return Err(HaError::Quorum(reason));
                }
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                let reason = format!(
                    "quorum not reached for index {target_index}: old {old_acks}/{required_old_standbys} new {new_acks}/{} standby acks after {} ms (write not acknowledged; primary fenced)",
                    required_new_standbys.unwrap_or(0),
                    self.quorum_timeout.as_millis()
                );
                self.fence_primary_locked(&mut inner, &reason);
                return Err(HaError::Quorum(reason));
            }
            let (guard, _) = self
                .cv
                .wait_timeout(inner, deadline.saturating_duration_since(now))
                .unwrap_or_else(|p| p.into_inner());
            inner = guard;
        }
    }

    /// Durably appends an opaque auxiliary payload frame (no engine LSN advance),
    /// streams it through the HA log, and waits for the configured quorum.
    pub(crate) fn replicate_aux_frame(&self, payload: &[u8]) -> Result<(), HaError> {
        let wrapped = crate::encode_aux_payload(payload);
        if wrapped.is_empty() || wrapped.len() > MAX_FRAME_LEN {
            return Err(HaError::InvalidArgument(
                "auxiliary HA payload exceeds frame limit".to_string(),
            ));
        }
        let mut inner = self.lock();
        if let Some(reason) = &inner.fenced_reason {
            return Err(HaError::Fenced(reason.clone()));
        }
        if inner.state.fenced_primary {
            let reason = "primary is fenced".to_string();
            self.fence_primary_locked(&mut inner, &reason);
            return Err(HaError::Fenced(reason));
        }
        if let Some(target) = &inner.transferring {
            return Err(HaError::Rejected(format!(
                "primary is transferring leadership to {target}; retry on the new leader"
            )));
        }
        if inner.membership_changing {
            return Err(HaError::Rejected(
                "membership change is in progress; retry the write after it completes".to_string(),
            ));
        }
        if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
            let reason = "leader lease expired (quorum lost); refusing write".to_string();
            self.fence_primary_locked(&mut inner, &reason);
            return Err(HaError::Quorum(reason));
        }
        let epoch = inner.state.epoch;
        let next_index = inner
            .state
            .last_index
            .checked_add(1)
            .ok_or_else(|| HaError::InvalidArgument("HA log index overflow".to_string()))?;
        let entry = LogEntry {
            index: next_index,
            epoch,
            primary_lsn: inner.local_lsn,
            payload: wrapped,
        };
        let new_entries = vec![entry];
        if let Err(err) =
            append_log_with_encryption(&self.log_path, &new_entries, self.encryption.as_ref())
        {
            let reason = format!("failed to persist HA aux log: {err}");
            self.fence_primary_locked(&mut inner, &reason);
            return Err(HaError::Io(reason));
        }
        inner.entries.extend(new_entries);
        inner.state.last_index = next_index;
        inner.state.last_log_epoch = epoch;
        self.cv.notify_all();
        self.wait_quorum_locked(inner, next_index)
    }

    fn vote(&self, req: &VoteRequest) -> VoteReply {
        let mut inner = self.lock();
        let mut persist = false;
        let mut grant = false;
        let mut reason = String::new();
        if inner.fenced_reason.is_some() || inner.state.fenced_primary {
            reason = "fenced primary refuses votes".to_string();
        } else if req.candidate_id == self.node_id {
            reason = "cannot vote for self".to_string();
        } else if !crate::candidate_is_voter(&self.peers, &inner.state, &req.candidate_id) {
            reason = format!(
                "candidate {} is not a voter in current membership",
                req.candidate_id
            );
        } else if req.target_epoch < inner.state.epoch {
            reason = format!(
                "stale epoch {} < current {}",
                req.target_epoch, inner.state.epoch
            );
        } else {
            if req.target_epoch > inner.state.epoch {
                let old_epoch = inner.state.epoch;
                inner.state.epoch = req.target_epoch;
                inner.state.voted_for.clear();
                persist = true;
                if inner.state.role == ROLE_PRIMARY && req.target_epoch > old_epoch {
                    let reason = format!(
                        "observed higher epoch {} via vote from {}; fencing old primary",
                        req.target_epoch, req.candidate_id
                    );
                    inner.fenced_reason = Some(reason.clone());
                    inner.state.fenced_primary = true;
                    inner.state.lease_epoch = 0;
                    inner.state.lease_expires_at_ms = 0;
                    inner.lease_until = None;
                    inner.lease_epoch = 0;
                    inner.last_error = reason;
                    for session in inner.sessions.values_mut() {
                        session.alive = false;
                        session.stop.store(true, Ordering::SeqCst);
                    }
                    self.cv.notify_all();
                }
            }
            let voted_other =
                !inner.state.voted_for.is_empty() && inner.state.voted_for != req.candidate_id;
            let local_log = (inner.state.last_index, inner.state.last_log_epoch);
            let candidate_log = (req.last_index, req.last_log_epoch);
            if voted_other {
                reason = format!(
                    "already voted for {} in epoch {}",
                    inner.state.voted_for, inner.state.epoch
                );
            } else if candidate_log < local_log {
                reason = format!(
                    "candidate log {:?} behind local {:?}",
                    candidate_log, local_log
                );
            } else {
                grant = true;
                if inner.state.voted_for != req.candidate_id {
                    inner.state.voted_for = req.candidate_id.clone();
                    persist = true;
                }
            }
        }
        if persist {
            if let Err(err) = self.save_locked(&inner) {
                eprintln!("axion-ha primary: failed to persist vote/fence state: {err}");
                grant = false;
                reason = format!("failed to persist vote state: {err}");
            }
        }
        VoteReply {
            granted: grant,
            epoch: inner.state.epoch,
            last_index: inner.state.last_index,
            last_log_epoch: inner.state.last_log_epoch,
            local_lsn: inner.local_lsn,
            voter_id: self.node_id.clone(),
            reason,
        }
    }

    fn pre_vote(&self, req: &VoteRequest) -> VoteReply {
        let inner = self.lock();
        let mut reason = String::new();
        let granted = if inner.fenced_reason.is_some() || inner.state.fenced_primary {
            reason = "fenced primary refuses pre-votes".to_string();
            false
        } else if inner.state.role == ROLE_PRIMARY {
            reason = "node is an active primary".to_string();
            false
        } else if req.candidate_id == self.node_id {
            reason = "cannot pre-vote for self".to_string();
            false
        } else if !crate::candidate_is_voter(&self.peers, &inner.state, &req.candidate_id) {
            reason = format!(
                "candidate {} is not a voter in current membership",
                req.candidate_id
            );
            false
        } else if req.target_epoch < inner.state.epoch {
            reason = format!(
                "stale pre-vote epoch {} < current {}",
                req.target_epoch, inner.state.epoch
            );
            false
        } else if (req.last_index, req.last_log_epoch)
            < (inner.state.last_index, inner.state.last_log_epoch)
        {
            reason = format!(
                "candidate log ({}, {}) behind local ({}, {})",
                req.last_index,
                req.last_log_epoch,
                inner.state.last_index,
                inner.state.last_log_epoch
            );
            false
        } else {
            true
        };
        VoteReply {
            granted,
            epoch: inner.state.epoch,
            last_index: inner.state.last_index,
            last_log_epoch: inner.state.last_log_epoch,
            local_lsn: inner.local_lsn,
            voter_id: self.node_id.clone(),
            reason,
        }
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

    fn ensure_reconfig_allowed(&self) -> Result<(u64, Vec<crate::HaMember>), HaError> {
        let inner = self.lock();
        if let Some(reason) = &inner.fenced_reason {
            return Err(HaError::Fenced(reason.clone()));
        }
        if inner.state.fenced_primary {
            return Err(HaError::Fenced("primary is fenced".to_string()));
        }
        if inner.state.role != ROLE_PRIMARY {
            return Err(HaError::Rejected(
                "membership changes require a primary".to_string(),
            ));
        }
        if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
            return Err(HaError::Quorum(
                "leader lease is not valid; refusing membership change".to_string(),
            ));
        }
        Ok((inner.state.membership_version, self.members_locked(&inner)))
    }

    fn prepare_membership(
        &self,
        version: u64,
        members: &[crate::HaMember],
    ) -> Result<MembershipReply, HaError> {
        crate::validate_membership_config(members, self.auto_election, self.sync_replicas)?;
        let mut inner = self.lock();
        if let Some(joint) = &inner.state.joint_membership {
            let accepted = version == joint.version && members == joint.new_members.as_slice();
            return Ok(MembershipReply {
                accepted,
                version: inner.state.membership_version,
                reason: if accepted {
                    "already in joint phase".to_string()
                } else {
                    format!(
                        "membership change version {} joint phase already active",
                        joint.version
                    )
                },
            });
        }
        let current = inner.state.membership_version;
        if version <= current {
            let accepted = version == current && self.members_locked(&inner) == members;
            return Ok(MembershipReply {
                accepted,
                version: current,
                reason: if accepted {
                    "already committed".to_string()
                } else {
                    format!("stale membership version {version} <= committed {current}")
                },
            });
        }
        if version != current.saturating_add(1) {
            return Ok(MembershipReply {
                accepted: false,
                version: current,
                reason: format!(
                    "membership version {version} is not next after committed {current}"
                ),
            });
        }
        if let Some((pending_version, pending_members)) = &inner.state.pending_membership {
            if *pending_version == version && pending_members != members {
                return Ok(MembershipReply {
                    accepted: false,
                    version: current,
                    reason: format!(
                        "membership version {version} conflicts with durable prepared configuration"
                    ),
                });
            }
        }
        let mut next = inner.state.clone();
        next.pending_membership = Some((version, members.to_vec()));
        save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
        inner.state = next;
        Ok(MembershipReply {
            accepted: true,
            version: current,
            reason: "prepared".to_string(),
        })
    }

    fn commit_membership(
        &self,
        version: u64,
        members: &[crate::HaMember],
    ) -> Result<MembershipReply, HaError> {
        crate::validate_membership_config(members, self.auto_election, self.sync_replicas)?;
        let mut inner = self.lock();
        let current = inner.state.membership_version;
        if version <= current {
            let accepted = version == current && self.members_locked(&inner) == members;
            return Ok(MembershipReply {
                accepted,
                version: current,
                reason: if accepted {
                    "already committed".to_string()
                } else {
                    format!("stale membership version {version} <= committed {current}")
                },
            });
        }
        if version != current.saturating_add(1) {
            return Ok(MembershipReply {
                accepted: false,
                version: current,
                reason: format!(
                    "membership version {version} is not next after committed {current}"
                ),
            });
        }
        let joint_ok = inner.state.joint_membership.as_ref().is_some_and(|j| {
            j.version == version
                && j.old_members == self.members_locked(&inner)
                && j.new_members == members
        });
        if !joint_ok {
            return Ok(MembershipReply {
                accepted: false,
                version: current,
                reason: format!(
                    "membership version {version} has no matching durable joint configuration; refusing uncoordinated commit"
                ),
            });
        }
        let mut next = inner.state.clone();
        next.membership_version = version;
        next.members = members.to_vec();
        next.pending_membership = None;
        next.joint_membership = None;
        save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
        inner.state = next;
        let new_ids: BTreeSet<&str> = members.iter().map(|m| m.id.as_str()).collect();
        for (id, session) in inner.sessions.iter_mut() {
            if !new_ids.contains(id.as_str()) {
                session.alive = false;
                session.stop.store(true, Ordering::SeqCst);
            }
        }
        self.cv.notify_all();
        Ok(MembershipReply {
            accepted: true,
            version,
            reason: "committed".to_string(),
        })
    }

    fn clear_pending_membership(&self) -> Result<(), HaError> {
        let mut inner = self.lock();
        if inner.state.pending_membership.is_none() {
            return Ok(());
        }
        let mut next = inner.state.clone();
        next.pending_membership = None;
        save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
        inner.state = next;
        Ok(())
    }

    fn wait_membership_quorum(
        &self,
        target_index: u64,
        old_q: &QuorumConfig,
        new_q: Option<&QuorumConfig>,
        old_ids: &BTreeSet<String>,
        new_ids: Option<&BTreeSet<String>>,
        label: &str,
    ) -> Result<(), HaError> {
        let deadline = Instant::now() + self.quorum_timeout;
        let mut inner = self.lock();
        loop {
            if let Some(reason) = &inner.fenced_reason {
                return Err(HaError::Fenced(reason.clone()));
            }
            if inner.state.fenced_primary {
                return Err(HaError::Fenced("primary is fenced".to_string()));
            }
            if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                let reason = format!("leader lease expired during {label}; primary fenced");
                self.fence_primary_locked(&mut inner, &reason);
                return Err(HaError::Quorum(reason));
            }
            let old_acks = self.acks_for(&inner, old_ids, target_index);
            let new_acks = new_ids
                .map(|ids| self.acks_for(&inner, ids, target_index))
                .unwrap_or(old_acks);
            let old_need = old_q.required_total;
            let new_need = new_q.map(|q| q.required_total).unwrap_or(0);
            if old_acks >= old_need && (new_q.is_none() || new_acks >= new_need) {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(HaError::Quorum(format!(
                    "{label} at index {target_index} failed: old config votes {old_acks}/{old_need}, new config votes {new_acks}/{new_need} after {} ms",
                    self.quorum_timeout.as_millis()
                )));
            }
            let (guard, _) = self
                .cv
                .wait_timeout(inner, deadline.saturating_duration_since(now))
                .unwrap_or_else(|p| p.into_inner());
            inner = guard;
        }
    }

    fn find_membership_log_index(
        &self,
        inner: &PrimaryInner,
        record: &crate::MembershipLogRecord,
    ) -> Result<Option<u64>, HaError> {
        for entry in inner.entries.iter().rev() {
            match decode_membership_log_payload(&entry.payload)? {
                Some(existing) if existing == *record => return Ok(Some(entry.index)),
                Some(existing)
                    if record.phase != crate::MembershipLogPhase::Joint
                        && existing.phase == crate::MembershipLogPhase::Joint
                        && existing.version == record.version =>
                {
                    // A newer Joint record supersedes any earlier Final/Abort.
                    return Ok(None);
                }
                _ => continue,
            }
        }
        Ok(None)
    }

    fn ensure_membership_log_entry(
        &self,
        inner: &mut PrimaryInner,
        record: &crate::MembershipLogRecord,
    ) -> Result<u64, HaError> {
        if let Some(index) = self.find_membership_log_index(inner, record)? {
            return Ok(index);
        }
        let next_index = inner
            .state
            .last_index
            .checked_add(1)
            .ok_or_else(|| HaError::InvalidArgument("HA log index overflow".to_string()))?;
        let entry = LogEntry {
            index: next_index,
            epoch: inner.state.epoch,
            primary_lsn: inner.local_lsn,
            payload: encode_membership_log_payload(record),
        };
        append_log_with_encryption(
            &self.log_path,
            std::slice::from_ref(&entry),
            self.encryption.as_ref(),
        )?;
        inner.entries.push(entry);
        inner.state.last_index = next_index;
        inner.state.last_log_epoch = inner.state.epoch;
        self.save_locked(inner)?;
        Ok(next_index)
    }

    fn joint_quorum_reachable(
        &self,
        old_members: &[crate::HaMember],
        new_members: &[crate::HaMember],
        old_q: &QuorumConfig,
        new_q: &QuorumConfig,
    ) -> bool {
        let (epoch, token) = {
            let inner = self.lock();
            (inner.state.epoch, self.token.clone())
        };
        let mut addrs: BTreeMap<String, String> = BTreeMap::new();
        for m in old_members.iter().chain(new_members.iter()) {
            addrs.insert(m.id.clone(), m.addr.clone());
        }
        let timeout = self
            .io_timeout
            .min(Duration::from_millis(200))
            .max(Duration::from_millis(20));
        let mut reachable: BTreeSet<String> = BTreeSet::new();
        if old_members
            .iter()
            .chain(new_members.iter())
            .any(|m| m.id == self.node_id)
        {
            reachable.insert(self.node_id.clone());
        }
        for (id, addr) in addrs {
            if id == self.node_id {
                continue;
            }
            if let Ok(status) = crate::query_status_hint_tls(
                &addr,
                &token,
                timeout,
                self.tls.as_ref(),
                &self.node_id,
                epoch,
            ) {
                if !status.fenced && status.epoch >= epoch {
                    reachable.insert(id);
                }
            }
        }
        let count = |members: &[crate::HaMember]| -> usize {
            members
                .iter()
                .filter(|m| m.voter && reachable.contains(&m.id))
                .count()
        };
        count(old_members) >= old_q.majority && count(new_members) >= new_q.majority
    }

    fn set_joint_error(&self, msg: String) {
        let mut inner = self.lock();
        inner.last_error = msg;
        self.cv.notify_all();
    }

    /// Safely aborts an active joint configuration by appending a durable
    /// `Abort` record and requiring both old and new voter majorities to ACK it
    /// before clearing local joint state. If any quorum is unavailable the
    /// joint configuration (and both-quorum requirement) remains active.
    fn attempt_joint_rollback(
        &self,
        version: u64,
        old_members: &[crate::HaMember],
        new_members: &[crate::HaMember],
        old_q: &QuorumConfig,
        new_q: &QuorumConfig,
        reason: &str,
    ) -> Result<(), HaError> {
        {
            let inner = self.lock();
            if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                return Err(HaError::Fenced(
                    "primary is fenced; cannot roll back joint membership".to_string(),
                ));
            }
            if inner.state.role != ROLE_PRIMARY || inner.state.epoch == 0 {
                return Err(HaError::Rejected(
                    "joint rollback requires an active primary".to_string(),
                ));
            }
            if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                return Err(HaError::Quorum(
                    "leader lease is not valid; refusing joint rollback".to_string(),
                ));
            }
            let joint_ok = inner.state.joint_membership.as_ref().is_some_and(|j| {
                j.version == version && j.old_members == old_members && j.new_members == new_members
            });
            if !joint_ok {
                return Ok(());
            }
        }
        if !self.joint_quorum_reachable(old_members, new_members, old_q, new_q) {
            let msg = format!(
                "joint membership version {version} rollback deferred: old/new voter majorities are not reachable ({reason})"
            );
            self.set_joint_error(msg.clone());
            return Err(HaError::Quorum(msg));
        }
        let abort_record = crate::MembershipLogRecord {
            phase: crate::MembershipLogPhase::Abort,
            version,
            old_members: old_members.to_vec(),
            new_members: new_members.to_vec(),
        };
        let old_ids: BTreeSet<String> = old_members
            .iter()
            .filter(|m| m.voter)
            .map(|m| m.id.clone())
            .collect();
        let new_ids: BTreeSet<String> = new_members
            .iter()
            .filter(|m| m.voter)
            .map(|m| m.id.clone())
            .collect();
        let abort_index = {
            let mut inner = self.lock();
            if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                return Err(HaError::Fenced(
                    "primary is fenced; cannot roll back joint membership".to_string(),
                ));
            }
            if inner.state.role != ROLE_PRIMARY || inner.state.epoch == 0 {
                return Err(HaError::Rejected(
                    "joint rollback requires an active primary".to_string(),
                ));
            }
            if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                return Err(HaError::Quorum(
                    "leader lease is not valid; refusing joint rollback".to_string(),
                ));
            }
            self.ensure_membership_log_entry(&mut inner, &abort_record)?
        };
        if let Err(err) = self.wait_membership_quorum(
            abort_index,
            old_q,
            Some(new_q),
            &old_ids,
            Some(&new_ids),
            &format!("membership joint abort/rollback v{version} ({reason})"),
        ) {
            let msg = format!(
                "automatic joint rollback for version {version} failed; joint configuration remains active: {err}"
            );
            self.set_joint_error(msg);
            return Err(err);
        }
        let mut inner = self.lock();
        if inner.fenced_reason.is_some() || inner.state.fenced_primary {
            return Err(HaError::Fenced(
                "primary was fenced during joint rollback".to_string(),
            ));
        }
        if inner.state.role != ROLE_PRIMARY {
            return Err(HaError::Rejected(
                "primary role changed during joint rollback".to_string(),
            ));
        }
        let joint_ok = inner.state.joint_membership.as_ref().is_some_and(|j| {
            j.version == version && j.old_members == old_members && j.new_members == new_members
        });
        if !joint_ok {
            return Ok(());
        }
        let mut next = inner.state.clone();
        next.joint_membership = None;
        next.pending_membership = None;
        save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
        inner.state = next;
        inner.last_error = format!(
            "joint membership version {version} safely aborted/rolled back to committed config: {reason}"
        );
        self.cv.notify_all();
        Ok(())
    }

    fn rollback_after_joint_failure(
        &self,
        version: u64,
        old_members: &[crate::HaMember],
        new_members: &[crate::HaMember],
        old_q: &QuorumConfig,
        new_q: &QuorumConfig,
        description: &str,
        cause: HaError,
    ) -> HaError {
        let fenced = {
            let inner = self.lock();
            inner.fenced_reason.is_some()
                || inner.state.fenced_primary
                || inner.state.role != ROLE_PRIMARY
        };
        if fenced {
            let msg = format!(
                "{cause}; joint membership version {version} remains active for crash/retry recovery"
            );
            self.set_joint_error(msg.clone());
            return HaError::Quorum(msg);
        }
        match self.attempt_joint_rollback(
            version,
            old_members,
            new_members,
            old_q,
            new_q,
            &format!("{description} failed: {cause}"),
        ) {
            Ok(()) => HaError::Quorum(format!(
                "{cause}; membership change {description} version {version} was automatically aborted and rolled back to the previous committed configuration"
            )),
            Err(rollback_err) => HaError::Quorum(format!(
                "{cause}; automatic joint rollback failed ({rollback_err}); joint configuration version {version} remains active and requires both old+new quorums"
            )),
        }
    }

    fn execute_membership_change_locked_phase(
        &self,
        version: u64,
        old_members: &[crate::HaMember],
        new_members: &[crate::HaMember],
        resume: bool,
        required_prepare_id: Option<&str>,
        description: &str,
    ) -> Result<crate::HaMembership, HaError> {
        let old_quorum = crate::quorum_from_members(old_members, self.sync_replicas)
            .map_err(|e| HaError::Corrupt(format!("current membership invalid: {e}")))?;
        let new_quorum =
            crate::validate_membership_config(new_members, self.auto_election, self.sync_replicas)?;
        let mut recipients: BTreeMap<String, String> = BTreeMap::new();
        for m in old_members.iter().chain(new_members.iter()) {
            recipients.insert(m.id.clone(), m.addr.clone());
        }
        let joint_record = crate::MembershipLogRecord {
            phase: crate::MembershipLogPhase::Joint,
            version,
            old_members: old_members.to_vec(),
            new_members: new_members.to_vec(),
        };
        let final_record = crate::MembershipLogRecord {
            phase: crate::MembershipLogPhase::Final,
            version,
            old_members: old_members.to_vec(),
            new_members: new_members.to_vec(),
        };
        if !resume {
            {
                let mut inner = self.lock();
                if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                    return Err(HaError::Fenced("primary is fenced".to_string()));
                }
                if inner.state.epoch == 0 || inner.state.role != ROLE_PRIMARY {
                    return Err(HaError::Rejected(
                        "membership changes require a primary".to_string(),
                    ));
                }
                if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                    return Err(HaError::Quorum(
                        "leader lease is not valid; refusing membership change".to_string(),
                    ));
                }
                if inner.state.membership_version != version.saturating_sub(1) {
                    return Err(HaError::Rejected(format!(
                        "membership version advanced to {}; stale request for {version}",
                        inner.state.membership_version
                    )));
                }
                if inner.state.joint_membership.is_some() {
                    return Err(HaError::Rejected(
                        "another membership change is already in joint phase".to_string(),
                    ));
                }
                let mut next = inner.state.clone();
                next.pending_membership = Some((version, new_members.to_vec()));
                save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
                inner.state = next;
            }
            let mut ack_ids: BTreeSet<String> = BTreeSet::new();
            ack_ids.insert(self.node_id.clone());
            let mut denials = Vec::new();
            for (id, addr) in &recipients {
                if id == &self.node_id {
                    continue;
                }
                let frame = MembershipFrame {
                    token: self.token.clone(),
                    version,
                    primary_id: self.node_id.clone(),
                    members: new_members.to_vec(),
                };
                match crate::send_membership_prepare(
                    addr,
                    &frame,
                    self.io_timeout,
                    self.tls.as_ref(),
                ) {
                    Ok(reply) if reply.accepted => {
                        ack_ids.insert(id.clone());
                    }
                    Ok(reply) => denials.push(format!("{id}: {}", reply.reason)),
                    Err(err) => denials.push(format!("{id}: {err}")),
                }
            }
            let old_acks = old_members
                .iter()
                .filter(|m| m.voter && ack_ids.contains(&m.id))
                .count();
            let new_acks = new_members
                .iter()
                .filter(|m| m.voter && ack_ids.contains(&m.id))
                .count();
            let required_ack_ok = required_prepare_id
                .map(|id| ack_ids.contains(id))
                .unwrap_or(true);
            if old_acks < old_quorum.majority || new_acks < new_quorum.majority || !required_ack_ok
            {
                let _ = self.clear_pending_membership();
                return Err(HaError::Quorum(format!(
                    "membership change {description} failed at version {version}: old config votes {old_acks}/{} new config votes {new_acks}/{}{}; {}",
                    old_quorum.majority,
                    new_quorum.majority,
                    if required_prepare_id.is_some() && !required_ack_ok {
                        " (changed member did not prepare)"
                    } else {
                        ""
                    },
                    denials.join("; ")
                )));
            }
            let joint_index = {
                let mut inner = self.lock();
                if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                    let _ = self.clear_pending_membership();
                    return Err(HaError::Fenced(
                        "primary was fenced during membership change".to_string(),
                    ));
                }
                if inner.state.epoch == 0 || inner.state.role != ROLE_PRIMARY {
                    let _ = self.clear_pending_membership();
                    return Err(HaError::Fenced(
                        "primary role changed during membership change".to_string(),
                    ));
                }
                if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                    let _ = self.clear_pending_membership();
                    return Err(HaError::Quorum(
                        "leader lease is not valid; refusing membership change".to_string(),
                    ));
                }
                let mut next = inner.state.clone();
                next.joint_membership = Some(crate::JointMembership {
                    version,
                    old_members: old_members.to_vec(),
                    new_members: new_members.to_vec(),
                });
                next.pending_membership = None;
                save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
                inner.state = next;
                inner.membership_changing = true;
                let mut next = inner.state.clone();
                next.last_index = next
                    .last_index
                    .checked_add(1)
                    .ok_or_else(|| HaError::InvalidArgument("HA log index overflow".to_string()))?;
                let entry = LogEntry {
                    index: next.last_index,
                    epoch: next.epoch,
                    primary_lsn: inner.local_lsn,
                    payload: encode_membership_log_payload(&joint_record),
                };
                append_log_with_encryption(
                    &self.log_path,
                    std::slice::from_ref(&entry),
                    self.encryption.as_ref(),
                )
                .map_err(|err| {
                    let reason = format!("failed to persist joint membership log: {err}");
                    self.fence_primary_locked(&mut inner, &reason);
                    HaError::Io(reason)
                })?;
                inner.entries.push(entry);
                next.last_log_epoch = next.epoch;
                save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
                let joint_index = next.last_index;
                inner.state = next;
                joint_index
            };
            let new_ids: BTreeSet<String> = new_members
                .iter()
                .filter(|m| m.voter)
                .map(|m| m.id.clone())
                .collect();
            let old_ids: BTreeSet<String> = old_members
                .iter()
                .filter(|m| m.voter)
                .map(|m| m.id.clone())
                .collect();
            if let Err(err) = self.wait_membership_quorum(
                joint_index,
                &old_quorum,
                Some(&new_quorum),
                &old_ids,
                Some(&new_ids),
                &format!("membership joint prepare ({description})"),
            ) {
                return Err(self.rollback_after_joint_failure(
                    version,
                    old_members,
                    new_members,
                    &old_quorum,
                    &new_quorum,
                    description,
                    err,
                ));
            }
        } else {
            let mut inner = self.lock();
            inner.membership_changing = true;
        }
        let old_ids: BTreeSet<String> = old_members
            .iter()
            .filter(|m| m.voter)
            .map(|m| m.id.clone())
            .collect();
        let new_ids: BTreeSet<String> = new_members
            .iter()
            .filter(|m| m.voter)
            .map(|m| m.id.clone())
            .collect();
        let final_index = {
            let mut inner = self.lock();
            if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                return Err(HaError::Fenced("primary is fenced".to_string()));
            }
            if inner.state.epoch == 0 || inner.state.role != ROLE_PRIMARY {
                return Err(HaError::Fenced(
                    "primary role changed during membership change".to_string(),
                ));
            }
            if self.auto_election && !self.lease_valid_locked(&inner, Instant::now()) {
                return Err(HaError::Quorum(
                    "leader lease is not valid; refusing membership change final".to_string(),
                ));
            }
            let joint_ok = inner.state.joint_membership.as_ref().is_some_and(|j| {
                j.version == version && j.old_members == old_members && j.new_members == new_members
            });
            if !joint_ok {
                return Err(HaError::Corrupt(
                    "joint membership configuration changed unexpectedly during final phase"
                        .to_string(),
                ));
            }
            self.ensure_membership_log_entry(&mut inner, &joint_record)?;
            let final_index = match self.find_membership_log_index(&inner, &final_record)? {
                Some(index) => index,
                None => self.ensure_membership_log_entry(&mut inner, &final_record)?,
            };
            let mut next = inner.state.clone();
            next.pending_membership = Some((version, new_members.to_vec()));
            save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
            inner.state = next;
            final_index
        };
        if let Err(err) = self.wait_membership_quorum(
            final_index,
            &old_quorum,
            Some(&new_quorum),
            &old_ids,
            Some(&new_ids),
            &format!("membership joint final commit ({description})"),
        ) {
            return Err(self.rollback_after_joint_failure(
                version,
                old_members,
                new_members,
                &old_quorum,
                &new_quorum,
                description,
                err,
            ));
        }
        {
            let mut inner = self.lock();
            if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                return Err(HaError::Fenced(
                    "primary was fenced during membership change".to_string(),
                ));
            }
            if inner.state.epoch == 0 || inner.state.role != ROLE_PRIMARY {
                return Err(HaError::Fenced(
                    "primary role changed during membership change".to_string(),
                ));
            }
            let mut next = inner.state.clone();
            next.membership_version = version;
            next.members = new_members.to_vec();
            next.pending_membership = None;
            next.joint_membership = None;
            save_state_with_encryption(&self.state_dir, &next, self.encryption.as_ref())?;
            inner.state = next;
            let new_ids: BTreeSet<&str> = new_members.iter().map(|m| m.id.as_str()).collect();
            for (id, session) in inner.sessions.iter_mut() {
                if !new_ids.contains(id.as_str()) {
                    session.alive = false;
                    session.stop.store(true, Ordering::SeqCst);
                }
            }
            self.cv.notify_all();
        }
        for (id, addr) in &recipients {
            if id == &self.node_id {
                continue;
            }
            let frame = MembershipFrame {
                token: self.token.clone(),
                version,
                primary_id: self.node_id.clone(),
                members: new_members.to_vec(),
            };
            let _ = crate::send_membership_commit(addr, &frame, self.io_timeout, self.tls.as_ref());
        }
        Ok(crate::HaMembership {
            version,
            members: new_members.to_vec(),
        })
    }

    fn execute_membership_change(
        &self,
        old_version: u64,
        old_members: Vec<crate::HaMember>,
        new_members: Vec<crate::HaMember>,
        required_prepare_id: Option<&str>,
        description: &str,
    ) -> Result<crate::HaMembership, HaError> {
        let version = old_version
            .checked_add(1)
            .ok_or_else(|| HaError::InvalidArgument("membership version overflow".to_string()))?;
        let resume = {
            let inner = self.lock();
            if let Some(joint) = &inner.state.joint_membership {
                if joint.version == version
                    && joint.old_members == old_members
                    && joint.new_members == new_members
                {
                    true
                } else {
                    return Err(HaError::Rejected(format!(
                        "membership change already in progress at version {}; only the same change can resume its final commit",
                        joint.version
                    )));
                }
            } else {
                if inner.state.membership_version != old_version {
                    return Err(HaError::Rejected(format!(
                        "stale membership version {old_version}; committed version is {}",
                        inner.state.membership_version
                    )));
                }
                false
            }
        };
        let result = self.execute_membership_change_locked_phase(
            version,
            &old_members,
            &new_members,
            resume,
            required_prepare_id,
            description,
        );
        {
            let mut inner = self.lock();
            inner.membership_changing = false;
            self.cv.notify_all();
        }
        result
    }

    fn add_member(
        &self,
        id: &str,
        addr: &str,
        voter: bool,
    ) -> Result<crate::HaMembership, HaError> {
        let _guard = match self.reconfig_lock.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(HaError::Rejected(
                    "another membership change is already in progress".to_string(),
                ))
            }
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        if id.is_empty() || id.len() > 128 || id == self.node_id {
            return Err(HaError::InvalidArgument(format!(
                "invalid member id {id:?} (must be non-empty, <=128 bytes, and not this node)"
            )));
        }
        if addr.is_empty() {
            return Err(HaError::InvalidArgument(
                "member address must not be empty".to_string(),
            ));
        }
        let (old_version, old_members) = self.ensure_reconfig_allowed()?;
        let existing = old_members.iter().find(|m| m.id == id).cloned();
        let mut new_members = old_members.clone();
        let mut required_prepare_id: Option<&str> = None;
        let mut became_voter = false;
        match existing {
            Some(mut m) => {
                if m.addr != addr {
                    return Err(HaError::InvalidArgument(format!(
                        "member {id} already exists at {}; remove it before changing its address",
                        m.addr
                    )));
                }
                if m.voter == voter {
                    return Ok(crate::HaMembership {
                        version: old_version,
                        members: old_members,
                    });
                }
                let was_voter = m.voter;
                m.voter = voter;
                for slot in new_members.iter_mut() {
                    if slot.id == id {
                        *slot = m.clone();
                    }
                }
                if voter && !was_voter {
                    became_voter = true;
                    required_prepare_id = Some(id);
                }
            }
            None => {
                new_members.push(crate::HaMember {
                    id: id.to_string(),
                    addr: addr.to_string(),
                    voter,
                });
                new_members.sort_by(|a, b| a.id.cmp(&b.id));
                if voter {
                    became_voter = true;
                    required_prepare_id = Some(id);
                }
            }
        }
        crate::validate_membership_config(&new_members, self.auto_election, self.sync_replicas)?;
        if became_voter {
            let (expected_index, expected_lsn) = {
                let inner = self.lock();
                (inner.state.last_index, inner.local_lsn)
            };
            self.require_caught_up_voter(id, addr, expected_index, expected_lsn)?;
        }
        self.execute_membership_change(
            old_version,
            old_members,
            new_members,
            required_prepare_id,
            &format!(
                "add {} {} ({})",
                id,
                addr,
                if voter { "voter" } else { "standby" }
            ),
        )
    }

    fn remove_member(&self, id: &str) -> Result<crate::HaMembership, HaError> {
        let _guard = match self.reconfig_lock.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(HaError::Rejected(
                    "another membership change is already in progress".to_string(),
                ))
            }
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        if id == self.node_id {
            return Err(HaError::InvalidArgument(
                "cannot remove the current primary; transfer leadership or drain it first"
                    .to_string(),
            ));
        }
        let (old_version, old_members) = self.ensure_reconfig_allowed()?;
        if !old_members.iter().any(|m| m.id == id) {
            return Err(HaError::InvalidArgument(format!(
                "member {id} is not part of the current membership"
            )));
        }
        let new_members: Vec<crate::HaMember> =
            old_members.iter().filter(|m| m.id != id).cloned().collect();
        crate::validate_membership_config(&new_members, self.auto_election, self.sync_replicas)?;
        if !crate::member_is_voter(&new_members, &self.node_id) {
            return Err(HaError::InvalidArgument(
                "membership change would remove the current primary's vote".to_string(),
            ));
        }
        self.execute_membership_change(
            old_version,
            old_members,
            new_members,
            None,
            &format!("remove {id}"),
        )
    }

    fn require_caught_up_voter(
        &self,
        id: &str,
        addr: &str,
        expected_index: u64,
        expected_lsn: u64,
    ) -> Result<(), HaError> {
        let timeout = self
            .io_timeout
            .min(Duration::from_millis(500))
            .max(Duration::from_millis(50));
        let status = crate::query_status_tls(addr, &self.token, timeout, self.tls.as_ref())
            .map_err(|e| {
                HaError::Rejected(format!("new voter {id} is unreachable at {addr}: {e}"))
            })?;
        if status.node_id != id {
            return Err(HaError::Rejected(format!(
                "new voter {id} address {addr} answered as node {}",
                status.node_id
            )));
        }
        if status.fenced || status.role == ROLE_PRIMARY {
            return Err(HaError::Rejected(format!(
                "new voter {id} must be a live unfenced standby before becoming a voter"
            )));
        }
        if status.last_index < expected_index || status.local_lsn < expected_lsn {
            return Err(HaError::Rejected(format!(
                "new voter {id} is behind primary: standby index {} lsn {} < primary index {} lsn {}; let it catch up first",
                status.last_index, status.local_lsn, expected_index, expected_lsn
            )));
        }
        Ok(())
    }

    fn drain(&self) -> Result<NodeStatus, HaError> {
        {
            let mut inner = self.lock();
            if inner.state.role != ROLE_PRIMARY {
                return Err(HaError::Rejected("node is not a primary".to_string()));
            }
            if inner.fenced_reason.is_none() && !inner.state.fenced_primary {
                let reason = "primary drained by operator; leadership handoff".to_string();
                self.fence_primary_locked(&mut inner, &reason);
            } else if inner.fenced_reason.is_none() {
                inner.fenced_reason = Some("primary is fenced".to_string());
            }
        }
        Ok(self.status())
    }

    fn promote_other(&self, target_id: &str) -> Result<NodeStatus, HaError> {
        if target_id.is_empty() || target_id == self.node_id {
            return Err(HaError::InvalidArgument(
                "transfer target must be another member id".to_string(),
            ));
        }
        let (target_addr, old_epoch, old_index, old_lsn) = {
            let mut inner = self.lock();
            if let Some(reason) = &inner.fenced_reason {
                return Err(HaError::Fenced(reason.clone()));
            }
            if inner.state.fenced_primary {
                return Err(HaError::Fenced("primary is fenced".to_string()));
            }
            if inner.state.role != ROLE_PRIMARY {
                return Err(HaError::Rejected("node is not a primary".to_string()));
            }
            if let Some(other) = &inner.transferring {
                return Err(HaError::Rejected(format!(
                    "leadership transfer to {other} already in progress"
                )));
            }
            let members = self.members_locked(&inner);
            let Some(target) = members
                .iter()
                .find(|m| m.id == target_id && m.voter)
                .cloned()
            else {
                return Err(HaError::InvalidArgument(format!(
                    "transfer target {target_id} is not a voter member"
                )));
            };
            if !crate::candidate_is_voter(&self.peers, &inner.state, target_id) {
                return Err(HaError::Rejected(format!(
                    "transfer target {target_id} is not a voter in both joint configurations"
                )));
            }
            inner.transferring = Some(target.id.clone());
            (
                target.addr,
                inner.state.epoch,
                inner.state.last_index,
                inner.local_lsn,
            )
        };
        let timeout = self
            .quorum_timeout
            .max(self.io_timeout)
            .max(Duration::from_millis(500));
        let deadline = Instant::now() + timeout;
        let probe_timeout = self
            .io_timeout
            .min(Duration::from_millis(250))
            .max(Duration::from_millis(30));
        let mut target_ready = false;
        let mut last_reason = String::new();
        while Instant::now() < deadline {
            {
                let inner = self.lock();
                if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                    drop(inner);
                    self.clear_transferring();
                    return Err(HaError::Fenced(
                        "primary was fenced during leadership transfer".to_string(),
                    ));
                }
            }
            match crate::query_status_tls(
                &target_addr,
                &self.token,
                probe_timeout,
                self.tls.as_ref(),
            ) {
                Ok(status)
                    if status.node_id == target_id
                        && status.role == ROLE_STANDBY
                        && !status.fenced
                        && status.auto_election
                        && status.last_index >= old_index
                        && status.local_lsn >= old_lsn =>
                {
                    target_ready = true;
                    break;
                }
                Ok(status) => {
                    last_reason = format!(
                        "target {target_id} role={} auto_election={} index={} lsn={} (need index={old_index} lsn={old_lsn})",
                        status.role_str(),
                        status.auto_election,
                        status.last_index,
                        status.local_lsn
                    );
                }
                Err(err) => last_reason = format!("target {target_id} unreachable: {err}"),
            }
            thread::sleep(Duration::from_millis(20));
        }
        if !target_ready {
            self.clear_transferring();
            return Err(HaError::Timeout(format!(
                "leadership transfer to {target_id} aborted before promotion: {last_reason}"
            )));
        }
        let req = TransferRequest {
            token: self.token.clone(),
            leader_id: self.node_id.clone(),
        };
        let reply =
            match crate::send_transfer(&target_addr, &req, self.io_timeout, self.tls.as_ref()) {
                Ok(reply) => reply,
                Err(err) => {
                    self.fence_for_failed_transfer(
                        target_id,
                        &format!("send transfer failed: {err}"),
                    );
                    return Err(err);
                }
            };
        if !reply.accepted {
            self.clear_transferring();
            return Err(HaError::Rejected(format!(
                "target {target_id} rejected leadership transfer: {}",
                reply.message
            )));
        }
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Ok(status) =
                crate::query_status_tls(&target_addr, &self.token, probe_timeout, self.tls.as_ref())
            {
                if status.node_id == target_id
                    && status.role == ROLE_PRIMARY
                    && !status.fenced
                    && status.epoch > old_epoch
                {
                    let mut inner = self.lock();
                    inner.transferring = None;
                    let reason = format!(
                        "leadership transferred to {target_id} at epoch {}; old primary fenced",
                        status.epoch
                    );
                    self.fence_primary_locked(&mut inner, &reason);
                    return Ok(status);
                }
            }
            thread::sleep(Duration::from_millis(20));
        }
        self.fence_for_failed_transfer(
            target_id,
            &format!(
                "target did not become primary at higher epoch within {} ms",
                timeout.as_millis()
            ),
        );
        Err(HaError::Timeout(format!(
            "leadership transfer to {target_id} timed out; old primary fenced"
        )))
    }

    fn clear_transferring(&self) {
        let mut inner = self.lock();
        inner.transferring = None;
    }

    fn fence_for_failed_transfer(&self, target_id: &str, detail: &str) {
        let mut inner = self.lock();
        inner.transferring = None;
        let reason = format!("leadership transfer to {target_id} failed: {detail}");
        self.fence_primary_locked(&mut inner, &reason);
    }
}

fn send_error(stream: &mut HaStream, code: u16, msg: &str) {
    let _ = write_frame(stream, MSG_ERROR, &encode_error(code, msg));
}

pub(crate) fn ha_error_code(err: &HaError) -> u16 {
    match err {
        HaError::Fenced(_) => ERR_FENCED,
        HaError::Quorum(_) => ERR_QUORUM,
        HaError::Timeout(_) => ERR_QUORUM,
        HaError::Rejected(msg) if msg.contains("not a member") || msg.contains("not part of") => {
            ERR_NOT_MEMBER
        }
        HaError::Rejected(_) => ERR_BAD_REQUEST,
        HaError::InvalidArgument(_) | HaError::Protocol(_) => ERR_BAD_REQUEST,
        HaError::Io(_) | HaError::Corrupt(_) => ERR_INTERNAL,
    }
}

fn handle_connection(shared: Arc<PrimaryShared>, stream: TcpStream) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_write_timeout(Some(shared.io_timeout));
    let _ = stream.set_read_timeout(Some(shared.io_timeout));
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
    if shared.shutdown.load(Ordering::SeqCst) {
        return;
    }
    match tag {
        MSG_JOIN => handle_join(shared, stream, body),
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
        MSG_PREVOTE => {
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
            let reply = shared.pre_vote(&req);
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
        MSG_MEMBERSHIP_PREPARE | MSG_MEMBERSHIP_COMMIT => {
            let frame = match decode_membership_frame(&body) {
                Ok(f) => f,
                Err(msg) => {
                    send_error(&mut stream, ERR_BAD_REQUEST, &msg);
                    return;
                }
            };
            if let Err(err) = shared.check_auth(&frame.token) {
                send_error(&mut stream, err.code, &err.message);
                return;
            }
            let reply = if tag == MSG_MEMBERSHIP_PREPARE {
                shared.prepare_membership(frame.version, &frame.members)
            } else {
                shared.commit_membership(frame.version, &frame.members)
            };
            match reply {
                Ok(reply) => {
                    let _ = write_frame(
                        &mut stream,
                        MSG_MEMBERSHIP_OK,
                        &encode_membership_reply(&reply),
                    );
                }
                Err(err) => send_error(&mut stream, ha_error_code(&err), &err.to_string()),
            }
        }
        MSG_RECONFIG => {
            let req = match decode_reconfig(&body) {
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
            let result = match req.op {
                RECONFIG_ADD => shared
                    .add_member(&req.id, &req.addr, req.voter)
                    .map(|_| shared.status()),
                RECONFIG_REMOVE => shared.remove_member(&req.id).map(|_| shared.status()),
                RECONFIG_DRAIN => shared.drain(),
                RECONFIG_TRANSFER => shared.promote_other(&req.id),
                other => Err(HaError::InvalidArgument(format!(
                    "unknown reconfiguration operation {other}"
                ))),
            };
            match result {
                Ok(status) => {
                    let _ =
                        write_frame(&mut stream, MSG_RECONFIG_OK, &encode_status_reply(&status));
                }
                Err(err) => send_error(&mut stream, ha_error_code(&err), &err.to_string()),
            }
        }
        MSG_TRANSFER => {
            let req = match decode_transfer(&body) {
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
            let reply = TransferReply {
                accepted: false,
                message: "node is already a primary".to_string(),
            };
            let _ = write_frame(&mut stream, MSG_TRANSFER_OK, &encode_transfer_reply(&reply));
        }
        _ => send_error(&mut stream, ERR_BAD_REQUEST, "unknown HA message type"),
    }
}

fn send_snapshot(
    stream: &mut HaStream,
    start: &SnapshotStart,
    payload: &[u8],
) -> Result<(), HaError> {
    if start.total_len != payload.len() as u64 || crc32c(payload) != start.crc32c {
        return Err(HaError::Corrupt(
            "snapshot metadata does not match payload".to_string(),
        ));
    }
    write_frame(stream, MSG_SNAPSHOT_START, &encode_snapshot_start(start))
        .map_err(|e| HaError::Io(format!("send snapshot start: {e}")))?;
    for (idx, chunk) in payload.chunks(SNAPSHOT_CHUNK_LEN).enumerate() {
        let offset = (idx * SNAPSHOT_CHUNK_LEN) as u64;
        let frame = SnapshotChunk {
            offset,
            crc32c: crc32c(chunk),
            data: chunk.to_vec(),
        };
        write_frame(stream, MSG_SNAPSHOT_CHUNK, &encode_snapshot_chunk(&frame))
            .map_err(|e| HaError::Io(format!("send snapshot chunk: {e}")))?;
    }
    write_frame(
        stream,
        MSG_SNAPSHOT_END,
        &encode_snapshot_end(&SnapshotEnd {
            base_index: start.base_index,
            total_len: start.total_len,
            crc32c: start.crc32c,
        }),
    )
    .map_err(|e| HaError::Io(format!("send snapshot end: {e}")))?;
    Ok(())
}

fn send_aux_snapshot(shared: &PrimaryShared, stream: &mut HaStream) -> Result<(), HaError> {
    let aux = shared
        .aux_state
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let Some(aux) = aux else {
        return Ok(());
    };
    let payload = aux
        .export_aux_snapshot()
        .map_err(|e| HaError::Io(format!("export auxiliary snapshot: {e}")))?;
    if payload.len() as u64 > MAX_AUX_SNAPSHOT_BYTES {
        return Err(HaError::Corrupt(format!(
            "auxiliary snapshot {} exceeds limit {}",
            payload.len(),
            MAX_AUX_SNAPSHOT_BYTES
        )));
    }
    let crc = crc32c(&payload);
    let start = AuxStart {
        total_len: payload.len() as u64,
        crc32c: crc,
    };
    write_frame(stream, MSG_AUX_START, &encode_aux_start(&start))
        .map_err(|e| HaError::Io(format!("send aux snapshot start: {e}")))?;
    for (idx, chunk) in payload.chunks(SNAPSHOT_CHUNK_LEN).enumerate() {
        let frame = SnapshotChunk {
            offset: (idx * SNAPSHOT_CHUNK_LEN) as u64,
            crc32c: crc32c(chunk),
            data: chunk.to_vec(),
        };
        write_frame(stream, MSG_AUX_CHUNK, &encode_snapshot_chunk(&frame))
            .map_err(|e| HaError::Io(format!("send aux snapshot chunk: {e}")))?;
    }
    write_frame(
        stream,
        MSG_AUX_END,
        &encode_aux_end(&AuxEnd {
            total_len: start.total_len,
            crc32c: crc,
        }),
    )
    .map_err(|e| HaError::Io(format!("send aux snapshot end: {e}")))?;
    Ok(())
}

fn handle_join(shared: Arc<PrimaryShared>, mut stream: HaStream, body: Vec<u8>) {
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
    enum JoinAction {
        Resume(JoinReply, u64, Arc<AtomicBool>),
        Snapshot(SnapshotStart, Vec<u8>),
        Error(u16, String),
    }
    let mut tried_create = false;
    let action = loop {
        let mut inner = shared.lock();
        if shared.shutdown.load(Ordering::SeqCst) {
            return;
        }
        if let Some(reason) = &inner.fenced_reason {
            send_error(&mut stream, ERR_FENCED, reason);
            return;
        }
        if inner.state.fenced_primary {
            send_error(&mut stream, ERR_FENCED, "primary is fenced");
            return;
        }
        if req.epoch > inner.state.epoch {
            let reason = format!(
                "peer {} reported epoch {} > local epoch {}; fencing old primary",
                req.node_id, req.epoch, inner.state.epoch
            );
            inner.state.epoch = req.epoch;
            shared.fence_primary_locked(&mut inner, &reason);
            send_error(&mut stream, ERR_HIGHER_EPOCH, &reason);
            return;
        }
        let members = shared.active_members_locked(&inner);
        if req.node_id == shared.node_id || !members.iter().any(|m| m.id == req.node_id) {
            send_error(
                &mut stream,
                ERR_UNKNOWN_NODE,
                &format!("unknown or non-member replication node id {}", req.node_id),
            );
            return;
        }
        let current_last_index = inner
            .entries
            .last()
            .map(|e| e.index)
            .unwrap_or(inner.state.base_index);
        let has_aux = shared
            .aux_state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some();
        let baseline = if req.last_index == 0 {
            if req.local_lsn == inner.state.base_lsn && !(has_aux && inner.state.base_index > 0) {
                Some((
                    inner.state.base_index,
                    inner.state.base_log_epoch,
                    inner.state.base_lsn,
                ))
            } else if req.local_lsn > inner.state.base_lsn {
                inner
                    .entries
                    .iter()
                    .rev()
                    .find(|e| e.primary_lsn == req.local_lsn)
                    .map(|e| (e.index, e.epoch, e.primary_lsn))
            } else {
                None
            }
        } else if req.last_index > current_last_index || req.last_index < inner.state.base_index {
            None
        } else if req.last_index == inner.state.base_index {
            if req.local_lsn == inner.state.base_lsn {
                Some((
                    inner.state.base_index,
                    inner.state.base_log_epoch,
                    inner.state.base_lsn,
                ))
            } else {
                None
            }
        } else {
            let pos = (req.last_index - inner.state.base_index - 1) as usize;
            inner.entries.get(pos).and_then(|e| {
                if e.index == req.last_index && e.primary_lsn == req.local_lsn {
                    Some((e.index, e.epoch, e.primary_lsn))
                } else {
                    None
                }
            })
        };
        let Some((baseline_index, baseline_log_epoch, baseline_lsn)) = baseline else {
            let msg = format!(
                "standby {} at index {} lsn {} cannot resume from primary base index {} lsn {} / last index {} lsn {}; snapshot bootstrap required",
                req.node_id,
                req.last_index,
                req.local_lsn,
                inner.state.base_index,
                inner.state.base_lsn,
                current_last_index,
                inner
                    .entries
                    .last()
                    .map(|e| e.primary_lsn)
                    .unwrap_or(inner.state.base_lsn)
            );
            inner.last_error = msg.clone();
            let snapshot = if let Some(snap_meta) = inner.state.snapshot {
                match read_snapshot_file_with_encryption(
                    &shared.state_dir,
                    shared.encryption.as_ref(),
                ) {
                    Ok(Some((meta, payload)))
                        if meta == snap_meta
                            && meta.index == inner.state.base_index
                            && meta.lsn == inner.state.base_lsn
                            && meta.log_epoch == inner.state.base_log_epoch =>
                    {
                        JoinAction::Snapshot(
                            SnapshotStart {
                                epoch: inner.state.epoch,
                                base_index: meta.index,
                                base_lsn: meta.lsn,
                                base_log_epoch: meta.log_epoch,
                                total_len: payload.len() as u64,
                                crc32c: meta.crc32c,
                                state_checksum: meta.state_checksum,
                                primary_id: shared.node_id.clone(),
                            },
                            payload,
                        )
                    }
                    Ok(_) => JoinAction::Error(
                        ERR_INTERNAL,
                        "HA snapshot file is missing or does not match committed state".to_string(),
                    ),
                    Err(err) => {
                        JoinAction::Error(ERR_INTERNAL, format!("HA snapshot unreadable: {err}"))
                    }
                }
            } else if !tried_create {
                drop(inner);
                tried_create = true;
                match shared.snapshot_engine.compact(&shared) {
                    Ok(Some(_)) => continue,
                    Ok(None) => {
                        let mut inner = shared.lock();
                        inner.last_error = msg.clone();
                        break JoinAction::Error(
                            ERR_RESNAPSHOT,
                            format!("{msg}; snapshot creation deferred (state changed)"),
                        );
                    }
                    Err(err) => {
                        let mut inner = shared.lock();
                        inner.last_error = format!("snapshot creation failed: {err}");
                        break JoinAction::Error(
                            ERR_INTERNAL,
                            format!("automatic snapshot creation failed: {err}"),
                        );
                    }
                }
            } else {
                JoinAction::Error(ERR_RESNAPSHOT, msg)
            };
            drop(inner);
            match snapshot {
                JoinAction::Snapshot(start, payload) => {
                    if let Err(err) = send_aux_snapshot(&shared, &mut stream) {
                        eprintln!(
                            "axion-ha primary: auxiliary snapshot send to {} failed: {err}",
                            req.node_id
                        );
                        send_error(&mut stream, ERR_INTERNAL, &err.to_string());
                        return;
                    }
                    if let Err(err) = send_snapshot(&mut stream, &start, &payload) {
                        eprintln!(
                            "axion-ha primary: snapshot send to {} failed: {err}",
                            req.node_id
                        );
                    }
                    return;
                }
                JoinAction::Error(code, msg) => {
                    send_error(&mut stream, code, &msg);
                    return;
                }
                JoinAction::Resume(..) => unreachable!(),
            }
        };
        inner.next_conn_id = inner.next_conn_id.wrapping_add(1).max(1);
        let conn_id = inner.next_conn_id;
        let stop = Arc::new(AtomicBool::new(false));
        let session_epoch = inner.state.epoch;
        if let Some(old) = inner.sessions.insert(
            req.node_id.clone(),
            ReplicaSession {
                conn_id,
                epoch: session_epoch,
                acked_index: baseline_index,
                acked_lsn: baseline_lsn,
                alive: true,
                stop: Arc::clone(&stop),
            },
        ) {
            old.stop.store(true, Ordering::SeqCst);
        }
        inner.state.last_log_epoch = inner
            .entries
            .last()
            .map(|e| e.epoch)
            .unwrap_or(inner.state.base_log_epoch);
        let reply = JoinReply {
            epoch: inner.state.epoch,
            baseline_index,
            baseline_log_epoch,
            baseline_lsn,
            primary_id: shared.node_id.clone(),
        };
        break JoinAction::Resume(reply, conn_id, stop);
    };
    let JoinAction::Resume(reply, conn_id, stop) = action else {
        return;
    };
    if write_frame(&mut stream, MSG_HELLO_OK, &encode_join_reply(&reply)).is_err() {
        shared.remove_session(&req.node_id, conn_id);
        return;
    }
    joined_session(
        Arc::clone(&shared),
        req.node_id.clone(),
        conn_id,
        Arc::clone(&stop),
        stream,
        reply.baseline_index,
    );
    shared.remove_session(&req.node_id, conn_id);
    stop.store(true, Ordering::SeqCst);
}

fn joined_session(
    shared: Arc<PrimaryShared>,
    node_id: String,
    conn_id: u64,
    stop: Arc<AtomicBool>,
    mut stream: HaStream,
    baseline_index: u64,
) {
    let _ = stream.set_write_timeout(Some(shared.io_timeout));
    let _ = stream.set_read_timeout(Some(Duration::from_millis(2)));
    let mut sent = baseline_index;
    let mut last_heartbeat = Instant::now()
        .checked_sub(shared.heartbeat_interval)
        .unwrap_or_else(Instant::now);
    'session: loop {
        if shared.shutdown.load(Ordering::SeqCst)
            || stop.load(Ordering::SeqCst)
            || shared.check_fenced().is_err()
        {
            break;
        }
        // Push any newly committed entries.
        loop {
            let next = {
                let inner = shared.lock();
                let stop_alive = match inner.sessions.get(&node_id) {
                    Some(s) if s.conn_id == conn_id && s.alive => Arc::clone(&s.stop),
                    _ => return,
                };
                if stop_alive.load(Ordering::SeqCst)
                    || inner.fenced_reason.is_some()
                    || inner.state.fenced_primary
                {
                    return;
                }
                let Some(next_idx) = sent.checked_add(1) else {
                    return;
                };
                if next_idx <= inner.state.base_index {
                    return;
                }
                let pos = (next_idx - inner.state.base_index - 1) as usize;
                inner.entries.get(pos).cloned()
            };
            let Some(entry) = next else {
                break;
            };
            let frame = EntryFrame {
                index: entry.index,
                epoch: entry.epoch,
                primary_lsn: entry.primary_lsn,
                payload: entry.payload,
            };
            if write_frame(&mut stream, MSG_ENTRY, &encode_entry(&frame)).is_err() {
                break 'session;
            }
            sent = entry.index;
        }
        let now = Instant::now();
        if now.saturating_duration_since(last_heartbeat) >= shared.heartbeat_interval {
            let hb = {
                let inner = shared.lock();
                if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                    return;
                }
                HeartbeatFrame {
                    epoch: inner.state.epoch,
                    leader_id: shared.node_id.clone(),
                    last_index: inner.state.last_index,
                    last_log_epoch: inner.state.last_log_epoch,
                    local_lsn: inner.local_lsn,
                    membership_version: inner.state.membership_version,
                    members: shared.members_locked(&inner),
                    joint_membership: inner.state.joint_membership.clone(),
                }
            };
            if write_frame(&mut stream, MSG_HEARTBEAT, &encode_heartbeat(&hb)).is_err() {
                break 'session;
            }
            last_heartbeat = now;
        }
        match read_frame(&mut stream) {
            Ok((MSG_ACK, ack_body)) => {
                if let Ok(ack) = decode_ack(&ack_body) {
                    let mut inner = shared.lock();
                    let current_epoch = inner.state.epoch;
                    let ack_lsn_valid = if ack.last_index == inner.state.base_index {
                        ack.local_lsn == inner.state.base_lsn
                    } else if ack.last_index > inner.state.base_index {
                        let pos = (ack.last_index - inner.state.base_index - 1) as usize;
                        inner.entries.get(pos).is_some_and(|e| {
                            e.index == ack.last_index && e.primary_lsn == ack.local_lsn
                        })
                    } else {
                        false
                    };
                    if ack_lsn_valid {
                        if let Some(session) = inner.sessions.get_mut(&node_id) {
                            if session.conn_id == conn_id
                                && session.epoch == ack.epoch
                                && ack.epoch == current_epoch
                            {
                                if ack.last_index > session.acked_index {
                                    session.acked_index = ack.last_index;
                                    session.acked_lsn = ack.local_lsn;
                                }
                                shared.cv.notify_all();
                            }
                        }
                    }
                }
            }
            Ok((MSG_ERROR, _)) => break,
            Ok(_) => break,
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
            Err(_) => break,
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
}

fn compact_with_engine<E>(
    shared: &PrimaryShared,
    engine: &Arc<Mutex<TableEngine<E>>>,
) -> Result<Option<SnapshotMeta>, HaError>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    let guard = engine
        .lock()
        .map_err(|_| HaError::Io("engine mutex poisoned".to_string()))?;
    let mut inner = shared.lock();
    if let Some(reason) = &inner.fenced_reason {
        return Err(HaError::Fenced(reason.clone()));
    }
    if inner.state.fenced_primary {
        return Err(HaError::Fenced("primary is fenced".to_string()));
    }
    let lsn = inner.local_lsn;
    if guard.store().latest_lsn() != lsn {
        return Ok(None);
    }
    let index = inner.state.last_index;
    if inner.entries.is_empty()
        && inner.state.snapshot.is_some()
        && inner.state.base_index == index
        && inner.state.base_lsn == lsn
    {
        return Ok(inner.state.snapshot);
    }
    let log_epoch = inner
        .entries
        .last()
        .map(|e| e.epoch)
        .unwrap_or(inner.state.base_log_epoch);
    let (snap_lsn, payload) = guard
        .store()
        .export_snapshot_bytes()
        .map_err(|e| HaError::Io(format!("export HA snapshot: {e}")))?;
    if snap_lsn != lsn {
        return Ok(None);
    }
    let state_checksum = guard
        .store()
        .committed_state_checksum()
        .map_err(|e| HaError::Io(format!("snapshot state checksum: {e}")))?;
    let meta = SnapshotMeta {
        index,
        lsn: snap_lsn,
        log_epoch,
        bytes: payload.len() as u64,
        crc32c: crc32c(&payload),
        state_checksum,
    };
    drop(guard);
    write_snapshot_file_with_encryption(
        &shared.state_dir,
        &meta,
        &payload,
        shared.encryption.as_ref(),
    )?;
    let mut new_state = inner.state.clone();
    new_state.base_index = meta.index;
    new_state.base_lsn = meta.lsn;
    new_state.base_log_epoch = meta.log_epoch;
    new_state.snapshot = Some(meta);
    new_state.compactions = new_state.compactions.saturating_add(1);
    save_state_with_encryption(&shared.state_dir, &new_state, shared.encryption.as_ref())?;
    let retained: Vec<LogEntry> = inner
        .entries
        .iter()
        .filter(|e| e.index > meta.index)
        .cloned()
        .collect();
    if let Err(err) =
        write_log_atomic_with_encryption(&shared.log_path, &retained, shared.encryption.as_ref())
    {
        let reason = format!("failed to compact HA log: {err}");
        inner.state = new_state;
        shared.fence_primary_locked(&mut inner, &reason);
        return Err(HaError::Io(reason));
    }
    inner.state = new_state;
    inner.entries = retained;
    for session in inner.sessions.values_mut() {
        if session.alive && session.acked_index < meta.index {
            session.alive = false;
            session.stop.store(true, Ordering::SeqCst);
        }
    }
    shared.cv.notify_all();
    Ok(Some(meta))
}

fn compaction_loop<E>(
    engine: Arc<Mutex<TableEngine<E>>>,
    shared: Arc<PrimaryShared>,
    shutdown: Arc<AtomicBool>,
) where
    E: Environment + Send + 'static,
    E::File: Send,
{
    loop {
        let mut slept = Duration::ZERO;
        while slept < Duration::from_millis(25) {
            if shutdown.load(Ordering::SeqCst) {
                return;
            }
            thread::sleep(Duration::from_millis(5));
            slept += Duration::from_millis(5);
        }
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        let needs = {
            let inner = shared.lock();
            if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                continue;
            }
            let entries = inner.entries.len() as u64;
            let bytes = log_file_len(&shared.log_path);
            (shared.compact_after_entries > 0 && entries >= shared.compact_after_entries as u64)
                || (shared.compact_after_bytes > 0 && bytes >= shared.compact_after_bytes)
        };
        if needs {
            if let Err(err) = compact_with_engine(&shared, &engine) {
                if !matches!(err, HaError::Fenced(_)) {
                    eprintln!("axion-ha primary: log compaction failed: {err}");
                }
            }
        }
    }
}

fn recover_membership_log_entries(
    state: &mut NodeState,
    entries: &mut Vec<LogEntry>,
    peers: &[crate::HaPeer],
    log_path: &std::path::Path,
    encryption: Option<&crate::HaEncryption>,
) -> Result<(), HaError> {
    let mut changed = false;
    if let Some(joint) = state.joint_membership.clone() {
        if joint.version <= state.membership_version {
            return Err(HaError::Corrupt(format!(
                "joint membership version {} <= committed {} on startup",
                joint.version, state.membership_version
            )));
        }
        if joint.old_members != crate::effective_members(peers, state) {
            return Err(HaError::Corrupt(
                "persisted joint membership old config does not match committed membership"
                    .to_string(),
            ));
        }
        // A Final/Abort whose local state commit never became durable is
        // uncommitted; discard its trailing log record and stay in joint phase.
        while let Some(last) = entries.last() {
            match decode_membership_log_payload(&last.payload)? {
                Some(rec)
                    if matches!(
                        rec.phase,
                        crate::MembershipLogPhase::Final | crate::MembershipLogPhase::Abort
                    ) && rec.version == joint.version
                        && rec.new_members == joint.new_members =>
                {
                    entries.pop();
                    changed = true;
                }
                _ => break,
            }
        }
        let joint_record = crate::MembershipLogRecord {
            phase: crate::MembershipLogPhase::Joint,
            version: joint.version,
            old_members: joint.old_members.clone(),
            new_members: joint.new_members.clone(),
        };
        let has_joint = entries.iter().any(|e| {
            decode_membership_log_payload(&e.payload)
                .ok()
                .flatten()
                .is_some_and(|rec| rec == joint_record)
        });
        if !has_joint {
            let index = entries
                .last()
                .map(|e| e.index)
                .unwrap_or(state.base_index)
                .checked_add(1)
                .ok_or_else(|| HaError::Corrupt("HA log index overflow".to_string()))?;
            let lsn = entries
                .last()
                .map(|e| e.primary_lsn)
                .unwrap_or(state.local_lsn.max(state.base_lsn));
            entries.push(LogEntry {
                index,
                epoch: state.epoch,
                primary_lsn: lsn,
                payload: encode_membership_log_payload(&joint_record),
            });
            changed = true;
        }
        if state.pending_membership.take().is_some() {
            changed = true;
        }
    } else {
        loop {
            let Some(last) = entries.last() else {
                break;
            };
            let Some(rec) = decode_membership_log_payload(&last.payload)? else {
                break;
            };
            if rec.version <= state.membership_version {
                break;
            }
            match rec.phase {
                crate::MembershipLogPhase::Final => {
                    entries.pop();
                    changed = true;
                }
                crate::MembershipLogPhase::Abort => {
                    // State already committed the rollback (no active joint
                    // config); keep Joint+Abort log history as the committed
                    // abort marker.
                    break;
                }
                crate::MembershipLogPhase::Joint => {
                    if rec.version != state.membership_version.saturating_add(1)
                        || rec.old_members != crate::effective_members(peers, state)
                    {
                        return Err(HaError::Corrupt(
                            "uncommitted joint membership log record is inconsistent with committed state"
                                .to_string(),
                        ));
                    }
                    state.joint_membership = Some(crate::JointMembership {
                        version: rec.version,
                        old_members: rec.old_members,
                        new_members: rec.new_members,
                    });
                    changed = true;
                    break;
                }
            }
        }
        if state.pending_membership.take().is_some() {
            changed = true;
        }
    }
    if changed {
        write_log_atomic_with_encryption(log_path, entries, encryption)?;
    }
    Ok(())
}

pub struct HaPrimary {
    shared: Arc<PrimaryShared>,
    shutdown: Arc<AtomicBool>,
    local_addr: SocketAddr,
    threads: Vec<JoinHandle<()>>,
}

impl HaPrimary {
    pub fn start<E>(engine: Arc<Mutex<TableEngine<E>>>, cfg: HaConfig) -> Result<Self, HaError>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        Self::start_with_aux(engine, cfg, None)
    }

    /// Starts a primary registering optional opaque auxiliary state for snapshot bootstrap.
    pub fn start_with_aux<E>(
        engine: Arc<Mutex<TableEngine<E>>>,
        cfg: HaConfig,
        aux: Option<Arc<dyn crate::HaAuxState>>,
    ) -> Result<Self, HaError>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        let _static_quorum = crate::validate_quorum(&cfg)?;
        let tls = cfg.tls_settings().build()?;
        let (promote, force_promote) = match &cfg.role {
            HaRole::Primary {
                promote,
                force_promote,
            } => (*promote, *force_promote),
            HaRole::Standby => {
                return Err(HaError::InvalidArgument(
                    "HaPrimary requires primary role".to_string(),
                ))
            }
        };
        if force_promote && !promote {
            return Err(HaError::InvalidArgument(
                "force_promote requires promote=true".to_string(),
            ));
        }
        std::fs::create_dir_all(&cfg.state_dir)
            .map_err(|e| HaError::Io(format!("create state dir: {e}")))?;
        let token = cfg.token.clone().unwrap_or_default();
        let store_lsn = {
            let guard = engine
                .lock()
                .map_err(|_| HaError::Io("engine mutex poisoned".to_string()))?;
            guard.store().latest_lsn()
        };
        let mut state = match load_state_with_encryption(&cfg.state_dir, cfg.encryption.as_ref())? {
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
                s
            }
            None => {
                let role = if promote { ROLE_STANDBY } else { ROLE_PRIMARY };
                NodeState::new(cfg.node_id.clone(), role, 1, store_lsn)
            }
        };
        if promote && state.role == ROLE_PRIMARY {
            return Err(HaError::InvalidArgument(
                "data directory is already a primary; --promote is only for a standby".to_string(),
            ));
        }
        let (old_quorum, new_quorum) =
            crate::state_quorums(&cfg.peers, &state, cfg.auto_election, cfg.sync_replicas)?;
        if !crate::candidate_is_voter(&cfg.peers, &state, &cfg.node_id) {
            return Err(HaError::Corrupt(format!(
                "node {} is not a voter in persisted membership version {}",
                cfg.node_id, state.membership_version
            )));
        }
        state.pending_membership = None;
        let is_promotion = state.role == ROLE_STANDBY;
        if is_promotion {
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
                        "pending replication state does not match engine LSN {store_lsn}"
                    )));
                }
            }
            if state.local_lsn != store_lsn {
                return Err(HaError::Corrupt(format!(
                    "standby state LSN {} differs from engine LSN {store_lsn}; cannot promote without re-bootstrap",
                    state.local_lsn
                )));
            }
            let target_epoch = state
                .epoch
                .checked_add(1)
                .ok_or_else(|| HaError::InvalidArgument("epoch overflow".to_string()))?;
            if force_promote {
                state.epoch = target_epoch;
            } else {
                let voters = crate::active_members(&cfg.peers, &state);
                let old_ids: BTreeSet<String> = crate::effective_members(&cfg.peers, &state)
                    .into_iter()
                    .filter(|m| m.voter)
                    .map(|m| m.id)
                    .collect();
                let new_ids: Option<BTreeSet<String>> = state.joint_membership.as_ref().map(|j| {
                    j.new_members
                        .iter()
                        .filter(|m| m.voter)
                        .map(|m| m.id.clone())
                        .collect()
                });
                let mut grants_old = usize::from(old_ids.contains(&cfg.node_id));
                let mut grants_new = new_ids
                    .as_ref()
                    .map(|ids| usize::from(ids.contains(&cfg.node_id)))
                    .unwrap_or(grants_old);
                let mut max_observed_epoch = state.epoch;
                let mut denied_reasons = Vec::new();
                for peer in voters.iter().filter(|m| m.voter && m.id != cfg.node_id) {
                    let req = VoteRequest {
                        token: token.clone(),
                        candidate_id: cfg.node_id.clone(),
                        target_epoch,
                        last_index: state.last_index,
                        last_log_epoch: state.last_log_epoch,
                    };
                    match crate::send_vote(&peer.addr, &req, cfg.io_timeout, tls.as_ref()) {
                        Ok(reply) => {
                            if reply.epoch > max_observed_epoch {
                                max_observed_epoch = reply.epoch;
                            }
                            if reply.granted {
                                if old_ids.contains(&peer.id) {
                                    grants_old += 1;
                                }
                                if new_ids.as_ref().is_some_and(|ids| ids.contains(&peer.id)) {
                                    grants_new += 1;
                                }
                            } else {
                                denied_reasons.push(format!(
                                    "{} denied: {} (epoch {})",
                                    peer.id, reply.reason, reply.epoch
                                ));
                            }
                        }
                        Err(err) => denied_reasons.push(format!("{}: {err}", peer.id)),
                    }
                }
                let new_need = new_quorum.as_ref().map(|q| q.majority).unwrap_or(0);
                let new_ok = new_quorum.is_none() || grants_new >= new_need;
                if max_observed_epoch > target_epoch || grants_old < old_quorum.majority || !new_ok
                {
                    if max_observed_epoch > state.epoch {
                        state.epoch = max_observed_epoch;
                        state.voted_for.clear();
                        let _ = save_state_with_encryption(
                            &cfg.state_dir,
                            &state,
                            cfg.encryption.as_ref(),
                        );
                    }
                    return Err(HaError::Quorum(format!(
                        "promotion vote failed: old {grants_old}/{} new {grants_new}/{new_need} grants (target epoch {target_epoch}); {}",
                        old_quorum.majority,
                        denied_reasons.join("; ")
                    )));
                }
                state.epoch = target_epoch;
            }
            state.role = ROLE_PRIMARY;
            state.voted_for = cfg.node_id.clone();
            state.fenced_primary = false;
            state.force_single = force_promote;
            state.base_index = state.last_index;
            state.base_lsn = store_lsn;
            state.base_log_epoch = state.last_log_epoch;
            state.local_lsn = store_lsn;
            state.pending = None;
            state.snapshot = None;
            save_state_with_encryption(&cfg.state_dir, &state, cfg.encryption.as_ref())?;
            reset_log_with_encryption(&log_path(&cfg.state_dir), cfg.encryption.as_ref())?;
            remove_snapshot_file(&cfg.state_dir)?;
        } else {
            if state.fenced_primary {
                return Err(HaError::Fenced(
                    "primary data directory is fenced; restore a fresh backup or promote a standby"
                        .to_string(),
                ));
            }
            if state.role != ROLE_PRIMARY {
                return Err(HaError::Corrupt(
                    "invalid non-primary state for primary startup".to_string(),
                ));
            }
            if state.epoch == 0 {
                state.epoch = 1;
            }
            state.voted_for = cfg.node_id.clone();
            state.pending = None;
            state.local_lsn = store_lsn;
            if !log_path(&cfg.state_dir).exists() {
                reset_log_with_encryption(&log_path(&cfg.state_dir), cfg.encryption.as_ref())?;
            }
        }

        let log_path_buf = log_path(&cfg.state_dir);
        let mut entries = read_log_with_encryption(&log_path_buf, cfg.encryption.as_ref())?;
        let base_index = state.base_index;
        let base_lsn = state.base_lsn;
        // Recover a crash after state/snapshot commit but before log compaction
        // (or after compaction) by dropping entries covered by the base snapshot.
        if entries.iter().any(|e| e.index <= base_index) {
            if let Some(at_base) = entries.iter().find(|e| e.index == base_index) {
                if at_base.primary_lsn != base_lsn {
                    return Err(HaError::Corrupt(format!(
                        "HA log entry at base index {base_index} has LSN {}, state base LSN is {base_lsn}",
                        at_base.primary_lsn
                    )));
                }
            }
            entries.retain(|e| e.index > base_index);
            write_log_atomic_with_encryption(&log_path_buf, &entries, cfg.encryption.as_ref())?;
        }
        if let Some(snap) = &state.snapshot {
            let Some((meta, _payload)) =
                read_snapshot_file_with_encryption(&cfg.state_dir, cfg.encryption.as_ref())?
            else {
                return Err(HaError::Corrupt(format!(
                    "HA state references snapshot at index {} but snapshot file is missing",
                    snap.index
                )));
            };
            if meta != *snap
                || meta.index != state.base_index
                || meta.lsn != state.base_lsn
                || meta.log_epoch != state.base_log_epoch
            {
                return Err(HaError::Corrupt(format!(
                    "HA snapshot metadata mismatch for base index {} lsn {}",
                    state.base_index, state.base_lsn
                )));
            }
        }
        recover_membership_log_entries(
            &mut state,
            &mut entries,
            &cfg.peers,
            &log_path_buf,
            cfg.encryption.as_ref(),
        )?;
        crate::state_quorums(&cfg.peers, &state, cfg.auto_election, cfg.sync_replicas)?;
        if let Some(first) = entries.first() {
            if first.index != base_index.saturating_add(1) {
                if first.index > base_index.saturating_add(1) {
                    return Err(HaError::Corrupt(format!(
                        "HA log first index {} does not follow base index {base_index}",
                        first.index
                    )));
                }
                return Err(HaError::Corrupt(format!(
                    "HA log first index {} does not follow base index {base_index}",
                    first.index
                )));
            }
            let first_is_membership = is_non_lsn_payload(&first.payload)?;
            let expected_lsn = if first_is_membership {
                base_lsn
            } else {
                base_lsn.saturating_add(1)
            };
            if first.primary_lsn != expected_lsn {
                return Err(HaError::Corrupt(format!(
                    "HA log first LSN {} does not follow base LSN {base_lsn}",
                    first.primary_lsn
                )));
            }
        }
        let mut log_last_lsn = entries.last().map(|e| e.primary_lsn).unwrap_or(base_lsn);
        let mut log_last_index = entries.last().map(|e| e.index).unwrap_or(base_index);
        let mut log_last_epoch = entries
            .last()
            .map(|e| e.epoch)
            .unwrap_or(state.base_log_epoch);
        {
            let mut guard = engine
                .lock()
                .map_err(|_| HaError::Io("engine mutex poisoned".to_string()))?;
            let store_lsn = guard.store().latest_lsn();
            if store_lsn < log_last_lsn {
                for entry in entries.iter().filter(|e| e.primary_lsn > store_lsn) {
                    if is_non_lsn_payload(&entry.payload)? {
                        continue;
                    }
                    let current = guard.store().latest_lsn();
                    if entry.primary_lsn != current.saturating_add(1) {
                        return Err(HaError::Corrupt(format!(
                            "HA log LSN gap during replay: engine {current}, log {}",
                            entry.primary_lsn
                        )));
                    }
                    let applied = guard
                        .store_mut()
                        .apply_replicated_wal_frame(&entry.payload)
                        .map_err(|e| HaError::Io(format!("replay HA log into LSM: {e}")))?;
                    if applied != entry.primary_lsn {
                        return Err(HaError::Corrupt(format!(
                            "replayed log LSN {applied} != recorded {}",
                            entry.primary_lsn
                        )));
                    }
                }
                guard
                    .store_mut()
                    .flush()
                    .map_err(|e| HaError::Io(format!("flush replayed LSM WAL: {e}")))?;
            } else if store_lsn > log_last_lsn {
                let prefix = guard.store().storage_prefix().to_string();
                let frames = if let Some(mut env) = guard.take_owned_env() {
                    let result =
                        crate::scan_wal_frames_env(&mut env, &prefix, log_last_lsn, store_lsn);
                    guard.restore_owned_env(env);
                    result?
                } else {
                    crate::scan_wal_frames(&cfg.state_dir, &prefix, log_last_lsn, store_lsn)?
                };
                let mut expect = log_last_lsn.saturating_add(1);
                let mut new_entries = Vec::new();
                for (lsn, payload) in frames {
                    if lsn != expect {
                        return Err(HaError::Corrupt(format!(
                            "unrecoverable WAL tail: expected LSN {expect}, found {lsn}"
                        )));
                    }
                    log_last_index = log_last_index.saturating_add(1);
                    new_entries.push(LogEntry {
                        index: log_last_index,
                        epoch: state.epoch,
                        primary_lsn: lsn,
                        payload,
                    });
                    expect = expect.saturating_add(1);
                }
                if expect != store_lsn.saturating_add(1) {
                    return Err(HaError::Corrupt(format!(
                        "unrecoverable unlogged LSM state: WAL ends at {}, engine at {store_lsn}",
                        expect.saturating_sub(1)
                    )));
                }
                if !new_entries.is_empty() {
                    append_log_with_encryption(
                        &log_path(&cfg.state_dir),
                        &new_entries,
                        cfg.encryption.as_ref(),
                    )?;
                    entries.extend(new_entries);
                }
                log_last_lsn = store_lsn;
                log_last_epoch = state.epoch;
            }
            let final_lsn = guard.store().latest_lsn();
            if final_lsn != log_last_lsn {
                return Err(HaError::Corrupt(format!(
                    "engine LSN {final_lsn} does not match HA log LSN {log_last_lsn} after recovery"
                )));
            }
        }
        state.last_index = log_last_index;
        state.last_log_epoch = log_last_epoch;
        state.local_lsn = log_last_lsn;
        if cfg.auto_election {
            state.lease_epoch = state.epoch;
            state.lease_expires_at_ms = crate::now_unix_ms()
                .saturating_add(cfg.leader_lease.as_millis().min(u64::MAX as u128) as u64);
        }
        save_state_with_encryption(&cfg.state_dir, &state, cfg.encryption.as_ref())?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let state_lease_expires = state.lease_expires_at_ms;
        let shared = Arc::new(PrimaryShared {
            node_id: cfg.node_id.clone(),
            token: token.clone(),
            peers: cfg.peers.clone(),
            sync_replicas: cfg.sync_replicas,
            quorum_timeout: cfg.quorum_timeout,
            io_timeout: cfg.io_timeout,
            state_dir: cfg.state_dir.clone(),
            log_path: log_path(&cfg.state_dir),
            tls,
            compact_after_entries: cfg.compact_after_entries,
            compact_after_bytes: cfg.compact_after_bytes,
            auto_election: cfg.auto_election,
            heartbeat_interval: cfg.heartbeat_interval.max(Duration::from_millis(10)),
            leader_lease: cfg.leader_lease,
            encryption: cfg.encryption.clone(),
            snapshot_engine: Arc::new(EngineSnapshot {
                engine: Arc::clone(&engine),
            }),
            aux_state: Mutex::new(aux),
            reconfig_lock: Mutex::new(()),
            inner: Mutex::new(PrimaryInner {
                state,
                entries,
                sessions: BTreeMap::new(),
                next_conn_id: 0,
                fenced_reason: None,
                local_lsn: log_last_lsn,
                last_error: String::new(),
                lease_until: cfg.auto_election.then(|| Instant::now() + cfg.leader_lease),
                lease_epoch: 0,
                lease_persisted_ms: state_lease_expires,
                lease_renewals: 0,
                transferring: None,
                membership_changing: false,
            }),
            cv: Condvar::new(),
            shutdown: Arc::clone(&shutdown),
        });

        if is_promotion {
            shared
                .snapshot_engine
                .compact(&shared)
                .map_err(|e| HaError::Io(format!("post-promotion snapshot failed: {e}")))?;
        }

        let local_epoch = {
            let mut inner = shared.lock();
            let epoch = inner.state.epoch;
            if inner.lease_until.is_some() {
                inner.lease_epoch = epoch;
            }
            epoch
        };
        let probe_timeout = cfg.io_timeout.min(Duration::from_millis(250));
        let startup_members = {
            let inner = shared.lock();
            shared.active_members_locked(&inner)
        };
        for peer in startup_members.iter().filter(|m| m.id != cfg.node_id) {
            if let Ok(status) = crate::query_status_hint_tls(
                &peer.addr,
                &token,
                probe_timeout,
                shared.tls.as_ref(),
                &cfg.node_id,
                local_epoch,
            ) {
                let competing = status.epoch > local_epoch
                    || (status.role == ROLE_PRIMARY
                        && status.node_id != cfg.node_id
                        && status.epoch >= local_epoch
                        && !status.fenced);
                if competing {
                    let reason = format!(
                        "peer {} reports epoch {} role {}; local primary epoch {} is stale (fenced)",
                        peer.id,
                        status.epoch,
                        status.role_str(),
                        local_epoch
                    );
                    let mut inner = shared.lock();
                    shared.fence_primary_locked(&mut inner, &reason);
                    return Err(HaError::Fenced(reason));
                }
            }
        }

        let listener = crate::bind_ha_listener(&cfg.listen)?;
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
                        thread::spawn(move || handle_connection(conn_shared, stream));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(15));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => thread::sleep(Duration::from_millis(15)),
                }
            }
        });
        let probe_shared = Arc::clone(&shared);
        let probe_shutdown = Arc::clone(&shutdown);
        let probe_interval = if shared.auto_election {
            cfg.probe_interval
                .min(shared.heartbeat_interval)
                .max(Duration::from_millis(20))
        } else {
            cfg.probe_interval.max(Duration::from_millis(20))
        };
        let probe_token = token.clone();
        let probe_handle = thread::spawn(move || {
            let mut first_probe = true;
            loop {
                if !first_probe {
                    let mut slept = Duration::ZERO;
                    while slept < probe_interval {
                        if probe_shutdown.load(Ordering::SeqCst) {
                            return;
                        }
                        let step = Duration::from_millis(20).min(probe_interval - slept);
                        thread::sleep(step);
                        slept += step;
                    }
                }
                first_probe = false;
                if probe_shutdown.load(Ordering::SeqCst) {
                    return;
                }
                let (local_epoch, members, old_voter_ids, new_voter_ids, fenced) = {
                    let inner = probe_shared.lock();
                    let members = probe_shared.active_members_locked(&inner);
                    let old_ids: BTreeSet<String> = probe_shared
                        .members_locked(&inner)
                        .into_iter()
                        .filter(|m| m.voter)
                        .map(|m| m.id)
                        .collect();
                    let new_ids = inner.state.joint_membership.as_ref().map(|j| {
                        j.new_members
                            .iter()
                            .filter(|m| m.voter)
                            .map(|m| m.id.clone())
                            .collect::<BTreeSet<String>>()
                    });
                    (
                        inner.state.epoch,
                        members,
                        old_ids,
                        new_ids,
                        inner.fenced_reason.is_some() || inner.state.fenced_primary,
                    )
                };
                if fenced {
                    // A fenced primary must not send leader hints/probes that
                    // could suppress elections in the surviving majority.
                    continue;
                }
                let voter_count = members.iter().filter(|m| m.voter).count().max(1);
                let peer_count = voter_count.saturating_sub(1).max(1);
                let timeout = if probe_shared.auto_election {
                    (probe_shared.leader_lease / (2 * peer_count as u32))
                        .max(Duration::from_millis(15))
                        .min(probe_shared.io_timeout)
                } else {
                    Duration::from_millis(250).min(probe_shared.io_timeout)
                };
                let mut reachable_ids: BTreeSet<String> = BTreeSet::new();
                let mut competing_reason: Option<String> = None;
                for member in members.iter().filter(|m| m.id != probe_shared.node_id) {
                    if let Ok(status) = crate::query_status_hint_tls(
                        &member.addr,
                        &probe_token,
                        timeout,
                        probe_shared.tls.as_ref(),
                        &probe_shared.node_id,
                        local_epoch,
                    ) {
                        let competing = status.epoch > local_epoch
                            || (status.role == ROLE_PRIMARY
                                && status.node_id != probe_shared.node_id
                                && status.epoch >= local_epoch
                                && !status.fenced);
                        if competing {
                            competing_reason = Some(format!(
                            "observed peer {} at epoch {} role {}; fencing stale primary epoch {}",
                            member.id,
                            status.epoch,
                            status.role_str(),
                            local_epoch
                        ));
                            break;
                        }
                        if member.voter && status.epoch >= local_epoch {
                            reachable_ids.insert(member.id.clone());
                        }
                    }
                }
                let mut inner = probe_shared.lock();
                if let Some(reason) = competing_reason {
                    if inner.state.epoch <= local_epoch {
                        probe_shared.fence_primary_locked(&mut inner, &reason);
                    }
                    continue;
                }
                if probe_shared.auto_election
                    && inner.fenced_reason.is_none()
                    && !inner.state.fenced_primary
                {
                    let now = Instant::now();
                    let active_quorums = match probe_shared.quorums_locked(&inner) {
                        Ok(q) => q,
                        Err(err) => {
                            let reason = format!("invalid active membership quorum: {err}");
                            probe_shared.fence_primary_locked(&mut inner, &reason);
                            continue;
                        }
                    };
                    let reachable_old = usize::from(old_voter_ids.contains(&probe_shared.node_id))
                        + old_voter_ids
                            .iter()
                            .filter(|id| reachable_ids.contains(*id))
                            .count();
                    let reachable_new = match &new_voter_ids {
                        Some(ids) => {
                            usize::from(ids.contains(&probe_shared.node_id))
                                + ids.iter().filter(|id| reachable_ids.contains(*id)).count()
                        }
                        None => reachable_old,
                    };
                    let new_need = active_quorums.1.as_ref().map(|q| q.majority).unwrap_or(0);
                    let lease_ok = reachable_old >= active_quorums.0.majority
                        && (active_quorums.1.is_none() || reachable_new >= new_need);
                    if lease_ok {
                        let expiry = now + probe_shared.leader_lease;
                        inner.lease_until = Some(expiry);
                        inner.lease_epoch = inner.state.epoch;
                        inner.lease_renewals = inner.lease_renewals.saturating_add(1);
                        let expiry_ms = crate::now_unix_ms().saturating_add(
                            probe_shared.leader_lease.as_millis().min(u64::MAX as u128) as u64,
                        );
                        inner.state.lease_epoch = inner.state.epoch;
                        inner.state.lease_expires_at_ms = expiry_ms;
                        let half = (probe_shared.leader_lease.as_millis() / 2).max(1) as u64;
                        let old_persisted = inner.lease_persisted_ms;
                        if old_persisted == 0 || expiry_ms.saturating_sub(old_persisted) >= half {
                            match probe_shared.save_locked(&inner) {
                                Ok(()) => inner.lease_persisted_ms = expiry_ms,
                                Err(err) => {
                                    let reason =
                                        format!("failed to persist leader lease renewal: {err}");
                                    probe_shared.fence_primary_locked(&mut inner, &reason);
                                }
                            }
                        }
                    } else if !probe_shared.lease_valid_locked(&inner, now) {
                        let reason = format!(
                        "leader lease expired: quorum unreachable (old {reachable_old}/{}, new {reachable_new}/{new_need}) after {} ms (primary fenced)",
                        active_quorums.0.majority,
                        probe_shared.leader_lease.as_millis()
                    );
                        probe_shared.fence_primary_locked(&mut inner, &reason);
                    }
                }
            }
        });
        let compact_engine = Arc::clone(&engine);
        let compact_shared = Arc::clone(&shared);
        let compact_shutdown = Arc::clone(&shutdown);
        let compact_handle = thread::spawn(move || {
            compaction_loop(compact_engine, compact_shared, compact_shutdown)
        });
        let startup_joint = {
            let inner = shared.lock();
            inner.state.joint_membership.is_some()
                && inner.fenced_reason.is_none()
                && !inner.state.fenced_primary
        };
        if startup_joint {
            let recover_shared = Arc::clone(&shared);
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(20));
                if recover_shared.shutdown.load(Ordering::SeqCst) {
                    return;
                }
                let _guard = match recover_shared.reconfig_lock.try_lock() {
                    Ok(g) => g,
                    Err(_) => return,
                };
                let detail = {
                    let inner = recover_shared.lock();
                    if inner.fenced_reason.is_some() || inner.state.fenced_primary {
                        return;
                    }
                    let Some(joint) = inner.state.joint_membership.clone() else {
                        return;
                    };
                    let Ok((old_q, new_q)) = recover_shared.quorums_locked(&inner) else {
                        return;
                    };
                    let Some(new_q) = new_q else {
                        return;
                    };
                    (joint, old_q, new_q)
                };
                let (joint, old_q, new_q) = detail;
                let _ = recover_shared.attempt_joint_rollback(
                    joint.version,
                    &joint.old_members,
                    &joint.new_members,
                    &old_q,
                    &new_q,
                    "startup recovery",
                );
            });
        }
        Ok(Self {
            shared,
            shutdown,
            local_addr,
            threads: vec![accept_handle, probe_handle, compact_handle],
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn status(&self) -> NodeStatus {
        self.shared.status()
    }

    pub fn check_fenced(&self) -> Result<(), HaError> {
        self.shared.check_fenced()
    }

    pub fn replicate_frames(&self, frames: &[WalFrame]) -> Result<(), HaError> {
        self.shared.replicate_frames(frames)
    }

    /// Registers the auxiliary state used for snapshot bootstrap before serving joins.
    pub fn set_aux_state(&self, aux: Arc<dyn crate::HaAuxState>) {
        *self
            .shared
            .aux_state
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(aux);
    }

    /// Replicates one opaque auxiliary payload frame quorum-synchronously.
    pub fn replicate_aux_frame(&self, payload: &[u8]) -> Result<(), HaError> {
        self.shared.replicate_aux_frame(payload)
    }

    pub fn applied_index(&self) -> u64 {
        self.status().last_index
    }

    pub fn applied_lsn(&self) -> u64 {
        self.status().local_lsn
    }

    /// Waits until the primary's durable HA log has advanced to `target_index`.
    pub fn wait_for_index(
        &self,
        target_index: u64,
        timeout: Duration,
    ) -> Result<NodeStatus, HaError> {
        let deadline = Instant::now() + timeout;
        loop {
            let status = self.status();
            if status.last_index >= target_index {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                return Err(HaError::Timeout(format!(
                    "primary index {} did not reach {target_index} within {} ms",
                    status.last_index,
                    timeout.as_millis()
                )));
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn wait_for_lsn(&self, target_lsn: u64, timeout: Duration) -> Result<NodeStatus, HaError> {
        let deadline = Instant::now() + timeout;
        loop {
            let status = self.status();
            if status.local_lsn >= target_lsn {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                return Err(HaError::Timeout(format!(
                    "primary LSN {} did not reach {target_lsn} within {} ms",
                    status.local_lsn,
                    timeout.as_millis()
                )));
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// Returns the active committed membership (static config when version 0).
    pub fn membership(&self) -> crate::HaMembership {
        let inner = self.shared.lock();
        self.shared.membership_locked(&inner)
    }

    /// Adds a voter or standby member via a quorum-approved membership change.
    /// New voters must already be running, caught up, and prepared before commit.
    pub fn add_member(
        &self,
        id: &str,
        addr: &str,
        voter: bool,
    ) -> Result<crate::HaMembership, HaError> {
        self.shared.add_member(id, addr, voter)
    }

    /// Removes a member via a quorum-approved membership change. The current
    /// primary cannot remove itself; transfer leadership or drain first.
    pub fn remove_member(&self, id: &str) -> Result<crate::HaMembership, HaError> {
        self.shared.remove_member(id)
    }

    /// Gracefully drains the primary: persists fencing, rejects new writes, and
    /// closes replication sessions so auto standbys can elect a successor.
    pub fn drain(&self) -> Result<NodeStatus, HaError> {
        self.shared.drain()
    }

    /// Transfers leadership to a caught-up auto standby and fences the old primary.
    pub fn promote_other(&self, target_id: &str) -> Result<NodeStatus, HaError> {
        self.shared.promote_other(target_id)
    }

    /// Checkpoints the current committed engine state into a durable HA snapshot,
    /// advances the log base, and compacts all log entries covered by the snapshot.
    pub fn compact_log<E>(
        &self,
        engine: &Arc<Mutex<TableEngine<E>>>,
    ) -> Result<Option<SnapshotMeta>, HaError>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        compact_with_engine(&self.shared, engine)
    }

    pub fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.shared.cv.notify_all();
        let mut inner = self.shared.lock();
        for session in inner.sessions.values_mut() {
            session.alive = false;
            session.stop.store(true, Ordering::SeqCst);
        }
        self.shared.cv.notify_all();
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

impl Drop for HaPrimary {
    fn drop(&mut self) {
        self.stop();
    }
}
