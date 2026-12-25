//! Read-only standby: applies replicated WAL frames exactly to its local
//! `LsmStore` under the engine mutex, persists applied/pending HA metadata for
//! crash-safe resume, answers promotion votes/status, and discovers the current
//! primary when a preferred address is stale.

use std::collections::BTreeSet;
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axion_hal::{crc32c, Crc32c, Environment};
use axion_schema::TableEngine;
use axion_storage::StorageEngine;

use crate::primary::HaPrimary;
use crate::proto::*;
use crate::state::*;
use crate::tls::{HaStream, HaTls};
use crate::{constant_time_eq, HaConfig, HaError, HaPeer, HaRole, QuorumConfig};

struct StandbyCore {
    state: NodeState,
    last_error: String,
    last_primary_contact: Instant,
    primary_last_index: u64,
    primary_last_lsn: u64,
    election_deadline: Instant,
    campaign_round: u64,
    elections_started: u64,
    failovers: u64,
    promoted: bool,
    transfer_pending: bool,
}

pub(crate) struct StandbyShared {
    node_id: String,
    token: String,
    state_dir: PathBuf,
    io_timeout: Duration,
    tls: Option<HaTls>,
    peers: Vec<HaPeer>,
    sync_replicas: Option<usize>,
    auto_election: bool,
    election_timeout: Duration,
    leader_lease: Duration,
    read_max_staleness: Option<Duration>,
    encryption: Option<crate::HaEncryption>,
    aux_state: Mutex<Option<Arc<dyn crate::HaAuxState>>>,
    core: Mutex<StandbyCore>,
    cv: Condvar,
    reconnect_wake: AtomicBool,
}

impl StandbyShared {
    fn lock(&self) -> MutexGuard<'_, StandbyCore> {
        self.core.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn save_state(&self, state: &NodeState) -> Result<(), HaError> {
        save_state_with_encryption(&self.state_dir, state, self.encryption.as_ref())
    }

    fn members(&self, core: &StandbyCore) -> Vec<crate::HaMember> {
        crate::effective_members(&self.peers, &core.state)
    }

    fn quorums(&self, core: &StandbyCore) -> Result<(QuorumConfig, Option<QuorumConfig>), HaError> {
        crate::state_quorums(
            &self.peers,
            &core.state,
            self.auto_election,
            self.sync_replicas,
        )
    }

    fn active_voter_sets(
        &self,
        core: &StandbyCore,
    ) -> Result<
        (
            BTreeSet<String>,
            Option<BTreeSet<String>>,
            Vec<crate::HaMember>,
        ),
        HaError,
    > {
        let (old_q, _new_q) = self.quorums(core)?;
        let _ = old_q;
        let old_ids: BTreeSet<String> = self
            .members(core)
            .into_iter()
            .filter(|m| m.voter)
            .map(|m| m.id)
            .collect();
        let new_ids = core.state.joint_membership.as_ref().map(|j| {
            j.new_members
                .iter()
                .filter(|m| m.voter)
                .map(|m| m.id.clone())
                .collect::<BTreeSet<String>>()
        });
        Ok((
            old_ids,
            new_ids,
            crate::active_members(&self.peers, &core.state),
        ))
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

    fn status_from_core(&self, core: &StandbyCore) -> NodeStatus {
        if core.promoted && core.state.role == ROLE_PRIMARY {
            return NodeStatus {
                node_id: self.node_id.clone(),
                role: ROLE_STANDBY,
                epoch: core.state.epoch,
                fenced: false,
                fenced_reason: "promoting".to_string(),
                force_single: false,
                base_index: core.state.base_index,
                base_lsn: core.state.base_lsn,
                last_index: core.state.last_index,
                last_log_epoch: core.state.last_log_epoch,
                local_lsn: core.state.local_lsn,
                last_error: core.last_error.clone(),
                compactions: core.state.compactions,
                read_only: true,
                auto_election: self.auto_election,
                applied_index: core.state.last_index,
                applied_lsn: core.state.local_lsn,
                primary_last_index: core.primary_last_index,
                primary_last_lsn: core.primary_last_lsn,
                primary_contact_age_ms: Some(0),
                lag_entries: 0,
                lease_valid: false,
                lease_epoch: 0,
                lease_expires_in_ms: 0,
                elections_started: core.elections_started,
                failovers: core.failovers,
                membership_version: core.state.membership_version,
                members: self.members(core),
                joint_membership: core.state.joint_membership.clone(),
                ..NodeStatus::default()
            };
        }
        let now = Instant::now();
        let contact_age_ms = now
            .saturating_duration_since(core.last_primary_contact)
            .as_millis()
            .min(u64::MAX as u128) as u64;
        let lag_entries = core
            .primary_last_index
            .saturating_sub(core.state.last_index);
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
            read_only: core.state.role != ROLE_PRIMARY,
            auto_election: self.auto_election,
            applied_index: core.state.last_index,
            applied_lsn: core.state.local_lsn,
            primary_last_index: core.primary_last_index,
            primary_last_lsn: core.primary_last_lsn,
            primary_contact_age_ms: Some(contact_age_ms),
            lag_entries,
            lease_valid: false,
            lease_epoch: core.state.lease_epoch,
            lease_expires_in_ms: 0,
            elections_started: core.elections_started,
            failovers: core.failovers,
            membership_version: core.state.membership_version,
            members: self.members(&core),
            joint_membership: core.state.joint_membership.clone(),
        }
    }

    fn promoted(&self) -> bool {
        let core = self.lock();
        core.promoted || core.state.role == ROLE_PRIMARY
    }

    fn status(&self) -> NodeStatus {
        let core = self.lock();
        self.status_from_core(&core)
    }

    fn touch_primary(
        &self,
        core: &mut StandbyCore,
        observed_index: Option<u64>,
        observed_lsn: Option<u64>,
    ) {
        let now = Instant::now();
        core.last_primary_contact = now;
        if !core.promoted {
            core.election_deadline = now
                + election_timeout_for(self.election_timeout, &self.node_id, core.campaign_round);
        }
        if let Some(index) = observed_index {
            if index > core.primary_last_index {
                core.primary_last_index = index;
            }
        }
        if let Some(lsn) = observed_lsn {
            if lsn > core.primary_last_lsn {
                core.primary_last_lsn = lsn;
            }
        }
    }

    fn wait_for_index(&self, target_index: u64, timeout: Duration) -> Result<NodeStatus, HaError> {
        let deadline = Instant::now() + timeout;
        let mut core = self.lock();
        loop {
            if core.state.role == ROLE_PRIMARY || core.state.last_index >= target_index {
                return Ok(self.status_from_core(&core));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(HaError::Timeout(format!(
                    "standby applied index {} did not reach {target_index} within {} ms",
                    core.state.last_index,
                    timeout.as_millis()
                )));
            }
            let (guard, _) = self
                .cv
                .wait_timeout(core, deadline.saturating_duration_since(now))
                .unwrap_or_else(|p| p.into_inner());
            core = guard;
        }
    }

    fn wait_for_lsn(&self, target_lsn: u64, timeout: Duration) -> Result<NodeStatus, HaError> {
        let deadline = Instant::now() + timeout;
        let mut core = self.lock();
        loop {
            if core.state.role == ROLE_PRIMARY || core.state.local_lsn >= target_lsn {
                return Ok(self.status_from_core(&core));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(HaError::Timeout(format!(
                    "standby applied LSN {} did not reach {target_lsn} within {} ms",
                    core.state.local_lsn,
                    timeout.as_millis()
                )));
            }
            let (guard, _) = self
                .cv
                .wait_timeout(core, deadline.saturating_duration_since(now))
                .unwrap_or_else(|p| p.into_inner());
            core = guard;
        }
    }

    fn check_read_staleness(&self) -> Result<(), HaError> {
        let Some(max) = self.read_max_staleness else {
            return Ok(());
        };
        let deadline = Instant::now() + max;
        let mut core = self.lock();
        loop {
            if core.state.role == ROLE_PRIMARY {
                return Ok(());
            }
            let now = Instant::now();
            let contact_age = now.saturating_duration_since(core.last_primary_contact);
            let lag = core
                .primary_last_index
                .saturating_sub(core.state.last_index);
            if contact_age <= max && lag == 0 {
                return Ok(());
            }
            if now >= deadline {
                return Err(HaError::Timeout(format!(
                    "standby read exceeded max staleness {} ms: lag {lag} entries, last primary contact {} ms ago",
                    max.as_millis(),
                    contact_age.as_millis()
                )));
            }
            let (guard, _) = self
                .cv
                .wait_timeout(
                    core,
                    deadline
                        .saturating_duration_since(now)
                        .min(Duration::from_millis(50)),
                )
                .unwrap_or_else(|p| p.into_inner());
            core = guard;
        }
    }

    fn vote(&self, req: &VoteRequest) -> VoteReply {
        let mut core = self.lock();
        let mut persist = false;
        let mut grant = false;
        let mut reason = String::new();
        if !crate::node_is_any_voter(&self.peers, &core.state, &self.node_id) {
            reason = "node is not a voter in current membership".to_string();
        } else if core.promoted || core.state.role == ROLE_PRIMARY {
            reason = "node is promoting/primary; not granting votes as standby".to_string();
        } else if req.candidate_id == self.node_id {
            reason = "cannot vote for self".to_string();
        } else if !crate::candidate_is_voter(&self.peers, &core.state, &req.candidate_id) {
            reason = format!(
                "candidate {} is not a voter in current membership",
                req.candidate_id
            );
        } else if req.target_epoch < core.state.epoch {
            reason = format!(
                "stale epoch {} < current {}",
                req.target_epoch, core.state.epoch
            );
        } else {
            if req.target_epoch > core.state.epoch {
                core.state.epoch = req.target_epoch;
                core.state.voted_for.clear();
                core.state.lease_epoch = 0;
                core.state.lease_expires_at_ms = 0;
                persist = true;
            }
            let voted_other =
                !core.state.voted_for.is_empty() && core.state.voted_for != req.candidate_id;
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
                core.election_deadline = Instant::now()
                    + election_timeout_for(
                        self.election_timeout,
                        &self.node_id,
                        core.campaign_round,
                    );
                if core.state.voted_for != req.candidate_id {
                    core.state.voted_for = req.candidate_id.clone();
                    persist = true;
                }
            }
        }
        if persist {
            if let Err(err) = self.save_state(&core.state) {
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

    fn pre_vote(&self, req: &VoteRequest) -> VoteReply {
        let core = self.lock();
        let mut reason = String::new();
        let granted = if !crate::node_is_any_voter(&self.peers, &core.state, &self.node_id) {
            reason = "node is not a voter in current membership".to_string();
            false
        } else if core.promoted || core.state.role == ROLE_PRIMARY {
            reason = "node is promoting/primary".to_string();
            false
        } else if req.candidate_id == self.node_id {
            reason = "cannot pre-vote for self".to_string();
            false
        } else if !crate::candidate_is_voter(&self.peers, &core.state, &req.candidate_id) {
            reason = format!(
                "candidate {} is not a voter in current membership",
                req.candidate_id
            );
            false
        } else if req.target_epoch < core.state.epoch {
            reason = format!(
                "stale pre-vote epoch {} < current {}",
                req.target_epoch, core.state.epoch
            );
            false
        } else if (req.last_index, req.last_log_epoch)
            < (core.state.last_index, core.state.last_log_epoch)
        {
            reason = format!(
                "candidate log ({}, {}) behind local ({}, {})",
                req.last_index,
                req.last_log_epoch,
                core.state.last_index,
                core.state.last_log_epoch
            );
            false
        } else {
            true
        };
        VoteReply {
            granted,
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
            core.state.lease_epoch = 0;
            core.state.lease_expires_at_ms = 0;
            changed = true;
        }
        // A candidate that lost a same-epoch split vote may still have
        // voted_for itself; the winner proved majority quorum, so follow it.
        if core.state.voted_for != primary_id {
            core.state.voted_for = primary_id.to_string();
            changed = true;
        }
        if changed {
            self.save_state(&core.state)?;
        }
        Ok(())
    }

    /// Leader status-probe hint: adopt the newer epoch/leader and reset the
    /// election deadline, just like hearing a heartbeat (without persisting on
    /// every probe when nothing changed).
    fn observe_leader_hint(&self, epoch: u64, leader_id: &str) -> Result<(), HaError> {
        if epoch == 0 || leader_id.is_empty() {
            return Ok(());
        }
        let mut core = self.lock();
        if core.promoted || core.state.role == ROLE_PRIMARY {
            return Ok(());
        }
        if epoch < core.state.epoch {
            return Ok(());
        }
        let mut changed = false;
        if epoch > core.state.epoch {
            core.state.epoch = epoch;
            core.state.voted_for.clear();
            core.state.lease_epoch = 0;
            core.state.lease_expires_at_ms = 0;
            changed = true;
        }
        if core.state.voted_for != leader_id {
            core.state.voted_for = leader_id.to_string();
            changed = true;
        }
        if changed {
            self.save_state(&core.state)?;
        }
        self.touch_primary(&mut core, None, None);
        // A live unfenced primary just probed us; wake any reconnect backoff
        // so a newly elected leader establishes replication promptly.
        self.reconnect_wake.store(true, Ordering::SeqCst);
        self.cv.notify_all();
        Ok(())
    }

    fn prepare_membership(
        &self,
        version: u64,
        members: &[crate::HaMember],
    ) -> Result<MembershipReply, HaError> {
        crate::validate_membership_config(members, self.auto_election, self.sync_replicas)?;
        let mut core = self.lock();
        if let Some(joint) = &core.state.joint_membership {
            let accepted = version == joint.version && members == joint.new_members.as_slice();
            return Ok(MembershipReply {
                accepted,
                version: core.state.membership_version,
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
        let current = core.state.membership_version;
        if version <= current {
            let accepted = version == current && self.members(&core) == members;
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
        if let Some((pending_version, pending_members)) = &core.state.pending_membership {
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
        let mut next = core.state.clone();
        next.pending_membership = Some((version, members.to_vec()));
        self.save_state(&next)?;
        core.state = next;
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
        let mut core = self.lock();
        let current = core.state.membership_version;
        if version <= current {
            let accepted = version == current && self.members(&core) == members;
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
        let joint_ok = core.state.joint_membership.as_ref().is_some_and(|j| {
            j.version == version && j.old_members == self.members(&core) && j.new_members == members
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
        let mut next = core.state.clone();
        next.membership_version = version;
        next.members = members.to_vec();
        next.pending_membership = None;
        next.joint_membership = None;
        self.save_state(&next)?;
        core.state = next;
        if !members.iter().any(|m| m.id == self.node_id) {
            core.last_error = format!(
                "node {} was removed from cluster membership version {version}",
                self.node_id
            );
        }
        self.cv.notify_all();
        Ok(MembershipReply {
            accepted: true,
            version,
            reason: "committed".to_string(),
        })
    }

    fn request_transfer(&self, leader_id: &str) -> TransferReply {
        let mut core = self.lock();
        if !self.auto_election {
            return TransferReply {
                accepted: false,
                message: "leadership transfer requires an auto-election standby target".to_string(),
            };
        }
        if core.promoted || core.state.role == ROLE_PRIMARY {
            return TransferReply {
                accepted: false,
                message: "target is already primary/promoting".to_string(),
            };
        }
        if !crate::candidate_is_voter(&self.peers, &core.state, &self.node_id) {
            return TransferReply {
                accepted: false,
                message: "target is not a voter in current membership".to_string(),
            };
        }
        core.transfer_pending = true;
        core.election_deadline = Instant::now();
        core.last_error.clear();
        self.cv.notify_all();
        TransferReply {
            accepted: true,
            message: format!("transfer requested by {leader_id}; campaigning"),
        }
    }

    fn set_error(&self, msg: String) {
        let mut core = self.lock();
        core.last_error = msg;
        self.cv.notify_all();
    }
}

fn election_timeout_for(base: Duration, node_id: &str, round: u64) -> Duration {
    let mut h = 1469598103934665603u64;
    for b in node_id.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    h ^= round.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    h ^= h >> 30;
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^= h >> 27;
    let jitter_ms = (base.as_millis() / 2).max(1) as u64;
    base + Duration::from_millis(h % jitter_ms)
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
        MSG_STATUS_HINT => {
            let mut dec = Dec::new(&body);
            let token = match dec.str() {
                Ok(t) => t,
                Err(msg) => {
                    send_error(&mut stream, ERR_BAD_REQUEST, &msg);
                    return;
                }
            };
            let leader_id = match dec.str() {
                Ok(v) => v,
                Err(msg) => {
                    send_error(&mut stream, ERR_BAD_REQUEST, &msg);
                    return;
                }
            };
            let leader_epoch = match dec.u64() {
                Ok(v) => v,
                Err(msg) => {
                    send_error(&mut stream, ERR_BAD_REQUEST, &msg);
                    return;
                }
            };
            if let Err(err) = dec.finish() {
                send_error(&mut stream, ERR_BAD_REQUEST, &err);
                return;
            }
            if let Err(err) = shared.check_auth(&token) {
                send_error(&mut stream, err.code, &err.message);
                return;
            }
            if let Err(err) = shared.observe_leader_hint(leader_epoch, &leader_id) {
                send_error(&mut stream, ERR_INTERNAL, &err.to_string());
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
                Err(err) => send_error(
                    &mut stream,
                    crate::primary::ha_error_code(&err),
                    &err.to_string(),
                ),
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
            let reply = shared.request_transfer(&req.leader_id);
            let _ = write_frame(&mut stream, MSG_TRANSFER_OK, &encode_transfer_reply(&reply));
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
            send_error(
                &mut stream,
                ERR_NOT_PRIMARY,
                "node is a standby; send reconfiguration requests to the active primary",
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
    aux_snapshot: Option<&[u8]>,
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
        let (tag, body) =
            read_frame(&mut stream).map_err(|e| format!("read snapshot chunk: {e}"))?;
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
                let end =
                    decode_snapshot_end(&body).map_err(|e| format!("decode snapshot end: {e}"))?;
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
                let (code, msg) =
                    decode_error(&body).map_err(|e| format!("primary error frame decode: {e}"))?;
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
    write_snapshot_file_with_encryption(
        &shared.state_dir,
        &meta,
        &payload,
        shared.encryption.as_ref(),
    )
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
    if let Some(aux_bytes) = aux_snapshot {
        let aux = shared
            .aux_state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or_else(|| {
                "primary sent auxiliary snapshot but no auxiliary state hook is registered"
                    .to_string()
            })?;
        aux.install_aux_snapshot(aux_bytes)
            .map_err(|e| format!("install auxiliary snapshot: {e}"))?;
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
    core.primary_last_index = core.primary_last_index.max(start.base_index);
    core.primary_last_lsn = core.primary_last_lsn.max(start.base_lsn);
    shared.save_state(&core.state).map_err(|e| e.to_string())?;
    core.last_error.clear();
    shared.cv.notify_all();
    Ok(())
}

fn receive_aux_snapshot(mut stream: &mut HaStream, start: &AuxStart) -> Result<Vec<u8>, String> {
    if start.total_len > MAX_AUX_SNAPSHOT_BYTES {
        return Err(format!(
            "auxiliary snapshot length {} exceeds limit {}",
            start.total_len, MAX_AUX_SNAPSHOT_BYTES
        ));
    }
    let total = start.total_len as usize;
    let mut payload = Vec::with_capacity(total.min(1024 * 1024));
    let mut expected_offset = 0u64;
    let mut hasher = Crc32c::new();
    loop {
        let (tag, body) =
            read_frame(&mut stream).map_err(|e| format!("read aux snapshot chunk: {e}"))?;
        match tag {
            MSG_AUX_CHUNK => {
                let chunk = decode_snapshot_chunk(&body)
                    .map_err(|e| format!("decode aux snapshot chunk: {e}"))?;
                if chunk.offset != expected_offset {
                    return Err(format!(
                        "aux snapshot chunk offset {} != expected {}",
                        chunk.offset, expected_offset
                    ));
                }
                if crc32c(&chunk.data) != chunk.crc32c {
                    return Err("aux snapshot chunk CRC mismatch".to_string());
                }
                let next = expected_offset
                    .checked_add(chunk.data.len() as u64)
                    .ok_or_else(|| "aux snapshot offset overflow".to_string())?;
                if next > start.total_len {
                    return Err("aux snapshot chunk exceeds advertised length".to_string());
                }
                hasher.update(&chunk.data);
                payload.extend_from_slice(&chunk.data);
                expected_offset = next;
            }
            MSG_AUX_END => {
                let end =
                    decode_aux_end(&body).map_err(|e| format!("decode aux snapshot end: {e}"))?;
                if end.total_len != start.total_len || end.crc32c != start.crc32c {
                    return Err("aux snapshot end metadata mismatch".to_string());
                }
                if payload.len() as u64 != start.total_len {
                    return Err(format!(
                        "aux snapshot length {} != advertised {}",
                        payload.len(),
                        start.total_len
                    ));
                }
                if hasher.finalize() != start.crc32c || crc32c(&payload) != start.crc32c {
                    return Err("aux snapshot payload CRC mismatch".to_string());
                }
                break;
            }
            MSG_ERROR => {
                let (code, msg) =
                    decode_error(&body).map_err(|e| format!("primary error frame decode: {e}"))?;
                return Err(format!("primary error {code}: {msg}"));
            }
            other => return Err(format!("unexpected aux snapshot frame tag {other:#x}")),
        }
    }
    Ok(payload)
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
    let (mut tag, mut reply_body) = match read_frame(&mut stream) {
        Ok(v) => v,
        Err(err) => return JoinAttempt::Error(format!("read join {addr}: {err}")),
    };
    let mut aux_snapshot: Option<Vec<u8>> = None;
    if tag == MSG_AUX_START {
        let aux_start = match decode_aux_start(&reply_body) {
            Ok(s) => s,
            Err(msg) => return JoinAttempt::Error(format!("decode aux snapshot start: {msg}")),
        };
        match receive_aux_snapshot(&mut stream, &aux_start) {
            Ok(bytes) => aux_snapshot = Some(bytes),
            Err(err) => return JoinAttempt::Error(format!("aux snapshot receive failed: {err}")),
        }
        match read_frame(&mut stream) {
            Ok(v) => {
                tag = v.0;
                reply_body = v.1;
            }
            Err(err) => return JoinAttempt::Error(format!("read join after aux: {err}")),
        }
    }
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
                    if let Err(err) = shared.save_state(&core.state) {
                        return JoinAttempt::Error(format!("persist baseline: {err}"));
                    }
                } else {
                    return JoinAttempt::Error(format!(
                        "resnapshot required: standby index {} cannot resume from primary baseline index {}",
                        core.state.last_index, reply.baseline_index
                    ));
                }
                core.last_error.clear();
                shared.touch_primary(
                    &mut core,
                    Some(reply.baseline_index),
                    Some(reply.baseline_lsn),
                );
                shared.cv.notify_all();
            }
            JoinAttempt::Joined(stream, reply.epoch)
        }
        MSG_SNAPSHOT_START => {
            let start = match decode_snapshot_start(&reply_body) {
                Ok(s) => s,
                Err(msg) => return JoinAttempt::Error(format!("decode snapshot start: {msg}")),
            };
            match receive_snapshot(engine, shared, stream, &start, aux_snapshot.as_deref()) {
                Ok(()) => JoinAttempt::Error(format!(
                    "snapshot applied at index {} lsn {}; rejoining primary",
                    start.base_index, start.base_lsn
                )),
                Err(err) => JoinAttempt::Error(format!("snapshot bootstrap failed: {err}")),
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
    let members = {
        let core = shared.lock();
        crate::active_members(&shared.peers, &core.state)
    };
    for peer in members.iter().filter(|p| p.id != cfg.node_id) {
        if let Ok(status) = crate::query_status_tls(&peer.addr, token, timeout, shared.tls.as_ref())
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
    if let Some((epoch, _, addr)) = &best {
        let mut core = shared.lock();
        if *epoch >= core.state.epoch {
            shared.touch_primary(&mut core, None, None);
            shared.cv.notify_all();
        }
        let _ = addr;
    }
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
        let members = {
            let core = shared.lock();
            crate::active_members(&shared.peers, &core.state)
        };
        for peer in members.iter().filter(|p| p.id != cfg.node_id) {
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
    if let Some(rec) = decode_membership_log_payload(&frame.payload)? {
        if frame.primary_lsn != core.state.local_lsn {
            return Err(HaError::Protocol(format!(
                "membership entry LSN {} does not match local LSN {}",
                frame.primary_lsn, core.state.local_lsn
            )));
        }
        match rec.phase {
            crate::MembershipLogPhase::Joint => {
                let already_committed = rec.version == core.state.membership_version
                    && core.state.members == rec.new_members
                    && core.state.joint_membership.is_none();
                if !already_committed {
                    if rec.version <= core.state.membership_version {
                        return Err(HaError::Protocol(format!(
                            "stale joint membership version {} <= committed {}",
                            rec.version, core.state.membership_version
                        )));
                    }
                    if rec.version != core.state.membership_version.saturating_add(1) {
                        return Err(HaError::Protocol(format!(
                            "joint membership version {} is not next after committed {}",
                            rec.version, core.state.membership_version
                        )));
                    }
                    let uninitialized_membership =
                        core.state.membership_version == 0 && core.state.members.is_empty();
                    if rec.old_members != crate::effective_members(&shared.peers, &core.state) {
                        if !uninitialized_membership {
                            return Err(HaError::Protocol(
                                "joint membership old config does not match committed membership"
                                    .to_string(),
                            ));
                        }
                        core.state.members = rec.old_members.clone();
                    }
                    crate::validate_membership_config(
                        &rec.new_members,
                        shared.auto_election,
                        shared.sync_replicas,
                    )?;
                    if let Some(existing) = &core.state.joint_membership {
                        if existing.version != rec.version
                            || existing.new_members != rec.new_members
                            || existing.old_members != rec.old_members
                        {
                            return Err(HaError::Protocol(
                                "conflicting joint membership configuration".to_string(),
                            ));
                        }
                    }
                    core.state.joint_membership = Some(crate::JointMembership {
                        version: rec.version,
                        old_members: rec.old_members,
                        new_members: rec.new_members,
                    });
                    core.state.pending_membership = None;
                }
            }
            crate::MembershipLogPhase::Final => {
                let already_committed = rec.version == core.state.membership_version
                    && core.state.members == rec.new_members
                    && core.state.joint_membership.is_none();
                if already_committed {
                    // The primary's COMMIT RPC/heartbeat can race the log stream;
                    // the final log record is still an idempotent index advancement.
                } else if rec.version <= core.state.membership_version {
                    return Err(HaError::Protocol(format!(
                        "stale final membership version {} <= committed {}",
                        rec.version, core.state.membership_version
                    )));
                } else if rec.version != core.state.membership_version.saturating_add(1) {
                    return Err(HaError::Protocol(format!(
                        "final membership version {} is not next after committed {}",
                        rec.version, core.state.membership_version
                    )));
                } else {
                    let uninitialized_membership =
                        core.state.membership_version == 0 && core.state.members.is_empty();
                    if rec.old_members != crate::effective_members(&shared.peers, &core.state) {
                        if !uninitialized_membership {
                            return Err(HaError::Protocol(
                                "final membership old config does not match committed membership"
                                    .to_string(),
                            ));
                        }
                        core.state.members = rec.old_members.clone();
                    }
                    crate::validate_membership_config(
                        &rec.new_members,
                        shared.auto_election,
                        shared.sync_replicas,
                    )?;
                    let joint_ok = match &core.state.joint_membership {
                        Some(existing) => {
                            existing.version == rec.version
                                && existing.old_members == rec.old_members
                                && existing.new_members == rec.new_members
                        }
                        None => false,
                    };
                    if !joint_ok {
                        return Err(HaError::Protocol(format!(
                            "final membership version {} has no matching joint configuration",
                            rec.version
                        )));
                    }
                    core.state.pending_membership = Some((rec.version, rec.new_members.clone()));
                }
            }
            crate::MembershipLogPhase::Abort => {
                if rec.version <= core.state.membership_version {
                    return Err(HaError::Protocol(format!(
                        "stale abort membership version {} <= committed {}",
                        rec.version, core.state.membership_version
                    )));
                }
                if rec.version != core.state.membership_version.saturating_add(1) {
                    return Err(HaError::Protocol(format!(
                        "abort membership version {} is not next after committed {}",
                        rec.version, core.state.membership_version
                    )));
                }
                let uninitialized_membership =
                    core.state.membership_version == 0 && core.state.members.is_empty();
                if rec.old_members != crate::effective_members(&shared.peers, &core.state) {
                    if !uninitialized_membership {
                        return Err(HaError::Protocol(
                            "abort membership old config does not match committed membership"
                                .to_string(),
                        ));
                    }
                    core.state.members = rec.old_members.clone();
                }
                crate::validate_membership_config(
                    &rec.new_members,
                    shared.auto_election,
                    shared.sync_replicas,
                )?;
                if let Some(existing) = &core.state.joint_membership {
                    if existing.version != rec.version
                        || existing.old_members != rec.old_members
                        || existing.new_members != rec.new_members
                    {
                        return Err(HaError::Protocol(
                            "abort membership version has mismatched joint configuration"
                                .to_string(),
                        ));
                    }
                    core.state.joint_membership = None;
                }
                if core
                    .state
                    .pending_membership
                    .as_ref()
                    .is_some_and(|(v, _)| *v == rec.version)
                {
                    core.state.pending_membership = None;
                }
            }
        }
        let local_lsn = core.state.local_lsn;
        core.state.last_index = frame.index;
        core.state.last_log_epoch = frame.epoch;
        shared.save_state(&core.state)?;
        core.last_error.clear();
        shared.touch_primary(&mut core, Some(frame.index), Some(local_lsn));
        shared.cv.notify_all();
        return Ok(());
    }
    if let Some(aux_payload) = crate::decode_aux_payload(&frame.payload)? {
        if frame.primary_lsn != core.state.local_lsn {
            return Err(HaError::Protocol(format!(
                "auxiliary entry LSN {} does not match local LSN {}",
                frame.primary_lsn, core.state.local_lsn
            )));
        }
        let aux = shared
            .aux_state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or_else(|| {
                HaError::Protocol(
                    "primary sent auxiliary replication frame but no auxiliary state hook is registered"
                        .to_string(),
                )
            })?;
        aux.apply_aux_frame(aux_payload)
            .map_err(|e| HaError::Io(format!("apply replicated auxiliary frame: {e}")))?;
        core.state.last_index = frame.index;
        core.state.last_log_epoch = frame.epoch;
        shared.save_state(&core.state)?;
        core.last_error.clear();
        let local_lsn = core.state.local_lsn;
        shared.touch_primary(&mut core, Some(frame.index), Some(local_lsn));
        shared.cv.notify_all();
        return Ok(());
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
    shared.save_state(&core.state)?;
    let mut guard = engine
        .lock()
        .map_err(|_| HaError::Io("engine mutex poisoned".to_string()))?;
    let before = guard.store().latest_lsn();
    if before.saturating_add(1) != frame.primary_lsn {
        drop(guard);
        core.state.pending = None;
        let _ = shared.save_state(&core.state);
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
            let _ = shared.save_state(&core.state);
            return Err(HaError::Io(format!("apply replicated WAL frame: {err}")));
        }
    };
    if applied != frame.primary_lsn {
        drop(guard);
        core.state.pending = None;
        let _ = shared.save_state(&core.state);
        return Err(HaError::Protocol(format!(
            "applied local LSN {applied} != primary LSN {}",
            frame.primary_lsn
        )));
    }
    if let Err(err) = guard.store_mut().flush() {
        drop(guard);
        core.state.pending = None;
        let _ = shared.save_state(&core.state);
        return Err(HaError::Io(format!("flush replicated WAL: {err}")));
    }
    drop(guard);
    core.state.last_index = pending.index;
    core.state.last_log_epoch = pending.log_epoch;
    core.state.local_lsn = pending.lsn;
    core.state.pending = None;
    if let Err(err) = shared.save_state(&core.state) {
        return Err(err);
    }
    core.last_error.clear();
    shared.touch_primary(&mut core, Some(pending.index), Some(pending.lsn));
    shared.cv.notify_all();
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
            Ok((MSG_HEARTBEAT, body)) => {
                let hb = match decode_heartbeat(&body) {
                    Ok(h) => h,
                    Err(msg) => {
                        shared.set_error(format!("bad heartbeat frame: {msg}"));
                        break;
                    }
                };
                if hb.epoch < session_epoch {
                    shared.set_error(format!(
                        "stale primary heartbeat epoch {} < session epoch {session_epoch}",
                        hb.epoch
                    ));
                    break;
                }
                let mut core = shared.lock();
                if core.state.epoch > session_epoch {
                    break;
                }
                if hb.membership_version > core.state.membership_version {
                    if let Err(err) = crate::validate_membership_config(
                        &hb.members,
                        shared.auto_election,
                        shared.sync_replicas,
                    ) {
                        core.last_error = format!("invalid membership from primary: {err}");
                        break;
                    }
                    if hb.joint_membership.is_some() {
                        core.last_error =
                            "primary heartbeat advertised committed membership with active joint configuration".to_string();
                        break;
                    }
                    let mut next = core.state.clone();
                    next.membership_version = hb.membership_version;
                    next.members = hb.members.clone();
                    next.pending_membership = None;
                    next.joint_membership = None;
                    if let Err(err) = shared.save_state(&next) {
                        core.last_error = format!("persist membership update: {err}");
                        break;
                    }
                    core.state = next;
                    if !hb.members.iter().any(|m| m.id == shared.node_id) {
                        core.last_error = format!(
                            "node {} was removed from cluster membership version {}",
                            shared.node_id, hb.membership_version
                        );
                    }
                    shared.cv.notify_all();
                } else if hb.membership_version < core.state.membership_version
                    && core.state.membership_version > 0
                {
                    core.last_error = format!(
                        "stale primary heartbeat membership version {} < local committed {}",
                        hb.membership_version, core.state.membership_version
                    );
                    break;
                } else {
                    match (&hb.joint_membership, &core.state.joint_membership) {
                        (Some(hj), local_joint) => {
                            if hj.version <= core.state.membership_version
                                || hj.version != core.state.membership_version.saturating_add(1)
                            {
                                core.last_error = format!(
                                    "stale or non-next joint membership version {} at committed {}",
                                    hj.version, core.state.membership_version
                                );
                                break;
                            }
                            let uninitialized_membership =
                                core.state.membership_version == 0 && core.state.members.is_empty();
                            if hj.old_members
                                != crate::effective_members(&shared.peers, &core.state)
                                && !uninitialized_membership
                            {
                                core.last_error =
                                    "joint membership old config does not match committed membership"
                                        .to_string();
                                break;
                            }
                            if let Err(err) = crate::validate_membership_config(
                                &hj.new_members,
                                shared.auto_election,
                                shared.sync_replicas,
                            ) {
                                core.last_error =
                                    format!("invalid joint membership from primary: {err}");
                                break;
                            }
                            if let Some(existing) = local_joint {
                                if existing != hj {
                                    core.last_error =
                                        "conflicting joint membership from primary".to_string();
                                    break;
                                }
                            } else {
                                let mut next = core.state.clone();
                                if uninitialized_membership {
                                    next.members = hj.old_members.clone();
                                }
                                next.joint_membership = Some(hj.clone());
                                if let Err(err) = shared.save_state(&next) {
                                    core.last_error =
                                        format!("persist joint membership update: {err}");
                                    break;
                                }
                                core.state = next;
                                shared.cv.notify_all();
                            }
                        }
                        (None, Some(local)) => {
                            // A same-committed-version heartbeat at or beyond our
                            // local index with no joint config is a committed
                            // Abort (a stale pre-joint primary always has a lower
                            // index than the durable Joint record it never saw).
                            if hb.membership_version == core.state.membership_version
                                && hb.last_index >= core.state.last_index
                            {
                                let mut next = core.state.clone();
                                next.joint_membership = None;
                                if next
                                    .pending_membership
                                    .as_ref()
                                    .is_some_and(|(v, _)| *v == local.version)
                                {
                                    next.pending_membership = None;
                                }
                                if let Err(err) = shared.save_state(&next) {
                                    core.last_error =
                                        format!("persist aborted joint membership: {err}");
                                    break;
                                }
                                core.state = next;
                                shared.cv.notify_all();
                            } else {
                                core.last_error = format!(
                                    "stale primary heartbeat missing active joint membership version {}",
                                    local.version
                                );
                                break;
                            }
                        }
                        (None, None) => {}
                    }
                }
                shared.touch_primary(&mut core, Some(hb.last_index), Some(hb.local_lsn));
                core.primary_last_lsn = core.primary_last_lsn.max(hb.local_lsn);
                shared.cv.notify_all();
            }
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

fn sleep_reconnect(shared: &StandbyShared, shutdown: &AtomicBool, duration: Duration) -> bool {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if shutdown.load(Ordering::SeqCst) {
            return false;
        }
        if shared.reconnect_wake.swap(false, Ordering::SeqCst) {
            return true;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        thread::sleep(Duration::from_millis(5).min(remaining));
    }
    false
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
        if shared.lock().promoted || shared.lock().state.role == ROLE_PRIMARY {
            return;
        }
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
        if sleep_reconnect(&shared, &shutdown, backoff) {
            backoff = cfg.reconnect_delay.max(Duration::from_millis(20));
        } else {
            backoff = (backoff * 2).min(max_backoff);
        }
    }
}

fn election_loop(shared: Arc<StandbyShared>, shutdown: Arc<AtomicBool>) {
    loop {
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        let now = Instant::now();
        let (should_campaign, transfer_pending, members) = {
            let core = shared.lock();
            let members = crate::active_members(&shared.peers, &core.state);
            let is_voter = crate::candidate_is_voter(&shared.peers, &core.state, &shared.node_id);
            (
                core.state.role != ROLE_PRIMARY
                    && !core.promoted
                    && is_voter
                    && (core.transfer_pending || now >= core.election_deadline),
                core.transfer_pending,
                members,
            )
        };
        if !should_campaign {
            thread::sleep(Duration::from_millis(10));
            continue;
        }
        if !transfer_pending {
            let probe_timeout = shared
                .io_timeout
                .min(Duration::from_millis(150))
                .max(Duration::from_millis(20));
            let mut live_primary = false;
            for peer in members.iter().filter(|p| p.voter && p.id != shared.node_id) {
                if let Ok(status) = crate::query_status_tls(
                    &peer.addr,
                    &shared.token,
                    probe_timeout,
                    shared.tls.as_ref(),
                ) {
                    if status.role == ROLE_PRIMARY && !status.fenced {
                        let mut core = shared.lock();
                        if status.epoch >= core.state.epoch {
                            shared.touch_primary(
                                &mut core,
                                Some(status.last_index),
                                Some(status.local_lsn),
                            );
                            live_primary = true;
                        }
                    }
                }
            }
            if live_primary {
                continue;
            }
        }
        if let Err(err) = run_campaign(&shared, &shutdown) {
            if !shutdown.load(Ordering::SeqCst) {
                let msg = err.to_string();
                let mut core = shared.lock();
                core.last_error = msg;
                shared.cv.notify_all();
            }
        }
        let mut slept = Duration::ZERO;
        while slept < Duration::from_millis(20) {
            if shutdown.load(Ordering::SeqCst) {
                return;
            }
            thread::sleep(Duration::from_millis(5));
            slept += Duration::from_millis(5);
        }
    }
}

fn campaign_tally(
    peer: &str,
    old_ids: &BTreeSet<String>,
    new_ids: Option<&BTreeSet<String>>,
    grants_old: &mut usize,
    grants_new: &mut usize,
) {
    if old_ids.contains(peer) {
        *grants_old += 1;
    }
    if new_ids.is_some_and(|ids| ids.contains(peer)) {
        *grants_new += 1;
    }
}

fn campaign_won(
    grants_old: usize,
    grants_new: usize,
    old_need: usize,
    new_need: Option<usize>,
) -> bool {
    grants_old >= old_need && new_need.map(|n| grants_new >= n).unwrap_or(true)
}

fn run_campaign(shared: &Arc<StandbyShared>, shutdown: &AtomicBool) -> Result<(), HaError> {
    let vote_timeout = shared
        .io_timeout
        .min(shared.election_timeout / 2)
        .max(Duration::from_millis(20));
    // Pre-vote phase prevents an isolated minority from accumulating higher
    // epochs that would fence a healthy majority when a partition heals.
    let (
        current_epoch,
        pre_index,
        pre_log_epoch,
        pre_old_need,
        pre_new_need,
        pre_old_ids,
        pre_new_ids,
        pre_voters,
        was_transfer,
    ) = {
        let core = shared.lock();
        if core.state.role == ROLE_PRIMARY || core.promoted {
            return Ok(());
        }
        if !crate::candidate_is_voter(&shared.peers, &core.state, &shared.node_id) {
            return Err(HaError::Rejected(
                "node is not a voter in current membership".to_string(),
            ));
        }
        let (old_q, new_q) = shared.quorums(&core)?;
        let (old_ids, new_ids, members) = shared.active_voter_sets(&core)?;
        let voters: Vec<crate::HaMember> = members
            .into_iter()
            .filter(|m| {
                m.id != shared.node_id
                    && (old_ids.contains(&m.id)
                        || new_ids.as_ref().is_some_and(|ids| ids.contains(&m.id)))
            })
            .collect();
        (
            core.state.epoch,
            core.state.last_index,
            core.state.last_log_epoch,
            old_q.majority,
            new_q.map(|q| q.majority),
            old_ids,
            new_ids,
            voters,
            core.transfer_pending,
        )
    };
    let proposed_epoch = current_epoch
        .checked_add(1)
        .ok_or_else(|| HaError::InvalidArgument("epoch overflow".to_string()))?;
    if !was_transfer {
        let pre_req = VoteRequest {
            token: shared.token.clone(),
            candidate_id: shared.node_id.clone(),
            target_epoch: proposed_epoch,
            last_index: pre_index,
            last_log_epoch: pre_log_epoch,
        };
        let mut grants_old = usize::from(pre_old_ids.contains(&shared.node_id));
        let mut grants_new = pre_new_ids
            .as_ref()
            .map(|ids| usize::from(ids.contains(&shared.node_id)))
            .unwrap_or(grants_old);
        let mut max_observed_epoch = current_epoch;
        let mut denials = Vec::new();
        for peer in pre_voters.iter() {
            if shutdown.load(Ordering::SeqCst) {
                return Err(HaError::Rejected("shutdown during pre-vote".to_string()));
            }
            match crate::send_prevote(&peer.addr, &pre_req, vote_timeout, shared.tls.as_ref()) {
                Ok(reply) => {
                    if reply.epoch > max_observed_epoch {
                        max_observed_epoch = reply.epoch;
                    }
                    if reply.granted {
                        campaign_tally(
                            &peer.id,
                            &pre_old_ids,
                            pre_new_ids.as_ref(),
                            &mut grants_old,
                            &mut grants_new,
                        );
                    } else {
                        denials.push(format!("{} denied: {}", peer.id, reply.reason));
                    }
                }
                Err(err) => denials.push(format!("{}: {err}", peer.id)),
            }
            if campaign_won(grants_old, grants_new, pre_old_need, pre_new_need)
                && max_observed_epoch <= proposed_epoch
            {
                break;
            }
        }
        if max_observed_epoch > proposed_epoch {
            let mut core = shared.lock();
            if core.state.epoch < max_observed_epoch {
                core.state.epoch = max_observed_epoch;
                core.state.voted_for.clear();
                core.state.lease_epoch = 0;
                core.state.lease_expires_at_ms = 0;
                let _ = shared.save_state(&core.state);
            }
            return Err(HaError::Quorum(format!(
                "pre-vote at epoch {proposed_epoch} observed higher epoch {max_observed_epoch}"
            )));
        }
        if !campaign_won(grants_old, grants_new, pre_old_need, pre_new_need) {
            return Err(HaError::Quorum(format!(
                "pre-vote failed at epoch {proposed_epoch}: old {grants_old}/{pre_old_need} new {grants_new}/{} grants; {}",
                pre_new_need.unwrap_or(0),
                denials.join("; ")
            )));
        }
    }
    let (target_epoch, last_index, last_log_epoch, old_need, new_need, old_ids, new_ids, voters) = {
        let mut core = shared.lock();
        if core.state.role == ROLE_PRIMARY || core.promoted {
            return Ok(());
        }
        if !crate::candidate_is_voter(&shared.peers, &core.state, &shared.node_id) {
            return Err(HaError::Rejected(
                "node is not a voter in current membership".to_string(),
            ));
        }
        let (old_q, new_q) = shared.quorums(&core)?;
        let (old_ids, new_ids, members) = shared.active_voter_sets(&core)?;
        let target_epoch = core
            .state
            .epoch
            .checked_add(1)
            .ok_or_else(|| HaError::InvalidArgument("epoch overflow".to_string()))?;
        if !was_transfer && target_epoch != proposed_epoch {
            return Err(HaError::Rejected(
                "pre-vote superseded by newer epoch".to_string(),
            ));
        }
        core.state.epoch = target_epoch;
        core.state.voted_for = shared.node_id.clone();
        core.state.lease_epoch = 0;
        core.state.lease_expires_at_ms = 0;
        core.elections_started = core.elections_started.saturating_add(1);
        core.campaign_round = core.campaign_round.saturating_add(1);
        core.transfer_pending = false;
        core.election_deadline = Instant::now()
            + election_timeout_for(
                shared.election_timeout,
                &shared.node_id,
                core.campaign_round,
            );
        shared.save_state(&core.state)?;
        let voters: Vec<crate::HaMember> = members
            .into_iter()
            .filter(|m| {
                m.id != shared.node_id
                    && (old_ids.contains(&m.id)
                        || new_ids.as_ref().is_some_and(|ids| ids.contains(&m.id)))
            })
            .collect();
        (
            target_epoch,
            core.state.last_index,
            core.state.last_log_epoch,
            old_q.majority,
            new_q.map(|q| q.majority),
            old_ids,
            new_ids,
            voters,
        )
    };
    let req = VoteRequest {
        token: shared.token.clone(),
        candidate_id: shared.node_id.clone(),
        target_epoch,
        last_index,
        last_log_epoch,
    };
    let mut grants_old = usize::from(old_ids.contains(&shared.node_id));
    let mut grants_new = new_ids
        .as_ref()
        .map(|ids| usize::from(ids.contains(&shared.node_id)))
        .unwrap_or(grants_old);
    let mut max_observed_epoch = target_epoch;
    let mut denials = Vec::new();
    for peer in voters.iter() {
        if shutdown.load(Ordering::SeqCst) {
            return Err(HaError::Rejected("shutdown during election".to_string()));
        }
        if shared.lock().state.epoch > target_epoch {
            break;
        }
        match crate::send_vote(&peer.addr, &req, vote_timeout, shared.tls.as_ref()) {
            Ok(reply) => {
                if reply.epoch > max_observed_epoch {
                    max_observed_epoch = reply.epoch;
                }
                if reply.granted {
                    campaign_tally(
                        &peer.id,
                        &old_ids,
                        new_ids.as_ref(),
                        &mut grants_old,
                        &mut grants_new,
                    );
                } else {
                    denials.push(format!("{} denied: {}", peer.id, reply.reason));
                }
            }
            Err(err) => denials.push(format!("{}: {err}", peer.id)),
        }
        if campaign_won(grants_old, grants_new, old_need, new_need)
            && max_observed_epoch <= target_epoch
        {
            break;
        }
    }
    let mut core = shared.lock();
    if shutdown.load(Ordering::SeqCst) {
        return Err(HaError::Rejected("shutdown during election".to_string()));
    }
    if core.state.role == ROLE_PRIMARY || core.promoted {
        return Ok(());
    }
    if max_observed_epoch > target_epoch {
        if core.state.epoch <= max_observed_epoch {
            core.state.epoch = max_observed_epoch;
            core.state.voted_for.clear();
            core.state.lease_epoch = 0;
            core.state.lease_expires_at_ms = 0;
            let _ = shared.save_state(&core.state);
        }
        return Err(HaError::Quorum(format!(
            "election aborted at epoch {target_epoch}: observed higher epoch {max_observed_epoch}"
        )));
    }
    if core.state.epoch != target_epoch || core.state.voted_for != shared.node_id {
        return Err(HaError::Rejected(format!(
            "election superseded at epoch {target_epoch} (now epoch {}, voted_for {:?})",
            core.state.epoch, core.state.voted_for
        )));
    }
    if !campaign_won(grants_old, grants_new, old_need, new_need) {
        return Err(HaError::Quorum(format!(
            "election failed at epoch {target_epoch}: old {grants_old}/{old_need} new {grants_new}/{} grants; {}",
            new_need.unwrap_or(0),
            denials.join("; ")
        )));
    }
    core.state.role = ROLE_PRIMARY;
    core.state.fenced_primary = false;
    core.state.force_single = false;
    core.state.base_index = core.state.last_index;
    core.state.base_lsn = core.state.local_lsn;
    core.state.base_log_epoch = core.state.last_log_epoch;
    core.state.snapshot = None;
    core.state.pending = None;
    core.state.lease_epoch = target_epoch;
    core.state.lease_expires_at_ms = crate::now_unix_ms()
        .saturating_add(shared.leader_lease.as_millis().min(u64::MAX as u128) as u64);
    shared.save_state(&core.state)?;
    reset_log_with_encryption(&log_path(&shared.state_dir), shared.encryption.as_ref())?;
    remove_snapshot_file(&shared.state_dir)?;
    core.promoted = true;
    core.failovers = core.failovers.saturating_add(1);
    core.last_error.clear();
    shared.cv.notify_all();
    Ok(())
}

struct StandbyInstance {
    shared: Arc<StandbyShared>,
    shutdown: Arc<AtomicBool>,
    local_addr: SocketAddr,
    threads: Vec<JoinHandle<()>>,
}

impl StandbyInstance {
    fn start_with_aux<E>(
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
        let mut demoted_primary = false;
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
                if s.role == ROLE_PRIMARY {
                    if !cfg.auto_election {
                        return Err(HaError::InvalidArgument(
                            "data directory is a primary; restore a fresh backup or use a new standby data directory"
                                .to_string(),
                        ));
                    }
                    // Auto mode allows an old primary to rejoin as a fenced
                    // read-only standby; a newer primary's epoch/quorum wins.
                    s.role = ROLE_STANDBY;
                    s.fenced_primary = false;
                    s.force_single = false;
                    s.voted_for.clear();
                    s.lease_epoch = 0;
                    s.lease_expires_at_ms = 0;
                    demoted_primary = true;
                }
                s
            }
            None => NodeState::new(cfg.node_id.clone(), ROLE_STANDBY, 1, store_lsn),
        };
        if demoted_primary && state.local_lsn != store_lsn {
            // Primary state is not fsynced on every commit; recover the demoted
            // primary's durable HA log/snapshot position from local files so it
            // can rejoin as a standby at its actual applied index/LSN.
            if let Ok(entries) =
                read_log_with_encryption(&log_path(&cfg.state_dir), cfg.encryption.as_ref())
            {
                if let Some(last) = entries.last() {
                    if last.primary_lsn == store_lsn {
                        state.last_index = last.index;
                        state.last_log_epoch = last.epoch;
                        state.local_lsn = last.primary_lsn;
                    }
                } else if let Some(snap) = &state.snapshot {
                    if snap.lsn == store_lsn {
                        state.last_index = snap.index;
                        state.last_log_epoch = snap.log_epoch;
                        state.local_lsn = snap.lsn;
                    }
                }
            }
        }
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
            let reconciled = match read_snapshot_file_with_encryption(
                &cfg.state_dir,
                cfg.encryption.as_ref(),
            )? {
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
            let Some((meta, _)) =
                read_snapshot_file_with_encryption(&cfg.state_dir, cfg.encryption.as_ref())?
            else {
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
        if state
            .pending_membership
            .as_ref()
            .is_some_and(|(v, _)| *v <= state.membership_version)
        {
            state.pending_membership = None;
        }
        crate::state_quorums(&cfg.peers, &state, cfg.auto_election, cfg.sync_replicas)?;
        let active_members = crate::active_members(&cfg.peers, &state);
        if state.membership_version > 0 && !active_members.iter().any(|m| m.id == cfg.node_id) {
            return Err(HaError::Fenced(format!(
                "node {} is not part of committed membership version {}; re-add it on the primary before starting it as a standby",
                cfg.node_id, state.membership_version
            )));
        }
        save_state_with_encryption(&cfg.state_dir, &state, cfg.encryption.as_ref())?;
        let now = Instant::now();
        let election_deadline = now + election_timeout_for(cfg.election_timeout, &cfg.node_id, 0);
        let shared = Arc::new(StandbyShared {
            node_id: cfg.node_id.clone(),
            token: token.clone(),
            state_dir: cfg.state_dir.clone(),
            io_timeout: cfg.io_timeout,
            tls,
            peers: cfg.peers.clone(),
            sync_replicas: cfg.sync_replicas,
            auto_election: cfg.auto_election,
            election_timeout: cfg.election_timeout,
            leader_lease: cfg.leader_lease,
            read_max_staleness: cfg.read_max_staleness,
            encryption: cfg.encryption.clone(),
            aux_state: Mutex::new(aux),
            reconnect_wake: AtomicBool::new(false),
            core: Mutex::new(StandbyCore {
                state: state.clone(),
                last_error: String::new(),
                last_primary_contact: now,
                primary_last_index: state.last_index,
                primary_last_lsn: state.local_lsn,
                election_deadline,
                campaign_round: 0,
                elections_started: 0,
                failovers: 0,
                promoted: false,
                transfer_pending: false,
            }),
            cv: Condvar::new(),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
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
        let mut threads = vec![accept_handle, repl_handle];
        if cfg.auto_election {
            let election_shared = Arc::clone(&shared);
            let election_shutdown = Arc::clone(&shutdown);
            threads.push(thread::spawn(move || {
                election_loop(election_shared, election_shutdown)
            }));
        }
        Ok(Self {
            shared,
            shutdown,
            local_addr,
            threads,
        })
    }

    fn promoted(&self) -> bool {
        self.shared.lock().promoted || self.shared.lock().state.role == ROLE_PRIMARY
    }

    fn status(&self) -> NodeStatus {
        self.shared.status()
    }

    fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    fn stop(&mut self) {
        self.signal_shutdown();
        self.shared.cv.notify_all();
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}

enum AutoRole {
    Standby(Arc<StandbyShared>),
    Primary(Arc<HaPrimary>),
    Stopped(NodeStatus),
}

struct AutoShared {
    current: Mutex<AutoRole>,
}

impl AutoShared {
    fn current_standby(&self) -> Option<Arc<StandbyShared>> {
        match &*self.current.lock().unwrap_or_else(|p| p.into_inner()) {
            AutoRole::Standby(s) => Some(Arc::clone(s)),
            _ => None,
        }
    }

    fn current_primary(&self) -> Option<Arc<HaPrimary>> {
        match &*self.current.lock().unwrap_or_else(|p| p.into_inner()) {
            AutoRole::Primary(p) => Some(Arc::clone(p)),
            _ => None,
        }
    }

    fn status(&self) -> NodeStatus {
        match &*self.current.lock().unwrap_or_else(|p| p.into_inner()) {
            AutoRole::Standby(s) => {
                let mut status = s.status();
                if s.promoted() {
                    // Election committed promotion durably; the supervisor is
                    // swapping this listener for the primary implementation.
                    // Do not advertise a writable primary until the hook and
                    // replication sessions are actually installed.
                    status.role = ROLE_STANDBY;
                    status.read_only = true;
                    status.lease_valid = false;
                    status.fenced_reason = "promoting".to_string();
                }
                status
            }
            AutoRole::Primary(p) => p.status(),
            AutoRole::Stopped(status) => status.clone(),
        }
    }

    fn is_read_only(&self) -> bool {
        match &*self.current.lock().unwrap_or_else(|p| p.into_inner()) {
            AutoRole::Standby(_) => true,
            AutoRole::Primary(p) => p.status().read_only,
            AutoRole::Stopped(_) => true,
        }
    }

    fn check_fenced(&self) -> Result<(), HaError> {
        let primary = self.current_primary();
        let standby = self.current_standby();
        if let Some(p) = primary {
            p.check_fenced()
        } else if standby.is_some() {
            Ok(())
        } else {
            Err(HaError::Fenced("auto HA node is stopping".to_string()))
        }
    }

    fn check_read(&self) -> Result<(), HaError> {
        let primary = self.current_primary();
        let standby = self.current_standby();
        if let Some(p) = primary {
            p.check_fenced()
        } else if let Some(s) = standby {
            s.check_read_staleness()
        } else {
            Err(HaError::Fenced("auto HA node is stopping".to_string()))
        }
    }

    fn replicate_frames(&self, frames: &[axion_storage::WalFrame]) -> Result<(), HaError> {
        let primary = self.current_primary();
        let standby = self.current_standby();
        if let Some(p) = primary {
            p.replicate_frames(frames)
        } else if standby.is_some() {
            Err(HaError::Rejected(
                "node is a read-only auto standby; no leader election won yet".to_string(),
            ))
        } else {
            Err(HaError::Fenced("auto HA node is stopping".to_string()))
        }
    }
}

struct AutoStandby {
    shared: Arc<AutoShared>,
    shutdown: Arc<AtomicBool>,
    local_addr: SocketAddr,
    control: Option<JoinHandle<()>>,
    aux: Option<Arc<dyn crate::HaAuxState>>,
}

impl AutoStandby {
    fn start<E>(
        engine: Arc<Mutex<TableEngine<E>>>,
        cfg: HaConfig,
        aux: Option<Arc<dyn crate::HaAuxState>>,
    ) -> Result<Self, HaError>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        let inst = StandbyInstance::start_with_aux(Arc::clone(&engine), cfg.clone(), aux.clone())?;
        let local_addr = inst.local_addr;
        let shared = Arc::new(AutoShared {
            current: Mutex::new(AutoRole::Standby(Arc::clone(&inst.shared))),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let control_shared = Arc::clone(&shared);
        let control_shutdown = Arc::clone(&shutdown);
        let control_aux = aux.clone();
        let control = thread::spawn(move || {
            auto_control_loop(
                engine,
                control_shared,
                cfg,
                inst,
                control_shutdown,
                control_aux,
            )
        });
        Ok(Self {
            shared,
            shutdown,
            local_addr,
            control: Some(control),
            aux,
        })
    }

    fn status(&self) -> NodeStatus {
        self.shared.status()
    }

    fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        match &*self
            .shared
            .current
            .lock()
            .unwrap_or_else(|p| p.into_inner())
        {
            AutoRole::Standby(s) => {
                s.cv.notify_all();
            }
            AutoRole::Primary(p) => p.signal_shutdown(),
            AutoRole::Stopped(_) => {}
        }
    }

    fn stop(&mut self) {
        self.signal_shutdown();
        if let Some(handle) = self.control.take() {
            let _ = handle.join();
        }
    }
}

fn auto_stopped_status(cfg: &HaConfig, err: &str) -> NodeStatus {
    NodeStatus {
        node_id: cfg.node_id.clone(),
        role: ROLE_STANDBY,
        epoch: 0,
        fenced: true,
        fenced_reason: err.to_string(),
        read_only: true,
        auto_election: true,
        last_error: err.to_string(),
        primary_contact_age_ms: None,
        ..NodeStatus::default()
    }
}

fn auto_control_loop<E>(
    engine: Arc<Mutex<TableEngine<E>>>,
    shared: Arc<AutoShared>,
    cfg: HaConfig,
    mut standby: StandbyInstance,
    shutdown: Arc<AtomicBool>,
    aux: Option<Arc<dyn crate::HaAuxState>>,
) where
    E: Environment + Send + 'static,
    E::File: Send,
{
    let mut primary: Option<Arc<HaPrimary>> = None;
    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        if let Some(p) = primary.take() {
            if p.status().fenced {
                let stop_status =
                    auto_stopped_status(&cfg, "leader fenced; stepping down to read-only standby");
                *shared.current.lock().unwrap_or_else(|x| x.into_inner()) =
                    AutoRole::Stopped(stop_status);
                drop(p);
                thread::sleep(Duration::from_millis(25));
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                match StandbyInstance::start_with_aux(Arc::clone(&engine), cfg.clone(), aux.clone())
                {
                    Ok(new_instance) => {
                        *shared.current.lock().unwrap_or_else(|x| x.into_inner()) =
                            AutoRole::Standby(Arc::clone(&new_instance.shared));
                        standby = new_instance;
                    }
                    Err(err) => {
                        let status = auto_stopped_status(
                            &cfg,
                            &format!("failed to start read-only standby after fence: {err}"),
                        );
                        *shared.current.lock().unwrap_or_else(|x| x.into_inner()) =
                            AutoRole::Stopped(status);
                        thread::sleep(Duration::from_millis(100));
                    }
                }
            } else {
                primary = Some(p);
            }
        } else if standby.promoted() {
            let epoch = standby.shared.lock().state.epoch;
            standby.stop();
            let placeholder = auto_stopped_status(&cfg, "promoted; starting primary listener");
            {
                let mut cur = shared.current.lock().unwrap_or_else(|x| x.into_inner());
                let mut st = placeholder;
                st.epoch = epoch;
                st.fenced = false;
                st.fenced_reason.clear();
                *cur = AutoRole::Stopped(st);
            }
            thread::sleep(Duration::from_millis(20));
            if shutdown.load(Ordering::SeqCst) {
                break;
            }
            let mut primary_cfg = cfg.clone();
            primary_cfg.role = HaRole::Primary {
                promote: false,
                force_promote: false,
            };
            match HaPrimary::start_with_aux(Arc::clone(&engine), primary_cfg, aux.clone()) {
                Ok(p) => {
                    let p = Arc::new(p);
                    // The promoted leader starts a new HA log base at its applied
                    // index/LSN. Snapshot that base before advertising writability so
                    // lagging standbys can catch up even without a later compaction.
                    if let Err(err) = p.compact_log(&engine) {
                        eprintln!("axion-ha auto: promotion snapshot failed: {err}");
                    }
                    *shared.current.lock().unwrap_or_else(|x| x.into_inner()) =
                        AutoRole::Primary(Arc::clone(&p));
                    primary = Some(p);
                }
                Err(err) => {
                    // Promotion state is already durable; StandbyInstance auto mode
                    // demotes a primary dir back to read-only standby and reports error.
                    let msg = format!("auto promotion failed to start primary: {err}");
                    match StandbyInstance::start_with_aux(
                        Arc::clone(&engine),
                        cfg.clone(),
                        aux.clone(),
                    ) {
                        Ok(new_instance) => {
                            new_instance.shared.set_error(msg);
                            *shared.current.lock().unwrap_or_else(|x| x.into_inner()) =
                                AutoRole::Standby(Arc::clone(&new_instance.shared));
                            standby = new_instance;
                        }
                        Err(err2) => {
                            let status = auto_stopped_status(
                                &cfg,
                                &format!("{msg}; demotion failed: {err2}"),
                            );
                            *shared.current.lock().unwrap_or_else(|x| x.into_inner()) =
                                AutoRole::Stopped(status);
                            thread::sleep(Duration::from_millis(100));
                        }
                    }
                }
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    if let Some(p) = primary.take() {
        let status = auto_stopped_status(&cfg, "shutdown");
        *shared.current.lock().unwrap_or_else(|x| x.into_inner()) = AutoRole::Stopped(status);
        drop(p);
    }
    standby.stop();
}

pub struct HaStandby {
    inner: HaStandbyInner,
}

enum HaStandbyInner {
    Static(StandbyInstance),
    Auto(AutoStandby),
}

impl HaStandby {
    pub fn start<E>(engine: Arc<Mutex<TableEngine<E>>>, cfg: HaConfig) -> Result<Self, HaError>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        Self::start_with_aux(engine, cfg, None)
    }

    pub fn start_with_aux<E>(
        engine: Arc<Mutex<TableEngine<E>>>,
        cfg: HaConfig,
        aux: Option<Arc<dyn crate::HaAuxState>>,
    ) -> Result<Self, HaError>
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        if cfg.auto_election {
            Ok(Self {
                inner: HaStandbyInner::Auto(AutoStandby::start(engine, cfg, aux)?),
            })
        } else {
            Ok(Self {
                inner: HaStandbyInner::Static(StandbyInstance::start_with_aux(engine, cfg, aux)?),
            })
        }
    }

    /// Registers auxiliary state on the current static/auto standby listener.
    pub fn set_aux_state(&self, aux: Arc<dyn crate::HaAuxState>) {
        match &self.inner {
            HaStandbyInner::Static(s) => {
                *s.shared.aux_state.lock().unwrap_or_else(|p| p.into_inner()) = Some(aux);
            }
            HaStandbyInner::Auto(a) => {
                let _ = &a.aux;
                if let Some(s) = a.shared.current_standby() {
                    *s.aux_state.lock().unwrap_or_else(|p| p.into_inner()) = Some(aux);
                }
            }
        }
    }

    /// Replicates an opaque auxiliary payload frame through the current primary
    /// (auto-election promoted node); static standbys reject writes as read-only.
    pub fn replicate_aux_frame(&self, payload: &[u8]) -> Result<(), HaError> {
        match &self.inner {
            HaStandbyInner::Static(_) => Err(HaError::Rejected(
                "standby is read-only and cannot replicate writes".to_string(),
            )),
            HaStandbyInner::Auto(a) => match a.shared.current_primary() {
                Some(primary) => primary.replicate_aux_frame(payload),
                None => Err(HaError::Rejected(
                    "auto standby has not won leadership".to_string(),
                )),
            },
        }
    }

    pub fn local_addr(&self) -> SocketAddr {
        match &self.inner {
            HaStandbyInner::Static(s) => s.local_addr,
            HaStandbyInner::Auto(a) => a.local_addr,
        }
    }

    pub fn status(&self) -> NodeStatus {
        match &self.inner {
            HaStandbyInner::Static(s) => s.status(),
            HaStandbyInner::Auto(a) => a.status(),
        }
    }

    pub fn is_read_only(&self) -> bool {
        match &self.inner {
            HaStandbyInner::Static(_) => true,
            HaStandbyInner::Auto(a) => a.shared.is_read_only(),
        }
    }

    pub fn check_fenced(&self) -> Result<(), HaError> {
        match &self.inner {
            HaStandbyInner::Static(_) => Ok(()),
            HaStandbyInner::Auto(a) => a.shared.check_fenced(),
        }
    }

    pub fn check_read(&self) -> Result<(), HaError> {
        match &self.inner {
            HaStandbyInner::Static(s) => s.shared.check_read_staleness(),
            HaStandbyInner::Auto(a) => a.shared.check_read(),
        }
    }

    pub fn replicate_frames(&self, frames: &[axion_storage::WalFrame]) -> Result<(), HaError> {
        match &self.inner {
            HaStandbyInner::Static(_) => Err(HaError::Rejected(
                "standby is read-only and cannot replicate writes".to_string(),
            )),
            HaStandbyInner::Auto(a) => a.shared.replicate_frames(frames),
        }
    }

    pub fn applied_index(&self) -> u64 {
        self.status().last_index
    }

    pub fn applied_lsn(&self) -> u64 {
        self.status().local_lsn
    }

    pub fn wait_for_index(
        &self,
        target_index: u64,
        timeout: Duration,
    ) -> Result<NodeStatus, HaError> {
        match &self.inner {
            HaStandbyInner::Static(s) => s.shared.wait_for_index(target_index, timeout),
            HaStandbyInner::Auto(a) => match a.shared.current_standby() {
                Some(s) => s.wait_for_index(target_index, timeout),
                None => match a.shared.current_primary() {
                    Some(p) => {
                        let deadline = Instant::now() + timeout;
                        loop {
                            let status = p.status();
                            if status.last_index >= target_index {
                                return Ok(status);
                            }
                            if Instant::now() >= deadline {
                                return Err(HaError::Timeout(format!(
                                    "primary applied index {} did not reach {target_index}",
                                    status.last_index
                                )));
                            }
                            thread::sleep(Duration::from_millis(5));
                        }
                    }
                    None => Err(HaError::Rejected("auto HA node is not ready".to_string())),
                },
            },
        }
    }

    pub fn wait_for_lsn(&self, target_lsn: u64, timeout: Duration) -> Result<NodeStatus, HaError> {
        match &self.inner {
            HaStandbyInner::Static(s) => s.shared.wait_for_lsn(target_lsn, timeout),
            HaStandbyInner::Auto(a) => match a.shared.current_standby() {
                Some(s) => s.wait_for_lsn(target_lsn, timeout),
                None => match a.shared.current_primary() {
                    Some(p) => {
                        let deadline = Instant::now() + timeout;
                        loop {
                            let status = p.status();
                            if status.local_lsn >= target_lsn {
                                return Ok(status);
                            }
                            if Instant::now() >= deadline {
                                return Err(HaError::Timeout(format!(
                                    "primary applied LSN {} did not reach {target_lsn}",
                                    status.local_lsn
                                )));
                            }
                            thread::sleep(Duration::from_millis(5));
                        }
                    }
                    None => Err(HaError::Rejected("auto HA node is not ready".to_string())),
                },
            },
        }
    }

    /// Current committed membership (for static version 0, derived from config).
    pub fn membership(&self) -> crate::HaMembership {
        let status = self.status();
        crate::HaMembership {
            version: status.membership_version,
            members: status.members,
        }
    }

    fn with_current_primary<T>(
        &self,
        f: impl FnOnce(&HaPrimary) -> Result<T, HaError>,
    ) -> Result<T, HaError> {
        match &self.inner {
            HaStandbyInner::Auto(a) => match a.shared.current_primary() {
                Some(p) => f(&p),
                None => Err(HaError::Rejected(
                    "node is not the active primary (auto standby/electing)".to_string(),
                )),
            },
            HaStandbyInner::Static(_) => Err(HaError::Rejected(
                "node is a static standby; send reconfiguration to the active primary".to_string(),
            )),
        }
    }

    pub fn add_member(
        &self,
        id: &str,
        addr: &str,
        voter: bool,
    ) -> Result<crate::HaMembership, HaError> {
        self.with_current_primary(|p| p.add_member(id, addr, voter))
    }

    pub fn remove_member(&self, id: &str) -> Result<crate::HaMembership, HaError> {
        self.with_current_primary(|p| p.remove_member(id))
    }

    pub fn drain(&self) -> Result<NodeStatus, HaError> {
        self.with_current_primary(|p| p.drain())
    }

    pub fn promote_other(&self, target_id: &str) -> Result<NodeStatus, HaError> {
        self.with_current_primary(|p| p.promote_other(target_id))
    }

    pub fn signal_shutdown(&self) {
        match &self.inner {
            HaStandbyInner::Static(s) => s.signal_shutdown(),
            HaStandbyInner::Auto(a) => a.signal_shutdown(),
        }
    }

    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        match &mut self.inner {
            HaStandbyInner::Static(s) => s.stop(),
            HaStandbyInner::Auto(a) => a.stop(),
        }
    }
}

impl Drop for HaStandby {
    fn drop(&mut self) {
        self.stop();
    }
}
