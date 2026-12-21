//! Durable single-threaded Raft consensus state machine with log compaction and `InstallSnapshot`.

use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{crc32c, Environment, IoError, IoResult, StorageFile, VirtualTimestamp};
use axion_wal::Wal;

use crate::msg::{LogEntry, NodeId, RaftMessage};

const RAFT_META_MAGIC: u32 = 0x4158_524D; // "AXRM"
const RAFT_META_SIZE: usize = 48;
const NO_VOTE: u64 = u64::MAX;
const MAX_APPEND_BATCH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub heartbeat_interval: u64,
}

impl RaftConfig {
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        Self {
            id,
            peers,
            election_timeout_min: 30,
            election_timeout_max: 60,
            heartbeat_interval: 10,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct HardState {
    term: u64,
    voted_for: Option<NodeId>,
    snapshot_index: u64,
    snapshot_term: u64,
    wal_generation: u64,
}

pub struct RaftNode<E: Environment> {
    id: NodeId,
    peers: Vec<NodeId>,
    prefix: String,
    election_timeout_min: u64,
    election_timeout_max: u64,
    heartbeat_interval: u64,

    // Persistent Raft state
    current_term: u64,
    voted_for: Option<NodeId>,
    snapshot_index: u64,
    snapshot_term: u64,
    wal_generation: u64,
    snapshot_data: Vec<u8>,
    log: Vec<LogEntry>,
    wal: Option<Wal<E>>,
    needs_log_repair: bool,
    repaired_entries: u64,
    repairs_completed: u64,

    // Volatile Raft state
    role: Role,
    commit_index: u64,
    pending_snapshot: Option<(u64, Vec<u8>)>,
    votes_received: BTreeSet<NodeId>,
    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    election_deadline: VirtualTimestamp,
    heartbeat_deadline: VirtualTimestamp,
}

impl<E: Environment> std::fmt::Debug for RaftNode<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftNode")
            .field("id", &self.id)
            .field("role", &self.role)
            .field("current_term", &self.current_term)
            .field("voted_for", &self.voted_for)
            .field("snapshot_index", &self.snapshot_index)
            .field("log_len", &self.log.len())
            .field("commit_index", &self.commit_index)
            .finish()
    }
}

fn meta_path(prefix: &str) -> String {
    format!("{prefix}.raft_meta")
}

fn meta_tmp_path(prefix: &str) -> String {
    format!("{prefix}.raft_meta.tmp")
}

fn snap_path(prefix: &str) -> String {
    format!("{prefix}.raft_snap")
}

fn snap_tmp_path(prefix: &str) -> String {
    format!("{prefix}.raft_snap.tmp")
}

fn wal_path(prefix: &str, generation: u64) -> String {
    format!("{prefix}.raft_wal.{generation:016x}")
}

fn encode_wal_entry(term: u64, command: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8 + command.len());
    buf.extend_from_slice(&term.to_le_bytes());
    buf.extend_from_slice(command);
    buf
}

fn decode_wal_entry(index: u64, payload: &[u8]) -> IoResult<LogEntry> {
    if payload.len() < 8 {
        return Err(IoError::InvalidInput(
            "corrupt Raft WAL payload (< 8 bytes)".to_string(),
        ));
    }
    let term = u64::from_le_bytes(payload[0..8].try_into().unwrap());
    let command = payload[8..].to_vec();
    Ok(LogEntry {
        index,
        term,
        command,
    })
}

fn write_atomic_bytes<E: Environment>(
    env: &mut E,
    tmp: &str,
    final_path: &str,
    bytes: &[u8],
) -> IoResult<()> {
    {
        let mut f = env.open_file(tmp)?;
        f.set_len(0)?;
        f.write_all_at(0, bytes)?;
        f.sync_all()?;
    }
    env.rename_file(tmp, final_path)?;
    Ok(())
}

fn read_hard_state<E: Environment>(env: &mut E, path: &str) -> IoResult<HardState> {
    let file = env.open_file(path)?;
    if file.len()? != RAFT_META_SIZE as u64 {
        return Err(IoError::InvalidInput(
            "invalid raft_meta file size".to_string(),
        ));
    }
    let mut buf = [0u8; RAFT_META_SIZE];
    file.read_exact_at(0, &mut buf)?;

    let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
    let term = u64::from_le_bytes(buf[4..12].try_into().unwrap());
    let raw_vote = u64::from_le_bytes(buf[12..20].try_into().unwrap());
    let snapshot_index = u64::from_le_bytes(buf[20..28].try_into().unwrap());
    let snapshot_term = u64::from_le_bytes(buf[28..36].try_into().unwrap());
    let wal_generation = u64::from_le_bytes(buf[36..44].try_into().unwrap());
    let stored_crc = u32::from_le_bytes(buf[44..48].try_into().unwrap());

    if magic != RAFT_META_MAGIC || crc32c(&buf[..44]) != stored_crc {
        return Err(IoError::InvalidInput(
            "raft_meta magic or CRC32C mismatch".to_string(),
        ));
    }
    if wal_generation == 0 {
        return Err(IoError::InvalidInput(
            "raft_meta wal_generation must be >= 1".to_string(),
        ));
    }

    let voted_for = if raw_vote == NO_VOTE {
        None
    } else {
        Some(raw_vote)
    };
    Ok(HardState {
        term,
        voted_for,
        snapshot_index,
        snapshot_term,
        wal_generation,
    })
}

fn save_hard_state<E: Environment>(env: &mut E, prefix: &str, hs: HardState) -> IoResult<()> {
    let mut buf = [0u8; RAFT_META_SIZE];
    buf[0..4].copy_from_slice(&RAFT_META_MAGIC.to_le_bytes());
    buf[4..12].copy_from_slice(&hs.term.to_le_bytes());
    buf[12..20].copy_from_slice(&hs.voted_for.unwrap_or(NO_VOTE).to_le_bytes());
    buf[20..28].copy_from_slice(&hs.snapshot_index.to_le_bytes());
    buf[28..36].copy_from_slice(&hs.snapshot_term.to_le_bytes());
    buf[36..44].copy_from_slice(&hs.wal_generation.to_le_bytes());
    let crc = crc32c(&buf[..44]);
    buf[44..48].copy_from_slice(&crc.to_le_bytes());

    write_atomic_bytes(env, &meta_tmp_path(prefix), &meta_path(prefix), &buf)
}

fn read_snap_bytes<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()? as usize;
    let mut buf = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut buf)?;
    }
    Ok(buf)
}

impl<E: Environment> RaftNode<E> {
    pub fn open(env: &mut E, prefix: &str, config: RaftConfig) -> IoResult<Self> {
        let tmp_prefix = format!("{prefix}.raft_");
        for path in env.list_files() {
            if path.starts_with(&tmp_prefix) && path.ends_with(".tmp") {
                let _ = env.remove_file(&path);
            }
        }

        let m_path = meta_path(prefix);
        let hs = if env.file_exists(&m_path) {
            read_hard_state(env, &m_path)?
        } else {
            HardState {
                term: 0,
                voted_for: None,
                snapshot_index: 0,
                snapshot_term: 0,
                wal_generation: 1,
            }
        };

        let s_path = snap_path(prefix);
        let snapshot_data = if hs.snapshot_index > 0 && env.file_exists(&s_path) {
            read_snap_bytes(env, &s_path)?
        } else {
            Vec::new()
        };

        let w_path = wal_path(prefix, hs.wal_generation);
        let wal_start_lsn = hs.snapshot_index + 1;
        let (wal, records, corruption_detected) =
            match Wal::open_from_preserve_corruption(env, &w_path, wal_start_lsn) {
                Ok((wal, records, stats)) => (wal, records, stats.corruption_detected),
                Err(IoError::InvalidInput(msg))
                    if msg.contains("invalid WAL file header magic") =>
                {
                    // The WAL header itself is corrupt. Start from the sensitive Raft
                    // hard state/snapshot and require repair from peers before voting.
                    let _ = env.remove_file(&w_path);
                    let (wal, records, _) = Wal::open_from(env, &w_path, wal_start_lsn)?;
                    (wal, records, true)
                }
                Err(err) => return Err(err),
            };
        let mut log = Vec::with_capacity(records.len());
        for rec in records {
            log.push(decode_wal_entry(rec.lsn, &rec.payload)?);
        }

        let peers: Vec<NodeId> = config
            .peers
            .into_iter()
            .filter(|&p| p != config.id)
            .collect();

        let mut node = Self {
            id: config.id,
            peers,
            prefix: prefix.to_string(),
            election_timeout_min: config.election_timeout_min.max(1),
            election_timeout_max: config
                .election_timeout_max
                .max(config.election_timeout_min.max(1)),
            heartbeat_interval: config.heartbeat_interval.max(1),
            current_term: hs.term,
            voted_for: hs.voted_for,
            snapshot_index: hs.snapshot_index,
            snapshot_term: hs.snapshot_term,
            wal_generation: hs.wal_generation,
            snapshot_data,
            log,
            wal: Some(wal),
            needs_log_repair: corruption_detected,
            repaired_entries: 0,
            repairs_completed: 0,
            role: Role::Follower,
            commit_index: hs.snapshot_index,
            pending_snapshot: None,
            votes_received: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            election_deadline: VirtualTimestamp::ZERO,
            heartbeat_deadline: VirtualTimestamp::ZERO,
        };
        node.reset_election_deadline(env);
        Ok(node)
    }

    fn wal_mut(&mut self) -> &mut Wal<E> {
        self.wal.as_mut().expect("RaftNode WAL handle missing")
    }

    fn current_hard_state(&self) -> HardState {
        HardState {
            term: self.current_term,
            voted_for: self.voted_for,
            snapshot_index: self.snapshot_index,
            snapshot_term: self.snapshot_term,
            wal_generation: self.wal_generation,
        }
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn current_term(&self) -> u64 {
        self.current_term
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn snapshot_index(&self) -> u64 {
        self.snapshot_index
    }

    pub fn snapshot_term(&self) -> u64 {
        self.snapshot_term
    }

    pub fn snapshot_data(&self) -> &[u8] {
        &self.snapshot_data
    }

    pub fn take_pending_snapshot(&mut self) -> Option<(u64, Vec<u8>)> {
        self.pending_snapshot.take()
    }

    /// True while a corrupted local WAL tail is waiting to be repaired from peers.
    pub fn needs_log_repair(&self) -> bool {
        self.needs_log_repair
    }

    pub fn repaired_entries(&self) -> u64 {
        self.repaired_entries
    }

    pub fn repairs_completed(&self) -> u64 {
        self.repairs_completed
    }

    pub fn last_log_index(&self) -> u64 {
        self.snapshot_index + self.log.len() as u64
    }

    pub fn last_log_term(&self) -> u64 {
        self.log.last().map_or(self.snapshot_term, |e| e.term)
    }

    pub fn entry_at(&self, index: u64) -> Option<&LogEntry> {
        if index <= self.snapshot_index {
            None
        } else {
            self.log.get((index - self.snapshot_index - 1) as usize)
        }
    }

    pub fn committed_entries(&self) -> &[LogEntry] {
        let len = (self.commit_index.saturating_sub(self.snapshot_index) as usize).min(self.log.len());
        &self.log[..len]
    }

    pub fn committed_entries_since(&self, after_index: u64) -> &[LogEntry] {
        let start = (after_index.saturating_sub(self.snapshot_index) as usize).min(self.log.len());
        let end = (self.commit_index.saturating_sub(self.snapshot_index) as usize).min(self.log.len());
        if start >= end {
            &[]
        } else {
            &self.log[start..end]
        }
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            Some(0)
        } else if index == self.snapshot_index {
            Some(self.snapshot_term)
        } else if index < self.snapshot_index {
            None
        } else {
            self.entry_at(index).map(|e| e.term)
        }
    }

    fn quorum_size(&self) -> usize {
        (1 + self.peers.len()) / 2 + 1
    }

    fn reset_election_deadline(&mut self, env: &mut E) {
        let span = self.election_timeout_max - self.election_timeout_min + 1;
        let offset = env.random_u64() % span;
        self.election_deadline = env.now().saturating_add(self.election_timeout_min + offset);
    }

    /// Compacts committed log entries up through `snapshot_index` using `snapshot_data`.
    pub fn compact_log(
        &mut self,
        env: &mut E,
        snapshot_index: u64,
        snapshot_data: Vec<u8>,
    ) -> IoResult<()> {
        if snapshot_index <= self.snapshot_index {
            return Ok(());
        }
        if self.needs_log_repair {
            return Err(IoError::InvalidInput(
                "cannot compact Raft log while log repair is required".to_string(),
            ));
        }
        if snapshot_index > self.commit_index {
            return Err(IoError::InvalidInput(
                "cannot compact uncommitted Raft entries".to_string(),
            ));
        }
        let snapshot_term = self.term_at(snapshot_index).ok_or_else(|| {
            IoError::InvalidInput("missing term for Raft snapshot_index".to_string())
        })?;

        write_atomic_bytes(
            env,
            &snap_tmp_path(&self.prefix),
            &snap_path(&self.prefix),
            &snapshot_data,
        )?;

        let new_gen = self.wal_generation + 1;
        let new_wal_path = wal_path(&self.prefix, new_gen);
        // Discard an orphaned segment from an earlier compact_log that failed before
        // persisting the new hard state; the old generation is still authoritative.
        let _ = env.remove_file(&new_wal_path);
        let (mut new_wal, existing, _) = Wal::open_from(env, &new_wal_path, snapshot_index + 1)?;
        debug_assert!(existing.is_empty());

        let drop_count = (snapshot_index - self.snapshot_index) as usize;
        assert!(
            drop_count <= self.log.len(),
            "Raft snapshot index exceeds available log entries"
        );
        let suffix = &self.log[drop_count..];
        if !suffix.is_empty() {
            for entry in suffix {
                let payload = encode_wal_entry(entry.term, &entry.command);
                let lsn = new_wal.append(&payload)?;
                debug_assert_eq!(lsn, entry.index);
            }
            new_wal.sync()?;
        }

        let mut hs = self.current_hard_state();
        hs.snapshot_index = snapshot_index;
        hs.snapshot_term = snapshot_term;
        hs.wal_generation = new_gen;
        save_hard_state(env, &self.prefix, hs)?;

        let old_gen = self.wal_generation;
        self.wal = Some(new_wal);
        self.log.drain(0..drop_count);
        self.snapshot_index = snapshot_index;
        self.snapshot_term = snapshot_term;
        self.wal_generation = new_gen;
        self.snapshot_data = snapshot_data;

        let _ = env.remove_file(&wal_path(&self.prefix, old_gen));
        Ok(())
    }

    fn become_leader(&mut self, env: &mut E) -> Vec<(NodeId, RaftMessage)> {
        self.role = Role::Leader;
        let next_idx = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for &peer in &self.peers {
            self.next_index.insert(peer, next_idx);
            self.match_index.insert(peer, 0);
        }
        self.heartbeat_deadline = env.now().saturating_add(self.heartbeat_interval);
        self.build_append_entries_all()
    }

    fn build_append_entries_for_peer(&self, peer: NodeId) -> RaftMessage {
        let next_idx = self
            .next_index
            .get(&peer)
            .copied()
            .unwrap_or(self.last_log_index() + 1)
            .max(1);

        if next_idx <= self.snapshot_index {
            return RaftMessage::InstallSnapshot {
                term: self.current_term,
                leader_id: self.id,
                last_included_index: self.snapshot_index,
                last_included_term: self.snapshot_term,
                data: self.snapshot_data.clone(),
            };
        }

        let prev_log_index = next_idx - 1;
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);

        assert!(next_idx > self.snapshot_index);
        let start = usize::try_from(next_idx - self.snapshot_index - 1)
            .unwrap_or(usize::MAX)
            .min(self.log.len());
        let end = self.log.len().min(start.saturating_add(MAX_APPEND_BATCH));
        let entries = if start < end {
            self.log[start..end].to_vec()
        } else {
            Vec::new()
        };

        RaftMessage::AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
        }
    }

    fn build_append_entries_all(&self) -> Vec<(NodeId, RaftMessage)> {
        self.peers
            .iter()
            .map(|&peer| (peer, self.build_append_entries_for_peer(peer)))
            .collect()
    }

    fn start_election(&mut self, env: &mut E) -> IoResult<Vec<(NodeId, RaftMessage)>> {
        let mut hs = self.current_hard_state();
        hs.term += 1;
        hs.voted_for = Some(self.id);
        save_hard_state(env, &self.prefix, hs)?;

        self.current_term = hs.term;
        self.voted_for = Some(self.id);
        self.role = Role::Candidate;
        self.votes_received.clear();
        self.votes_received.insert(self.id);
        self.reset_election_deadline(env);

        if self.votes_received.len() >= self.quorum_size() {
            return Ok(self.become_leader(env));
        }

        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        let out = self
            .peers
            .iter()
            .map(|&peer| {
                (
                    peer,
                    RaftMessage::RequestVote {
                        term: self.current_term,
                        candidate_id: self.id,
                        last_log_index,
                        last_log_term,
                    },
                )
            })
            .collect();
        Ok(out)
    }

    fn step_down_to_term(&mut self, env: &mut E, new_term: u64) -> IoResult<()> {
        let mut hs = self.current_hard_state();
        hs.term = new_term;
        hs.voted_for = None;
        save_hard_state(env, &self.prefix, hs)?;

        self.current_term = new_term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.votes_received.clear();
        self.reset_election_deadline(env);
        Ok(())
    }

    /// Advances virtual timers: triggers heartbeats on Leaders or elections on Followers/Candidates.
    pub fn tick(&mut self, env: &mut E) -> IoResult<Vec<(NodeId, RaftMessage)>> {
        let now = env.now();
        match self.role {
            Role::Leader => {
                if now >= self.heartbeat_deadline {
                    self.heartbeat_deadline = now.saturating_add(self.heartbeat_interval);
                    return Ok(self.build_append_entries_all());
                }
                Ok(Vec::new())
            }
            Role::Follower | Role::Candidate => {
                if self.needs_log_repair {
                    if now >= self.election_deadline {
                        self.reset_election_deadline(env);
                    }
                    return Ok(Vec::new());
                }
                if now >= self.election_deadline {
                    return self.start_election(env);
                }
                Ok(Vec::new())
            }
        }
    }

    /// Appends a client command to the Leader's durable log; returns `None` if not Leader.
    pub fn propose(&mut self, _env: &mut E, command: Vec<u8>) -> IoResult<Option<u64>> {
        if self.role != Role::Leader || self.needs_log_repair {
            return Ok(None);
        }
        let term = self.current_term;
        let payload = encode_wal_entry(term, &command);
        let expected_index = self.last_log_index() + 1;
        let index = self.wal_mut().append_and_sync(&payload)?;
        assert_eq!(
            index, expected_index,
            "Raft WAL appended index must follow the last log index"
        );
        self.log.push(LogEntry {
            index,
            term,
            command,
        });
        if self.quorum_size() == 1 {
            self.commit_index = index;
        }
        Ok(Some(index))
    }

    /// Handles a single inbound `RaftMessage` from `from` and returns outbound messages.
    pub fn step(
        &mut self,
        env: &mut E,
        from: NodeId,
        msg: RaftMessage,
    ) -> IoResult<Vec<(NodeId, RaftMessage)>> {
        let msg_term = msg.term();
        if msg_term > self.current_term {
            self.step_down_to_term(env, msg_term)?;
        }

        match msg {
            RaftMessage::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                if term < self.current_term {
                    return Ok(vec![(
                        from,
                        RaftMessage::RequestVoteResp {
                            term: self.current_term,
                            vote_granted: false,
                        },
                    )]);
                }

                if self.needs_log_repair {
                    return Ok(vec![(
                        from,
                        RaftMessage::RequestVoteResp {
                            term: self.current_term,
                            vote_granted: false,
                        },
                    )]);
                }

                let can_vote = self.voted_for.is_none() || self.voted_for == Some(candidate_id);
                let up_to_date =
                    (last_log_term, last_log_index) >= (self.last_log_term(), self.last_log_index());

                let vote_granted = if can_vote && up_to_date {
                    if self.voted_for != Some(candidate_id) {
                        let mut hs = self.current_hard_state();
                        hs.voted_for = Some(candidate_id);
                        save_hard_state(env, &self.prefix, hs)?;
                        self.voted_for = Some(candidate_id);
                    }
                    self.reset_election_deadline(env);
                    true
                } else {
                    false
                };

                Ok(vec![(
                    from,
                    RaftMessage::RequestVoteResp {
                        term: self.current_term,
                        vote_granted,
                    },
                )])
            }

            RaftMessage::RequestVoteResp { term, vote_granted } => {
                if self.role == Role::Candidate && term == self.current_term && vote_granted {
                    self.votes_received.insert(from);
                    if self.votes_received.len() >= self.quorum_size() {
                        return Ok(self.become_leader(env));
                    }
                }
                Ok(Vec::new())
            }

            RaftMessage::AppendEntries {
                term,
                leader_id: _,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                if term < self.current_term {
                    return Ok(vec![(
                        from,
                        RaftMessage::AppendEntriesResp {
                            term: self.current_term,
                            success: false,
                            match_index: 0,
                            conflict_index: 0,
                        },
                    )]);
                }

                if self.role == Role::Candidate {
                    self.role = Role::Follower;
                    self.votes_received.clear();
                }
                self.reset_election_deadline(env);

                if prev_log_index < self.snapshot_index {
                    return Ok(vec![(
                        from,
                        RaftMessage::AppendEntriesResp {
                            term: self.current_term,
                            success: false,
                            match_index: 0,
                            conflict_index: self.snapshot_index + 1,
                        },
                    )]);
                }

                if prev_log_index > self.snapshot_index {
                    if prev_log_index > self.last_log_index() {
                        return Ok(vec![(
                            from,
                            RaftMessage::AppendEntriesResp {
                                term: self.current_term,
                                success: false,
                                match_index: 0,
                                conflict_index: self.last_log_index() + 1,
                            },
                        )]);
                    }
                    if self.term_at(prev_log_index) != Some(prev_log_term) {
                        let bad_term = self.term_at(prev_log_index).unwrap_or(0);
                        let mut first_in_term = prev_log_index;
                        while first_in_term > self.snapshot_index + 1
                            && self.term_at(first_in_term - 1) == Some(bad_term)
                        {
                            first_in_term -= 1;
                        }
                        return Ok(vec![(
                            from,
                            RaftMessage::AppendEntriesResp {
                                term: self.current_term,
                                success: false,
                                match_index: 0,
                                conflict_index: first_in_term,
                            },
                        )]);
                    }
                } else if prev_log_index == self.snapshot_index
                    && self.term_at(prev_log_index) != Some(prev_log_term)
                {
                    return Ok(vec![(
                        from,
                        RaftMessage::AppendEntriesResp {
                            term: self.current_term,
                            success: false,
                            match_index: 0,
                            conflict_index: self.snapshot_index + 1,
                        },
                    )]);
                }

                let verified_end = prev_log_index.saturating_add(entries.len() as u64);
                let mut appended = false;
                let mut appended_entries = 0u64;

                for entry in entries {
                    let idx = entry.index;
                    if idx <= self.snapshot_index {
                        continue;
                    }
                    if let Some(existing) = self.entry_at(idx) {
                        if existing.term == entry.term {
                            continue;
                        }
                        let keep = idx - 1;
                        assert!(keep >= self.snapshot_index);
                        let keep_len = (keep - self.snapshot_index) as usize;
                        assert!(keep_len <= self.log.len());
                        self.wal_mut().truncate_after(keep)?;
                        self.log.truncate(keep_len);
                    }
                    let payload = encode_wal_entry(entry.term, &entry.command);
                    let lsn = self.wal_mut().append(&payload)?;
                    debug_assert_eq!(lsn, idx);
                    self.log.push(entry);
                    appended = true;
                    appended_entries += 1;
                }

                if appended {
                    self.wal_mut().sync()?;
                }

                if self.needs_log_repair {
                    // The leader has validated our prefix and (re)sent any missing suffix;
                    // discard the preserved corrupted tail only now.
                    self.wal_mut().discard_deferred_tail()?;
                    self.needs_log_repair = false;
                    self.repairs_completed += 1;
                    self.repaired_entries += appended_entries;
                }

                let target_commit = leader_commit.min(verified_end).min(self.last_log_index());
                if target_commit > self.commit_index {
                    self.commit_index = target_commit;
                }

                Ok(vec![(
                    from,
                    RaftMessage::AppendEntriesResp {
                        term: self.current_term,
                        success: true,
                        match_index: verified_end,
                        conflict_index: 0,
                    },
                )])
            }

            RaftMessage::AppendEntriesResp {
                term,
                success,
                match_index,
                conflict_index,
            } => {
                if self.role != Role::Leader || term != self.current_term {
                    return Ok(Vec::new());
                }

                if success {
                    let cur_match = self.match_index.entry(from).or_insert(0);
                    if match_index > *cur_match {
                        *cur_match = match_index;
                    }
                    let cur_next = self.next_index.entry(from).or_insert(1);
                    if match_index + 1 > *cur_next {
                        *cur_next = match_index + 1;
                    }

                    let quorum = self.quorum_size();
                    for idx in ((self.commit_index + 1)..=self.last_log_index()).rev() {
                        if self.term_at(idx) == Some(self.current_term) {
                            let replicated = 1
                                + self
                                    .peers
                                    .iter()
                                    .filter(|p| self.match_index.get(p).copied().unwrap_or(0) >= idx)
                                    .count();
                            if replicated >= quorum {
                                self.commit_index = idx;
                                break;
                            }
                        }
                    }

                    let peer_next = self.next_index.get(&from).copied().unwrap_or(1);
                    if peer_next <= self.last_log_index() {
                        return Ok(vec![(from, self.build_append_entries_for_peer(from))]);
                    }
                } else {
                    let cur_next = self.next_index.entry(from).or_insert(1);
                    if conflict_index > 0 {
                        *cur_next = conflict_index.min(*cur_next).max(1);
                    } else {
                        *cur_next = cur_next.saturating_sub(1).max(1);
                    }
                    return Ok(vec![(from, self.build_append_entries_for_peer(from))]);
                }

                Ok(Vec::new())
            }

            RaftMessage::InstallSnapshot {
                term,
                leader_id: _,
                last_included_index,
                last_included_term,
                data,
            } => {
                if term < self.current_term {
                    return Ok(vec![(
                        from,
                        RaftMessage::InstallSnapshotResp {
                            term: self.current_term,
                            match_index: self.last_log_index(),
                        },
                    )]);
                }

                if self.role == Role::Candidate {
                    self.role = Role::Follower;
                    self.votes_received.clear();
                }
                self.reset_election_deadline(env);

                if last_included_index <= self.snapshot_index
                    || last_included_index <= self.commit_index
                {
                    return Ok(vec![(
                        from,
                        RaftMessage::InstallSnapshotResp {
                            term: self.current_term,
                            match_index: self.last_log_index().max(last_included_index),
                        },
                    )]);
                }

                let suffix: Vec<LogEntry> = if self.term_at(last_included_index)
                    == Some(last_included_term)
                {
                    let drop_count = (last_included_index - self.snapshot_index) as usize;
                    assert!(drop_count <= self.log.len());
                    self.log[drop_count..].to_vec()
                } else {
                    Vec::new()
                };
                let suffix_len = suffix.len() as u64;

                write_atomic_bytes(
                    env,
                    &snap_tmp_path(&self.prefix),
                    &snap_path(&self.prefix),
                    &data,
                )?;

                let new_gen = self.wal_generation + 1;
                let new_wal_path = wal_path(&self.prefix, new_gen);
                let (mut new_wal, existing, _) =
                    Wal::open_from(env, &new_wal_path, last_included_index + 1)?;
                debug_assert!(existing.is_empty());

                if !suffix.is_empty() {
                    for entry in &suffix {
                        let payload = encode_wal_entry(entry.term, &entry.command);
                        let lsn = new_wal.append(&payload)?;
                        debug_assert_eq!(lsn, entry.index);
                    }
                    new_wal.sync()?;
                }

                let mut hs = self.current_hard_state();
                hs.snapshot_index = last_included_index;
                hs.snapshot_term = last_included_term;
                hs.wal_generation = new_gen;
                save_hard_state(env, &self.prefix, hs)?;

                let old_gen = self.wal_generation;
                self.wal = Some(new_wal);
                self.snapshot_index = last_included_index;
                self.snapshot_term = last_included_term;
                self.wal_generation = new_gen;
                self.snapshot_data = data.clone();
                self.log = suffix;
                self.commit_index = self.commit_index.max(last_included_index);
                self.pending_snapshot = Some((last_included_index, data));
                if self.needs_log_repair {
                    self.needs_log_repair = false;
                    self.repairs_completed += 1;
                    self.repaired_entries += suffix_len;
                }

                let _ = env.remove_file(&wal_path(&self.prefix, old_gen));

                Ok(vec![(
                    from,
                    RaftMessage::InstallSnapshotResp {
                        term: self.current_term,
                        match_index: self.last_log_index(),
                    },
                )])
            }

            RaftMessage::InstallSnapshotResp { term, match_index } => {
                if self.role != Role::Leader || term != self.current_term {
                    return Ok(Vec::new());
                }

                let cur_match = self.match_index.entry(from).or_insert(0);
                if match_index > *cur_match {
                    *cur_match = match_index;
                }
                let cur_next = self.next_index.entry(from).or_insert(1);
                if match_index + 1 > *cur_next {
                    *cur_next = match_index + 1;
                }

                let peer_next = self.next_index.get(&from).copied().unwrap_or(1);
                if peer_next <= self.last_log_index() {
                    return Ok(vec![(from, self.build_append_entries_for_peer(from))]);
                }

                Ok(Vec::new())
            }
        }
    }
}
