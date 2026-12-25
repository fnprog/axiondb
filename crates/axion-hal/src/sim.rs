//! Deterministic in-memory simulation environment with fault injection.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

use crate::rng::DeterministicRng;
use crate::traits::{
    AsyncStorageFile, BufferId, Environment, IoCompletion, IoError, IoResult, IoToken, Network,
    Scheduler, StorageFile, VirtualTimestamp,
};

/// Fault probabilities (0..=100) injected by `SimEnv`.
#[derive(Debug, Clone, Copy)]
pub struct FaultConfig {
    /// Probability that an uncommitted dirty file leaves a torn prefix on `crash()`.
    pub torn_write_prob_pct: u32,
    /// Probability that `write_at` fails with `IoError::Interrupted` (after optional partial write).
    pub write_error_prob_pct: u32,
    /// Probability that `sync_all` fails with `IoError::Interrupted`.
    pub sync_error_prob_pct: u32,
    /// Probability that a torn tail on `crash()` has 1..=8 trailing bytes corrupted.
    pub corrupt_torn_tail_prob_pct: u32,
    /// When > 0, each dirty write/truncate op queued since the last successful sync is
    /// persisted independently on `crash()` with this probability, in shuffled order
    /// (out-of-order power-loss persistence). 0 keeps the legacy whole-file torn model.
    pub out_of_order_dirty_prob_pct: u32,
    /// Probability that `write_at` persists a partial prefix and fails with `IoError::NoSpace`.
    pub enospc_prob_pct: u32,
    /// Probability that `write_at` returns a short `Ok(n < len)` without an error.
    pub short_write_prob_pct: u32,
    /// Probability that `sync_all` persists a random subset of dirty ops and then fails
    /// with `IoError::Interrupted` (partial fsync).
    pub partial_sync_prob_pct: u32,
    /// Probability that `rename_file` fails with `IoError::Interrupted` without mutating.
    pub rename_error_prob_pct: u32,
}

impl Default for FaultConfig {
    fn default() -> Self {
        Self {
            torn_write_prob_pct: 35,
            write_error_prob_pct: 3,
            sync_error_prob_pct: 2,
            corrupt_torn_tail_prob_pct: 30,
            out_of_order_dirty_prob_pct: 0,
            enospc_prob_pct: 0,
            short_write_prob_pct: 0,
            partial_sync_prob_pct: 0,
            rename_error_prob_pct: 0,
        }
    }
}

impl FaultConfig {
    /// Disables all injected errors and torn writes (pure lossless page-cache drop on crash).
    pub const fn lossless() -> Self {
        Self {
            torn_write_prob_pct: 0,
            write_error_prob_pct: 0,
            sync_error_prob_pct: 0,
            corrupt_torn_tail_prob_pct: 0,
            out_of_order_dirty_prob_pct: 0,
            enospc_prob_pct: 0,
            short_write_prob_pct: 0,
            partial_sync_prob_pct: 0,
            rename_error_prob_pct: 0,
        }
    }
}

#[derive(Debug, Clone)]
enum PendingOp {
    Write { offset: usize, data: Vec<u8> },
    SetLen { len: usize },
}

fn apply_pending_op(durable: &mut Vec<u8>, op: &PendingOp) {
    match op {
        PendingOp::Write { offset, data } => {
            let end = offset.saturating_add(data.len());
            if end > durable.len() {
                durable.resize(end, 0);
            }
            durable[*offset..end].copy_from_slice(data);
        }
        PendingOp::SetLen { len } => durable.resize(*len, 0),
    }
}

#[derive(Debug, Clone, Default)]
struct SimFileState {
    durable: Vec<u8>,
    staged: Vec<u8>,
    pending: Vec<PendingOp>,
    dirty: bool,
}

#[derive(Debug)]
struct SimDiskState {
    files: BTreeMap<String, SimFileState>,
    rng: DeterministicRng,
    faults: FaultConfig,
    sync_calls: u64,
    in_flight_buffers: BTreeSet<BufferId>,
    next_io_token: u64,
    enospc_errors_injected: u64,
    short_writes_injected: u64,
    partial_syncs_injected: u64,
    rename_errors_injected: u64,
    out_of_order_ops_persisted: u64,
}

/// Deterministic event scheduler backed by a `BTreeMap` ordered by `(due_time, seq)`.
#[derive(Debug, Default)]
pub struct SimScheduler {
    queue: BTreeMap<(VirtualTimestamp, u64), u64>,
    next_seq: u64,
}

impl Scheduler for SimScheduler {
    fn schedule_after(
        &mut self,
        now: VirtualTimestamp,
        delay_ticks: u64,
        task_id: u64,
    ) -> VirtualTimestamp {
        let due = now.saturating_add(delay_ticks);
        let seq = self.next_seq;
        self.next_seq += 1;
        self.queue.insert((due, seq), task_id);
        due
    }

    fn pop_due(&mut self, now: VirtualTimestamp) -> Option<u64> {
        let first_key = self.queue.keys().next().copied()?;
        if first_key.0 <= now {
            self.queue.remove(&first_key)
        } else {
            None
        }
    }

    fn next_due(&self) -> Option<VirtualTimestamp> {
        self.queue.keys().next().map(|(ts, _)| *ts)
    }

    fn pending_count(&self) -> usize {
        self.queue.len()
    }
}

/// Network fault probabilities and latency parameters injected by `SimNetwork`.
#[derive(Debug, Clone, Copy)]
pub struct NetworkFaultConfig {
    /// Probability (0..=100) that a sent message is dropped.
    pub drop_prob_pct: u32,
    /// Probability (0..=100) that a delivered message is duplicated.
    pub duplicate_prob_pct: u32,
    /// Maximum simulated delivery delay in virtual ticks (0 = immediate delivery).
    pub max_delay_ticks: u64,
}

impl Default for NetworkFaultConfig {
    fn default() -> Self {
        Self {
            drop_prob_pct: 5,
            duplicate_prob_pct: 3,
            max_delay_ticks: 8,
        }
    }
}

impl NetworkFaultConfig {
    pub const fn lossless() -> Self {
        Self {
            drop_prob_pct: 0,
            duplicate_prob_pct: 0,
            max_delay_ticks: 0,
        }
    }
}

/// Deterministic in-memory message network with drops, duplicates, variable delays,
/// asymmetric link partitions, and slow/gray node delays.
#[derive(Debug)]
pub struct SimNetwork {
    rng: DeterministicRng,
    now: VirtualTimestamp,
    faults: NetworkFaultConfig,
    next_seq: u64,
    blocked_links: BTreeSet<(u64, u64)>,
    node_extra_delay: BTreeMap<u64, u64>,
    in_flight: BTreeMap<(VirtualTimestamp, u64), (u64, u64, Vec<u8>)>,
    ready: BTreeMap<u64, Vec<(u64, Vec<u8>)>>,
    dropped_packets: u64,
    duplicated_packets: u64,
    delivered_packets: u64,
}

impl Default for SimNetwork {
    fn default() -> Self {
        Self::new(0x4E45_5401, NetworkFaultConfig::lossless())
    }
}

impl SimNetwork {
    pub fn new(seed: u64, faults: NetworkFaultConfig) -> Self {
        Self {
            rng: DeterministicRng::new(seed),
            now: VirtualTimestamp::ZERO,
            faults,
            next_seq: 0,
            blocked_links: BTreeSet::new(),
            node_extra_delay: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            ready: BTreeMap::new(),
            dropped_packets: 0,
            duplicated_packets: 0,
            delivered_packets: 0,
        }
    }

    pub fn set_now(&mut self, now: VirtualTimestamp) {
        self.now = now;
        self.deliver_due();
    }

    pub fn deliver_due(&mut self) {
        loop {
            let Some(&first_key) = self.in_flight.keys().next() else {
                break;
            };
            if first_key.0 > self.now {
                break;
            }
            if let Some((from, to, payload)) = self.in_flight.remove(&first_key) {
                if self.blocked_links.contains(&(from, to)) {
                    self.dropped_packets += 1;
                } else {
                    self.ready.entry(to).or_default().push((from, payload));
                }
            }
        }
    }

    pub fn partition_link(&mut self, from: u64, to: u64) {
        self.blocked_links.insert((from, to));
    }

    pub fn heal_link(&mut self, from: u64, to: u64) {
        self.blocked_links.remove(&(from, to));
    }

    pub fn isolate_node(&mut self, node: u64, peers: &[u64]) {
        for &peer in peers {
            if peer != node {
                self.blocked_links.insert((node, peer));
                self.blocked_links.insert((peer, node));
            }
        }
    }

    pub fn heal_all(&mut self) {
        self.blocked_links.clear();
        self.node_extra_delay.clear();
    }

    pub fn set_node_delay(&mut self, node: u64, extra_ticks: u64) {
        if extra_ticks == 0 {
            self.node_extra_delay.remove(&node);
        } else {
            self.node_extra_delay.insert(node, extra_ticks);
        }
    }

    pub fn dropped_packets(&self) -> u64 {
        self.dropped_packets
    }

    pub fn duplicated_packets(&self) -> u64 {
        self.duplicated_packets
    }

    pub fn delivered_packets(&self) -> u64 {
        self.delivered_packets
    }
}

impl Network for SimNetwork {
    fn send(&mut self, from: u64, to: u64, payload: Vec<u8>) -> IoResult<()> {
        if self.blocked_links.contains(&(from, to)) {
            self.dropped_packets += 1;
            return Ok(());
        }
        if self.faults.drop_prob_pct > 0 && self.rng.gen_bool(self.faults.drop_prob_pct, 100) {
            self.dropped_packets += 1;
            return Ok(());
        }

        let extra = self.node_extra_delay.get(&from).copied().unwrap_or(0)
            + self.node_extra_delay.get(&to).copied().unwrap_or(0);
        let jitter = if self.faults.max_delay_ticks > 0 {
            1 + self.rng.gen_range(self.faults.max_delay_ticks)
        } else {
            0
        };
        let delay = jitter + extra;

        let duplicate = self.faults.duplicate_prob_pct > 0
            && self.rng.gen_bool(self.faults.duplicate_prob_pct, 100);
        if duplicate {
            self.duplicated_packets += 1;
            let dup_jitter = 1 + self.rng.gen_range(self.faults.max_delay_ticks.max(1));
            let dup_due = self.now.saturating_add(dup_jitter + extra);
            let dup_seq = self.next_seq;
            self.next_seq += 1;
            self.in_flight
                .insert((dup_due, dup_seq), (from, to, payload.clone()));
        }

        if delay == 0 {
            self.ready.entry(to).or_default().push((from, payload));
        } else {
            let due = self.now.saturating_add(delay);
            let seq = self.next_seq;
            self.next_seq += 1;
            self.in_flight.insert((due, seq), (from, to, payload));
        }
        Ok(())
    }

    fn recv(&mut self, node_id: u64) -> Option<(u64, Vec<u8>)> {
        self.deliver_due();
        let inbox = self.ready.get_mut(&node_id)?;
        if inbox.is_empty() {
            None
        } else {
            self.delivered_packets += 1;
            Some(inbox.remove(0))
        }
    }
}

/// Handle to an open simulated file.
#[derive(Debug, Clone)]
pub struct SimFile {
    path: String,
    disk: Rc<RefCell<SimDiskState>>,
    pending_async: VecDeque<IoCompletion>,
}

impl SimFile {
    fn reserve_buffer(&self, buffer_id: BufferId) -> IoResult<()> {
        let mut disk = self.disk.borrow_mut();
        if !disk.in_flight_buffers.insert(buffer_id) {
            return Err(IoError::BufferInUse(buffer_id.0));
        }
        Ok(())
    }

    fn allocate_token(&self) -> IoToken {
        let mut disk = self.disk.borrow_mut();
        let token = IoToken(disk.next_io_token);
        disk.next_io_token = disk.next_io_token.wrapping_add(1);
        token
    }
}

impl AsyncStorageFile for SimFile {
    fn submit_read_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        len: usize,
    ) -> IoResult<IoToken> {
        self.reserve_buffer(buffer_id)?;
        let token = self.allocate_token();
        let mut data = vec![0u8; len];
        let result = match self.read_at(offset, &mut data) {
            Ok(n) => {
                data.truncate(n);
                Ok(data)
            }
            Err(err) => Err(err),
        };
        self.pending_async.push_back(IoCompletion::Read {
            token,
            buffer_id,
            offset,
            result,
        });
        Ok(token)
    }

    fn submit_write_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        data: &[u8],
    ) -> IoResult<IoToken> {
        self.submit_write_owned_at(offset, buffer_id, data.to_vec())
    }

    fn submit_write_owned_at(
        &mut self,
        offset: u64,
        buffer_id: BufferId,
        data: Vec<u8>,
    ) -> IoResult<IoToken> {
        self.reserve_buffer(buffer_id)?;
        let token = self.allocate_token();
        let result = self.write_at(offset, &data);
        self.pending_async.push_back(IoCompletion::Write {
            token,
            buffer_id,
            offset,
            result,
            data,
        });
        Ok(token)
    }

    fn submit_sync_all(&mut self) -> IoResult<IoToken> {
        let token = self.allocate_token();
        let result = self.sync_all();
        self.pending_async.push_back(IoCompletion::Sync { token, result });
        Ok(token)
    }

    fn poll_completion(&mut self) -> IoResult<Option<IoCompletion>> {
        let completion = self.pending_async.pop_front();
        if let Some(done) = &completion {
            match done {
                IoCompletion::Read { buffer_id, .. } | IoCompletion::Write { buffer_id, .. } => {
                    self.disk.borrow_mut().in_flight_buffers.remove(buffer_id);
                }
                IoCompletion::Sync { .. } => {}
            }
        }
        Ok(completion)
    }
}

impl StorageFile for SimFile {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> {
        let disk = self.disk.borrow();
        let file = disk.files.get(&self.path).ok_or(IoError::NotFound)?;
        let start = usize::try_from(offset)
            .map_err(|_| IoError::InvalidInput("offset overflow".to_string()))?;
        if start >= file.staged.len() || buf.is_empty() {
            return Ok(0);
        }
        let avail = file.staged.len() - start;
        let to_copy = avail.min(buf.len());
        buf[..to_copy].copy_from_slice(&file.staged[start..start + to_copy]);
        Ok(to_copy)
    }

    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        let mut disk = self.disk.borrow_mut();
        let faults = disk.faults;
        let start = usize::try_from(offset)
            .map_err(|_| IoError::InvalidInput("offset overflow".to_string()))?;

        let inject_enospc =
            faults.enospc_prob_pct > 0 && disk.rng.gen_bool(faults.enospc_prob_pct, 100);
        let inject_short = !inject_enospc
            && faults.short_write_prob_pct > 0
            && data.len() > 1
            && disk.rng.gen_bool(faults.short_write_prob_pct, 100);
        let write_err_pct = faults.write_error_prob_pct;
        let inject_err =
            !inject_enospc && !inject_short && write_err_pct > 0 && disk.rng.gen_bool(write_err_pct, 100);

        if inject_enospc {
            if !data.is_empty() {
                let partial = disk.rng.gen_range(data.len() as u64) as usize;
                if partial > 0 {
                    let file = disk.files.get_mut(&self.path).ok_or(IoError::NotFound)?;
                    let end = start + partial;
                    if end > file.staged.len() {
                        file.staged.resize(end, 0);
                    }
                    file.staged[start..end].copy_from_slice(&data[..partial]);
                    file.pending.push(PendingOp::Write {
                        offset: start,
                        data: data[..partial].to_vec(),
                    });
                    file.dirty = true;
                }
            }
            disk.enospc_errors_injected += 1;
            return Err(IoError::NoSpace);
        }

        if inject_short {
            let partial = 1 + disk.rng.gen_range((data.len() - 1) as u64) as usize;
            let file = disk.files.get_mut(&self.path).ok_or(IoError::NotFound)?;
            let end = start + partial;
            if end > file.staged.len() {
                file.staged.resize(end, 0);
            }
            file.staged[start..end].copy_from_slice(&data[..partial]);
            file.pending.push(PendingOp::Write {
                offset: start,
                data: data[..partial].to_vec(),
            });
            file.dirty = true;
            disk.short_writes_injected += 1;
            return Ok(partial);
        }

        if inject_err {
            if !data.is_empty() {
                let partial = disk.rng.gen_range(data.len() as u64) as usize;
                if partial > 0 {
                    let file = disk.files.get_mut(&self.path).ok_or(IoError::NotFound)?;
                    let end = start + partial;
                    if end > file.staged.len() {
                        file.staged.resize(end, 0);
                    }
                    file.staged[start..end].copy_from_slice(&data[..partial]);
                    file.pending.push(PendingOp::Write {
                        offset: start,
                        data: data[..partial].to_vec(),
                    });
                    file.dirty = true;
                }
            }
            return Err(IoError::Interrupted);
        }

        let file = disk.files.get_mut(&self.path).ok_or(IoError::NotFound)?;
        let end = start + data.len();
        if end > file.staged.len() {
            file.staged.resize(end, 0);
        }
        assert!(end <= file.staged.len(), "SimFile staged buffer resize invariant");
        file.staged[start..end].copy_from_slice(data);
        file.pending.push(PendingOp::Write {
            offset: start,
            data: data.to_vec(),
        });
        file.dirty = true;
        Ok(data.len())
    }

    fn sync_all(&mut self) -> IoResult<()> {
        let mut disk = self.disk.borrow_mut();
        let faults = disk.faults;
        let sync_err_pct = faults.sync_error_prob_pct;
        let inject_err = sync_err_pct > 0 && disk.rng.gen_bool(sync_err_pct, 100);
        if inject_err {
            return Err(IoError::Interrupted);
        }
        let partial_pct = faults.partial_sync_prob_pct;
        let SimDiskState {
            ref mut files,
            ref mut rng,
            ref mut partial_syncs_injected,
            ref mut sync_calls,
            ..
        } = *disk;
        let file = files.get_mut(&self.path).ok_or(IoError::NotFound)?;
        if partial_pct > 0 && !file.pending.is_empty() && rng.gen_bool(partial_pct, 100) {
            let ops = std::mem::take(&mut file.pending);
            let mut kept = Vec::new();
            for op in ops {
                if rng.gen_bool(50, 100) {
                    apply_pending_op(&mut file.durable, &op);
                } else {
                    kept.push(op);
                }
            }
            file.pending = kept;
            file.dirty = !file.pending.is_empty() || file.staged != file.durable;
            *partial_syncs_injected += 1;
            return Err(IoError::Interrupted);
        }
        file.durable = file.staged.clone();
        file.pending.clear();
        file.dirty = false;
        assert_eq!(file.durable, file.staged, "SimFile durable/staged sync invariant");
        *sync_calls += 1;
        Ok(())
    }

    fn len(&self) -> IoResult<u64> {
        let disk = self.disk.borrow();
        let file = disk.files.get(&self.path).ok_or(IoError::NotFound)?;
        Ok(file.staged.len() as u64)
    }

    fn set_len(&mut self, size: u64) -> IoResult<()> {
        let new_len = usize::try_from(size)
            .map_err(|_| IoError::InvalidInput("size overflow".to_string()))?;
        let mut disk = self.disk.borrow_mut();
        let file = disk.files.get_mut(&self.path).ok_or(IoError::NotFound)?;
        file.staged.resize(new_len, 0);
        file.pending.push(PendingOp::SetLen { len: new_len });
        file.dirty = true;
        Ok(())
    }
}

/// Deterministic simulation environment driving disk faults, virtual time, scheduler, and network.
#[derive(Debug)]
pub struct SimEnv {
    now: VirtualTimestamp,
    disk: Rc<RefCell<SimDiskState>>,
    scheduler: SimScheduler,
    network: SimNetwork,
    torn_writes_injected: u64,
    corrupted_tails_injected: u64,
}

impl SimEnv {
    pub fn new(seed: u64, faults: FaultConfig) -> Self {
        Self {
            now: VirtualTimestamp::ZERO,
            disk: Rc::new(RefCell::new(SimDiskState {
                files: BTreeMap::new(),
                rng: DeterministicRng::new(seed),
                faults,
                sync_calls: 0,
                in_flight_buffers: BTreeSet::new(),
                next_io_token: 1,
                enospc_errors_injected: 0,
                short_writes_injected: 0,
                partial_syncs_injected: 0,
                rename_errors_injected: 0,
                out_of_order_ops_persisted: 0,
            })),
            scheduler: SimScheduler::default(),
            network: SimNetwork::default(),
            torn_writes_injected: 0,
            corrupted_tails_injected: 0,
        }
    }

    /// Simulates an abrupt power-loss / process crash across all open/dirty files.
    pub fn crash(&mut self) {
        let mut torn_add = 0u64;
        let mut corrupt_add = 0u64;
        {
            let mut disk = self.disk.borrow_mut();
            let faults = disk.faults;
            let SimDiskState {
                ref mut files,
                ref mut rng,
                ref mut out_of_order_ops_persisted,
                ..
            } = *disk;

            for file in files.values_mut() {
                if !file.dirty {
                    continue;
                }

                if faults.out_of_order_dirty_prob_pct > 0 && !file.pending.is_empty() {
                    let ops = std::mem::take(&mut file.pending);
                    let mut selected: Vec<PendingOp> = Vec::new();
                    for op in ops {
                        if !rng.gen_bool(faults.out_of_order_dirty_prob_pct, 100) {
                            continue;
                        }
                        let torn = faults.torn_write_prob_pct > 0
                            && rng.gen_bool(faults.torn_write_prob_pct, 100);
                        match op {
                            PendingOp::Write { offset, data } => {
                                if torn && !data.is_empty() {
                                    let partial = rng.gen_range((data.len() + 1) as u64) as usize;
                                    if partial == 0 {
                                        continue;
                                    }
                                    let mut prefix = data[..partial].to_vec();
                                    torn_add += 1;
                                    if faults.corrupt_torn_tail_prob_pct > 0
                                        && rng.gen_bool(faults.corrupt_torn_tail_prob_pct, 100)
                                    {
                                        let max_corrupt = partial.min(8);
                                        let corrupt_count =
                                            1 + rng.gen_range(max_corrupt as u64) as usize;
                                        let start_idx = partial - corrupt_count;
                                        for byte in &mut prefix[start_idx..partial] {
                                            let mask = (1 + rng.gen_range(255)) as u8;
                                            *byte ^= mask;
                                        }
                                        corrupt_add += 1;
                                    }
                                    selected.push(PendingOp::Write {
                                        offset,
                                        data: prefix,
                                    });
                                } else {
                                    selected.push(PendingOp::Write { offset, data });
                                }
                            }
                            PendingOp::SetLen { len } => {
                                if !torn {
                                    selected.push(PendingOp::SetLen { len });
                                }
                            }
                        }
                    }
                    // Persist selected dirty regions in an out-of-order (shuffled) order.
                    for i in (1..selected.len()).rev() {
                        let j = rng.gen_range((i + 1) as u64) as usize;
                        selected.swap(i, j);
                    }
                    for op in &selected {
                        apply_pending_op(&mut file.durable, op);
                        *out_of_order_ops_persisted += 1;
                    }
                } else {
                    let torn = faults.torn_write_prob_pct > 0
                        && rng.gen_bool(faults.torn_write_prob_pct, 100);

                    if torn && file.staged.len() > file.durable.len() {
                        let delta = file.staged.len() - file.durable.len();
                        let partial = rng.gen_range((delta + 1) as u64) as usize;
                        let old_len = file.durable.len();
                        let cut = old_len + partial;
                        assert!(cut <= file.staged.len());
                        file.durable.extend_from_slice(&file.staged[old_len..cut]);

                        if partial > 0 {
                            torn_add += 1;
                            if faults.corrupt_torn_tail_prob_pct > 0
                                && rng.gen_bool(faults.corrupt_torn_tail_prob_pct, 100)
                            {
                                let max_corrupt = partial.min(8);
                                let corrupt_count = 1 + rng.gen_range(max_corrupt as u64) as usize;
                                assert!(corrupt_count <= partial && corrupt_count <= cut);
                                let start_idx = cut - corrupt_count;
                                for byte in &mut file.durable[start_idx..cut] {
                                    let mask = (1 + rng.gen_range(255)) as u8;
                                    *byte ^= mask;
                                }
                                corrupt_add += 1;
                            }
                        }
                    }
                }

                file.staged = file.durable.clone();
                file.pending.clear();
                file.dirty = false;
            }
        }
        self.torn_writes_injected += torn_add;
        self.corrupted_tails_injected += corrupt_add;
    }

    /// Flips a bit at `offset` in both durable and staged views of `path`.
    pub fn corrupt_byte(&mut self, path: &str, offset: usize) -> IoResult<()> {
        let mut disk = self.disk.borrow_mut();
        let file = disk.files.get_mut(path).ok_or(IoError::NotFound)?;
        if offset >= file.durable.len() {
            return Err(IoError::InvalidInput("corrupt offset out of range".to_string()));
        }
        file.durable[offset] ^= 0x01;
        if offset < file.staged.len() {
            file.staged[offset] ^= 0x01;
        }
        Ok(())
    }

    /// Clears all simulated files while keeping the deterministic PRNG stream intact.
    pub fn reset_disk(&mut self) {
        self.disk.borrow_mut().files.clear();
    }

    pub fn torn_writes_injected(&self) -> u64 {
        self.torn_writes_injected
    }

    pub fn corrupted_tails_injected(&self) -> u64 {
        self.corrupted_tails_injected
    }

    pub fn durable_len(&self, path: &str) -> Option<usize> {
        self.disk
            .borrow()
            .files
            .get(path)
            .map(|f| f.durable.len())
    }

    pub fn sync_all_count(&self) -> u64 {
        self.disk.borrow().sync_calls
    }

    pub fn enospc_errors_injected(&self) -> u64 {
        self.disk.borrow().enospc_errors_injected
    }

    pub fn short_writes_injected(&self) -> u64 {
        self.disk.borrow().short_writes_injected
    }

    pub fn partial_syncs_injected(&self) -> u64 {
        self.disk.borrow().partial_syncs_injected
    }

    pub fn rename_errors_injected(&self) -> u64 {
        self.disk.borrow().rename_errors_injected
    }

    pub fn out_of_order_ops_persisted(&self) -> u64 {
        self.disk.borrow().out_of_order_ops_persisted
    }
}

impl Environment for SimEnv {
    type File = SimFile;

    fn now(&self) -> VirtualTimestamp {
        self.now
    }

    fn advance_time(&mut self, ticks: u64) {
        self.now = self.now.saturating_add(ticks);
        self.network.set_now(self.now);
    }

    fn random_u64(&mut self) -> u64 {
        self.disk.borrow_mut().rng.next_u64()
    }

    fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
        let mut disk = self.disk.borrow_mut();
        disk.files.entry(path.to_string()).or_default();
        Ok(SimFile {
            path: path.to_string(),
            disk: Rc::clone(&self.disk),
            pending_async: VecDeque::new(),
        })
    }

    fn file_exists(&self, path: &str) -> bool {
        self.disk.borrow().files.contains_key(path)
    }

    fn remove_file(&mut self, path: &str) -> IoResult<()> {
        self.disk
            .borrow_mut()
            .files
            .remove(path)
            .map(|_| ())
            .ok_or(IoError::NotFound)
    }

    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> {
        let mut disk = self.disk.borrow_mut();
        let err_pct = disk.faults.sync_error_prob_pct;
        if err_pct > 0 && disk.rng.gen_bool(err_pct, 100) {
            disk.rename_errors_injected += 1;
            return Err(IoError::Interrupted);
        }
        let rename_pct = disk.faults.rename_error_prob_pct;
        if rename_pct > 0 && disk.rng.gen_bool(rename_pct, 100) {
            disk.rename_errors_injected += 1;
            return Err(IoError::Interrupted);
        }
        let file = disk.files.remove(from).ok_or(IoError::NotFound)?;
        disk.files.insert(to.to_string(), file);
        Ok(())
    }

    fn list_files(&self) -> Vec<String> {
        self.disk.borrow().files.keys().cloned().collect()
    }

    fn scheduler(&mut self) -> &mut dyn Scheduler {
        &mut self.scheduler
    }

    fn network(&mut self) -> &mut dyn Network {
        &mut self.network
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sim_env_uncommitted_write_lost_on_crash() {
        let mut env = SimEnv::new(7, FaultConfig::lossless());
        let mut file = env.open_file("test.log").unwrap();
        file.write_all_at(0, b"committed").unwrap();
        file.sync_all().unwrap();
        file.write_all_at(9, b"-uncommitted").unwrap();
        assert_eq!(file.len().unwrap(), 21);

        env.crash();

        let reopened = env.open_file("test.log").unwrap();
        assert_eq!(reopened.len().unwrap(), 9);
        let mut buf = vec![0u8; 9];
        reopened.read_exact_at(0, &mut buf).unwrap();
        assert_eq!(&buf, b"committed");
    }

    #[test]
    fn test_sim_scheduler_deterministic_ordering() {
        let mut env = SimEnv::new(1, FaultConfig::lossless());
        let now = env.now();
        env.scheduler().schedule_after(now, 50, 2);
        env.scheduler().schedule_after(now, 10, 1);
        env.scheduler().schedule_after(now, 50, 3);

        assert_eq!(env.scheduler().pop_due(VirtualTimestamp(5)), None);
        env.advance_time(10);
        let t1 = env.now();
        assert_eq!(env.scheduler().pop_due(t1), Some(1));
        env.advance_time(40);
        let t2 = env.now();
        assert_eq!(env.scheduler().pop_due(t2), Some(2));
        assert_eq!(env.scheduler().pop_due(t2), Some(3));
    }

    #[test]
    fn test_sim_env_rename_file_atomic() {
        let mut env = SimEnv::new(9, FaultConfig::lossless());
        {
            let mut f = env.open_file("manifest.tmp").unwrap();
            f.write_all_at(0, b"v2").unwrap();
            f.sync_all().unwrap();
        }
        env.rename_file("manifest.tmp", "manifest").unwrap();
        assert!(!env.file_exists("manifest.tmp"));
        assert!(env.file_exists("manifest"));
        assert_eq!(env.list_files(), vec!["manifest".to_string()]);

        let reopened = env.open_file("manifest").unwrap();
        let mut buf = [0u8; 2];
        reopened.read_exact_at(0, &mut buf).unwrap();
        assert_eq!(&buf, b"v2");
    }

    #[test]
    fn test_sim_network_asymmetric_partition_and_delay() {
        let mut net = SimNetwork::new(
            12,
            NetworkFaultConfig {
                drop_prob_pct: 0,
                duplicate_prob_pct: 0,
                max_delay_ticks: 4,
            },
        );
        net.partition_link(1, 2);
        net.send(1, 2, b"blocked".to_vec()).unwrap();
        net.send(2, 1, b"allowed".to_vec()).unwrap();

        // Delayed message is not ready at tick 0.
        assert_eq!(net.recv(1), None);
        assert_eq!(net.recv(2), None);

        net.set_now(VirtualTimestamp(10));
        assert_eq!(net.recv(1), Some((2, b"allowed".to_vec())));
        assert_eq!(net.recv(2), None);
        assert_eq!(net.dropped_packets(), 1);
        assert_eq!(net.delivered_packets(), 1);
    }
}
