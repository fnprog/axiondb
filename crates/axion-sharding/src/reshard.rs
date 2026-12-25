//! Deterministic shard resharding with snapshot transfer, dual-write/cutover phases,
//! versioned routing tables, and crash-resumable progress persisted in `SimEnv`.

use std::collections::BTreeMap;

use axion_db::KvCommand;
use axion_hal::{crc32c, Environment, IoError, IoResult, StorageFile};

use crate::cluster::ShardedCluster;
use crate::routing::{ReshardOp, RoutingTable};

const STATE_MAGIC: u32 = 0x4158_5253; // "AXRS"
const STATE_VERSION: u32 = 1;
const STATE_PATH: &str = "reshard_state.bin";
const MAX_RETRIES: usize = 128;
const RESHARD_TICK_BUDGET: u64 = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReshardPhase {
    Snapshot,
    DualWrite,
    Cleanup,
}

impl ReshardPhase {
    fn tag(self) -> u8 {
        match self {
            ReshardPhase::Snapshot => 0,
            ReshardPhase::DualWrite => 1,
            ReshardPhase::Cleanup => 2,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, String> {
        match tag {
            0 => Ok(ReshardPhase::Snapshot),
            1 => Ok(ReshardPhase::DualWrite),
            2 => Ok(ReshardPhase::Cleanup),
            other => Err(format!("unknown reshard phase tag {other}")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingReshard {
    pub op_id: u64,
    pub op: ReshardOp,
    pub span_start: u32,
    pub span_end_exclusive: u64,
    pub dest: usize,
    /// Old owners overlapping the affected span (may include `dest`).
    pub old_owners: Vec<usize>,
    pub next_routing: RoutingTable,
    pub phase: ReshardPhase,
    pub snapshot_cursor: Option<Vec<u8>>,
    pub copied_keys: u64,
}

impl PendingReshard {
    pub fn dual_write_active(&self) -> bool {
        matches!(self.phase, ReshardPhase::Snapshot | ReshardPhase::DualWrite)
    }

    pub fn affects_token(&self, token: u32) -> bool {
        let token = token as u64;
        token >= self.span_start as u64 && token < self.span_end_exclusive
    }

    pub fn affects_key(&self, key: &[u8]) -> bool {
        self.affects_token(crc32c(key))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReshardProgress {
    pub phase: ReshardPhase,
    pub copied_keys: u64,
    pub copied_this_step: usize,
    pub done: bool,
}

fn retry_interrupted<T, F: FnMut() -> IoResult<T>>(mut f: F) -> IoResult<T> {
    for _ in 0..MAX_RETRIES {
        match f() {
            Err(IoError::Interrupted) => continue,
            other => return other,
        }
    }
    Err(IoError::Interrupted)
}

fn read_file<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    if !env.file_exists(path) {
        return Err(IoError::NotFound);
    }
    retry_interrupted(|| {
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len_usize = usize::try_from(len)
            .map_err(|_| IoError::InvalidInput("state file too large".to_string()))?;
        let mut bytes = vec![0u8; len_usize];
        if len_usize > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        Ok(bytes)
    })
}

fn write_file_atomic<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> IoResult<()> {
    let tmp = format!("{path}.tmp");
    retry_interrupted(|| {
        {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes)?;
            file.sync_all()?;
        }
        match retry_interrupted(|| env.rename_file(&tmp, path)) {
            Err(IoError::NotFound) if env.file_exists(path) && !env.file_exists(&tmp) => Ok(()),
            other => other,
        }
    })
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| "state read overflow".to_string())?;
        if end > self.bytes.len() {
            return Err("truncated reshard state".to_string());
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }
}

fn encode_op(out: &mut Vec<u8>, op: &ReshardOp) {
    match op {
        ReshardOp::Split {
            at_token,
            new_owner,
        } => {
            out.push(0);
            put_u32(out, *at_token);
            put_u32(out, *new_owner as u32);
        }
        ReshardOp::Move {
            start_token,
            end_exclusive,
            new_owner,
        } => {
            out.push(1);
            put_u32(out, *start_token);
            put_u64(out, *end_exclusive);
            put_u32(out, *new_owner as u32);
        }
        ReshardOp::Merge {
            boundary_token,
            new_owner,
        } => {
            out.push(2);
            put_u32(out, *boundary_token);
            put_u32(out, *new_owner as u32);
        }
    }
}

fn decode_op(reader: &mut Reader<'_>) -> Result<ReshardOp, String> {
    match reader.u8()? {
        0 => Ok(ReshardOp::Split {
            at_token: reader.u32()?,
            new_owner: reader.u32()? as usize,
        }),
        1 => Ok(ReshardOp::Move {
            start_token: reader.u32()?,
            end_exclusive: reader.u64()?,
            new_owner: reader.u32()? as usize,
        }),
        2 => Ok(ReshardOp::Merge {
            boundary_token: reader.u32()?,
            new_owner: reader.u32()? as usize,
        }),
        other => Err(format!("unknown reshard op tag {other}")),
    }
}

fn encode_pending(out: &mut Vec<u8>, pending: &PendingReshard) -> Result<(), String> {
    put_u64(out, pending.op_id);
    encode_op(out, &pending.op);
    put_u32(out, pending.span_start);
    put_u64(out, pending.span_end_exclusive);
    put_u32(out, pending.dest as u32);
    put_u32(out, pending.old_owners.len() as u32);
    for &owner in &pending.old_owners {
        put_u32(out, owner as u32);
    }
    put_bytes(out, &pending.next_routing.encode());
    out.push(pending.phase.tag());
    match &pending.snapshot_cursor {
        Some(cursor) => {
            out.push(1);
            put_bytes(out, cursor);
        }
        None => out.push(0),
    }
    put_u64(out, pending.copied_keys);
    Ok(())
}

fn decode_pending(reader: &mut Reader<'_>) -> Result<PendingReshard, String> {
    let op_id = reader.u64()?;
    let op = decode_op(reader)?;
    let span_start = reader.u32()?;
    let span_end_exclusive = reader.u64()?;
    let dest = reader.u32()? as usize;
    let owner_count = reader.u32()? as usize;
    if owner_count > 1_000_000 {
        return Err("unreasonable reshard owner count".to_string());
    }
    let mut old_owners = Vec::with_capacity(owner_count.min(64));
    for _ in 0..owner_count {
        old_owners.push(reader.u32()? as usize);
    }
    let routing_bytes = reader.bytes()?;
    let next_routing = RoutingTable::decode(&routing_bytes)?;
    let phase = ReshardPhase::from_tag(reader.u8()?)?;
    let snapshot_cursor = match reader.u8()? {
        0 => None,
        1 => Some(reader.bytes()?),
        other => return Err(format!("invalid snapshot cursor flag {other}")),
    };
    let copied_keys = reader.u64()?;
    Ok(PendingReshard {
        op_id,
        op,
        span_start,
        span_end_exclusive,
        dest,
        old_owners,
        next_routing,
        phase,
        snapshot_cursor,
        copied_keys,
    })
}

pub(crate) fn encode_state(
    routing: Option<&RoutingTable>,
    pending: Option<&PendingReshard>,
    next_op_id: u64,
) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    put_u32(&mut out, STATE_MAGIC);
    put_u32(&mut out, STATE_VERSION);
    put_u64(&mut out, next_op_id);
    match routing {
        Some(table) => {
            out.push(1);
            put_bytes(&mut out, &table.encode());
        }
        None => out.push(0),
    }
    match pending {
        Some(pending) => {
            out.push(1);
            encode_pending(&mut out, pending)?;
        }
        None => out.push(0),
    }
    let crc = crc32c(&out);
    put_u32(&mut out, crc);
    Ok(out)
}

pub(crate) fn decode_state(bytes: &[u8]) -> Result<(Option<RoutingTable>, Option<PendingReshard>, u64), String> {
    if bytes.len() < 8 + 4 {
        return Err("reshard state too small".to_string());
    }
    let body_len = bytes.len() - 4;
    let stored = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if crc32c(&bytes[..body_len]) != stored {
        return Err("reshard state CRC32C mismatch".to_string());
    }
    let mut reader = Reader::new(&bytes[..body_len]);
    if reader.u32()? != STATE_MAGIC {
        return Err("invalid reshard state magic".to_string());
    }
    if reader.u32()? != STATE_VERSION {
        return Err("unsupported reshard state version".to_string());
    }
    let next_op_id = reader.u64()?;
    let routing = match reader.u8()? {
        0 => None,
        1 => Some(RoutingTable::decode(&reader.bytes()?)?),
        other => return Err(format!("invalid routing flag {other}")),
    };
    let pending = match reader.u8()? {
        0 => None,
        1 => Some(decode_pending(&mut reader)?),
        other => return Err(format!("invalid pending flag {other}")),
    };
    if reader.remaining() != 0 {
        return Err("trailing bytes in reshard state".to_string());
    }
    Ok((routing, pending, next_op_id))
}

const SCAN_START: &[u8] = &[];
const SCAN_END: &[u8] = &[0xFFu8; 512];

pub(crate) fn affected_span(table: &RoutingTable, op: &ReshardOp) -> Result<(u32, u64), String> {
    match op {
        ReshardOp::Split { at_token, new_owner } => {
            if *new_owner >= table.shard_count() {
                return Err(format!("new owner shard {new_owner} out of range"));
            }
            let token = *at_token as u64;
            let range = table
                .ranges()
                .iter()
                .find(|r| (r.start as u64) < token && token < r.end_exclusive)
                .ok_or_else(|| format!("split token {at_token} is not inside any shard range"))?;
            Ok((*at_token, range.end_exclusive))
        }
        ReshardOp::Move {
            start_token,
            end_exclusive,
            new_owner,
        } => {
            if *new_owner >= table.shard_count() {
                return Err(format!("new owner shard {new_owner} out of range"));
            }
            Ok((*start_token, *end_exclusive))
        }
        ReshardOp::Merge {
            boundary_token,
            new_owner,
        } => {
            if *new_owner >= table.shard_count() {
                return Err(format!("new owner shard {new_owner} out of range"));
            }
            let boundary = *boundary_token as u64;
            let idx = table
                .ranges()
                .iter()
                .position(|r| r.end_exclusive == boundary)
                .ok_or_else(|| format!("no range boundary at token {boundary_token}"))?;
            if idx + 1 >= table.ranges().len() {
                return Err("merge boundary does not separate two ranges".to_string());
            }
            Ok((
                table.ranges()[idx].start,
                table.ranges()[idx + 1].end_exclusive,
            ))
        }
    }
}

pub(crate) fn op_dest(op: &ReshardOp) -> usize {
    match op {
        ReshardOp::Split { new_owner, .. }
        | ReshardOp::Move { new_owner, .. }
        | ReshardOp::Merge { new_owner, .. } => *new_owner,
    }
}

impl ShardedCluster {
    /// Enables token-range routing (version 1 uniform table) if not already enabled.
    pub fn enable_token_routing(&mut self) -> Result<u64, String> {
        if let Some(table) = &self.routing {
            return Ok(table.version());
        }
        let table = RoutingTable::uniform(self.shard_count);
        let version = table.version();
        self.routing = Some(table);
        self.persist_reshard_state()?;
        Ok(version)
    }

    pub fn routing_version(&self) -> Option<u64> {
        self.routing.as_ref().map(|table| table.version())
    }

    pub fn routing_table(&self) -> Option<&RoutingTable> {
        self.routing.as_ref()
    }

    pub fn pending_reshard(&self) -> Option<&PendingReshard> {
        self.pending_reshard.as_ref()
    }

    fn persist_reshard_state(&mut self) -> Result<(), String> {
        let bytes = encode_state(
            self.routing.as_ref(),
            self.pending_reshard.as_ref(),
            self.next_reshard_op_id,
        )?;
        write_file_atomic(&mut self.reshard_env, STATE_PATH, &bytes)
            .map_err(|err| format!("failed to persist reshard state: {err}"))
    }

    /// Simulates a coordinator crash/restart, reloading durable routing/progress state.
    pub fn crash_reshard(&mut self) -> Result<(), String> {
        self.reshard_env.crash();
        self.routing = None;
        self.pending_reshard = None;
        self.next_reshard_op_id = 1;
        if !self.reshard_env.file_exists(STATE_PATH) {
            return Ok(());
        }
        let bytes = read_file(&mut self.reshard_env, STATE_PATH)
            .map_err(|err| format!("failed to read reshard state: {err}"))?;
        let (routing, pending, next_op_id) = decode_state(&bytes)?;
        self.routing = routing;
        self.pending_reshard = pending;
        self.next_reshard_op_id = next_op_id;
        Ok(())
    }

    /// Begins a resharding operation, transitioning into snapshot copy with dual writes.
    pub fn begin_reshard(&mut self, op: ReshardOp) -> Result<u64, String> {
        if self.pending_reshard.is_some() {
            return Err("a resharding operation is already in progress".to_string());
        }
        let table = self
            .routing
            .as_ref()
            .ok_or_else(|| "token routing is not enabled".to_string())?
            .clone();
        let next_routing = table.apply(&op)?;
        let (span_start, span_end_exclusive) = affected_span(&table, &op)?;
        let mut old_owners = table.owners_in_span(span_start, span_end_exclusive);
        old_owners.sort_unstable();
        old_owners.dedup();
        if old_owners.is_empty() {
            return Err("reshard span has no source owners".to_string());
        }
        let op_id = self.next_reshard_op_id;
        self.next_reshard_op_id += 1;
        let dest = op_dest(&op);
        self.pending_reshard = Some(PendingReshard {
            op_id,
            op,
            span_start,
            span_end_exclusive,
            dest,
            old_owners,
            next_routing,
            phase: ReshardPhase::Snapshot,
            snapshot_cursor: None,
            copied_keys: 0,
        });
        self.persist_reshard_state()?;
        Ok(op_id)
    }

    fn reshard_propose(
        &mut self,
        shard: usize,
        cmd: KvCommand,
        deadline: u64,
    ) -> Result<u64, String> {
        loop {
            if let Some(index) = self.propose_to_shard(shard, cmd.clone()) {
                return Ok(index);
            }
            if self.tick >= deadline {
                return Err(format!("timed out proposing reshard command to shard {shard}"));
            }
            self.step_tick();
        }
    }

    fn scan_owned_span(
        &self,
        table: &RoutingTable,
        owners: &[usize],
        span_start: u32,
        span_end_exclusive: u64,
        skip_dest: Option<usize>,
    ) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, String> {
        let mut rows = BTreeMap::new();
        for &shard in owners {
            if skip_dest == Some(shard) {
                continue;
            }
            let node = self
                .leader_node(shard)
                .ok_or_else(|| format!("shard {shard} has no leader for reshard scan"))?;
            let scanned = node
                .scan(SCAN_START, SCAN_END)
                .map_err(|err| format!("shard {shard} reshard scan failed: {err}"))?;
            for (key, value) in scanned {
                let token = crc32c(&key) as u64;
                if token < span_start as u64 || token >= span_end_exclusive {
                    continue;
                }
                if table.shard_for_key(&key) != shard {
                    continue;
                }
                rows.insert(key, value);
            }
        }
        Ok(rows)
    }

    /// Copies up to `max_keys` snapshot rows from old owners to the destination shard.
    pub fn reshard_copy_snapshot(&mut self, max_keys: usize) -> Result<ReshardProgress, String> {
        if max_keys == 0 {
            return Err("max_keys must be >= 1".to_string());
        }
        let pending = self
            .pending_reshard
            .clone()
            .ok_or_else(|| "no resharding operation is in progress".to_string())?;
        if pending.phase != ReshardPhase::Snapshot {
            return Err(format!(
                "cannot copy snapshot in reshard phase {:?}",
                pending.phase
            ));
        }
        let table = self
            .routing
            .as_ref()
            .ok_or_else(|| "token routing is not enabled".to_string())?
            .clone();
        let rows = self.scan_owned_span(
            &table,
            &pending.old_owners,
            pending.span_start,
            pending.span_end_exclusive,
            Some(pending.dest),
        )?;
        let filtered: Vec<(Vec<u8>, Vec<u8>)> = rows
            .into_iter()
            .filter(|(key, _)| match &pending.snapshot_cursor {
                Some(cursor) => key.as_slice() > cursor.as_slice(),
                None => true,
            })
            .collect();
        let total_remaining = filtered.len();
        let take = total_remaining.min(max_keys);
        let deadline = self.tick.saturating_add(RESHARD_TICK_BUDGET);
        let mut targets: BTreeMap<usize, u64> = BTreeMap::new();
        let mut last_key: Option<Vec<u8>> = None;
        let mut copied = 0usize;
        for (key, value) in filtered.into_iter().take(take) {
            let index = self.reshard_propose(
                pending.dest,
                KvCommand::Put {
                    key: key.clone(),
                    value,
                },
                deadline,
            )?;
            targets.insert(pending.dest, index);
            last_key = Some(key);
            copied += 1;
        }
        if !targets.is_empty() {
            self.wait_until_applied(&targets, RESHARD_TICK_BUDGET)?;
        }
        let done = total_remaining <= take;
        if let Some(state) = self.pending_reshard.as_mut() {
            if let Some(key) = last_key {
                state.snapshot_cursor = Some(key);
            }
            state.copied_keys += copied as u64;
            if done {
                state.phase = ReshardPhase::DualWrite;
            }
        }
        self.persist_reshard_state()?;
        let state = self
            .pending_reshard
            .as_ref()
            .ok_or_else(|| "pending reshard disappeared".to_string())?;
        Ok(ReshardProgress {
            phase: state.phase,
            copied_keys: state.copied_keys,
            copied_this_step: copied,
            done,
        })
    }

    /// Final catch-up reconciliation followed by the atomic routing-table cutover.
    pub fn reshard_cutover(&mut self) -> Result<u64, String> {
        let pending = self
            .pending_reshard
            .clone()
            .ok_or_else(|| "no resharding operation is in progress".to_string())?;
        if pending.phase != ReshardPhase::DualWrite {
            return Err(format!(
                "cutover requires DualWrite phase, current phase is {:?}",
                pending.phase
            ));
        }
        let old_table = self
            .routing
            .as_ref()
            .ok_or_else(|| "token routing is not enabled".to_string())?
            .clone();
        let desired = self.scan_owned_span(
            &old_table,
            &pending.old_owners,
            pending.span_start,
            pending.span_end_exclusive,
            None,
        )?;
        let dest_node = self
            .leader_node(pending.dest)
            .ok_or_else(|| format!("destination shard {} has no leader", pending.dest))?;
        let mut existing = BTreeMap::new();
        for (key, value) in dest_node
            .scan(SCAN_START, SCAN_END)
            .map_err(|err| format!("destination shard scan failed: {err}"))?
        {
            let token = crc32c(&key) as u64;
            if token >= pending.span_start as u64 && token < pending.span_end_exclusive {
                existing.insert(key, value);
            }
        }
        let deadline = self.tick.saturating_add(RESHARD_TICK_BUDGET);
        let mut targets: BTreeMap<usize, u64> = BTreeMap::new();
        for (key, value) in &desired {
            if existing.get(key) != Some(value) {
                let index = self.reshard_propose(
                    pending.dest,
                    KvCommand::Put {
                        key: key.clone(),
                        value: value.clone(),
                    },
                    deadline,
                )?;
                targets.insert(pending.dest, index);
            }
        }
        for key in existing.keys() {
            if !desired.contains_key(key) {
                let index = self.reshard_propose(
                    pending.dest,
                    KvCommand::Delete { key: key.clone() },
                    deadline,
                )?;
                targets.insert(pending.dest, index);
            }
        }
        if !targets.is_empty() {
            self.wait_until_applied(&targets, RESHARD_TICK_BUDGET)?;
        }
        let version = pending.next_routing.version();
        self.routing = Some(pending.next_routing.clone());
        if let Some(state) = self.pending_reshard.as_mut() {
            state.phase = ReshardPhase::Cleanup;
        }
        self.persist_reshard_state()?;
        Ok(version)
    }

    /// Removes stale copies from old owners after cutover and completes the operation.
    pub fn reshard_cleanup(&mut self) -> Result<usize, String> {
        let pending = self
            .pending_reshard
            .clone()
            .ok_or_else(|| "no resharding operation is in progress".to_string())?;
        if pending.phase != ReshardPhase::Cleanup {
            return Err(format!(
                "cleanup requires Cleanup phase, current phase is {:?}",
                pending.phase
            ));
        }
        let table = self
            .routing
            .as_ref()
            .ok_or_else(|| "token routing is not enabled".to_string())?
            .clone();
        let deadline = self.tick.saturating_add(RESHARD_TICK_BUDGET);
        let mut deleted = 0usize;
        for &source in &pending.old_owners {
            if source == pending.dest {
                continue;
            }
            let rows = {
                let node = self
                    .leader_node(source)
                    .ok_or_else(|| format!("source shard {source} has no leader for cleanup"))?;
                node.scan(SCAN_START, SCAN_END)
                    .map_err(|err| format!("source shard {source} cleanup scan failed: {err}"))?
            };
            let stale_keys: Vec<Vec<u8>> = rows
                .into_iter()
                .filter_map(|(key, _)| {
                    let token = crc32c(&key) as u64;
                    if token < pending.span_start as u64
                        || token >= pending.span_end_exclusive
                        || table.shard_for_key(&key) == source
                    {
                        None
                    } else {
                        Some(key)
                    }
                })
                .collect();
            let mut targets: BTreeMap<usize, u64> = BTreeMap::new();
            for key in stale_keys {
                let index =
                    self.reshard_propose(source, KvCommand::Delete { key }, deadline)?;
                targets.insert(source, index);
                deleted += 1;
            }
            if !targets.is_empty() {
                self.wait_until_applied(&targets, RESHARD_TICK_BUDGET)?;
            }
        }
        self.pending_reshard = None;
        self.reshard_ops_completed += 1;
        self.persist_reshard_state()?;
        Ok(deleted)
    }

    /// Runs one full resharding operation (snapshot, dual-write cutover, cleanup).
    pub fn run_reshard(&mut self, op: ReshardOp) -> Result<u64, String> {
        let _op_id = self.begin_reshard(op)?;
        for _ in 0..100_000 {
            let phase = self
                .pending_reshard
                .as_ref()
                .ok_or_else(|| "pending reshard disappeared".to_string())?
                .phase;
            match phase {
                ReshardPhase::Snapshot => {
                    self.reshard_copy_snapshot(1024)?;
                }
                ReshardPhase::DualWrite => {
                    self.reshard_cutover()?;
                }
                ReshardPhase::Cleanup => {
                    let version = self
                        .routing
                        .as_ref()
                        .ok_or_else(|| "token routing missing at cleanup".to_string())?
                        .version();
                    self.reshard_cleanup()?;
                    return Ok(version);
                }
            }
        }
        Err("reshard did not converge".to_string())
    }
}
