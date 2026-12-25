//! Physical online SQL row resharding for `SqlShardCluster`.
//!
//! Snapshot rows in the moved token span are copied to destination shadow tables
//! while dual writes update both the authoritative old owner and the destination
//! shadow. Cutover reconciles authoritative rows into destination user tables and
//! flips the versioned routing table; cleanup removes stale copies from old owners
//! and drops the shadow tables. Coordinator state is persisted with the same
//! quorum-replicated journal as transaction intents so crash/restart resumes
//! idempotently.

use std::collections::BTreeMap;

use axion_hal::{crc32c, Environment, SimEnv};
use axion_schema::codec::encode_key_value;
use axion_schema::{TableEngine, Value};

use crate::reshard::{
    affected_span, decode_state, encode_state, op_dest, PendingReshard, ReshardPhase,
    ReshardProgress,
};
use crate::routing::{ReshardOp, RoutingTable};
use crate::sql_router::{
    read_env_file, SqlShardCluster, SQL_RESHARD_STATE_MAGIC, SQL_RESHARD_STATE_PATH,
    SQL_RESHARD_STATE_VERSION,
};

const RESHARD_TABLE_PREFIX: &str = "__axion_sql_reshard_";
const MAX_RESHARD_STEPS: usize = 2_000_000;

fn shadow_table_name(op_id: u64, table: &str) -> String {
    format!("{RESHARD_TABLE_PREFIX}{op_id}__{table}")
}

fn quarantine_table_name(op_id: u64, table: &str) -> String {
    format!("{RESHARD_TABLE_PREFIX}{op_id}__dead__{table}")
}

fn is_user_table(name: &str) -> bool {
    !name.starts_with("__axion_sql_")
}

fn encode_reshard_envelope(
    generation: u64,
    routing: &RoutingTable,
    pending: Option<&PendingReshard>,
    next_op_id: u64,
) -> Result<Vec<u8>, String> {
    let payload = encode_state(Some(routing), pending, next_op_id)?;
    let mut out = Vec::with_capacity(24 + payload.len() + 4);
    out.extend_from_slice(&SQL_RESHARD_STATE_MAGIC.to_le_bytes());
    out.extend_from_slice(&SQL_RESHARD_STATE_VERSION.to_le_bytes());
    out.extend_from_slice(&generation.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

fn decode_reshard_envelope(
    bytes: &[u8],
) -> Result<(u64, Option<RoutingTable>, Option<PendingReshard>, u64), String> {
    if bytes.len() < 24 + 4 {
        return Err("SQL reshard state too small".to_string());
    }
    let body_len = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
    if crc32c(&bytes[..body_len]) != stored_crc {
        return Err("SQL reshard state CRC32C mismatch".to_string());
    }
    if u32::from_le_bytes(bytes[0..4].try_into().unwrap()) != SQL_RESHARD_STATE_MAGIC {
        return Err("invalid SQL reshard state magic".to_string());
    }
    if u32::from_le_bytes(bytes[4..8].try_into().unwrap()) != SQL_RESHARD_STATE_VERSION {
        return Err("unsupported SQL reshard state version".to_string());
    }
    let generation = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    let payload_len = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize;
    if 20 + payload_len != body_len {
        return Err("invalid SQL reshard state payload length".to_string());
    }
    let payload = &bytes[20..20 + payload_len];
    let (routing, pending, next_op_id) = decode_state(payload)?;
    Ok((generation, routing, pending, next_op_id))
}

fn cursor_key(table: &str, pk_key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + table.len() + pk_key.len());
    out.extend_from_slice(&(table.len() as u32).to_le_bytes());
    out.extend_from_slice(table.as_bytes());
    out.extend_from_slice(pk_key);
    out
}

fn encode_cursor(table: &str, pk_key: &[u8]) -> Vec<u8> {
    cursor_key(table, pk_key)
}

impl<E: Environment> SqlShardCluster<E> {
    /// Pending resharding operation, if any.
    pub fn pending_reshard(&self) -> Option<&PendingReshard> {
        self.pending_reshard.as_ref()
    }

    pub fn routing_version(&self) -> u64 {
        self.routing.version()
    }

    pub fn reshard_ops_completed(&self) -> u64 {
        self.reshard_ops_completed
    }

    pub fn dual_writes(&self) -> u64 {
        self.dual_writes
    }

    /// Sorted user table names (reserved internal marker/reshard tables excluded).
    pub fn list_tables(&self) -> Result<Vec<String>, crate::RouterError> {
        let mut tables = self.shards[0].list_tables()?;
        tables.retain(|name| is_user_table(name));
        tables.sort();
        Ok(tables)
    }

    fn user_tables(&self, shard: usize) -> Result<Vec<String>, String> {
        let mut tables = self.shards[shard]
            .list_tables()
            .map_err(|e| format!("list tables on shard {shard}: {e}"))?;
        tables.retain(|name| is_user_table(name));
        tables.sort();
        Ok(tables)
    }

    fn table_pk_index(&self, table: &str) -> Result<usize, String> {
        let schema = self.shards[0]
            .get_table(table)
            .map_err(|e| format!("table `{table}` schema: {e}"))?;
        schema
            .columns
            .get(schema.pk_idx)
            .map(|_| schema.pk_idx)
            .ok_or_else(|| format!("table `{table}` has no primary key"))
    }

    fn ensure_shadow_tables(&mut self, op_id: u64) -> Result<(), String> {
        let dest = self
            .pending_reshard
            .as_ref()
            .ok_or_else(|| "no pending reshard".to_string())?
            .dest;
        let tables = self.user_tables(0)?;
        for table in tables {
            let schema = self.shards[0]
                .get_table(&table)
                .map_err(|e| format!("schema for `{table}`: {e}"))?;
            if schema.columns.get(schema.pk_idx).is_none() {
                return Err(format!("table `{table}` has no primary key column"));
            }
            let shadow = shadow_table_name(op_id, &table);
            self.shards[dest]
                .create_table(&shadow, schema.columns.clone(), true)
                .map_err(|e| format!("create destination shadow table `{shadow}`: {e}"))?;
        }
        Ok(())
    }

    fn upsert_row(
        engine: &mut TableEngine<E>,
        table: &str,
        pk: &Value,
        row: Vec<Value>,
    ) -> Result<bool, String> {
        match engine
            .get_by_pk(table, pk)
            .map_err(|e| format!("read `{table}` for reshard copy: {e}"))?
        {
            Some(existing) if existing == row => Ok(false),
            Some(existing) => {
                engine
                    .update_rows_by_pk(table, vec![(existing, row)])
                    .map_err(|e| format!("update `{table}` for reshard copy: {e}"))?;
                Ok(true)
            }
            None => {
                engine
                    .insert_row(table, row)
                    .map_err(|e| format!("insert `{table}` for reshard copy: {e}"))?;
                Ok(true)
            }
        }
    }

    fn persist_reshard_state(&mut self) -> Result<(), String> {
        let generation = self.reshard_state_generation.saturating_add(1);
        let bytes = encode_reshard_envelope(
            generation,
            &self.routing,
            self.pending_reshard.as_ref(),
            self.next_reshard_op_id,
        )?;
        if self.coordinators.is_empty() {
            if self.network_coordinator.is_none() {
                return Err("persist SQL reshard state: no coordinator replicas".to_string());
            }
        } else {
            self.coordinator_write_quorum(SQL_RESHARD_STATE_PATH, &bytes)
                .map_err(|e| format!("persist SQL reshard state: {e}"))?;
        }
        if let Some(network) = self.network_coordinator.clone() {
            network
                .set_routing(&self.routing)
                .map_err(|e| format!("replicate routing table to control plane: {e}"))?;
        }
        self.reshard_state_generation = generation;
        Ok(())
    }

    pub(crate) fn load_reshard_state(&mut self) -> Result<(), crate::RouterError> {
        let mut best: Option<(
            u64,
            Vec<u8>,
            Option<RoutingTable>,
            Option<PendingReshard>,
            u64,
        )> = None;
        let alive = self.coordinators.len();
        let mut read_any = false;
        for idx in 0..alive {
            if self.coordinator_down.get(idx).copied().unwrap_or(false) {
                continue;
            }
            let bytes = match read_env_file(
                &mut self.coordinators[idx],
                SQL_RESHARD_STATE_PATH,
            ) {
                Ok(bytes) => bytes,
                Err(axion_hal::IoError::NotFound) => continue,
                Err(err) => {
                    return Err(crate::RouterError::Sql(format!(
                        "read SQL reshard state from coordinator replica {idx}: {err}"
                    )))
                }
            };
            read_any = true;
            let (generation, routing, pending, next_op) =
                decode_reshard_envelope(&bytes).map_err(crate::RouterError::CorruptIntent)?;
            let replace = match &best {
                None => true,
                Some((best_gen, best_bytes, _, _, _)) => {
                    if generation > *best_gen {
                        true
                    } else if generation == *best_gen && bytes != *best_bytes {
                        return Err(crate::RouterError::CorruptIntent(format!(
                            "divergent SQL reshard state at generation {generation}"
                        )));
                    } else {
                        false
                    }
                }
            };
            if replace {
                let routing = routing.ok_or_else(|| {
                    crate::RouterError::CorruptIntent(
                        "SQL reshard state is missing routing table".to_string(),
                    )
                })?;
                if routing.shard_count() != self.shard_count {
                    return Err(crate::RouterError::CorruptIntent(format!(
                        "SQL reshard routing has {} shards but cluster has {}",
                        routing.shard_count(),
                        self.shard_count
                    )));
                }
                best = Some((generation, bytes, Some(routing), pending, next_op));
            }
        }
        let _ = read_any;
        if let Some((generation, _, routing, pending, next_op)) = best {
            self.routing = routing.unwrap();
            self.pending_reshard = pending;
            self.next_reshard_op_id = next_op.max(1);
            self.reshard_state_generation = generation;
        }
        if let Some(network) = self.network_coordinator.clone() {
            if let Some(remote) = network.current_routing().map_err(crate::RouterError::Sql)? {
                if remote.shard_count() != self.shard_count {
                    return Err(crate::RouterError::Sql(format!(
                        "control plane routing table has {} shards but cluster has {}",
                        remote.shard_count(),
                        self.shard_count
                    )));
                }
                if remote.version() < self.routing.version() {
                    return Err(crate::RouterError::CorruptIntent(format!(
                        "control plane routing version {} is behind local version {}",
                        remote.version(),
                        self.routing.version()
                    )));
                }
                if remote.version() > self.routing.version() {
                    self.pending_reshard = None;
                    self.routing = remote;
                }
            } else if self.routing.version() > 1 || self.pending_reshard.is_some() {
                // Local reshard routing exists but was never replicated; publish it.
                let routing = self.routing.clone();
                network.set_routing(&routing).map_err(crate::RouterError::Sql)?;
            }
        }
        Ok(())
    }

    /// Begins online physical SQL row resharding for `op`, entering snapshot copy
    /// with dual writes to destination shadow tables.
    pub fn begin_reshard(&mut self, op: ReshardOp) -> Result<u64, String> {
        let tracked = self
            .begin_shard_capture()
            .map_err(|e| format!("begin shard capture: {e}"))?;
        let result = self.begin_reshard_inner(op);
        self.finish_shard_capture_string(tracked, result)
    }

    fn begin_reshard_inner(&mut self, op: ReshardOp) -> Result<u64, String> {
        self.ensure_idle()
            .map_err(|e| format!("cannot begin reshard: {e}"))?;
        if self.pending_reshard.is_some() {
            return Err("a SQL resharding operation is already in progress".to_string());
        }
        let table = self.routing.clone();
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
        if let Err(err) = self.ensure_shadow_tables(op_id) {
            self.pending_reshard = None;
            return Err(err);
        }
        if let Err(err) = self.persist_reshard_state() {
            self.pending_reshard = None;
            return Err(err);
        }
        Ok(op_id)
    }

    fn snapshot_entries(&self, pending: &PendingReshard) -> Result<Vec<(String, Vec<u8>, Vec<Value>)>, String> {
        let old_table = &self.routing;
        let tables = self.user_tables(0)?;
        let mut entries: Vec<(String, Vec<u8>, Vec<Value>)> = Vec::new();
        for table in tables {
            let schema = self.shards[0]
                .get_table(&table)
                .map_err(|e| format!("schema `{table}`: {e}"))?;
            let pk_idx = schema.pk_idx;
            for &source in &pending.old_owners {
                if source == pending.dest {
                    continue;
                }
                let rows = self.shards[source]
                    .scan_table(&table)
                    .map_err(|e| format!("scan `{table}` on shard {source}: {e}"))?;
                for row in rows {
                    let pk = row.get(pk_idx).ok_or_else(|| {
                        format!("row in `{table}` on shard {source} is missing PK")
                    })?;
                    let pk_key = encode_key_value(pk);
                    if !pending.affects_key(&pk_key) {
                        continue;
                    }
                    if old_table.shard_for_key(&pk_key) != source {
                        continue;
                    }
                    entries.push((table.clone(), pk_key, row));
                }
            }
        }
        entries.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.cmp(&b.1))
        });
        Ok(entries)
    }

    /// Copies up to `max_rows` snapshot rows in the moving span into destination
    /// shadow tables, advancing the durable cursor. Resume is idempotent.
    pub fn reshard_copy_snapshot(&mut self, max_rows: usize) -> Result<ReshardProgress, String> {
        let tracked = self
            .begin_shard_capture()
            .map_err(|e| format!("begin shard capture: {e}"))?;
        let result = self.reshard_copy_snapshot_inner(max_rows);
        self.finish_shard_capture_string(tracked, result)
    }

    fn reshard_copy_snapshot_inner(&mut self, max_rows: usize) -> Result<ReshardProgress, String> {
        if max_rows == 0 {
            return Err("max_rows must be >= 1".to_string());
        }
        let pending = self
            .pending_reshard
            .clone()
            .ok_or_else(|| "no SQL resharding operation is in progress".to_string())?;
        if pending.phase != ReshardPhase::Snapshot {
            return Err(format!(
                "cannot copy snapshot in reshard phase {:?}",
                pending.phase
            ));
        }
        self.ensure_shadow_tables(pending.op_id)?;
        let entries = self.snapshot_entries(&pending)?;
        let cursor = pending.snapshot_cursor.as_deref();
        let remaining: Vec<&(String, Vec<u8>, Vec<Value>)> = entries
            .iter()
            .filter(|(table, pk_key, _)| {
                let key = encode_cursor(table, pk_key);
                cursor.map_or(true, |cursor| key.as_slice() > cursor)
            })
            .collect();
        let total_remaining = remaining.len();
        let take = total_remaining.min(max_rows);
        let mut copied = 0usize;
        let mut last_cursor = pending.snapshot_cursor.clone();
        for (table, pk_key, row) in remaining.into_iter().take(take) {
            let shadow = shadow_table_name(pending.op_id, table);
            let pk_idx = self.table_pk_index(table)?;
            let pk = row
                .get(pk_idx)
                .ok_or_else(|| format!("row in `{table}` is missing its primary key"))?;
            let changed = Self::upsert_row(
                &mut self.shards[pending.dest],
                &shadow,
                pk,
                row.clone(),
            )?;
            if changed {
                copied += 1;
            }
            last_cursor = Some(encode_cursor(table, pk_key));
        }
        let done = total_remaining <= take;
        let phase = if done {
            ReshardPhase::DualWrite
        } else {
            ReshardPhase::Snapshot
        };
        {
            let state = self
                .pending_reshard
                .as_mut()
                .ok_or_else(|| "pending SQL reshard disappeared".to_string())?;
            state.snapshot_cursor = last_cursor;
            state.copied_keys += copied as u64;
            state.phase = phase;
        }
        self.persist_reshard_state()?;
        Ok(ReshardProgress {
            phase,
            copied_keys: self
                .pending_reshard
                .as_ref()
                .map(|p| p.copied_keys)
                .unwrap_or(0),
            copied_this_step: copied,
            done,
        })
    }

    /// Final catch-up from authoritative old owners into destination user tables
    /// followed by an atomic routing-table cutover (version bump).
    pub fn reshard_cutover(&mut self) -> Result<u64, String> {
        let tracked = self
            .begin_shard_capture()
            .map_err(|e| format!("begin shard capture: {e}"))?;
        let result = self.reshard_cutover_inner();
        self.finish_shard_capture_string(tracked, result)
    }

    fn reshard_cutover_inner(&mut self) -> Result<u64, String> {
        let pending = self
            .pending_reshard
            .clone()
            .ok_or_else(|| "no SQL resharding operation is in progress".to_string())?;
        if pending.phase != ReshardPhase::DualWrite {
            return Err(format!(
                "cutover requires DualWrite phase, current phase is {:?}",
                pending.phase
            ));
        }
        let old_table = self.routing.clone();
        let tables = self.user_tables(0)?;
        for table in tables {
            let schema = self.shards[0]
                .get_table(&table)
                .map_err(|e| format!("schema `{table}` during cutover: {e}"))?;
            let pk_idx = schema.pk_idx;
            let mut desired: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
            for &owner in &pending.old_owners {
                let rows = self.shards[owner]
                    .scan_table(&table)
                    .map_err(|e| format!("scan `{table}` on shard {owner}: {e}"))?;
                for row in rows {
                    let pk = row
                        .get(pk_idx)
                        .ok_or_else(|| format!("row in `{table}` missing PK"))?;
                    let pk_key = encode_key_value(pk);
                    if !pending.affects_key(&pk_key) {
                        continue;
                    }
                    if old_table.shard_for_key(&pk_key) != owner {
                        continue;
                    }
                    desired.insert(pk_key, row);
                }
            }
            let dest_rows = self.shards[pending.dest]
                .scan_table(&table)
                .map_err(|e| format!("scan destination `{table}`: {e}"))?;
            let mut existing: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
            for row in dest_rows {
                let pk = row
                    .get(pk_idx)
                    .ok_or_else(|| format!("destination row in `{table}` missing PK"))?;
                let pk_key = encode_key_value(pk);
                if pending.affects_key(&pk_key) {
                    existing.insert(pk_key, row);
                }
            }
            // Apply inserts/updates first, then deletions, matching single-engine state.
            for (pk_key, row) in &desired {
                match existing.get(pk_key) {
                    Some(old) if old == row => {}
                    Some(old) => {
                        self.shards[pending.dest]
                            .update_rows_by_pk(&table, vec![(old.clone(), row.clone())])
                            .map_err(|e| format!("cutover update `{table}`: {e}"))?;
                    }
                    None => {
                        self.shards[pending.dest]
                            .insert_row(&table, row.clone())
                            .map_err(|e| format!("cutover insert `{table}`: {e}"))?;
                    }
                }
            }
            for (pk_key, old) in &existing {
                if !desired.contains_key(pk_key) {
                    self.shards[pending.dest]
                        .delete_rows(&table, std::slice::from_ref(old))
                        .map_err(|e| format!("cutover delete `{table}`: {e}"))?;
                }
            }
        }
        let version = pending.next_routing.version();
        self.routing = pending.next_routing.clone();
        {
            let state = self
                .pending_reshard
                .as_mut()
                .ok_or_else(|| "pending SQL reshard disappeared".to_string())?;
            state.phase = ReshardPhase::Cleanup;
        }
        if let Err(err) = self.persist_reshard_state() {
            self.routing = old_table;
            if let Some(state) = self.pending_reshard.as_mut() {
                state.phase = ReshardPhase::DualWrite;
            }
            return Err(err);
        }
        // Quarantine stale source copies immediately after the durable cutover so
        // SQL reads are correct in the Cleanup window; `reshard_cleanup` drops the
        // quarantine tables and reports/removes any leftovers idempotently.
        self.move_stale_sources_to_quarantine(&pending)?;
        Ok(version)
    }

    fn move_stale_sources_to_quarantine(
        &mut self,
        pending: &PendingReshard,
    ) -> Result<(), String> {
        let table = self.routing.clone();
        let tables = self.user_tables(0)?;
        for &source in &pending.old_owners {
            if source == pending.dest {
                continue;
            }
            for table_name in &tables {
                if self.shards[source].get_table(table_name).is_err() {
                    continue;
                }
                let schema = self.shards[source]
                    .get_table(table_name)
                    .map_err(|e| format!("schema `{table_name}` on shard {source}: {e}"))?;
                let pk_idx = schema.pk_idx;
                let rows = self.shards[source]
                    .scan_table(table_name)
                    .map_err(|e| format!("scan `{table_name}` on shard {source}: {e}"))?;
                let stale: Vec<Vec<Value>> = rows
                    .into_iter()
                    .filter(|row| {
                        let Some(pk) = row.get(pk_idx) else {
                            return false;
                        };
                        let pk_key = encode_key_value(pk);
                        pending.affects_key(&pk_key) && table.shard_for_key(&pk_key) != source
                    })
                    .collect();
                if stale.is_empty() {
                    continue;
                }
                let quarantine = quarantine_table_name(pending.op_id, table_name);
                self.shards[source]
                    .create_table(&quarantine, schema.columns.clone(), true)
                    .map_err(|e| format!("create quarantine `{quarantine}`: {e}"))?;
                for row in &stale {
                    let pk = row.get(pk_idx).expect("checked PK above");
                    Self::upsert_row(&mut self.shards[source], &quarantine, pk, row.clone())?;
                }
                self.shards[source]
                    .delete_rows(table_name, &stale)
                    .map_err(|e| {
                        format!("quarantine delete `{table_name}` on shard {source}: {e}")
                    })?;
            }
        }
        Ok(())
    }

    /// Removes stale copies from old owners after cutover, drops destination shadow
    /// tables, and completes the operation.
    pub fn reshard_cleanup(&mut self) -> Result<usize, String> {
        let tracked = self
            .begin_shard_capture()
            .map_err(|e| format!("begin shard capture: {e}"))?;
        let result = self.reshard_cleanup_inner();
        self.finish_shard_capture_string(tracked, result)
    }

    fn reshard_cleanup_inner(&mut self) -> Result<usize, String> {
        let pending = self
            .pending_reshard
            .clone()
            .ok_or_else(|| "no SQL resharding operation is in progress".to_string())?;
        if pending.phase != ReshardPhase::Cleanup {
            return Err(format!(
                "cleanup requires Cleanup phase, current phase is {:?}",
                pending.phase
            ));
        }
        let table = self.routing.clone();
        let tables = self.user_tables(0)?;
        let mut deleted = 0usize;
        for &source in &pending.old_owners {
            if source == pending.dest {
                continue;
            }
            let source_tables = match self.shards[source].list_tables() {
                Ok(tables) => tables,
                Err(_) => continue,
            };
            for table_name in &tables {
                if !source_tables.iter().any(|t| t == table_name) {
                    continue;
                }
                let schema = match self.shards[source].get_table(table_name) {
                    Ok(schema) => schema,
                    Err(_) => continue,
                };
                let pk_idx = schema.pk_idx;
                let rows = match self.shards[source].scan_table(table_name) {
                    Ok(rows) => rows,
                    Err(err) => {
                        return Err(format!(
                            "cleanup scan `{table_name}` on shard {source}: {err}"
                        ))
                    }
                };
                let stale: Vec<Vec<Value>> = rows
                    .into_iter()
                    .filter(|row| {
                        let Some(pk) = row.get(pk_idx) else {
                            return false;
                        };
                        let pk_key = encode_key_value(pk);
                        pending.affects_key(&pk_key) && table.shard_for_key(&pk_key) != source
                    })
                    .collect();
                if !stale.is_empty() {
                    deleted += self.shards[source]
                        .delete_rows(table_name, &stale)
                        .map_err(|e| format!("cleanup delete `{table_name}` on shard {source}: {e}"))?;
                }
                let quarantine = quarantine_table_name(pending.op_id, table_name);
                if let Ok(rows) = self.shards[source].scan_table(&quarantine) {
                    deleted += rows.len();
                    self.shards[source]
                        .execute_sql(&format!("DROP TABLE IF EXISTS {quarantine}"))
                        .map_err(|e| format!("drop quarantine `{quarantine}`: {e}"))?;
                }
            }
        }
        for table_name in &tables {
            let shadow = shadow_table_name(pending.op_id, table_name);
            if self.shards[pending.dest].get_table(&shadow).is_ok() {
                self.shards[pending.dest]
                    .execute_sql(&format!("DROP TABLE IF EXISTS {shadow}"))
                    .map_err(|e| format!("drop shadow table `{shadow}`: {e}"))?;
            }
        }
        self.pending_reshard = None;
        self.reshard_ops_completed += 1;
        self.persist_reshard_state()?;
        Ok(deleted)
    }

    /// Runs one complete online resharding operation.
    pub fn run_reshard(&mut self, op: ReshardOp) -> Result<u64, String> {
        let _op_id = self.begin_reshard(op)?;
        for _ in 0..MAX_RESHARD_STEPS {
            let phase = self
                .pending_reshard
                .as_ref()
                .ok_or_else(|| "pending SQL reshard disappeared".to_string())?
                .phase;
            match phase {
                ReshardPhase::Snapshot => {
                    self.reshard_copy_snapshot(1024)?;
                }
                ReshardPhase::DualWrite => {
                    self.reshard_cutover()?;
                }
                ReshardPhase::Cleanup => {
                    let version = self.routing.version();
                    self.reshard_cleanup()?;
                    return Ok(version);
                }
            }
        }
        Err("SQL reshard did not converge".to_string())
    }
}

// The shadow table name depends on the affected user table. Dual-write callers
// know the table; route_insert/route_dml rewrite this via `dual_write_shadow_for`.
impl<E: Environment> SqlShardCluster<E> {
    pub(crate) fn dual_write_shadow_for(
        &self,
        pk_key: &[u8],
        owner: usize,
        table: &str,
    ) -> Option<(usize, String)> {
        let pending = self.pending_reshard.as_ref()?;
        if !pending.dual_write_active() || !pending.affects_key(pk_key) {
            return None;
        }
        if pending.dest == owner {
            return None;
        }
        Some((pending.dest, shadow_table_name(pending.op_id, table)))
    }

}

impl SqlShardCluster<SimEnv> {
    /// Simulates a coordinator-only crash/restart, reloading durable routing and
    /// reshard progress state from the replicated journal.
    pub fn crash_reshard(&mut self) -> Result<(), String> {
        for coordinator in &mut self.coordinators {
            coordinator.crash();
        }
        self.active = None;
        self.load_reshard_state()
            .map_err(|e| format!("reload SQL reshard state: {e}"))
    }
}
