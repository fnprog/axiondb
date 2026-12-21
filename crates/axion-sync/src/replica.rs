//! Client-local-first replica state machine over `RowStore`.

use std::collections::{BTreeMap, BTreeSet};

use axion_hal::Environment;
use axion_schema::Value;
use axion_storage::{RowStore, StorageEngine, WriteBatch};

use crate::model::{
    validate_patches, CommitUnit, DurabilityTier, EvictionPolicy, EvictionReport, Fate,
    LocalRow, NodeId, ReadProof, ReplicaCacheStats, RowImage, RowKey, RowPatch, SchemaVersion,
    SyncError, SyncMessage, TxId, TxTime,
};
use crate::policy::{decode_policy, encode_policy, RlsPolicy};
use crate::query::{build_coverage, QueryCoverage, QueryKey, QuerySpec};
use crate::storage_keys::{
    parse_row_key_suffix, parse_u64, prefixed_row_key, prefix_bounds, row_key_suffix,
    tx_id_key_bytes,
};
use crate::wire::{
    decode_stored_commit, decode_stored_image, decode_stored_query, encode_stored_commit,
    encode_stored_image, encode_stored_query,
};

const META_NODE: &[u8] = b"r:meta:node";
const META_GROUP: &[u8] = b"r:meta:group";
const META_HLC: &[u8] = b"r:meta:hlc";
const META_THROUGH: &[u8] = b"r:meta:through";
const META_SETTLED: &[u8] = b"r:meta:settled";
const PENDING_PREFIX: &[u8] = b"r:pending:";
const REJECTED_PREFIX: &[u8] = b"r:rejected:";
const CURRENT_PREFIX: &[u8] = b"r:cur:";
const DESIRED_PREFIX: &[u8] = b"r:desired:";
const Q_CURSOR_PREFIX: &[u8] = b"r:qcursor:";
const Q_MEMBER_PREFIX: &[u8] = b"r:qmember:";
const R_POLICY_PREFIX: &[u8] = b"r:policy:";
const META_POLICY_VERSION: &[u8] = b"r:meta:policy_version";

/// A local-first replica. Local commits are persisted as pending `CommitUnit`
/// rows before returning Local durability; reads overlay pending patches on
/// confirmed authority row images. No client mutator retries or replay exist:
/// the persisted commit unit is the rebase source of truth.
pub struct Replica<E: Environment> {
    store: RowStore<E>,
    node: NodeId,
    client_group: NodeId,
    last_time: TxTime,
    through: u64,
    settled: u64,
    policy_version: u64,
}

impl<E: Environment> Replica<E> {
    pub fn open(env: &mut E, prefix: &str, node: NodeId) -> Result<Self, SyncError> {
        let mut store = RowStore::open(env, prefix)?;
        match store.get(META_NODE)? {
            Some(bytes) => {
                if bytes.len() != 16 || bytes.as_slice() != node.0.as_slice() {
                    return Err(SyncError::NodeMismatch);
                }
            }
            None => {
                store.put(META_NODE, &node.0)?;
                store.flush()?;
            }
        }
        let client_group = match store.get(META_GROUP)? {
            Some(bytes) => {
                if bytes.len() != 16 {
                    return Err(SyncError::Codec(
                        "corrupt replica client group metadata".to_string(),
                    ));
                }
                NodeId(bytes.try_into().unwrap())
            }
            None => node,
        };
        let last_time = match store.get(META_HLC)? {
            Some(bytes) => TxTime(
                parse_u64(&bytes)
                    .ok_or_else(|| SyncError::Codec("corrupt replica HLC metadata".to_string()))?,
            ),
            None => TxTime(0),
        };
        let through = match store.get(META_THROUGH)? {
            Some(bytes) => parse_u64(&bytes)
                .ok_or_else(|| SyncError::Codec("corrupt replica through metadata".to_string()))?,
            None => 0,
        };
        let settled = match store.get(META_SETTLED)? {
            Some(bytes) => parse_u64(&bytes)
                .ok_or_else(|| SyncError::Codec("corrupt replica settled metadata".to_string()))?,
            None => 0,
        };
        let policy_version = match store.get(META_POLICY_VERSION)? {
            Some(bytes) => parse_u64(&bytes).ok_or_else(|| {
                SyncError::Codec("corrupt replica policy version".to_string())
            })?,
            None => 0,
        };
        Ok(Self {
            store,
            node,
            client_group,
            last_time,
            through,
            settled,
            policy_version,
        })
    }

    pub fn node(&self) -> NodeId {
        self.node
    }

    /// Client group id used for query sync state on the authority. Defaults to
    /// the replica node id; multiple replicas may share a group.
    pub fn client_group(&self) -> NodeId {
        self.client_group
    }

    /// Joins a (possibly shared) client group durably.
    pub fn set_client_group(&mut self, group_id: NodeId) -> Result<(), SyncError> {
        if group_id == self.client_group {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        batch.put(META_GROUP.to_vec(), group_id.0.to_vec());
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.client_group = group_id;
        Ok(())
    }

    /// Highest authority seq through which confirmed row data is complete.
    pub fn confirmed_through(&self) -> u64 {
        self.through
    }

    /// Highest authority seq explicitly confirmed by a `Settled` marker.
    pub fn settled_through(&self) -> u64 {
        self.settled
    }

    pub fn pending_count(&self) -> Result<usize, SyncError> {
        Ok(self.pending_commits()?.len())
    }

    /// Commits a transaction locally: persists the pending `CommitUnit` (and HLC
    /// high-water) before returning `Local` durability.
    pub fn commit_local(
        &mut self,
        env: &mut E,
        schema_version: SchemaVersion,
        patches: Vec<RowPatch>,
    ) -> Result<(TxId, DurabilityTier), SyncError> {
        self.commit_local_with_proofs(env, schema_version, patches, Vec::new())
    }

    /// Local commit variant carrying serializable read-set proofs.
    pub fn commit_local_with_proofs(
        &mut self,
        env: &mut E,
        schema_version: SchemaVersion,
        patches: Vec<RowPatch>,
        read_proofs: Vec<ReadProof>,
    ) -> Result<(TxId, DurabilityTier), SyncError> {
        validate_patches(&patches)?;
        let time = TxTime::next_after(self.last_time, env.now().as_ticks());
        let tx_id = TxId {
            time,
            node: self.node,
        };
        let unit = CommitUnit {
            tx_id,
            schema_version,
            patches,
            read_proofs,
        };
        crate::model::validate_commit(&unit)?;
        let key = prefixed_tx_key(PENDING_PREFIX, &tx_id);
        let mut batch = WriteBatch::new();
        batch.put(key, encode_stored_commit(&unit));
        batch.put(META_HLC, time.0.to_le_bytes());
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.last_time = time;
        Ok((tx_id, DurabilityTier::Local))
    }

    /// Pending local commits in TxId order, ready to upload or retry.
    pub fn pending_commits(&self) -> Result<Vec<CommitUnit>, SyncError> {
        let (start, end) = prefix_bounds(PENDING_PREFIX);
        let mut commits = Vec::new();
        for (_key, value) in self.store.scan(&start, &end)? {
            commits.push(decode_stored_commit(&value)?);
        }
        commits.sort_by_key(|unit| unit.tx_id);
        Ok(commits)
    }

    /// Durable storage of rejected local commits (including cascaded dependents).
    pub fn rejected_commits(&self) -> Result<Vec<CommitUnit>, SyncError> {
        let (start, end) = prefix_bounds(REJECTED_PREFIX);
        let mut commits = Vec::new();
        for (_key, value) in self.store.scan(&start, &end)? {
            commits.push(decode_stored_commit(&value)?);
        }
        commits.sort_by_key(|unit| unit.tx_id);
        Ok(commits)
    }

    /// Moves a rejected commit back to the pending queue for explicit retry.
    pub fn retry_rejected(&mut self, tx_id: &TxId) -> Result<bool, SyncError> {
        let rejected_key = prefixed_tx_key(REJECTED_PREFIX, tx_id);
        let Some(bytes) = self.store.get(&rejected_key)? else {
            return Ok(false);
        };
        let mut batch = WriteBatch::new();
        batch.delete(rejected_key);
        batch.put(prefixed_tx_key(PENDING_PREFIX, tx_id), bytes);
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(true)
    }

    /// Removes one rejected commit from durable retry storage.
    pub fn discard_rejected(&mut self, tx_id: &TxId) -> Result<bool, SyncError> {
        let rejected_key = prefixed_tx_key(REJECTED_PREFIX, tx_id);
        if self.store.get(&rejected_key)?.is_none() {
            return Ok(false);
        }
        let mut batch = WriteBatch::new();
        batch.delete(rejected_key);
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(true)
    }

    pub fn outbound_commits(&self) -> Result<Vec<SyncMessage>, SyncError> {
        Ok(self
            .pending_commits()?
            .into_iter()
            .map(SyncMessage::Commit)
            .collect())
    }

    /// Snapshot/resume read request at this replica's confirmed cursor.
    pub fn sync_request(&self) -> SyncMessage {
        SyncMessage::Read {
            since: if self.through == 0 {
                None
            } else {
                Some(self.through)
            },
        }
    }

    /// Confirmed authority row images currently held locally.
    pub fn confirmed_rows(&self) -> Result<Vec<RowImage>, SyncError> {
        let (start, end) = prefix_bounds(CURRENT_PREFIX);
        let mut rows = Vec::new();
        for (_key, value) in self.store.scan(&start, &end)? {
            rows.push(decode_stored_image(&value)?);
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(rows)
    }

    /// Current local read: confirmed row with pending local patches overlaid in
    /// TxId order. This is the "no optimistic vs. real state" read path.
    pub fn read_row(&self, key: &RowKey) -> Result<Option<LocalRow>, SyncError> {
        let confirmed = self.get_confirmed(key)?;
        let mut cells = confirmed
            .as_ref()
            .map(|image| image.cells.clone())
            .unwrap_or_default();
        let mut deleted = confirmed.as_ref().map(|image| image.deleted).unwrap_or(false);
        let mut pending = false;

        for unit in self.pending_commits()? {
            for patch in unit.patches.iter().filter(|patch| &patch.key == key) {
                pending = true;
                apply_patch_overlay(&mut cells, &mut deleted, patch)?;
            }
        }

        if confirmed.is_none() && !pending {
            return Ok(None);
        }

        Ok(Some(LocalRow {
            key: key.clone(),
            cells,
            deleted,
            confirmed_seq: confirmed.map(|image| image.seq).unwrap_or(0),
            pending,
        }))
    }

    /// Registers a desired query. Its spec is persisted so it resumes after
    /// restart and is uploaded by `outbound_query_messages`.
    pub fn subscribe(&mut self, spec: QuerySpec) -> Result<QueryKey, SyncError> {
        spec.validate()?;
        let key = spec.key();
        let store_key = query_key_prefix(DESIRED_PREFIX, &key);
        let mut batch = WriteBatch::new();
        batch.put(store_key, encode_stored_query(&spec));
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(key)
    }

    /// Removes a desired query and its local query membership. Rows still
    /// referenced by another desired query remain cached.
    pub fn unsubscribe(&mut self, key: QueryKey) -> Result<(), SyncError> {
        let members = self.query_members(&key)?;
        let mut planned: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        planned.insert(query_key_prefix(DESIRED_PREFIX, &key), None);
        planned.insert(query_key_prefix(Q_CURSOR_PREFIX, &key), None);
        for row in &members {
            planned.insert(member_storage_key(&key, row), None);
            if !self.effective_row_referenced_by_other(&planned, key, row)? {
                planned.insert(prefixed_row_key(CURRENT_PREFIX, row), None);
            }
        }
        self.commit_planned(planned)?;
        Ok(())
    }

    pub fn desired_queries(&self) -> Result<Vec<QuerySpec>, SyncError> {
        let (start, end) = prefix_bounds(DESIRED_PREFIX);
        let mut specs = Vec::new();
        for (_key, value) in self.store.scan(&start, &end)? {
            specs.push(decode_stored_query(&value)?);
        }
        specs.sort_by_key(|spec| spec.key());
        Ok(specs)
    }

    pub fn desired_query(&self, key: &QueryKey) -> Result<Option<QuerySpec>, SyncError> {
        match self.store.get(&query_key_prefix(DESIRED_PREFIX, key))? {
            Some(bytes) => Ok(Some(decode_stored_query(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Queries the authority has confirmed at least once (got set).
    pub fn got_queries(&self) -> Result<Vec<QueryKey>, SyncError> {
        let (start, end) = prefix_bounds(Q_CURSOR_PREFIX);
        let mut keys = Vec::new();
        for (key, value) in self.store.scan(&start, &end)? {
            if parse_u64(&value).is_none() {
                return Err(SyncError::Codec("corrupt local query cursor".to_string()));
            }
            let suffix = key
                .get(Q_CURSOR_PREFIX.len()..)
                .ok_or_else(|| SyncError::Codec("malformed local query cursor key".to_string()))?;
            keys.push(QueryKey::from_bytes(suffix)?);
        }
        keys.sort();
        Ok(keys)
    }

    pub fn is_query_got(&self, key: &QueryKey) -> Result<bool, SyncError> {
        Ok(self.query_cursor(key)?.is_some())
    }

    pub fn query_cursor(&self, key: &QueryKey) -> Result<Option<u64>, SyncError> {
        match self.store.get(&query_key_prefix(Q_CURSOR_PREFIX, key))? {
            Some(bytes) => Ok(Some(parse_u64(&bytes).ok_or_else(|| {
                SyncError::Codec("corrupt local query cursor".to_string())
            })?)),
            None => Ok(None),
        }
    }

    pub fn query_members(&self, key: &QueryKey) -> Result<Vec<RowKey>, SyncError> {
        let prefix = query_key_prefix(Q_MEMBER_PREFIX, key);
        let (start, end) = prefix_bounds(&prefix);
        let mut rows = Vec::new();
        for (store_key, _value) in self.store.scan(&start, &end)? {
            let suffix = store_key
                .get(prefix.len()..)
                .ok_or_else(|| SyncError::Codec("malformed local query member key".to_string()))?;
            rows.push(parse_row_key_suffix(suffix).ok_or_else(|| {
                SyncError::Codec("malformed local query member row key".to_string())
            })?);
        }
        rows.sort();
        Ok(rows)
    }

    /// Outbound query sync requests: the complete desired query set plus a
    /// subscribe/resume request for each. Sending SetDesired repeatedly makes
    /// lossy delivery idempotent without a separate ack protocol.
    pub fn outbound_query_messages(&self) -> Result<Vec<SyncMessage>, SyncError> {
        let desired = self.desired_queries()?;
        let mut out = vec![SyncMessage::SetDesired {
            group_id: self.client_group,
            queries: desired.clone(),
        }];
        for spec in desired {
            let key = spec.key();
            let since = self.query_cursor(&key)?;
            out.push(SyncMessage::Subscribe {
                group_id: self.client_group,
                query: spec,
                since,
            });
        }
        Ok(out)
    }

    pub fn policy_version(&self) -> u64 {
        self.policy_version
    }

    pub fn policies(&self) -> Result<Vec<RlsPolicy>, SyncError> {
        let (start, end) = prefix_bounds(R_POLICY_PREFIX);
        let mut policies = Vec::new();
        for (_key, value) in self.store.scan(&start, &end)? {
            policies.push(decode_policy(&value)?);
        }
        policies.sort_by(|a, b| a.table.cmp(&b.table));
        Ok(policies)
    }

    pub fn outbound_policy_request(&self) -> SyncMessage {
        SyncMessage::GetPolicies
    }

    /// Local-first query evaluation over confirmed rows plus pending local
    /// patches. Deleted rows are excluded; results are sorted by row key.
    pub fn query_rows(&self, spec: &QuerySpec) -> Result<Vec<LocalRow>, SyncError> {
        spec.validate()?;
        let mut rows: BTreeMap<RowKey, LocalRow> = BTreeMap::new();
        for image in self.confirmed_rows()? {
            rows.insert(
                image.key.clone(),
                LocalRow {
                    key: image.key,
                    cells: image.cells,
                    deleted: image.deleted,
                    confirmed_seq: image.seq,
                    pending: false,
                },
            );
        }
        for unit in self.pending_commits()? {
            for patch in &unit.patches {
                let local = rows.entry(patch.key.clone()).or_insert_with(|| LocalRow {
                    key: patch.key.clone(),
                    cells: BTreeMap::new(),
                    deleted: false,
                    confirmed_seq: 0,
                    pending: false,
                });
                local.pending = true;
                let mut cells = std::mem::take(&mut local.cells);
                let mut deleted = local.deleted;
                apply_patch_overlay(&mut cells, &mut deleted, patch)?;
                local.cells = cells;
                local.deleted = deleted;
            }
        }
        Ok(rows
            .into_values()
            .filter(|row| spec.matches_row(&row.key, &row.cells, row.deleted))
            .collect())
    }

    /// Snapshot of local cache/query/pending counts for diagnostics and GC.
    pub fn cache_stats(&self) -> Result<ReplicaCacheStats, SyncError> {
        let (m_start, m_end) = prefix_bounds(Q_MEMBER_PREFIX);
        let cached_members = self.store.scan(&m_start, &m_end)?.len();
        Ok(ReplicaCacheStats {
            confirmed_rows: self.confirmed_rows()?.len(),
            pending_commits: self.pending_commits()?.len(),
            desired_queries: self.desired_queries()?.len(),
            got_queries: self.got_queries()?.len(),
            cached_members,
            rejected_commits: self.rejected_commits()?.len(),
        })
    }

    /// Evicts cached confirmed rows not referenced by any local query
    /// membership (for example rows cached from commit replies after they
    /// stopped matching an active query). Returns the number of rows removed.
    pub fn prune_unreferenced_query_cache(&mut self) -> Result<usize, SyncError> {
        let (m_start, m_end) = prefix_bounds(Q_MEMBER_PREFIX);
        let mut referenced: BTreeSet<RowKey> = BTreeSet::new();
        let member_prefix_len = Q_MEMBER_PREFIX.len() + 32;
        for (key, _value) in self.store.scan(&m_start, &m_end)? {
            if let Some(suffix) = key.get(member_prefix_len..) {
                if let Some(row_key) = parse_row_key_suffix(suffix) {
                    referenced.insert(row_key);
                }
            }
        }
        let mut batch = WriteBatch::new();
        let mut removed = 0usize;
        for image in self.confirmed_rows()? {
            if !referenced.contains(&image.key) {
                batch.delete(prefixed_row_key(CURRENT_PREFIX, &image.key));
                removed += 1;
            }
        }
        if removed > 0 {
            self.store.apply_batch(&batch)?;
            self.store.flush()?;
        }
        Ok(removed)
    }

    /// Desired-vs-got query shape coverage for this replica.
    pub fn query_coverage(&self) -> Result<QueryCoverage, SyncError> {
        let desired = self
            .desired_queries()?
            .into_iter()
            .map(|spec| spec.key())
            .collect();
        Ok(build_coverage(desired, self.got_queries()?))
    }

    /// Deterministically evicts stale/excess queries and their unreferenced
    /// cached rows according to `policy`.
    pub fn apply_eviction_policy(
        &mut self,
        policy: EvictionPolicy,
    ) -> Result<EvictionReport, SyncError> {
        let mut candidates: BTreeMap<QueryKey, Option<u64>> = BTreeMap::new();
        for spec in self.desired_queries()? {
            let key = spec.key();
            candidates.insert(key, self.query_cursor(&key)?);
        }
        for key in self.got_queries()? {
            candidates.insert(key, self.query_cursor(&key)?);
        }
        let mut evict_keys: BTreeSet<QueryKey> = BTreeSet::new();
        if let Some(max_lag) = policy.max_cursor_lag {
            let threshold = self.through.saturating_sub(max_lag);
            for (key, cursor) in &candidates {
                if cursor.is_some_and(|c| c < threshold) {
                    evict_keys.insert(*key);
                }
            }
        }
        if let Some(max_queries) = policy.max_queries {
            if candidates.len() > max_queries {
                let mut remaining: Vec<(QueryKey, Option<u64>)> = candidates
                    .iter()
                    .filter(|(key, _)| !evict_keys.contains(key))
                    .map(|(key, cursor)| (*key, *cursor))
                    .collect();
                remaining.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
                let to_evict = candidates.len().saturating_sub(max_queries)
                    - evict_keys.len().min(candidates.len().saturating_sub(max_queries));
                for (key, _) in remaining.into_iter().take(to_evict) {
                    evict_keys.insert(key);
                }
            }
        }
        let mut evicted_rows = 0usize;
        for key in &evict_keys {
            evicted_rows += self.query_members(key)?.len();
            self.unsubscribe(*key)?;
        }
        Ok(EvictionReport {
            evicted_queries: evict_keys.into_iter().collect(),
            evicted_rows,
        })
    }

    /// Local-first query evaluation including directly included related rows.
    pub fn query_joined_rows(&self, spec: &QuerySpec) -> Result<Vec<LocalRow>, SyncError> {
        spec.validate()?;
        let all = self.query_all_local_rows()?;
        let primary: Vec<LocalRow> = all
            .iter()
            .filter(|row| spec.matches_row(&row.key, &row.cells, row.deleted))
            .cloned()
            .collect();
        let mut out = primary.clone();
        for include in &spec.shape.includes {
            let mut values: Vec<Value> = Vec::new();
            for row in &primary {
                if row.key.table == spec.shape.table && !row.deleted {
                    if let Some(value) = row.cells.get(&include.local_column) {
                        if !values.contains(value) {
                            values.push(value.clone());
                        }
                    }
                }
            }
            if values.is_empty() {
                continue;
            }
            for row in &all {
                if row.key.table == include.table
                    && !row.deleted
                    && !out.iter().any(|existing| existing.key == row.key)
                    && row
                        .cells
                        .get(&include.remote_column)
                        .is_some_and(|value| values.contains(value))
                {
                    out.push(row.clone());
                }
            }
        }
        Ok(out)
    }

    fn query_all_local_rows(&self) -> Result<Vec<LocalRow>, SyncError> {
        let mut rows: BTreeMap<RowKey, LocalRow> = BTreeMap::new();
        for image in self.confirmed_rows()? {
            rows.insert(
                image.key.clone(),
                LocalRow {
                    key: image.key,
                    cells: image.cells,
                    deleted: image.deleted,
                    confirmed_seq: image.seq,
                    pending: false,
                },
            );
        }
        for unit in self.pending_commits()? {
            for patch in &unit.patches {
                let local = rows.entry(patch.key.clone()).or_insert_with(|| LocalRow {
                    key: patch.key.clone(),
                    cells: BTreeMap::new(),
                    deleted: false,
                    confirmed_seq: 0,
                    pending: false,
                });
                local.pending = true;
                let mut cells = std::mem::take(&mut local.cells);
                let mut deleted = local.deleted;
                apply_patch_overlay(&mut cells, &mut deleted, patch)?;
                local.cells = cells;
                local.deleted = deleted;
            }
        }
        Ok(rows.into_values().collect())
    }

    /// Evaluates a shape's aggregate over local primary matching rows.
    pub fn query_aggregate(&self, spec: &QuerySpec) -> Result<Option<Value>, SyncError> {
        let rows = self.query_rows(spec)?;
        spec.aggregate_value(&rows)
    }

    /// Applies an authority message batch atomically. Stale rows/settlements
    /// never move local state backward; duplicate rows/fates are idempotent.
    pub fn apply_messages(&mut self, messages: &[SyncMessage]) -> Result<(), SyncError> {
        let mut planned: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let mut new_through = self.through;
        let mut new_settled = self.settled;
        let mut new_last_time = self.last_time;
        let mut new_policy_version = self.policy_version;

        for msg in messages {
            match msg {
                SyncMessage::Rows { rows, through } => {
                    if let Some(through) = through {
                        for row in rows {
                            if row.seq > *through {
                                return Err(SyncError::Codec(
                                    "row image seq exceeds Rows.through".to_string(),
                                ));
                            }
                        }
                    }
                    for row in rows {
                        let key = prefixed_row_key(CURRENT_PREFIX, &row.key);
                        let existing = self.effective_image(&planned, &key)?;
                        if existing.as_ref().map(|image| image.seq).unwrap_or(0) >= row.seq {
                            continue;
                        }
                        planned.insert(key, Some(encode_stored_image(row)));
                        if row.tx_id.time > new_last_time {
                            new_last_time = row.tx_id.time;
                        }
                    }
                    if let Some(through) = through {
                        new_through = new_through.max(*through);
                    }
                }
                SyncMessage::Fate { tx_id, fate } => match fate {
                    Fate::Pending => {}
                    Fate::Accepted { .. } => {
                        let pending_key = prefixed_tx_key(PENDING_PREFIX, tx_id);
                        if self.effective_has(&planned, &pending_key)? {
                            planned.insert(pending_key, None);
                        }
                    }
                    Fate::Rejected { .. } => {
                        let pending_key = prefixed_tx_key(PENDING_PREFIX, tx_id);
                        if let Some(bytes) = self.effective_value(&planned, &pending_key)? {
                            let rejected_unit = decode_stored_commit(&bytes)?;
                            planned.insert(pending_key, None);
                            planned.insert(
                                prefixed_tx_key(REJECTED_PREFIX, tx_id),
                                Some(bytes),
                            );
                            // Serializable local commits form a dependent chain:
                            // when a proof-carrying commit is rejected, later local
                            // commits from the same node cascade to rejected storage.
                            if !rejected_unit.read_proofs.is_empty() {
                                for dependent in self.pending_commits()? {
                                    if dependent.tx_id.node != tx_id.node
                                        || dependent.tx_id.time <= tx_id.time
                                    {
                                        continue;
                                    }
                                    let dep_key =
                                        prefixed_tx_key(PENDING_PREFIX, &dependent.tx_id);
                                    if self.effective_has(&planned, &dep_key)? {
                                        planned.insert(dep_key, None);
                                        planned.insert(
                                            prefixed_tx_key(
                                                REJECTED_PREFIX,
                                                &dependent.tx_id,
                                            ),
                                            Some(encode_stored_commit(&dependent)),
                                        );
                                    }
                                }
                            }
                        }
                    }
                },
                SyncMessage::Settled { through } => {
                    new_settled = new_settled.max(*through);
                }
                SyncMessage::QueryRows {
                    group_id,
                    query,
                    rows,
                    through,
                    reset,
                } => {
                    if group_id != &self.client_group {
                        return Err(SyncError::NodeMismatch);
                    }
                    if self.desired_query(query)?.is_none() {
                        continue;
                    }
                    let existing_cursor = self.effective_query_cursor(&planned, query)?;
                    if existing_cursor.map(|c| *through < c).unwrap_or(false) {
                        continue;
                    }
                    for row in rows {
                        if row.seq > *through {
                            return Err(SyncError::Codec(
                                "query row seq exceeds QueryRows.through".to_string(),
                            ));
                        }
                    }
                    let mut new_rows: BTreeMap<RowKey, RowImage> = BTreeMap::new();
                    for row in rows {
                        if new_rows.insert(row.key.clone(), row.clone()).is_some() {
                            return Err(SyncError::Codec(
                                "QueryRows contains duplicate row keys".to_string(),
                            ));
                        }
                    }
                    let old_members = self.effective_query_members(&planned, query)?;
                    if *reset {
                        for old in &old_members {
                            if !new_rows.contains_key(old) {
                                planned.insert(member_storage_key(query, old), None);
                                if !self.effective_row_referenced_by_other(&planned, *query, old)? {
                                    planned.insert(prefixed_row_key(CURRENT_PREFIX, old), None);
                                }
                            }
                        }
                    }
                    for (row_key, row) in &new_rows {
                        planned.insert(member_storage_key(query, row_key), Some(Vec::new()));
                        let cur_key = prefixed_row_key(CURRENT_PREFIX, row_key);
                        let existing = self.effective_image(&planned, &cur_key)?;
                        if existing.as_ref().map(|image| image.seq).unwrap_or(0) < row.seq {
                            planned.insert(cur_key, Some(encode_stored_image(row)));
                        }
                        if row.tx_id.time > new_last_time {
                            new_last_time = row.tx_id.time;
                        }
                    }
                    planned.insert(
                        query_key_prefix(Q_CURSOR_PREFIX, query),
                        Some(through.to_le_bytes().to_vec()),
                    );
                }
                SyncMessage::AccessLost {
                    group_id,
                    query,
                    rows,
                    through,
                } => {
                    if group_id != &self.client_group {
                        return Err(SyncError::NodeMismatch);
                    }
                    if self.desired_query(query)?.is_none() {
                        continue;
                    }
                    let existing_cursor = self.effective_query_cursor(&planned, query)?;
                    if existing_cursor.map(|c| *through < c).unwrap_or(false) {
                        continue;
                    }
                    for row in rows {
                        planned.insert(member_storage_key(query, row), None);
                        if !self.effective_row_referenced_by_other(&planned, *query, row)? {
                            planned.insert(prefixed_row_key(CURRENT_PREFIX, row), None);
                        }
                    }
                }
                SyncMessage::Policies { version, policies } => {
                    let current = match planned.get(META_POLICY_VERSION) {
                        Some(Some(bytes)) => parse_u64(bytes).ok_or_else(|| {
                            SyncError::Codec("corrupt planned policy version".to_string())
                        })?,
                        Some(None) => 0,
                        None => self.policy_version,
                    };
                    if *version < current {
                        continue;
                    }
                    let mut seen = BTreeSet::new();
                    for policy in policies {
                        policy.validate()?;
                        if !seen.insert(policy.table.clone()) {
                            return Err(SyncError::InvalidQuery(
                                "duplicate RLS policy for one table".to_string(),
                            ));
                        }
                    }
                    let (p_start, p_end) = prefix_bounds(R_POLICY_PREFIX);
                    for (key, _) in self.store.scan(&p_start, &p_end)? {
                        planned.insert(key, None);
                    }
                    planned.retain(|key, _| !key.starts_with(R_POLICY_PREFIX));
                    for policy in policies {
                        planned.insert(
                            policy_storage_key(&policy.table),
                            Some(encode_policy(policy)),
                        );
                    }
                    planned.insert(
                        META_POLICY_VERSION.to_vec(),
                        Some(version.to_le_bytes().to_vec()),
                    );
                    new_policy_version = *version;
                }
                SyncMessage::Commit(_)
                | SyncMessage::Read { .. }
                | SyncMessage::SetDesired { .. }
                | SyncMessage::Subscribe { .. }
                | SyncMessage::GetPolicies => {
                    return Err(SyncError::UnexpectedMessage(
                        "replica received a client-to-authority message",
                    ));
                }
            }
        }

        if new_through != self.through {
            planned.insert(
                META_THROUGH.to_vec(),
                Some(new_through.to_le_bytes().to_vec()),
            );
        }
        if new_settled != self.settled {
            planned.insert(
                META_SETTLED.to_vec(),
                Some(new_settled.to_le_bytes().to_vec()),
            );
        }
        if new_last_time != self.last_time {
            planned.insert(
                META_HLC.to_vec(),
                Some(new_last_time.0.to_le_bytes().to_vec()),
            );
        }

        self.commit_planned(planned)?;
        self.through = new_through;
        self.settled = new_settled;
        self.last_time = new_last_time;
        self.policy_version = new_policy_version;
        Ok(())
    }

    pub fn apply_message(&mut self, message: SyncMessage) -> Result<(), SyncError> {
        self.apply_messages(&[message])
    }

    fn commit_planned(
        &mut self,
        planned: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ) -> Result<(), SyncError> {
        if planned.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        for (key, op) in planned {
            match op {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            }
        }
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(())
    }

    fn get_confirmed(&self, key: &RowKey) -> Result<Option<RowImage>, SyncError> {
        self.get_image(&prefixed_row_key(CURRENT_PREFIX, key))
    }

    fn get_image(&self, key: &[u8]) -> Result<Option<RowImage>, SyncError> {
        match self.store.get(key)? {
            Some(bytes) => Ok(Some(decode_stored_image(&bytes)?)),
            None => Ok(None),
        }
    }

    fn effective_image(
        &self,
        planned: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        key: &[u8],
    ) -> Result<Option<RowImage>, SyncError> {
        if let Some(op) = planned.get(key) {
            return match op {
                Some(bytes) => Ok(Some(decode_stored_image(bytes)?)),
                None => Ok(None),
            };
        }
        self.get_image(key)
    }

    fn effective_has(
        &self,
        planned: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        key: &[u8],
    ) -> Result<bool, SyncError> {
        if let Some(op) = planned.get(key) {
            return Ok(op.is_some());
        }
        Ok(self.store.get(key)?.is_some())
    }

    fn effective_value(
        &self,
        planned: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, SyncError> {
        if let Some(op) = planned.get(key) {
            return Ok(op.clone());
        }
        Ok(self.store.get(key)?)
    }

    fn effective_query_cursor(
        &self,
        planned: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        key: &QueryKey,
    ) -> Result<Option<u64>, SyncError> {
        let store_key = query_key_prefix(Q_CURSOR_PREFIX, key);
        if let Some(op) = planned.get(&store_key) {
            return match op {
                Some(bytes) => Ok(Some(parse_u64(bytes).ok_or_else(|| {
                    SyncError::Codec("corrupt local query cursor".to_string())
                })?)),
                None => Ok(None),
            };
        }
        self.query_cursor(key)
    }

    fn effective_query_members(
        &self,
        planned: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        key: &QueryKey,
    ) -> Result<Vec<RowKey>, SyncError> {
        let prefix = query_key_prefix(Q_MEMBER_PREFIX, key);
        let mut rows: BTreeSet<RowKey> = self.query_members(key)?.into_iter().collect();
        for (store_key, op) in planned {
            if !store_key.starts_with(&prefix) {
                continue;
            }
            let suffix = &store_key[prefix.len()..];
            let Some(row_key) = parse_row_key_suffix(suffix) else {
                continue;
            };
            if op.is_some() {
                rows.insert(row_key);
            } else {
                rows.remove(&row_key);
            }
        }
        Ok(rows.into_iter().collect())
    }

    fn effective_row_referenced_by_other(
        &self,
        planned: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        exclude: QueryKey,
        row: &RowKey,
    ) -> Result<bool, SyncError> {
        let (start, end) = prefix_bounds(Q_MEMBER_PREFIX);
        for (store_key, _value) in self.store.scan(&start, &end)? {
            let Some((key, member_row)) = parse_member_storage_key(&store_key) else {
                continue;
            };
            if key == exclude || &member_row != row {
                continue;
            }
            match planned.get(&store_key) {
                Some(Some(_)) => return Ok(true),
                Some(None) => continue,
                None => return Ok(true),
            }
        }
        for (store_key, op) in planned {
            if op.is_none() {
                continue;
            }
            if let Some((key, member_row)) = parse_member_storage_key(store_key) {
                if key != exclude && &member_row == row {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

fn policy_storage_key(table: &str) -> Vec<u8> {
    let mut out = R_POLICY_PREFIX.to_vec();
    out.extend_from_slice(table.as_bytes());
    out
}

fn prefixed_tx_key(prefix: &[u8], tx: &TxId) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 24);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&tx_id_key_bytes(tx));
    out
}

fn query_key_prefix(prefix: &[u8], key: &QueryKey) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 32);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&key.to_bytes());
    out
}

fn member_storage_key(key: &QueryKey, row: &RowKey) -> Vec<u8> {
    let mut out = query_key_prefix(Q_MEMBER_PREFIX, key);
    out.extend_from_slice(&row_key_suffix(row));
    out
}

fn parse_member_storage_key(store_key: &[u8]) -> Option<(QueryKey, RowKey)> {
    if !store_key.starts_with(Q_MEMBER_PREFIX) {
        return None;
    }
    let rest = &store_key[Q_MEMBER_PREFIX.len()..];
    if rest.len() < 32 {
        return None;
    }
    let key = QueryKey::from_bytes(&rest[..32]).ok()?;
    let row = parse_row_key_suffix(&rest[32..])?;
    Some((key, row))
}

fn apply_patch_overlay(
    cells: &mut BTreeMap<String, Value>,
    deleted: &mut bool,
    patch: &RowPatch,
) -> Result<(), SyncError> {
    for (column, value) in &patch.cells {
        cells.insert(column.clone(), value.clone());
    }
    for (column, delta) in &patch.counter_deltas {
        let base = match cells.get(column) {
            Some(Value::Int(value)) => *value,
            Some(_) => {
                return Err(SyncError::InvalidCommit(format!(
                    "counter column '{column}' holds a non-integer value"
                )))
            }
            None => 0,
        };
        let Some(sum) = base.checked_add(*delta) else {
            return Err(SyncError::InvalidCommit(format!(
                "counter overflow on '{column}': {base} + {delta}"
            )));
        };
        cells.insert(column.clone(), Value::Int(sum));
    }
    if let Some(new_deleted) = patch.deleted {
        *deleted = new_deleted;
    }
    Ok(())
}
