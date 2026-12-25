//! Single-authority sync engine over `RowStore`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use axion_hal::Environment;
use axion_schema::Value;
use axion_storage::{RowStore, StorageEngine, WriteBatch};

use crate::model::{
    validate_commit, BranchView, CommitUnit, Fate, GroupGcReport, MaintainedViewInfo, MergeStrategy,
    NodeId, ReadProof, RejectionReason, RowImage, RowKey, RowPatch, SchemaVersion, SyncError,
    SyncMessage,
};
use crate::schema::{
    decode_lens, decode_schema, encode_lens, encode_schema, MigrationLens, SchemaDef,
};
use crate::policy::{decode_policy, encode_policy, RlsPolicy};
use crate::query::{build_coverage, Binding, QueryCoverage, QueryKey, QuerySpec};
use crate::storage_keys::{
    parse_row_key_suffix, parse_u64, prefixed_row_key, prefix_bounds, row_key_suffix,
    tx_id_key_bytes,
};
use crate::wire::{
    decode_stored_commit, decode_stored_image, decode_stored_query, encode_stored_commit,
    encode_stored_image, encode_stored_query,
};

const META_SEQ: &[u8] = b"a:meta:seq";
const COMMIT_PREFIX: &[u8] = b"a:commit:";
const SEQ_BY_TX_PREFIX: &[u8] = b"a:seq:";
const CONTENT_PREFIX: &[u8] = b"a:content:";
const DELETION_PREFIX: &[u8] = b"a:del:";
const CURRENT_PREFIX: &[u8] = b"a:cur:";
const HISTORY_PREFIX: &[u8] = b"a:hist:";
const CVR_DESIRED_PREFIX: &[u8] = b"a:cvr:desired:";
const CVR_CURSOR_PREFIX: &[u8] = b"a:cvr:cursor:";
const CVR_MEMBER_PREFIX: &[u8] = b"a:cvr:member:";
const STRATEGY_PREFIX: &[u8] = b"a:strat:";
const SCHEMA_PREFIX: &[u8] = b"a:schema:";
const LENS_PREFIX: &[u8] = b"a:lens:";
const PARKED_PREFIX: &[u8] = b"a:parked:";
const POLICY_PREFIX: &[u8] = b"a:policy:";
const META_POLICY_VERSION: &[u8] = b"a:meta:policy_version";
const VIEW_SPEC_PREFIX: &[u8] = b"a:view:spec:";
const VIEW_ROW_PREFIX: &[u8] = b"a:view:rows:";
const VIEW_AGG_PREFIX: &[u8] = b"a:view:agg:";
const PREPARED_PREFIX: &[u8] = b"a:prep:";

/// Result of applying one commit at the authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome {
    pub fate: Fate,
    /// Current post-images for the rows this commit touched (empty on rejection).
    pub rows: Vec<RowImage>,
}

/// Full-history authority. Every accepted commit receives the next `seq`; the
/// authority merges column-LWW and keeps content and deletion as separate
/// layers under a derived current-row cache.
pub struct SyncAuthority<E: Environment> {
    store: RowStore<E>,
    seq: u64,
    strategies: BTreeMap<(String, String), MergeStrategy>,
    schemas: BTreeMap<SchemaVersion, SchemaDef>,
    lenses: BTreeMap<(SchemaVersion, SchemaVersion), MigrationLens>,
    policies: BTreeMap<String, RlsPolicy>,
    policy_version: u64,
    views: BTreeMap<(NodeId, QueryKey), QuerySpec>,
}

fn load_state<E: Environment>(store: &RowStore<E>) -> Result<LoadedState, SyncError> {
        let seq = match store.get(META_SEQ)? {
            Some(bytes) => parse_u64(&bytes)
                .ok_or_else(|| SyncError::Codec("corrupt authority seq metadata".to_string()))?,
            None => 0,
        };
        let (start, end) = prefix_bounds(STRATEGY_PREFIX);
        let mut strategies = BTreeMap::new();
        for (store_key, value) in store.scan(&start, &end)? {
            let suffix = store_key
                .get(STRATEGY_PREFIX.len()..)
                .ok_or_else(|| SyncError::Codec("malformed strategy key".to_string()))?;
            let key = parse_row_key_suffix(suffix)
                .ok_or_else(|| SyncError::Codec("malformed strategy row key".to_string()))?;
            let column = String::from_utf8(key.key)
                .map_err(|_| SyncError::Codec("malformed strategy column UTF-8".to_string()))?;
            let strategy = match value.as_slice() {
                [0] => MergeStrategy::Lww,
                [1] => MergeStrategy::Counter,
                [2] => MergeStrategy::TextMerge,
                [3] => MergeStrategy::SetUnion,
                _ => return Err(SyncError::Codec("malformed strategy value".to_string())),
            };
            strategies.insert((key.table, column), strategy);
        }
        let (s_start, s_end) = prefix_bounds(SCHEMA_PREFIX);
        let mut schemas = BTreeMap::new();
        for (store_key, value) in store.scan(&s_start, &s_end)? {
            let suffix = store_key
                .get(SCHEMA_PREFIX.len()..)
                .ok_or_else(|| SyncError::Codec("malformed schema key".to_string()))?;
            if suffix.len() != 8 {
                return Err(SyncError::Codec("malformed schema key length".to_string()));
            }
            let version = SchemaVersion(u64::from_le_bytes(suffix.try_into().unwrap()));
            let def = decode_schema(&value)?;
            if def.version() != version {
                return Err(SyncError::Codec(
                    "schema catalogue version/content mismatch".to_string(),
                ));
            }
            schemas.insert(version, def);
        }
        let (l_start, l_end) = prefix_bounds(LENS_PREFIX);
        let mut lenses = BTreeMap::new();
        for (store_key, value) in store.scan(&l_start, &l_end)? {
            let suffix = store_key
                .get(LENS_PREFIX.len()..)
                .ok_or_else(|| SyncError::Codec("malformed lens key".to_string()))?;
            if suffix.len() != 16 {
                return Err(SyncError::Codec("malformed lens key length".to_string()));
            }
            let from = SchemaVersion(u64::from_le_bytes(suffix[..8].try_into().unwrap()));
            let to = SchemaVersion(u64::from_le_bytes(suffix[8..].try_into().unwrap()));
            lenses.insert((from, to), decode_lens(&value)?);
        }
        let policy_version = match store.get(META_POLICY_VERSION)? {
            Some(bytes) => parse_u64(&bytes).ok_or_else(|| {
                SyncError::Codec("corrupt policy version metadata".to_string())
            })?,
            None => 0,
        };
        let (p_start, p_end) = prefix_bounds(POLICY_PREFIX);
        let mut policies = BTreeMap::new();
        for (_store_key, value) in store.scan(&p_start, &p_end)? {
            let policy = decode_policy(&value)?;
            policies.insert(policy.table.clone(), policy);
        }
        let (v_start, v_end) = prefix_bounds(VIEW_SPEC_PREFIX);
        let mut views = BTreeMap::new();
        for (store_key, value) in store.scan(&v_start, &v_end)? {
            let suffix = store_key
                .get(VIEW_SPEC_PREFIX.len()..)
                .ok_or_else(|| SyncError::Codec("malformed view spec key".to_string()))?;
            if suffix.len() != 16 + 32 {
                return Err(SyncError::Codec("malformed view spec key length".to_string()));
            }
            let group_id = NodeId(suffix[..16].try_into().unwrap());
            let query = QueryKey::from_bytes(&suffix[16..])?;
            let spec = decode_stored_query(&value)?;
            if spec.key() != query {
                return Err(SyncError::Codec(
                    "maintained view spec/key mismatch".to_string(),
                ));
            }
            views.insert((group_id, query), spec);
        }
        Ok(LoadedState {
            seq,
            strategies,
            schemas,
            lenses,
            policies,
            policy_version,
            views,
        })
    }


struct LoadedState {
    seq: u64,
    strategies: BTreeMap<(String, String), MergeStrategy>,
    schemas: BTreeMap<SchemaVersion, SchemaDef>,
    lenses: BTreeMap<(SchemaVersion, SchemaVersion), MigrationLens>,
    policies: BTreeMap<String, RlsPolicy>,
    policy_version: u64,
    views: BTreeMap<(NodeId, QueryKey), QuerySpec>,
}

impl<E: Environment> SyncAuthority<E> {
    pub fn open(env: &mut E, prefix: &str) -> Result<Self, SyncError> {
        let store = RowStore::open(env, prefix)?;
        let loaded = load_state(&store)?;
        Ok(Self {
            store,
            seq: loaded.seq,
            strategies: loaded.strategies,
            schemas: loaded.schemas,
            lenses: loaded.lenses,
            policies: loaded.policies,
            policy_version: loaded.policy_version,
            views: loaded.views,
        })
    }

    /// Complete live authority durable state (all RowStore keys: current rows,
    /// immutable history, accepted commit dedupe log, CVR/query/subscription
    /// metadata, maintained views, policies, schemas/lenses/strategies, parked
    /// and prepared commits). Used by the SQL mirror bridge for full restore.
    pub fn export_state(&self) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, SyncError> {
        let (start, end) = prefix_bounds(b"a:");
        let mut out = BTreeMap::new();
        for (key, value) in self.store.scan(&start, &end)? {
            out.insert(key, value);
        }
        Ok(out)
    }

    /// Replaces an empty authority with a complete durable state export.
    /// Fails closed on non-empty authority or corrupt/inconsistent state.
    pub fn import_state(
        &mut self,
        state: &BTreeMap<Vec<u8>, Vec<u8>>,
    ) -> Result<(), SyncError> {
        let (start, end) = prefix_bounds(b"a:");
        if self.seq != 0 || !self.store.scan(&start, &end)?.is_empty() {
            return Err(SyncError::InvalidCommit(
                "import_state requires an empty authority".to_string(),
            ));
        }
        for key in state.keys() {
            if !key.starts_with(b"a:") {
                return Err(SyncError::Codec(
                    "authority state key is outside the authority namespace".to_string(),
                ));
            }
        }
        let mut batch = WriteBatch::new();
        for (key, value) in state {
            batch.put(key.clone(), value.clone());
        }
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        match load_state(&self.store) {
            Ok(loaded) => {
                self.seq = loaded.seq;
                self.strategies = loaded.strategies;
                self.schemas = loaded.schemas;
                self.lenses = loaded.lenses;
                self.policies = loaded.policies;
                self.policy_version = loaded.policy_version;
                self.views = loaded.views;
                Ok(())
            }
            Err(err) => {
                let mut rollback = WriteBatch::new();
                for key in state.keys() {
                    rollback.delete(key.clone());
                }
                let _ = self.store.apply_batch(&rollback);
                let _ = self.store.flush();
                Err(err)
            }
        }
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Replaces an empty authority with a snapshot produced by `all_rows`.
    /// Used by the SQL mirror bridge to restore after authority-store loss.
    /// Refuses non-empty authority stores; `history`, commit dedupe, schemas,
    /// policies, and query metadata are not reconstructed.
    pub fn import_snapshot(
        &mut self,
        seq: u64,
        rows: Vec<RowImage>,
    ) -> Result<(), SyncError> {
        if self.seq != 0 {
            return Err(SyncError::InvalidCommit(
                "import_snapshot requires an empty authority".to_string(),
            ));
        }
        let (start, end) = prefix_bounds(CURRENT_PREFIX);
        if !self.store.scan(&start, &end)?.is_empty() {
            return Err(SyncError::InvalidCommit(
                "import_snapshot requires an empty authority".to_string(),
            ));
        }
        let mut seen = BTreeSet::new();
        for row in &rows {
            if row.key.table.is_empty() {
                return Err(SyncError::InvalidCommit(
                    "snapshot row table must not be empty".to_string(),
                ));
            }
            if row.seq > seq {
                return Err(SyncError::InvalidCommit(
                    "snapshot row seq exceeds snapshot seq".to_string(),
                ));
            }
            if !seen.insert(row.key.clone()) {
                return Err(SyncError::InvalidCommit(
                    "snapshot contains duplicate row keys".to_string(),
                ));
            }
        }
        let mut batch = WriteBatch::new();
        for row in &rows {
            let content = RowImage {
                key: row.key.clone(),
                seq: row.seq,
                tx_id: row.tx_id,
                schema_version: row.schema_version,
                cells: row.cells.clone(),
                deleted: false,
            };
            let deletion = RowImage {
                key: row.key.clone(),
                seq: row.seq,
                tx_id: row.tx_id,
                schema_version: row.schema_version,
                cells: BTreeMap::new(),
                deleted: row.deleted,
            };
            batch.put(
                prefixed_row_key(CONTENT_PREFIX, &row.key),
                encode_stored_image(&content),
            );
            batch.put(
                prefixed_row_key(DELETION_PREFIX, &row.key),
                encode_stored_image(&deletion),
            );
            batch.put(
                prefixed_row_key(CURRENT_PREFIX, &row.key),
                encode_stored_image(row),
            );
            if row.seq > 0 {
                let mut history_key = HISTORY_PREFIX.to_vec();
                history_key.extend_from_slice(&row_key_suffix(&row.key));
                history_key.extend_from_slice(&row.seq.to_be_bytes());
                batch.put(history_key, encode_stored_image(row));
            }
        }
        batch.put(META_SEQ, seq.to_le_bytes());
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.seq = seq;
        Ok(())
    }
    /// Declares a column merge strategy durably. This is the lightweight
    /// pre-catalogue registry; schema versions will own this declaration later.
    pub fn set_merge_strategy(
        &mut self,
        table: &str,
        column: &str,
        strategy: MergeStrategy,
    ) -> Result<(), SyncError> {
        if table.is_empty() || column.is_empty() {
            return Err(SyncError::InvalidCommit(
                "merge strategy table and column must not be empty".to_string(),
            ));
        }
        let key = strategy_storage_key(table, column);
        let tag = match strategy {
            MergeStrategy::Lww => 0u8,
            MergeStrategy::Counter => 1u8,
            MergeStrategy::TextMerge => 2u8,
            MergeStrategy::SetUnion => 3u8,
        };
        let mut batch = WriteBatch::new();
        batch.put(key, vec![tag]);
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.strategies
            .insert((table.to_string(), column.to_string()), strategy);
        Ok(())
    }

    pub fn merge_strategy(&self, table: &str, column: &str) -> MergeStrategy {
        self.strategies
            .get(&(table.to_string(), column.to_string()))
            .copied()
            .unwrap_or(MergeStrategy::Lww)
    }

    pub fn schema(&self, version: SchemaVersion) -> Option<&SchemaDef> {
        self.schemas.get(&version)
    }

    pub fn schema_count(&self) -> usize {
        self.schemas.len()
    }

    pub fn latest_schema_version(&self) -> Option<SchemaVersion> {
        self.schemas.keys().next_back().copied()
    }

    /// Registers a content-addressed schema durably, including any declared
    /// per-column merge strategies.
    pub fn register_schema(&mut self, def: SchemaDef) -> Result<SchemaVersion, SyncError> {
        def.validate()?;
        let version = def.version();
        let encoded = encode_schema(&def);
        if let Some(existing) = self.schemas.get(&version) {
            if encode_schema(existing) != encoded {
                return Err(SyncError::Schema(
                    "content-addressed schema collision".to_string(),
                ));
            }
        }
        let mut batch = WriteBatch::new();
        batch.put(schema_storage_key(version), encoded);
        for ((table, column), strategy) in &def.merge_strategies {
            batch.put(
                strategy_storage_key(table, column),
                vec![merge_strategy_tag(*strategy)],
            );
        }
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        for ((table, column), strategy) in &def.merge_strategies {
            self.strategies
                .insert((table.clone(), column.clone()), *strategy);
        }
        self.schemas.insert(version, def);
        Ok(version)
    }

    /// Registers a read-time migration lens between two known schema versions.
    pub fn register_lens(
        &mut self,
        from: SchemaVersion,
        to: SchemaVersion,
        lens: MigrationLens,
    ) -> Result<(), SyncError> {
        if from == to {
            return Err(SyncError::Schema(
                "migration lens endpoints must differ".to_string(),
            ));
        }
        if !self.schemas.contains_key(&from) || !self.schemas.contains_key(&to) {
            return Err(SyncError::Schema(
                "migration lens endpoints must be registered schemas".to_string(),
            ));
        }
        let mut batch = WriteBatch::new();
        batch.put(lens_storage_key(from, to), encode_lens(&lens));
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.lenses.insert((from, to), lens);
        Ok(())
    }

    pub fn migration_lens(
        &self,
        from: SchemaVersion,
        to: SchemaVersion,
    ) -> Option<&MigrationLens> {
        self.lenses.get(&(from, to))
    }

    fn lens_path(
        &self,
        from: SchemaVersion,
        to: SchemaVersion,
    ) -> Option<Vec<MigrationLens>> {
        if from == to {
            return Some(Vec::new());
        }
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        visited.insert(from);
        queue.push_back((from, Vec::new()));
        while let Some((current, path)) = queue.pop_front() {
            for ((edge_from, edge_to), lens) in &self.lenses {
                if *edge_from != current || visited.contains(edge_to) {
                    continue;
                }
                let mut next_path = path.clone();
                next_path.push(lens.clone());
                if *edge_to == to {
                    return Some(next_path);
                }
                visited.insert(*edge_to);
                queue.push_back((*edge_to, next_path));
            }
        }
        None
    }

    /// Applies registered migration lenses to a row image up to `target`.
    pub fn migrate_row(
        &self,
        image: &RowImage,
        target: SchemaVersion,
    ) -> Result<RowImage, SyncError> {
        let path = self.lens_path(image.schema_version, target).ok_or_else(|| {
            SyncError::Schema(format!(
                "no migration path from schema {} to {}",
                image.schema_version.0, target.0
            ))
        })?;
        let mut out = image.clone();
        for lens in path {
            out.cells = lens.apply(&out.cells);
        }
        out.schema_version = target;
        Ok(out)
    }

    pub fn row_migrated(
        &self,
        key: &RowKey,
        target: SchemaVersion,
    ) -> Result<Option<RowImage>, SyncError> {
        match self.row(key)? {
            Some(image) => Ok(Some(self.migrate_row(&image, target)?)),
            None => Ok(None),
        }
    }

    pub fn rows_since_migrated(
        &self,
        since: u64,
        target: SchemaVersion,
    ) -> Result<Vec<RowImage>, SyncError> {
        let mut out = Vec::new();
        for image in self.rows_since(since)? {
            out.push(self.migrate_row(&image, target)?);
        }
        Ok(out)
    }

    /// Commits parked because their schema was unknown.
    pub fn parked_commits(&self) -> Result<Vec<CommitUnit>, SyncError> {
        let (start, end) = prefix_bounds(PARKED_PREFIX);
        let mut commits = Vec::new();
        for (_key, value) in self.store.scan(&start, &end)? {
            commits.push(decode_stored_commit(&value)?);
        }
        commits.sort_by_key(|unit| unit.tx_id);
        Ok(commits)
    }

    /// Registers a schema then replays any parked commits matching its version.
    pub fn admit_schema(
        &mut self,
        def: SchemaDef,
    ) -> Result<Vec<CommitOutcome>, SyncError> {
        let version = self.register_schema(def)?;
        let parked: Vec<CommitUnit> = self
            .parked_commits()?
            .into_iter()
            .filter(|unit| unit.schema_version == version)
            .collect();
        let mut outcomes = Vec::new();
        for unit in parked {
            let key = prefixed_tx_key(PARKED_PREFIX, &unit.tx_id);
            let mut batch = WriteBatch::new();
            batch.delete(key);
            self.store.apply_batch(&batch)?;
            self.store.flush()?;
            outcomes.push(self.commit(unit)?);
        }
        Ok(outcomes)
    }

    pub fn policy_version(&self) -> u64 {
        self.policy_version
    }

    pub fn policies(&self) -> Vec<RlsPolicy> {
        self.policies.values().cloned().collect()
    }

    pub fn policy(&self, table: &str) -> Option<&RlsPolicy> {
        self.policies.get(table)
    }

    /// Atomically replaces the complete authority policy set under a new version.
    pub fn set_rls_policies(&mut self, policies: Vec<RlsPolicy>) -> Result<u64, SyncError> {
        let mut next = BTreeMap::new();
        for policy in policies {
            policy.validate()?;
            if next.insert(policy.table.clone(), policy).is_some() {
                return Err(SyncError::InvalidQuery(
                    "duplicate RLS policy for one table".to_string(),
                ));
            }
        }
        let next_version = self.policy_version + 1;
        let mut batch = WriteBatch::new();
        let (start, end) = prefix_bounds(POLICY_PREFIX);
        for (key, _) in self.store.scan(&start, &end)? {
            batch.delete(key);
        }
        for policy in next.values() {
            batch.put(
                policy_storage_key(&policy.table),
                encode_policy(policy),
            );
        }
        batch.put(META_POLICY_VERSION, next_version.to_le_bytes().to_vec());
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.policies = next;
        self.policy_version = next_version;
        Ok(next_version)
    }

    /// Authority-only read verdict. Default deny when no policy exists.
    pub fn authorize_read(
        &self,
        claims: &Binding,
        table: &str,
        cells: &BTreeMap<String, Value>,
        deleted: bool,
    ) -> bool {
        self.policies
            .get(table)
            .is_some_and(|policy| policy.allows_read(claims, cells, deleted))
    }

    /// Authority-only write verdict. Default deny when no policy exists.
    pub fn authorize_write(
        &self,
        claims: &Binding,
        table: &str,
        cells: &BTreeMap<String, Value>,
        deleted: bool,
    ) -> bool {
        self.policies
            .get(table)
            .is_some_and(|policy| policy.allows_write(claims, cells, deleted))
    }

    /// Evaluates a query against rows authorized by the current policy set.
    pub fn query_rows_authorized(
        &self,
        claims: &Binding,
        spec: &QuerySpec,
    ) -> Result<Vec<RowImage>, SyncError> {
        spec.validate()?;
        let mut out = Vec::new();
        for image in self.rows_since(0)? {
            if spec.matches_row(&image.key, &image.cells, image.deleted)
                && self.authorize_read(
                    claims,
                    &image.key.table,
                    &image.cells,
                    image.deleted,
                )
            {
                out.push(image);
            }
        }
        Ok(out)
    }

    fn check_authorized_commit(
        &self,
        claims: &Binding,
        unit: &CommitUnit,
    ) -> Result<Option<CommitOutcome>, SyncError> {
        for patch in &unit.patches {
            let existing = self.row(&patch.key)?;
            let mut cells = existing
                .as_ref()
                .map(|image| image.cells.clone())
                .unwrap_or_default();
            for (column, value) in &patch.cells {
                cells.insert(column.clone(), value.clone());
            }
            for (column, delta) in &patch.counter_deltas {
                let base = match cells.get(column) {
                    Some(Value::Int(value)) => *value,
                    Some(_) => {
                        return Ok(Some(CommitOutcome {
                            fate: Fate::Rejected {
                                reason: RejectionReason::MalformedCommit(format!(
                                    "counter column '{column}' holds a non-integer value"
                                )),
                            },
                            rows: Vec::new(),
                        }))
                    }
                    None => 0,
                };
                let Some(sum) = base.checked_add(*delta) else {
                    return Ok(Some(CommitOutcome {
                        fate: Fate::Rejected {
                            reason: RejectionReason::MalformedCommit(format!(
                                "counter overflow on '{column}': {base} + {delta}"
                            )),
                        },
                        rows: Vec::new(),
                    }));
                };
                cells.insert(column.clone(), Value::Int(sum));
            }
            let deleted = patch
                .deleted
                .unwrap_or_else(|| existing.as_ref().is_some_and(|image| image.deleted));
            if !self.authorize_write(claims, &patch.key.table, &cells, deleted) {
                return Ok(Some(CommitOutcome {
                    fate: Fate::Rejected {
                        reason: RejectionReason::PolicyDenied,
                    },
                    rows: Vec::new(),
                }));
            }
        }
        Ok(None)
    }

    /// Applies a commit only when every patched row satisfies the write policy.
    pub fn commit_authorized(
        &mut self,
        claims: &Binding,
        unit: CommitUnit,
    ) -> Result<CommitOutcome, SyncError> {
        if let Some(rejected) = self.check_authorized_commit(claims, &unit)? {
            return Ok(rejected);
        }
        self.commit(unit)
    }

    /// Policy-checked phase-1 prepare for cross-shard authorized commits.
    pub fn prepare_commit_authorized(
        &mut self,
        claims: &Binding,
        unit: &CommitUnit,
    ) -> Result<CommitOutcome, SyncError> {
        if let Some(rejected) = self.check_authorized_commit(claims, unit)? {
            return Ok(rejected);
        }
        self.prepare_commit(unit)
    }

    /// Durable phase-1 prepare for cross-shard commits. Validates and stages a
    /// commit without consuming seq; idempotent redeliveries of an already
    /// accepted commit return its original accepted outcome. The caller must
    /// later call `commit_prepared` or `abort_prepared` with the same tx id.
    pub fn prepare_commit(&mut self, unit: &CommitUnit) -> Result<CommitOutcome, SyncError> {
        let encoded = encode_stored_commit(unit);
        let dedupe_key = prefixed_tx_key(COMMIT_PREFIX, &unit.tx_id);
        if let Some(prev_bytes) = self.store.get(&dedupe_key)? {
            let prev_unit = decode_stored_commit(&prev_bytes)?;
            if encode_stored_commit(&prev_unit) != encoded {
                return Ok(CommitOutcome {
                    fate: Fate::Rejected {
                        reason: RejectionReason::ConflictingCommitUnit,
                    },
                    rows: Vec::new(),
                });
            }
            let seq_key = prefixed_tx_key(SEQ_BY_TX_PREFIX, &unit.tx_id);
            let seq = self
                .store
                .get(&seq_key)?
                .as_deref()
                .and_then(parse_u64)
                .ok_or_else(|| {
                    SyncError::Codec("accepted commit missing its authority seq".to_string())
                })?;
            let rows = self.rows_for_patches(&unit.patches)?;
            return Ok(CommitOutcome {
                fate: Fate::Accepted { seq },
                rows,
            });
        }
        if let Err(err) = validate_commit(unit) {
            return Ok(CommitOutcome {
                fate: Fate::Rejected {
                    reason: RejectionReason::MalformedCommit(err.to_string()),
                },
                rows: Vec::new(),
            });
        }
        if !self.schemas.is_empty() && !self.schemas.contains_key(&unit.schema_version) {
            return Ok(CommitOutcome {
                fate: Fate::Rejected {
                    reason: RejectionReason::UnknownSchema(unit.schema_version),
                },
                rows: Vec::new(),
            });
        }
        if let Err(reason) = self.resolve_merges(unit)? {
            return Ok(CommitOutcome {
                fate: Fate::Rejected { reason },
                rows: Vec::new(),
            });
        }
        let has_proofs = !unit.read_proofs.is_empty();
        if (has_proofs && !self.check_base_seqs(unit)?)
            || !self.check_read_proofs(unit)?
        {
            return Ok(CommitOutcome {
                fate: Fate::Rejected {
                    reason: RejectionReason::SerializationConflict,
                },
                rows: Vec::new(),
            });
        }
        let prepared_key = prefixed_tx_key(PREPARED_PREFIX, &unit.tx_id);
        if self.store.get(&prepared_key)?.is_none() {
            let mut batch = WriteBatch::new();
            batch.put(prepared_key, encoded);
            self.store.apply_batch(&batch)?;
            self.store.flush()?;
        }
        Ok(CommitOutcome {
            fate: Fate::Pending,
            rows: Vec::new(),
        })
    }

    /// Durable phase-2 commit for a previously prepared commit. Idempotent if
    /// called after the commit was already accepted (or the staged record was
    /// already cleared).
    pub fn commit_prepared(
        &mut self,
        tx_id: &crate::model::TxId,
    ) -> Result<CommitOutcome, SyncError> {
        let prepared_key = prefixed_tx_key(PREPARED_PREFIX, tx_id);
        let Some(bytes) = self.store.get(&prepared_key)? else {
            let dedupe_key = prefixed_tx_key(COMMIT_PREFIX, tx_id);
            let Some(prev_bytes) = self.store.get(&dedupe_key)? else {
                return Err(SyncError::InvalidCommit(
                    "prepared commit not found".to_string(),
                ));
            };
            let prev_unit = decode_stored_commit(&prev_bytes)?;
            let seq_key = prefixed_tx_key(SEQ_BY_TX_PREFIX, tx_id);
            let seq = self
                .store
                .get(&seq_key)?
                .as_deref()
                .and_then(parse_u64)
                .ok_or_else(|| {
                    SyncError::Codec("accepted commit missing its authority seq".to_string())
                })?;
            let rows = self.rows_for_patches(&prev_unit.patches)?;
            return Ok(CommitOutcome {
                fate: Fate::Accepted { seq },
                rows,
            });
        };
        let unit = decode_stored_commit(&bytes)?;
        let outcome = self.commit(unit)?;
        let mut batch = WriteBatch::new();
        batch.delete(prepared_key);
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(outcome)
    }

    /// Removes a staged prepared commit without applying it.
    pub fn abort_prepared(&mut self, tx_id: &crate::model::TxId) -> Result<bool, SyncError> {
        let prepared_key = prefixed_tx_key(PREPARED_PREFIX, tx_id);
        if self.store.get(&prepared_key)?.is_none() {
            return Ok(false);
        }
        let mut batch = WriteBatch::new();
        batch.delete(prepared_key);
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(true)
    }

    /// Applies a commit idempotently and returns its fate plus touched row images.
    pub fn commit(&mut self, unit: CommitUnit) -> Result<CommitOutcome, SyncError> {
        let encoded = encode_stored_commit(&unit);
        let dedupe_key = prefixed_tx_key(COMMIT_PREFIX, &unit.tx_id);
        if let Some(prev_bytes) = self.store.get(&dedupe_key)? {
            let prev_unit = decode_stored_commit(&prev_bytes)?;
            if encode_stored_commit(&prev_unit) != encoded {
                return Ok(CommitOutcome {
                    fate: Fate::Rejected {
                        reason: RejectionReason::ConflictingCommitUnit,
                    },
                    rows: Vec::new(),
                });
            }
            let seq_key = prefixed_tx_key(SEQ_BY_TX_PREFIX, &unit.tx_id);
            let seq = self
                .store
                .get(&seq_key)?
                .as_deref()
                .and_then(parse_u64)
                .ok_or_else(|| {
                    SyncError::Codec("accepted commit missing its authority seq".to_string())
                })?;
            let rows = self.rows_for_patches(&unit.patches)?;
            return Ok(CommitOutcome {
                fate: Fate::Accepted { seq },
                rows,
            });
        }

        if let Err(err) = validate_commit(&unit) {
            return Ok(CommitOutcome {
                fate: Fate::Rejected {
                    reason: RejectionReason::MalformedCommit(err.to_string()),
                },
                rows: Vec::new(),
            });
        }

        // When a catalogue is active, commits for unknown schema versions are
        // parked durably instead of being dropped.
        if !self.schemas.is_empty() && !self.schemas.contains_key(&unit.schema_version) {
            let mut batch = WriteBatch::new();
            batch.put(
                prefixed_tx_key(PARKED_PREFIX, &unit.tx_id),
                encoded.clone(),
            );
            self.store.apply_batch(&batch)?;
            self.store.flush()?;
            return Ok(CommitOutcome {
                fate: Fate::Rejected {
                    reason: RejectionReason::UnknownSchema(unit.schema_version),
                },
                rows: Vec::new(),
            });
        }

        let normalized = match self.resolve_merges(&unit)? {
            Ok(patches) => patches,
            Err(reason) => {
                return Ok(CommitOutcome {
                    fate: Fate::Rejected { reason },
                    rows: Vec::new(),
                })
            }
        };

        // Legacy LWW commits (no read proofs) keep last-accepted-wins behavior;
        // read proofs opt the commit into serializable validation (including
        // RowPatch::base_seq staleness checks).
        let has_proofs = !unit.read_proofs.is_empty();
        if (has_proofs && !self.check_base_seqs(&unit)?)
            || !self.check_read_proofs(&unit)?
        {
            return Ok(CommitOutcome {
                fate: Fate::Rejected {
                    reason: RejectionReason::SerializationConflict,
                },
                rows: Vec::new(),
            });
        }

        let seq = self.seq + 1;
        let mut batch = WriteBatch::new();
        batch.put(dedupe_key, encoded);
        batch.put(
            prefixed_tx_key(SEQ_BY_TX_PREFIX, &unit.tx_id),
            seq.to_le_bytes(),
        );

        for patch in &normalized {
            self.apply_patch(&mut batch, seq, &unit, patch)?;
        }
        self.update_maintained_views(&mut batch, &normalized, &unit)?;
        batch.put(META_SEQ, seq.to_le_bytes());
        self.store.apply_batch(&batch)?;
        // Accepted fate implies Global durability: sync before reporting acceptance.
        self.store.flush()?;
        self.seq = seq;

        let rows = self.rows_for_patches(&normalized)?;
        Ok(CommitOutcome {
            fate: Fate::Accepted { seq },
            rows,
        })
    }

    fn text_cell_as_of(
        &self,
        key: &RowKey,
        seq: u64,
        column: &str,
    ) -> Result<Option<String>, SyncError> {
        let history = self.history(key)?;
        let mut value = None;
        for image in history {
            if image.seq > seq {
                break;
            }
            if let Some(Value::Text(text)) = image.cells.get(column) {
                value = Some(text.clone());
            }
        }
        Ok(value)
    }

    fn check_base_seqs(&self, unit: &CommitUnit) -> Result<bool, SyncError> {
        for patch in &unit.patches {
            if let Some(base) = patch.base_seq {
                let current = self.row(&patch.key)?.map(|image| image.seq).unwrap_or(0);
                if current > base {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn check_read_proofs(&self, unit: &CommitUnit) -> Result<bool, SyncError> {
        for proof in &unit.read_proofs {
            match proof {
                ReadProof::Row { key, observed_seq } => {
                    let current = self.row(key)?.map(|image| image.seq).unwrap_or(0);
                    if current != observed_seq.unwrap_or(0) {
                        return Ok(false);
                    }
                }
                ReadProof::Predicate {
                    table,
                    filters,
                    through_seq,
                } => {
                    for image in self.rows_since(*through_seq)? {
                        if image.key.table != *table {
                            continue;
                        }
                        let history = self.history(&image.key)?;
                        let mut prev: Option<RowImage> = None;
                        for entry in history {
                            if entry.seq <= *through_seq {
                                prev = Some(entry);
                            } else {
                                let prev_match = prev.as_ref().is_some_and(|p| {
                                    predicate_matches(
                                        table,
                                        filters,
                                        &image.key,
                                        &p.cells,
                                        p.deleted,
                                    )
                                });
                                let entry_match = predicate_matches(
                                    table,
                                    filters,
                                    &image.key,
                                    &entry.cells,
                                    entry.deleted,
                                );
                                if prev_match || entry_match {
                                    return Ok(false);
                                }
                                prev = Some(entry);
                            }
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /// Normalizes counter deltas and text/set merge columns into settled
    /// absolute cells before applying the mixed set. Any invalid write rejects
    /// the whole commit atomically without consuming seq.
    fn resolve_merges(
        &self,
        unit: &CommitUnit,
    ) -> Result<Result<Vec<RowPatch>, RejectionReason>, SyncError> {
        let mut normalized = Vec::with_capacity(unit.patches.len());
        for patch in &unit.patches {
            let existing = if patch.cells.keys().any(|col| {
                matches!(
                    self.merge_strategy(&patch.key.table, col),
                    MergeStrategy::TextMerge | MergeStrategy::SetUnion
                )
            }) {
                self.get_image(&prefixed_row_key(CONTENT_PREFIX, &patch.key))?
            } else {
                None
            };
            for column in patch.cells.keys() {
                if self.merge_strategy(&patch.key.table, column) == MergeStrategy::Counter {
                    return Ok(Err(RejectionReason::MalformedCommit(format!(
                        "counter column '{}.{}' must be written as a delta",
                        patch.key.table, column
                    ))));
                }
            }
            let mut next = patch.clone();
            for (column, value) in &patch.cells {
                let strategy = self.merge_strategy(&patch.key.table, column);
                if !matches!(strategy, MergeStrategy::TextMerge | MergeStrategy::SetUnion) {
                    continue;
                }
                let Value::Text(incoming) = value else {
                    return Ok(Err(RejectionReason::MalformedCommit(format!(
                        "merge column '{}.{}' requires a text value",
                        patch.key.table, column
                    ))));
                };
                let current = match existing.as_ref().and_then(|image| image.cells.get(column)) {
                    Some(Value::Text(text)) => text.as_str(),
                    Some(_) => {
                        return Ok(Err(RejectionReason::MalformedCommit(format!(
                            "merge column '{}.{}' holds a non-text value",
                            patch.key.table, column
                        ))))
                    }
                    None => "",
                };
                let merged = match strategy {
                    MergeStrategy::TextMerge => {
                        if let Some(base_seq) = patch.base_seq {
                            let historical_base = self
                                .text_cell_as_of(&patch.key, base_seq, column)?
                                .unwrap_or_default();
                            merge_text_three_way(&historical_base, current, incoming)
                        } else {
                            merge_text_lines(current, incoming)
                        }
                    }
                    MergeStrategy::SetUnion => union_text_lines(current, incoming),
                    _ => unreachable!(),
                };
                next.cells
                    .insert(column.clone(), Value::Text(merged));
            }
            if !patch.counter_deltas.is_empty() {
                let content = self.get_image(&prefixed_row_key(CONTENT_PREFIX, &patch.key))?;
                for (column, delta) in &patch.counter_deltas {
                    if self.merge_strategy(&patch.key.table, column) != MergeStrategy::Counter {
                        return Ok(Err(RejectionReason::MalformedCommit(format!(
                            "column '{}.{}' is not declared as a counter",
                            patch.key.table, column
                        ))));
                    }
                    let base = match content.as_ref().and_then(|image| image.cells.get(column)) {
                        Some(axion_schema::Value::Int(value)) => *value,
                        Some(_) => {
                            return Ok(Err(RejectionReason::MalformedCommit(format!(
                                "counter column '{}.{}' holds a non-integer value",
                                patch.key.table, column
                            ))))
                        }
                        None => 0,
                    };
                    let Some(sum) = base.checked_add(*delta) else {
                        return Ok(Err(RejectionReason::MalformedCommit(format!(
                            "counter overflow on '{}.{}': {base} + {delta}",
                            patch.key.table, column
                        ))));
                    };
                    next.cells.insert(column.clone(), axion_schema::Value::Int(sum));
                }
                next.counter_deltas.clear();
            }
            normalized.push(next);
        }
        Ok(Ok(normalized))
    }

    /// Handles any client-originated protocol message and returns messages to send back.
    pub fn handle_message(&mut self, msg: SyncMessage) -> Result<Vec<SyncMessage>, SyncError> {
        match msg {
            SyncMessage::Commit(unit) => {
                let tx_id = unit.tx_id;
                let outcome = self.commit(unit)?;
                let mut out = Vec::new();
                if !outcome.rows.is_empty() {
                    out.push(SyncMessage::Rows {
                        rows: outcome.rows,
                        through: None,
                    });
                }
                out.push(SyncMessage::Fate {
                    tx_id,
                    fate: outcome.fate,
                });
                Ok(out)
            }
            SyncMessage::Read { since } => {
                let rows = self.rows_since(since.unwrap_or(0))?;
                let through = self.seq;
                Ok(vec![
                    SyncMessage::Rows {
                        rows,
                        through: Some(through),
                    },
                    SyncMessage::Settled { through },
                ])
            }
            SyncMessage::SetDesired { group_id, queries } => {
                self.set_desired(&group_id, queries)?;
                Ok(Vec::new())
            }
            SyncMessage::Subscribe {
                group_id,
                query,
                since,
            } => self.subscribe(&group_id, query, since),
            SyncMessage::GetPolicies => Ok(vec![SyncMessage::Policies {
                version: self.policy_version,
                policies: self.policies(),
            }]),
            SyncMessage::Fate { .. }
            | SyncMessage::Rows { .. }
            | SyncMessage::Settled { .. }
            | SyncMessage::QueryRows { .. }
            | SyncMessage::AccessLost { .. }
            | SyncMessage::Policies { .. } => Err(SyncError::UnexpectedMessage(
                "authority received an authority-to-client message",
            )),
        }
    }

    /// Replaces the complete desired query set for a client group.
    pub fn desired_queries(&self, group_id: &NodeId) -> Result<Vec<QuerySpec>, SyncError> {
        let prefix = group_prefix(CVR_DESIRED_PREFIX, group_id);
        let (start, end) = prefix_bounds(&prefix);
        let mut specs = Vec::new();
        for (_key, value) in self.store.scan(&start, &end)? {
            specs.push(decode_stored_query(&value)?);
        }
        specs.sort_by_key(|spec| spec.key());
        Ok(specs)
    }

    pub fn query_cursor(&self, group_id: &NodeId, key: &QueryKey) -> Result<Option<u64>, SyncError> {
        let store_key = query_state_prefix(CVR_CURSOR_PREFIX, group_id, key);
        match self.store.get(&store_key)? {
            Some(bytes) => Ok(Some(parse_u64(&bytes).ok_or_else(|| {
                SyncError::Codec("corrupt query cursor in CVR".to_string())
            })?)),
            None => Ok(None),
        }
    }

    pub fn query_members(&self, group_id: &NodeId, key: &QueryKey) -> Result<Vec<RowKey>, SyncError> {
        let prefix = query_state_prefix(CVR_MEMBER_PREFIX, group_id, key);
        let (start, end) = prefix_bounds(&prefix);
        let mut rows = Vec::new();
        for (store_key, _value) in self.store.scan(&start, &end)? {
            let suffix = store_key
                .get(prefix.len()..)
                .ok_or_else(|| SyncError::Codec("malformed CVR member key".to_string()))?;
            let row_key = parse_row_key_suffix(suffix)
                .ok_or_else(|| SyncError::Codec("malformed CVR member row key".to_string()))?;
            rows.push(row_key);
        }
        rows.sort();
        Ok(rows)
    }

    pub fn query_coverage(&self, group_id: &NodeId) -> Result<QueryCoverage, SyncError> {
        let desired = self
            .desired_queries(group_id)?
            .into_iter()
            .map(|spec| spec.key())
            .collect();
        let prefix = group_prefix(CVR_CURSOR_PREFIX, group_id);
        let (start, end) = prefix_bounds(&prefix);
        let mut got = Vec::new();
        for (store_key, _value) in self.store.scan(&start, &end)? {
            let suffix = store_key
                .get(prefix.len()..)
                .ok_or_else(|| SyncError::Codec("malformed cursor key".to_string()))?;
            got.push(QueryKey::from_bytes(suffix)?);
        }
        Ok(build_coverage(desired, got))
    }

    pub fn is_query_got(&self, group_id: &NodeId, key: &QueryKey) -> Result<bool, SyncError> {
        Ok(self.query_cursor(group_id, key)?.is_some())
    }

    fn set_desired(&mut self, group_id: &NodeId, queries: Vec<QuerySpec>) -> Result<(), SyncError> {
        let mut next = BTreeMap::new();
        for spec in queries {
            spec.validate()?;
            let key = spec.key();
            if let Some(existing) = next.get(&key) {
                if existing != &spec {
                    return Err(SyncError::InvalidQuery(
                        "conflicting query specs share one query key".to_string(),
                    ));
                }
            } else {
                next.insert(key, spec);
            }
        }

        let prefix = group_prefix(CVR_DESIRED_PREFIX, group_id);
        let (start, end) = prefix_bounds(&prefix);
        let mut existing: BTreeMap<QueryKey, Vec<u8>> = BTreeMap::new();
        for (store_key, _value) in self.store.scan(&start, &end)? {
            let suffix = store_key
                .get(prefix.len()..)
                .ok_or_else(|| SyncError::Codec("malformed desired query key".to_string()))?;
            existing.insert(QueryKey::from_bytes(suffix)?, store_key);
        }

        let mut batch = WriteBatch::new();
        let mut changed = false;
        let mut removed_members = Vec::new();
        for (old_key, store_key) in &existing {
            if !next.contains_key(old_key) {
                batch.delete(store_key.clone());
                batch.delete(query_state_prefix(CVR_CURSOR_PREFIX, group_id, old_key));
                let member_prefix = query_state_prefix(CVR_MEMBER_PREFIX, group_id, old_key);
                let (m_start, m_end) = prefix_bounds(&member_prefix);
                for (member_key, _value) in self.store.scan(&m_start, &m_end)? {
                    removed_members.push(member_key);
                }
                changed = true;
            }
        }
        for member_key in removed_members {
            batch.delete(member_key);
        }
        for key in next.keys() {
            let store_key = query_state_prefix(CVR_DESIRED_PREFIX, group_id, key);
            if !existing.contains_key(key) {
                batch.put(store_key, encode_stored_query(&next[key]));
                changed = true;
            }
        }
        if changed {
            self.store.apply_batch(&batch)?;
            self.store.flush()?;
        }
        Ok(())
    }

    fn subscribe(
        &mut self,
        group_id: &NodeId,
        query: QuerySpec,
        since: Option<u64>,
    ) -> Result<Vec<SyncMessage>, SyncError> {
        query.validate()?;
        let key = query.key();
        let stored_cursor = self.query_cursor(group_id, &key)?;
        let prev_members = self.query_members(group_id, &key)?;
        let prev_set: BTreeSet<RowKey> = prev_members.iter().cloned().collect();

        let reset = match (since, stored_cursor) {
            (None, _) => true,
            (Some(since), Some(cursor)) => since != cursor,
            (Some(_), None) => true,
        };

        let current: BTreeMap<RowKey, RowImage> = if self.views.contains_key(&(*group_id, key)) {
            let mut map = BTreeMap::new();
            for row_key in self.maintained_view_keys(group_id, &key)? {
                if let Some(image) = self.row(&row_key)? {
                    map.insert(row_key, image);
                }
            }
            map
        } else {
            let all_rows = self.rows_since(0)?;
            query.expanded_rows(&all_rows)
        };

        let mut rows = Vec::new();
        let mut removed = Vec::new();
        if reset {
            rows.extend(current.values().cloned());
        } else {
            let cursor = stored_cursor.unwrap_or(0);
            for image in current.values() {
                if !prev_set.contains(&image.key) || image.seq > cursor {
                    rows.push(image.clone());
                }
            }
            for old in &prev_members {
                if !current.contains_key(old) {
                    removed.push(old.clone());
                }
            }
        }

        let through = self.seq;
        let mut batch = WriteBatch::new();
        batch.put(
            query_state_prefix(CVR_CURSOR_PREFIX, group_id, &key),
            through.to_le_bytes(),
        );
        for old in &prev_members {
            if !current.contains_key(old) {
                batch.delete(member_key(group_id, &key, old));
            }
        }
        for row_key in current.keys() {
            if !prev_set.contains(row_key) {
                batch.put(member_key(group_id, &key, row_key), Vec::new());
            }
        }
        self.store.apply_batch(&batch)?;
        self.store.flush()?;

        let mut out = vec![SyncMessage::QueryRows {
            group_id: *group_id,
            query: key,
            rows,
            through,
            reset,
        }];
        if !removed.is_empty() {
            out.push(SyncMessage::AccessLost {
                group_id: *group_id,
                query: key,
                rows: removed,
                through,
            });
        }
        Ok(out)
    }

    fn groups_with_prefix(&self, prefix: &[u8]) -> Result<BTreeSet<NodeId>, SyncError> {
        let (start, end) = prefix_bounds(prefix);
        let mut groups = BTreeSet::new();
        for (store_key, _value) in self.store.scan(&start, &end)? {
            let suffix = store_key
                .get(prefix.len()..)
                .ok_or_else(|| SyncError::Codec("malformed group-prefixed key".to_string()))?;
            if suffix.len() < 16 {
                return Err(SyncError::Codec(
                    "group-prefixed key missing group id".to_string(),
                ));
            }
            groups.insert(NodeId(suffix[..16].try_into().unwrap()));
        }
        Ok(groups)
    }

    /// Client groups with persisted CVR desired/cursor/member state.
    pub fn active_groups(&self) -> Result<Vec<NodeId>, SyncError> {
        let mut groups = BTreeSet::new();
        groups.extend(self.groups_with_prefix(CVR_DESIRED_PREFIX)?);
        groups.extend(self.groups_with_prefix(CVR_CURSOR_PREFIX)?);
        groups.extend(self.groups_with_prefix(CVR_MEMBER_PREFIX)?);
        Ok(groups.into_iter().collect())
    }

    /// Deletes all durable CVR state for one client group.
    pub fn gc_group(&mut self, group_id: &NodeId) -> Result<GroupGcReport, SyncError> {
        let mut batch = WriteBatch::new();
        let mut removed_queries = 0usize;
        let mut removed_members = 0usize;
        for (prefix, kind) in [
            (CVR_DESIRED_PREFIX, 0u8),
            (CVR_CURSOR_PREFIX, 1u8),
            (CVR_MEMBER_PREFIX, 2u8),
        ] {
            let group_prefix = group_prefix(prefix, group_id);
            let (start, end) = prefix_bounds(&group_prefix);
            for (key, _value) in self.store.scan(&start, &end)? {
                batch.delete(key);
                match kind {
                    0 | 1 => removed_queries += 1,
                    _ => removed_members += 1,
                }
            }
        }
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        Ok(GroupGcReport {
            group_id: *group_id,
            removed_queries,
            removed_members,
        })
    }

    /// Garbage-collects every active client group not present in `keep`.
    pub fn gc_inactive_groups(
        &mut self,
        keep: &[NodeId],
    ) -> Result<Vec<GroupGcReport>, SyncError> {
        let keep: BTreeSet<NodeId> = keep.iter().copied().collect();
        let groups = self.active_groups()?;
        let mut reports = Vec::new();
        for group in groups {
            if !keep.contains(&group) {
                reports.push(self.gc_group(&group)?);
            }
        }
        Ok(reports)
    }

    /// Creates or replaces a durably maintained materialized view for a query.
    /// Membership is stored under the group/query key and updated atomically
    /// with every subsequent commit.
    pub fn create_maintained_view(
        &mut self,
        group_id: &NodeId,
        spec: QuerySpec,
    ) -> Result<MaintainedViewInfo, SyncError> {
        spec.validate()?;
        let key = spec.key();
        let all_rows = self.rows_since(0)?;
        let current = spec.expanded_rows(&all_rows);
        let mut batch = WriteBatch::new();
        let row_prefix = view_rows_prefix(group_id, &key);
        let (r_start, r_end) = prefix_bounds(&row_prefix);
        for (old_key, _value) in self.store.scan(&r_start, &r_end)? {
            batch.delete(old_key);
        }
        for row_key in current.keys() {
            batch.put(view_row_storage_key(group_id, &key, row_key), Vec::new());
        }
        batch.put(
            view_spec_storage_key(group_id, &key),
            encode_stored_query(&spec),
        );
        let agg_key = view_aggregate_storage_key(group_id, &key);
        if spec.shape.aggregate.is_some() {
            let rows: Vec<RowImage> = current.values().cloned().collect();
            let agg_value = spec.aggregate_images(&rows)?.unwrap_or(Value::Null);
            batch.put(
                agg_key,
                encode_stored_image(&aggregate_image(0, agg_value)),
            );
        } else {
            batch.delete(agg_key);
        }
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.views.insert((*group_id, key), spec);
        Ok(MaintainedViewInfo {
            group_id: *group_id,
            query: key,
            row_count: current.len(),
        })
    }

    pub fn drop_maintained_view(
        &mut self,
        group_id: &NodeId,
        key: &QueryKey,
    ) -> Result<bool, SyncError> {
        if !self.views.contains_key(&(*group_id, *key)) {
            return Ok(false);
        }
        let mut batch = WriteBatch::new();
        batch.delete(view_spec_storage_key(group_id, key));
        batch.delete(view_aggregate_storage_key(group_id, key));
        let row_prefix = view_rows_prefix(group_id, key);
        let (r_start, r_end) = prefix_bounds(&row_prefix);
        for (old_key, _value) in self.store.scan(&r_start, &r_end)? {
            batch.delete(old_key);
        }
        self.store.apply_batch(&batch)?;
        self.store.flush()?;
        self.views.remove(&(*group_id, *key));
        Ok(true)
    }

    pub fn maintained_views(&self) -> Result<Vec<MaintainedViewInfo>, SyncError> {
        let mut out = Vec::with_capacity(self.views.len());
        for ((group_id, key), _spec) in &self.views {
            let row_count = self.maintained_view_keys(group_id, key)?.len();
            out.push(MaintainedViewInfo {
                group_id: *group_id,
                query: *key,
                row_count,
            });
        }
        Ok(out)
    }

    pub fn maintained_view_keys(
        &self,
        group_id: &NodeId,
        key: &QueryKey,
    ) -> Result<Vec<RowKey>, SyncError> {
        let prefix = view_rows_prefix(group_id, key);
        let (start, end) = prefix_bounds(&prefix);
        let mut rows = Vec::new();
        for (store_key, _value) in self.store.scan(&start, &end)? {
            let suffix = store_key
                .get(prefix.len()..)
                .ok_or_else(|| SyncError::Codec("malformed view row key".to_string()))?;
            let row_key = parse_row_key_suffix(suffix)
                .ok_or_else(|| SyncError::Codec("malformed view row key suffix".to_string()))?;
            rows.push(row_key);
        }
        rows.sort();
        Ok(rows)
    }

    pub fn maintained_view_rows(
        &self,
        group_id: &NodeId,
        key: &QueryKey,
    ) -> Result<Vec<RowImage>, SyncError> {
        let mut rows = Vec::new();
        for row_key in self.maintained_view_keys(group_id, key)? {
            if let Some(image) = self.row(&row_key)? {
                rows.push(image);
            }
        }
        Ok(rows)
    }

    /// Materialized aggregate value maintained atomically for a view, if the
    /// view's shape declares an aggregate.
    pub fn maintained_view_aggregate(
        &self,
        group_id: &NodeId,
        key: &QueryKey,
    ) -> Result<Option<Value>, SyncError> {
        let Some(spec) = self.views.get(&(*group_id, *key)) else {
            return Ok(None);
        };
        if spec.shape.aggregate.is_none() {
            return Ok(None);
        }
        let Some(bytes) = self.store.get(&view_aggregate_storage_key(group_id, key))? else {
            return Ok(None);
        };
        let image = decode_stored_image(&bytes)?;
        Ok(image.cells.get("v").cloned())
    }

    fn preview_row_after_patch(
        &self,
        patch: &RowPatch,
        seq: u64,
        unit: &CommitUnit,
    ) -> Result<RowImage, SyncError> {
        let existing = self.row(&patch.key)?;
        let mut cells = existing
            .as_ref()
            .map(|image| image.cells.clone())
            .unwrap_or_default();
        let mut deleted = existing.as_ref().is_some_and(|image| image.deleted);
        for (column, value) in &patch.cells {
            cells.insert(column.clone(), value.clone());
        }
        if let Some(new_deleted) = patch.deleted {
            deleted = new_deleted;
        }
        Ok(RowImage {
            key: patch.key.clone(),
            seq,
            tx_id: unit.tx_id,
            schema_version: unit.schema_version,
            cells,
            deleted,
        })
    }

    fn update_maintained_views(
        &self,
        batch: &mut WriteBatch,
        patches: &[RowPatch],
        unit: &CommitUnit,
    ) -> Result<(), SyncError> {
        if self.views.is_empty() {
            return Ok(());
        }
        let mut previews: BTreeMap<RowKey, RowImage> = BTreeMap::new();
        for patch in patches {
            previews.insert(
                patch.key.clone(),
                self.preview_row_after_patch(patch, 0, unit)?,
            );
        }
        for ((group_id, key), spec) in &self.views {
            if spec.shape.includes.is_empty() {
                for (row_key, new_image) in &previews {
                    let old = self.row(row_key)?;
                    let old_matches = old.as_ref().is_some_and(|image| {
                        spec.matches_row(&image.key, &image.cells, image.deleted)
                    });
                    let new_matches = spec.matches_row(
                        &new_image.key,
                        &new_image.cells,
                        new_image.deleted,
                    );
                    if old_matches != new_matches {
                        let view_key = view_row_storage_key(group_id, key, row_key);
                        if new_matches {
                            batch.put(view_key, Vec::new());
                        } else {
                            batch.delete(view_key);
                        }
                    }
                }
            } else {
                let touches = patches.iter().any(|patch| {
                    patch.key.table == spec.shape.table
                        || spec
                            .shape
                            .includes
                            .iter()
                            .any(|include| include.table == patch.key.table)
                });
                if !touches {
                    continue;
                }
                let mut all: BTreeMap<RowKey, RowImage> = self
                    .rows_since(0)?
                    .into_iter()
                    .map(|image| (image.key.clone(), image))
                    .collect();
                for (row_key, image) in &previews {
                    all.insert(row_key.clone(), image.clone());
                }
                let all_rows: Vec<RowImage> = all.into_values().collect();
                let new_set = spec.expanded_rows(&all_rows);
                let old_set: BTreeSet<RowKey> =
                    self.maintained_view_keys(group_id, key)?.into_iter().collect();
                for old in &old_set {
                    if !new_set.contains_key(old) {
                        batch.delete(view_row_storage_key(group_id, key, old));
                    }
                }
                for row_key in new_set.keys() {
                    if !old_set.contains(row_key) {
                        batch.put(
                            view_row_storage_key(group_id, key, row_key),
                            Vec::new(),
                        );
                    }
                }
            }
            if spec.shape.aggregate.is_some() {
                let mut all: BTreeMap<RowKey, RowImage> = self
                    .rows_since(0)?
                    .into_iter()
                    .map(|image| (image.key.clone(), image))
                    .collect();
                for (row_key, image) in &previews {
                    all.insert(row_key.clone(), image.clone());
                }
                let rows: Vec<RowImage> = all.into_values().collect();
                let agg_value = spec.aggregate_images(&rows)?.unwrap_or(Value::Null);
                batch.put(
                    view_aggregate_storage_key(group_id, key),
                    encode_stored_image(&aggregate_image(0, agg_value)),
                );
            }
        }
        Ok(())
    }

    pub fn row(&self, key: &RowKey) -> Result<Option<RowImage>, SyncError> {
        self.get_image(&prefixed_row_key(CURRENT_PREFIX, key))
    }

    /// Current row images whose latest authoritative change is after `since`.
    pub fn rows_since(&self, since: u64) -> Result<Vec<RowImage>, SyncError> {
        let (start, end) = prefix_bounds(CURRENT_PREFIX);
        let mut rows = Vec::new();
        for (_k, v) in self.store.scan(&start, &end)? {
            let image = decode_stored_image(&v)?;
            if image.seq > since {
                rows.push(image);
            }
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(rows)
    }

    pub fn all_rows(&self) -> Result<Vec<RowImage>, SyncError> {
        self.rows_since(0)
    }

    /// Immutable accepted post-image history for a row, oldest first.
    pub fn history(&self, key: &RowKey) -> Result<Vec<RowImage>, SyncError> {
        let mut prefix = HISTORY_PREFIX.to_vec();
        prefix.extend_from_slice(&row_key_suffix(key));
        let (start, end) = prefix_bounds(&prefix);
        let mut out = Vec::new();
        for (_k, v) in self.store.scan(&start, &end)? {
            out.push(decode_stored_image(&v)?);
        }
        Ok(out)
    }

    /// Time-travel read of a row as it existed at `seq` (latest history <= seq).
    pub fn row_as_of(&self, key: &RowKey, seq: u64) -> Result<Option<RowImage>, SyncError> {
        let history = self.history(key)?;
        let mut result = None;
        for image in history {
            if image.seq <= seq {
                result = Some(image);
            } else {
                break;
            }
        }
        Ok(result)
    }

    /// Read-only branch view: every row's state as of `seq`.
    pub fn branch_view(&self, seq: u64) -> Result<BranchView, SyncError> {
        let mut rows = Vec::new();
        for image in self.rows_since(0)? {
            if let Some(row) = self.row_as_of(&image.key, seq)? {
                rows.push(row);
            }
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(BranchView {
            through_seq: seq,
            rows,
        })
    }

    fn apply_patch(
        &mut self,
        batch: &mut WriteBatch,
        seq: u64,
        unit: &CommitUnit,
        patch: &RowPatch,
    ) -> Result<(), SyncError> {
        let content_key = prefixed_row_key(CONTENT_PREFIX, &patch.key);
        let deletion_key = prefixed_row_key(DELETION_PREFIX, &patch.key);
        let current_key = prefixed_row_key(CURRENT_PREFIX, &patch.key);

        let existing_content = self.get_image(&content_key)?;
        let existing_deletion = self.get_image(&deletion_key)?;

        let mut cells: BTreeMap<String, Value> = existing_content
            .as_ref()
            .map(|image| image.cells.clone())
            .unwrap_or_default();
        let mut deleted = existing_deletion
            .as_ref()
            .map(|image| image.deleted)
            .unwrap_or(false);

        if !patch.cells.is_empty() {
            for (column, value) in &patch.cells {
                cells.insert(column.clone(), value.clone());
            }
            let content = RowImage {
                key: patch.key.clone(),
                seq,
                tx_id: unit.tx_id,
                schema_version: unit.schema_version,
                cells: cells.clone(),
                deleted: false,
            };
            batch.put(content_key, encode_stored_image(&content));
        }

        if let Some(new_deleted) = patch.deleted {
            deleted = new_deleted;
            let deletion = RowImage {
                key: patch.key.clone(),
                seq,
                tx_id: unit.tx_id,
                schema_version: unit.schema_version,
                cells: BTreeMap::new(),
                deleted,
            };
            batch.put(deletion_key, encode_stored_image(&deletion));
        }

        let current = RowImage {
            key: patch.key.clone(),
            seq,
            tx_id: unit.tx_id,
            schema_version: unit.schema_version,
            cells,
            deleted,
        };
        batch.put(current_key, encode_stored_image(&current));

        let mut history_key = HISTORY_PREFIX.to_vec();
        history_key.extend_from_slice(&row_key_suffix(&patch.key));
        history_key.extend_from_slice(&seq.to_be_bytes());
        batch.put(history_key, encode_stored_image(&current));
        Ok(())
    }

    fn rows_for_patches(&self, patches: &[RowPatch]) -> Result<Vec<RowImage>, SyncError> {
        let mut rows = Vec::with_capacity(patches.len());
        for patch in patches {
            if let Some(image) = self.row(&patch.key)? {
                rows.push(image);
            }
        }
        Ok(rows)
    }

    fn get_image(&self, key: &[u8]) -> Result<Option<RowImage>, SyncError> {
        match self.store.get(key)? {
            Some(bytes) => Ok(Some(decode_stored_image(&bytes)?)),
            None => Ok(None),
        }
    }
}

fn predicate_matches(
    table: &str,
    filters: &BTreeMap<String, Value>,
    key: &RowKey,
    cells: &BTreeMap<String, Value>,
    deleted: bool,
) -> bool {
    key.table == table
        && !deleted
        && filters
            .iter()
            .all(|(column, value)| cells.get(column) == Some(value))
}

fn prefixed_tx_key(prefix: &[u8], tx: &crate::model::TxId) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 24);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&tx_id_key_bytes(tx));
    out
}

fn group_prefix(prefix: &[u8], group_id: &NodeId) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 16);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&group_id.0);
    out
}

fn query_state_prefix(prefix: &[u8], group_id: &NodeId, key: &QueryKey) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 16 + 32);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&group_id.0);
    out.extend_from_slice(&key.to_bytes());
    out
}

fn member_key(group_id: &NodeId, key: &QueryKey, row_key: &RowKey) -> Vec<u8> {
    let mut out = query_state_prefix(CVR_MEMBER_PREFIX, group_id, key);
    out.extend_from_slice(&row_key_suffix(row_key));
    out
}

fn text_lines(text: &str) -> Vec<&str> {
    if text.is_empty() {
        Vec::new()
    } else {
        text.split('\n').collect()
    }
}

fn merge_text_lines(base: &str, incoming: &str) -> String {
    let mut lines: Vec<&str> = text_lines(base).to_vec();
    for line in text_lines(incoming) {
        if !lines.contains(&line) {
            lines.push(line);
        }
    }
    lines.join("\n")
}

#[derive(Debug, Clone)]
struct LineHunk<'a> {
    start: usize,
    end: usize,
    replacement: Vec<&'a str>,
}

fn line_diff<'a>(base: &[&'a str], other: &[&'a str]) -> Vec<LineHunk<'a>> {
    let n = base.len();
    let m = other.len();
    let cols = m + 1;
    let mut lcs = vec![0u32; (n + 1) * cols];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            lcs[i * cols + j] = if base[i] == other[j] {
                lcs[(i + 1) * cols + j + 1] + 1
            } else {
                lcs[(i + 1) * cols + j].max(lcs[i * cols + j + 1])
            };
        }
    }
    let mut hunks = Vec::new();
    let mut i = 0usize;
    let mut j = 0usize;
    let mut base_start = 0usize;
    let mut other_start = 0usize;
    while i < n && j < m {
        if base[i] == other[j] {
            if base_start < i || other_start < j {
                hunks.push(LineHunk {
                    start: base_start,
                    end: i,
                    replacement: other[other_start..j].to_vec(),
                });
            }
            i += 1;
            j += 1;
            base_start = i;
            other_start = j;
        } else if lcs[(i + 1) * cols + j] >= lcs[i * cols + j + 1] {
            i += 1;
        } else {
            j += 1;
        }
    }
    if base_start < n || other_start < m {
        hunks.push(LineHunk {
            start: base_start,
            end: n,
            replacement: other[other_start..m].to_vec(),
        });
    }
    hunks
}

/// Deterministic line-oriented three-way merge heuristic. Disjoint edits from
/// both sides are preserved; conflicting replacements keep current lines first
/// then append unseen incoming lines.
fn merge_text_three_way(base: &str, current: &str, incoming: &str) -> String {
    if current == incoming {
        return current.to_string();
    }
    if current == base {
        return incoming.to_string();
    }
    if incoming == base {
        return current.to_string();
    }
    let base_lines = text_lines(base);
    let current_lines = text_lines(current);
    let incoming_lines = text_lines(incoming);
    if base_lines.len().saturating_mul(current_lines.len()) > 100_000
        || base_lines.len().saturating_mul(incoming_lines.len()) > 100_000
    {
        return merge_text_lines(current, incoming);
    }
    let current_hunks = line_diff(&base_lines, &current_lines);
    let incoming_hunks = line_diff(&base_lines, &incoming_lines);
    let mut all: Vec<(usize, usize, bool, Vec<&str>)> = Vec::new();
    for hunk in current_hunks {
        all.push((hunk.start, hunk.end, false, hunk.replacement));
    }
    for hunk in incoming_hunks {
        all.push((hunk.start, hunk.end, true, hunk.replacement));
    }
    all.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let mut out: Vec<&str> = Vec::new();
    let mut pos = 0usize;
    let mut i = 0usize;
    while i < all.len() {
        let start = all[i].0;
        if start > pos {
            out.extend_from_slice(&base_lines[pos..start]);
            pos = start;
        }
        let mut end = all[i].1;
        let mut j = i + 1;
        while j < all.len() && (all[j].0 < end || all[j].0 == start) {
            end = end.max(all[j].1);
            j += 1;
        }
        let mut current_repl: Option<Vec<&str>> = None;
        let mut incoming_repl: Option<Vec<&str>> = None;
        for (_, _, is_incoming, repl) in &all[i..j] {
            if *is_incoming {
                incoming_repl = Some(repl.clone());
            } else {
                current_repl = Some(repl.clone());
            }
        }
        match (current_repl, incoming_repl) {
            (Some(c), Some(inc)) => {
                if c == inc {
                    out.extend(c);
                } else {
                    let mut merged = c;
                    for line in inc {
                        if !merged.contains(&line) {
                            merged.push(line);
                        }
                    }
                    out.extend(merged);
                }
            }
            (Some(c), None) => out.extend(c),
            (None, Some(inc)) => out.extend(inc),
            (None, None) => {}
        }
        pos = pos.max(end);
        i = j;
    }
    if pos < base_lines.len() {
        out.extend_from_slice(&base_lines[pos..]);
    }
    out.join("\n")
}

fn union_text_lines(base: &str, incoming: &str) -> String {
    let mut lines: Vec<&str> = text_lines(base)
        .into_iter()
        .chain(text_lines(incoming))
        .collect();
    lines.sort_unstable();
    lines.dedup();
    lines.join("\n")
}

fn view_aggregate_storage_key(group_id: &NodeId, key: &QueryKey) -> Vec<u8> {
    let mut out = group_prefix(VIEW_AGG_PREFIX, group_id);
    out.extend_from_slice(&key.to_bytes());
    out
}

fn aggregate_image(seq: u64, value: Value) -> RowImage {
    let mut cells = BTreeMap::new();
    cells.insert("v".to_string(), value);
    RowImage {
        key: RowKey::new("__agg", Vec::new()),
        seq,
        tx_id: crate::model::TxId::default(),
        schema_version: SchemaVersion(0),
        cells,
        deleted: false,
    }
}

fn view_spec_storage_key(group_id: &NodeId, key: &QueryKey) -> Vec<u8> {
    let mut out = group_prefix(VIEW_SPEC_PREFIX, group_id);
    out.extend_from_slice(&key.to_bytes());
    out
}

fn view_rows_prefix(group_id: &NodeId, key: &QueryKey) -> Vec<u8> {
    let mut out = group_prefix(VIEW_ROW_PREFIX, group_id);
    out.extend_from_slice(&key.to_bytes());
    out
}

fn view_row_storage_key(group_id: &NodeId, key: &QueryKey, row: &RowKey) -> Vec<u8> {
    let mut out = view_rows_prefix(group_id, key);
    out.extend_from_slice(&row_key_suffix(row));
    out
}

fn policy_storage_key(table: &str) -> Vec<u8> {
    let mut out = POLICY_PREFIX.to_vec();
    out.extend_from_slice(table.as_bytes());
    out
}

fn schema_storage_key(version: SchemaVersion) -> Vec<u8> {
    let mut out = SCHEMA_PREFIX.to_vec();
    out.extend_from_slice(&version.0.to_le_bytes());
    out
}

fn lens_storage_key(from: SchemaVersion, to: SchemaVersion) -> Vec<u8> {
    let mut out = LENS_PREFIX.to_vec();
    out.extend_from_slice(&from.0.to_le_bytes());
    out.extend_from_slice(&to.0.to_le_bytes());
    out
}

fn merge_strategy_tag(strategy: MergeStrategy) -> u8 {
    match strategy {
        MergeStrategy::Lww => 0,
        MergeStrategy::Counter => 1,
        MergeStrategy::TextMerge => 2,
        MergeStrategy::SetUnion => 3,
    }
}

fn strategy_storage_key(table: &str, column: &str) -> Vec<u8> {
    prefixed_row_key(
        STRATEGY_PREFIX,
        &RowKey {
            table: table.to_string(),
            key: column.as_bytes().to_vec(),
        },
    )
}
