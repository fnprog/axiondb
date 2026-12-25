//! Deterministic snapshot retention plans and safe destructive GC for lakehouse tables.
//!
//! GC never deletes branch heads, tag targets, protected snapshots, refs, or `next_id`.
//! Deleted snapshots are recorded in a CRC-verified prune marker before any object removal so
//! lineage walks can distinguish intentional retention boundaries from corruption.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::LakehouseError;
use crate::wire::{append_crc, split_crc, Reader};
use crate::ObjectStore;
use crate::{manifest_key, Manifest};

const PRUNED_MAGIC: &[u8; 4] = b"AXGP";
const PRUNED_VERSION: u8 = 1;

/// Retention policy for lakehouse snapshots/refs.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RetentionPolicy {
    /// Keep this many newest manifests along retained lineages. `None` keeps all reachable
    /// history (only unreachable manifests and their unique objects can be pruned).
    pub keep_last_snapshots: Option<usize>,
    /// Retain full (policy-bounded) lineage of tag targets instead of only the tagged snapshot.
    pub retain_tag_history: bool,
    /// Retain full (policy-bounded) lineage of non-main branch heads instead of only the head.
    pub retain_branch_history: bool,
    /// Always-protected explicit snapshot ids (in addition to branch/tag heads).
    pub protect_snapshots: BTreeSet<u64>,
}

impl RetentionPolicy {
    /// Conservative policy: retain all history reachable from every ref.
    pub fn keep_all() -> Self {
        Self::default()
    }

    /// Keep the newest `keep_last` snapshots on `main` and every ref target (other refs are
    /// protected at their head/tag target only unless history flags are set).
    pub fn keep_last(keep_last: usize) -> Self {
        Self {
            keep_last_snapshots: Some(keep_last.max(1)),
            ..Self::default()
        }
    }

    pub fn with_tag_history(mut self) -> Self {
        self.retain_tag_history = true;
        self
    }

    pub fn with_branch_history(mut self) -> Self {
        self.retain_branch_history = true;
        self
    }

    pub fn protect_snapshot(mut self, id: u64) -> Self {
        self.protect_snapshots.insert(id);
        self
    }
}

/// Dry-run GC plan: exact objects that a destructive prune would remove.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RetentionPlan {
    pub table: String,
    pub protected_snapshots: BTreeSet<u64>,
    pub protected_refs: Vec<(String, u64)>,
    pub delete_snapshots: Vec<u64>,
    pub delete_segment_keys: Vec<String>,
    pub delete_index_keys: Vec<String>,
    pub bytes_reclaimed: u64,
}

impl RetentionPlan {
    pub fn is_empty(&self) -> bool {
        self.delete_snapshots.is_empty()
            && self.delete_segment_keys.is_empty()
            && self.delete_index_keys.is_empty()
    }
}

/// Result of applying a retention plan plus cumulative metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionReport {
    pub plan: RetentionPlan,
    pub applied: bool,
    pub deleted_snapshots: usize,
    pub deleted_segments: usize,
    pub deleted_indexes: usize,
    pub bytes_reclaimed: u64,
    pub metrics: RetentionMetrics,
}

/// Cumulative deterministic retention/GC counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RetentionMetrics {
    pub plans: u64,
    pub applies: u64,
    pub deleted_snapshots: u64,
    pub deleted_segments: u64,
    pub deleted_indexes: u64,
    pub bytes_reclaimed: u64,
}

fn pruned_key(table: &str) -> String {
    format!("tables/{table}/gc/pruned")
}

fn encode_pruned(ids: &BTreeSet<u64>) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(PRUNED_MAGIC);
    buf.push(PRUNED_VERSION);
    buf.extend_from_slice(&(ids.len() as u32).to_le_bytes());
    for &id in ids {
        buf.extend_from_slice(&id.to_le_bytes());
    }
    append_crc(&mut buf);
    buf
}

fn decode_pruned(bytes: &[u8]) -> Result<BTreeSet<u64>, LakehouseError> {
    let body = split_crc(bytes, "pruned marker")?;
    let mut reader = Reader::new(body);
    if reader.take(4)? != PRUNED_MAGIC {
        return Err(LakehouseError::Corrupt(
            "bad prune marker magic".to_string(),
        ));
    }
    let version = reader.u8()?;
    if version != PRUNED_VERSION {
        return Err(LakehouseError::Corrupt(format!(
            "unsupported prune marker version {version}"
        )));
    }
    let count = reader.u32()? as usize;
    if count > 1_000_000 {
        return Err(LakehouseError::Corrupt(
            "prune marker id count implausible".to_string(),
        ));
    }
    let mut ids = BTreeSet::new();
    let mut prev: Option<u64> = None;
    for _ in 0..count {
        let id = reader.u64()?;
        if prev.is_some_and(|p| id <= p) {
            return Err(LakehouseError::Corrupt(
                "prune marker ids are not strictly sorted".to_string(),
            ));
        }
        prev = Some(id);
        ids.insert(id);
    }
    reader.finish()?;
    Ok(ids)
}

/// Reads the prune marker for a table; missing marker means empty set.
pub(crate) fn load_pruned<S: ObjectStore>(
    store: &mut S,
    table: &str,
) -> Result<BTreeSet<u64>, LakehouseError> {
    match store.get(&pruned_key(table)) {
        Ok(bytes) => decode_pruned(&bytes),
        Err(crate::StoreError::NotFound) => Ok(BTreeSet::new()),
        Err(err) => Err(err.into()),
    }
}

fn parse_manifest_object_id(table: &str, key: &str) -> Result<u64, LakehouseError> {
    let prefix = format!("tables/{table}/manifests/");
    let name = key.strip_prefix(&prefix).ok_or_else(|| {
        LakehouseError::Corrupt(format!("manifest key {key} outside table {table}"))
    })?;
    let digits = name
        .strip_suffix(".mf")
        .ok_or_else(|| LakehouseError::Corrupt(format!("unexpected manifest key {key}")))?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(LakehouseError::Corrupt(format!(
            "invalid manifest id in key {key}"
        )));
    }
    digits
        .parse::<u64>()
        .map_err(|_| LakehouseError::Corrupt(format!("invalid manifest id in key {key}")))
}

fn validate_table_scoped_key(table: &str, key: &str, kind: &str) -> Result<(), LakehouseError> {
    let prefix = format!("tables/{table}/{kind}/");
    if !key.starts_with(&prefix) || key.len() <= prefix.len() {
        return Err(LakehouseError::Corrupt(format!(
            "manifest {kind} key {key:?} is outside table {table}"
        )));
    }
    if key.contains("..") || key.contains('\\') {
        return Err(LakehouseError::Corrupt(format!(
            "manifest {kind} key {key:?} contains invalid path components"
        )));
    }
    Ok(())
}

fn validate_manifest_refs(manifest: &Manifest) -> Result<(), LakehouseError> {
    for seg in &manifest.segments {
        validate_table_scoped_key(&manifest.table, &seg.key, "data")?;
    }
    for idx in &manifest.indexes {
        validate_table_scoped_key(&manifest.table, &idx.key, "indexes")?;
    }
    Ok(())
}

impl<S: ObjectStore> crate::Lakehouse<S> {
    /// Current cumulative retention/GC metrics.
    pub fn retention_metrics(&self) -> RetentionMetrics {
        self.retention_metrics
    }

    /// Dry-run retention plan. Never mutates the store. Fails closed on corrupted refs,
    /// manifests, prune markers, or out-of-scope object keys.
    pub fn plan_retention(
        &mut self,
        table: &str,
        policy: &RetentionPolicy,
    ) -> Result<RetentionPlan, LakehouseError> {
        crate::validate_name("table", table)?;
        let pruned = load_pruned(&mut self.store, table)?;

        let mut protected = BTreeSet::new();
        let mut protected_refs = Vec::new();
        let branches = self.list_branches(table)?;
        let tags = self.list_tags(table)?;
        if branches.is_empty() {
            return Err(LakehouseError::NotFound(format!(
                "table {table} has no main branch"
            )));
        }
        // Load every manifest object; fail closed on any corrupt manifest object.
        let metas = self.store.list(&format!("tables/{table}/manifests/"))?;
        let mut manifests: BTreeMap<u64, Manifest> = BTreeMap::new();
        for meta in metas {
            let id = parse_manifest_object_id(table, &meta.key)?;
            let bytes = self.store.get(&meta.key)?;
            let manifest = Manifest::decode(&bytes)?;
            if manifest.table != table {
                return Err(LakehouseError::Corrupt(format!(
                    "manifest {} belongs to table {}, expected {table}",
                    id, manifest.table
                )));
            }
            if manifest.id != id {
                return Err(LakehouseError::Corrupt(format!(
                    "manifest id {} does not match key id {id}",
                    manifest.id
                )));
            }
            validate_manifest_refs(&manifest)?;
            manifests.insert(id, manifest);
        }

        let keep_limit = policy.keep_last_snapshots.unwrap_or(usize::MAX).max(1);
        let keep_chain = |target: u64,
                          limit: usize,
                          protected: &mut BTreeSet<u64>|
         -> Result<(), LakehouseError> {
            let mut current = Some(target);
            let mut seen = BTreeSet::new();
            let mut kept = 0usize;
            while let Some(id) = current {
                if kept >= limit {
                    break;
                }
                if !seen.insert(id) {
                    return Err(LakehouseError::Corrupt(format!(
                        "manifest lineage cycle at id {id}"
                    )));
                }
                let manifest = match manifests.get(&id) {
                    Some(m) => m,
                    None if pruned.contains(&id) => break,
                    None => {
                        return Err(LakehouseError::Corrupt(format!(
                            "parent manifest {id} is missing without a prune marker"
                        )));
                    }
                };
                protected.insert(id);
                kept += 1;
                current = manifest.parent;
            }
            Ok(())
        };

        for (branch, id) in &branches {
            if !manifests.contains_key(id) && !pruned.contains(id) {
                return Err(LakehouseError::Corrupt(format!(
                    "branch {branch} points at missing manifest {id}"
                )));
            }
            protected_refs.push((format!("branch:{branch}"), *id));
            protected.insert(*id);
            let limit = if branch == "main" || policy.retain_branch_history {
                keep_limit
            } else {
                1
            };
            keep_chain(*id, limit, &mut protected)?;
        }
        for (tag, id) in &tags {
            if !manifests.contains_key(id) && !pruned.contains(id) {
                return Err(LakehouseError::Corrupt(format!(
                    "tag {tag} points at missing manifest {id}"
                )));
            }
            protected_refs.push((format!("tag:{tag}"), *id));
            protected.insert(*id);
            let limit = if policy.retain_tag_history {
                keep_limit
            } else {
                1
            };
            keep_chain(*id, limit, &mut protected)?;
        }
        for &id in &policy.protect_snapshots {
            if !manifests.contains_key(&id) {
                return Err(LakehouseError::NotFound(format!(
                    "protected snapshot {id} does not exist"
                )));
            }
            protected.insert(id);
        }
        protected_refs.sort();

        let candidates: Vec<u64> = manifests
            .keys()
            .copied()
            .filter(|id| !protected.contains(id))
            .collect();
        let mut kept_data = BTreeSet::new();
        let mut kept_indexes = BTreeSet::new();
        for id in &protected {
            if let Some(manifest) = manifests.get(id) {
                for seg in &manifest.segments {
                    kept_data.insert(seg.key.clone());
                }
                for idx in &manifest.indexes {
                    kept_indexes.insert(idx.key.clone());
                }
            }
        }
        let mut delete_segments = BTreeSet::new();
        let mut delete_indexes = BTreeSet::new();
        for id in &candidates {
            let manifest = &manifests[id];
            for seg in &manifest.segments {
                if !kept_data.contains(&seg.key) {
                    delete_segments.insert(seg.key.clone());
                }
            }
            for idx in &manifest.indexes {
                if !kept_indexes.contains(&idx.key) {
                    delete_indexes.insert(idx.key.clone());
                }
            }
        }
        let delete_segment_keys: Vec<String> = delete_segments.into_iter().collect();
        let delete_index_keys: Vec<String> = delete_indexes.into_iter().collect();
        let mut bytes_reclaimed = 0u64;
        for key in &delete_segment_keys {
            let meta = self.store.head(key).map_err(|err| match err {
                crate::StoreError::NotFound => {
                    LakehouseError::Corrupt(format!("candidate segment object {key} is missing"))
                }
                other => LakehouseError::from(other),
            })?;
            bytes_reclaimed = bytes_reclaimed.saturating_add(meta.size);
        }
        for key in &delete_index_keys {
            let meta = self.store.head(key).map_err(|err| match err {
                crate::StoreError::NotFound => {
                    LakehouseError::Corrupt(format!("candidate index object {key} is missing"))
                }
                other => LakehouseError::from(other),
            })?;
            bytes_reclaimed = bytes_reclaimed.saturating_add(meta.size);
        }
        for &id in &candidates {
            let key = manifest_key(table, id);
            let meta = self.store.head(&key)?;
            bytes_reclaimed = bytes_reclaimed.saturating_add(meta.size);
        }
        let plan = RetentionPlan {
            table: table.to_string(),
            protected_snapshots: protected,
            protected_refs,
            delete_snapshots: candidates,
            delete_segment_keys,
            delete_index_keys,
            bytes_reclaimed,
        };
        self.retention_metrics.plans += 1;
        Ok(plan)
    }

    /// Destructively applies the retention plan. Writes the prune marker first so crashes
    /// cannot turn an intentional retention boundary into a corrupt lineage; deletes only
    /// objects listed in a freshly computed plan.
    pub fn prune_retention(
        &mut self,
        table: &str,
        policy: &RetentionPolicy,
    ) -> Result<RetentionReport, LakehouseError> {
        let plan = self.plan_retention(table, policy)?;
        if !plan.is_empty() {
            let mut pruned = load_pruned(&mut self.store, table)?;
            for id in &plan.delete_snapshots {
                pruned.insert(*id);
            }
            self.store
                .put(&pruned_key(table), &encode_pruned(&pruned))?;
            for id in &plan.delete_snapshots {
                let key = manifest_key(table, *id);
                match self.store.delete(&key) {
                    Ok(()) | Err(crate::StoreError::NotFound) => {}
                    Err(err) => return Err(err.into()),
                }
            }
            for key in &plan.delete_segment_keys {
                match self.store.delete(key) {
                    Ok(()) | Err(crate::StoreError::NotFound) => {}
                    Err(err) => return Err(err.into()),
                }
            }
            for key in &plan.delete_index_keys {
                match self.store.delete(key) {
                    Ok(()) | Err(crate::StoreError::NotFound) => {}
                    Err(err) => return Err(err.into()),
                }
            }
        }
        self.retention_metrics.applies += 1;
        self.retention_metrics.deleted_snapshots += plan.delete_snapshots.len() as u64;
        self.retention_metrics.deleted_segments += plan.delete_segment_keys.len() as u64;
        self.retention_metrics.deleted_indexes += plan.delete_index_keys.len() as u64;
        self.retention_metrics.bytes_reclaimed = self
            .retention_metrics
            .bytes_reclaimed
            .saturating_add(plan.bytes_reclaimed);
        Ok(RetentionReport {
            deleted_snapshots: plan.delete_snapshots.len(),
            deleted_segments: plan.delete_segment_keys.len(),
            deleted_indexes: plan.delete_index_keys.len(),
            bytes_reclaimed: plan.bytes_reclaimed,
            applied: true,
            plan,
            metrics: self.retention_metrics,
        })
    }
}
