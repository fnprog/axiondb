//! Deterministic table-sharded multi-authority wrapper around `axion-sync`.
//!
//! Rows are routed to authorities by a deterministic CRC32C hash of the table
//! name. All patches in one commit must target tables on the same shard so a
//! single commit remains atomic; cross-shard transactions are rejected rather
//! than partially applied. Scheme/policy/strategy declarations fan out to all
//! shards, and snapshot `Read` requests fan-in across all shards.

use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{crc32c, Environment};
use axion_sync::{
    BranchView, CommitOutcome, CommitUnit, Fate, GroupGcReport, MaintainedViewInfo, NodeId,
    QuerySpec, RowImage, RowKey, RlsPolicy, SchemaDef, SchemaVersion,
    SyncAuthority, SyncError, SyncMessage, MigrationLens,
};

pub struct ShardedSyncAuthority<E: Environment> {
    shards: Vec<SyncAuthority<E>>,
    shard_count: usize,
}

impl<E: Environment> ShardedSyncAuthority<E> {
    pub fn open(env: &mut E, prefix: &str, shard_count: usize) -> Result<Self, SyncError> {
        if shard_count == 0 {
            return Err(SyncError::InvalidQuery(
                "shard count must be greater than zero".to_string(),
            ));
        }
        let mut shards = Vec::with_capacity(shard_count);
        for shard in 0..shard_count {
            let shard_prefix = format!("{prefix}_s{shard}");
            shards.push(SyncAuthority::open(env, &shard_prefix)?);
        }
        Ok(Self {
            shards,
            shard_count,
        })
    }

    pub fn shard_count(&self) -> usize {
        self.shard_count
    }

    pub fn shard_for_table(&self, table: &str) -> usize {
        (crc32c(table.as_bytes()) as usize) % self.shard_count
    }

    pub fn shard_for_key(&self, key: &RowKey) -> usize {
        self.shard_for_table(&key.table)
    }

    pub fn authority(&self, shard: usize) -> &SyncAuthority<E> {
        &self.shards[shard]
    }

    pub fn authority_mut(&mut self, shard: usize) -> &mut SyncAuthority<E> {
        &mut self.shards[shard]
    }

    pub fn seqs(&self) -> Vec<u64> {
        self.shards.iter().map(SyncAuthority::seq).collect()
    }

    pub fn row(&self, key: &RowKey) -> Result<Option<RowImage>, SyncError> {
        self.shards[self.shard_for_key(key)].row(key)
    }

    pub fn branch_view(&self, seq: u64) -> Result<BranchView, SyncError> {
        let mut rows = Vec::new();
        for shard in &self.shards {
            rows.extend(shard.branch_view(seq)?.rows);
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(BranchView {
            through_seq: seq,
            rows,
        })
    }

    fn split_unit_by_shard(
        &self,
        unit: &CommitUnit,
    ) -> BTreeMap<usize, CommitUnit> {
        let mut groups: BTreeMap<usize, Vec<axion_sync::RowPatch>> = BTreeMap::new();
        for patch in &unit.patches {
            let shard = self.shard_for_table(&patch.key.table);
            groups.entry(shard).or_default().push(patch.clone());
        }
        groups
            .into_iter()
            .map(|(shard, patches)| {
                (
                    shard,
                    CommitUnit {
                        tx_id: unit.tx_id,
                        schema_version: unit.schema_version,
                        patches,
                        read_proofs: unit.read_proofs.clone(),
                    },
                )
            })
            .collect()
    }

    pub fn commit(&mut self, unit: CommitUnit) -> Result<CommitOutcome, SyncError> {
        if unit.patches.is_empty() {
            return self.shards[0].commit(unit);
        }
        let parts = self.split_unit_by_shard(&unit);
        if parts.len() == 1 {
            let shard = *parts.keys().next().unwrap();
            return self.shards[shard].commit(unit);
        }
        // Two-phase commit across shards using durable prepare records.
        let mut prepared_shards = Vec::new();
        let mut rows = Vec::new();
        let mut max_seq = 0u64;
        for (shard, sub_unit) in &parts {
            let outcome = self.shards[*shard].prepare_commit(sub_unit)?;
            match outcome.fate {
                Fate::Pending => prepared_shards.push(*shard),
                Fate::Accepted { seq } => {
                    max_seq = max_seq.max(seq);
                    rows.extend(outcome.rows);
                }
                Fate::Rejected { reason } => {
                    for prepared in prepared_shards {
                        let _ = self.shards[prepared].abort_prepared(&unit.tx_id)?;
                    }
                    return Ok(CommitOutcome {
                        fate: Fate::Rejected { reason },
                        rows: Vec::new(),
                    });
                }
            }
        }
        for shard in prepared_shards {
            let outcome = self.shards[shard].commit_prepared(&unit.tx_id)?;
            match outcome.fate {
                Fate::Accepted { seq } => {
                    max_seq = max_seq.max(seq);
                    rows.extend(outcome.rows);
                }
                other => {
                    return Ok(CommitOutcome {
                        fate: other,
                        rows: Vec::new(),
                    })
                }
            }
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(CommitOutcome {
            fate: Fate::Accepted { seq: max_seq },
            rows,
        })
    }

    pub fn commit_authorized(
        &mut self,
        claims: &axion_sync::Binding,
        unit: CommitUnit,
    ) -> Result<CommitOutcome, SyncError> {
        if unit.patches.is_empty() {
            return self.shards[0].commit_authorized(claims, unit);
        }
        let parts = self.split_unit_by_shard(&unit);
        if parts.len() == 1 {
            let shard = *parts.keys().next().unwrap();
            return self.shards[shard].commit_authorized(claims, unit);
        }
        let mut prepared_shards = Vec::new();
        let mut rows = Vec::new();
        let mut max_seq = 0u64;
        for (shard, sub_unit) in &parts {
            let outcome = self.shards[*shard].prepare_commit_authorized(claims, sub_unit)?;
            match outcome.fate {
                Fate::Pending => prepared_shards.push(*shard),
                Fate::Accepted { seq } => {
                    max_seq = max_seq.max(seq);
                    rows.extend(outcome.rows);
                }
                Fate::Rejected { reason } => {
                    for prepared in prepared_shards {
                        let _ = self.shards[prepared].abort_prepared(&unit.tx_id)?;
                    }
                    return Ok(CommitOutcome {
                        fate: Fate::Rejected { reason },
                        rows: Vec::new(),
                    });
                }
            }
        }
        for shard in prepared_shards {
            let outcome = self.shards[shard].commit_prepared(&unit.tx_id)?;
            match outcome.fate {
                Fate::Accepted { seq } => {
                    max_seq = max_seq.max(seq);
                    rows.extend(outcome.rows);
                }
                other => {
                    return Ok(CommitOutcome {
                        fate: other,
                        rows: Vec::new(),
                    })
                }
            }
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(CommitOutcome {
            fate: Fate::Accepted { seq: max_seq },
            rows,
        })
    }

    pub fn register_schema(&mut self, def: SchemaDef) -> Result<SchemaVersion, SyncError> {
        let mut version = None;
        for shard in &mut self.shards {
            let v = shard.register_schema(def.clone())?;
            if let Some(previous) = version {
                if previous != v {
                    return Err(SyncError::Schema(
                        "schema version mismatch across shards".to_string(),
                    ));
                }
            }
            version = Some(v);
        }
        Ok(version.unwrap())
    }

    pub fn register_lens(
        &mut self,
        from: SchemaVersion,
        to: SchemaVersion,
        lens: MigrationLens,
    ) -> Result<(), SyncError> {
        for shard in &mut self.shards {
            shard.register_lens(from, to, lens.clone())?;
        }
        Ok(())
    }

    pub fn set_merge_strategy(
        &mut self,
        table: &str,
        column: &str,
        strategy: axion_sync::MergeStrategy,
    ) -> Result<(), SyncError> {
        for shard in &mut self.shards {
            shard.set_merge_strategy(table, column, strategy)?;
        }
        Ok(())
    }

    pub fn set_rls_policies(
        &mut self,
        policies: Vec<RlsPolicy>,
    ) -> Result<u64, SyncError> {
        let mut versions = BTreeSet::new();
        for shard in &mut self.shards {
            versions.insert(shard.set_rls_policies(policies.clone())?);
        }
        if versions.len() != 1 {
            return Err(SyncError::Policy(
                "policy version mismatch across shards".to_string(),
            ));
        }
        Ok(*versions.iter().next().unwrap())
    }

    pub fn create_maintained_view(
        &mut self,
        group_id: &NodeId,
        spec: QuerySpec,
    ) -> Result<MaintainedViewInfo, SyncError> {
        spec.validate()?;
        let shard = self.shard_for_table(&spec.shape.table);
        for include in &spec.shape.includes {
            if self.shard_for_table(&include.table) != shard {
                return Err(SyncError::InvalidQuery(
                    "maintained view includes must target the same shard".to_string(),
                ));
            }
        }
        self.shards[shard].create_maintained_view(group_id, spec)
    }

    pub fn active_groups(&self) -> Result<Vec<NodeId>, SyncError> {
        let mut groups = BTreeSet::new();
        for shard in &self.shards {
            groups.extend(shard.active_groups()?);
        }
        Ok(groups.into_iter().collect())
    }

    pub fn gc_group(&mut self, group_id: &NodeId) -> Result<Vec<GroupGcReport>, SyncError> {
        let mut reports = Vec::new();
        for shard in &mut self.shards {
            let report = shard.gc_group(group_id)?;
            if report.removed_queries > 0 || report.removed_members > 0 {
                reports.push(report);
            }
        }
        Ok(reports)
    }

    pub fn handle_message(&mut self, msg: SyncMessage) -> Result<Vec<SyncMessage>, SyncError> {
        match msg {
            SyncMessage::Commit(unit) => {
                let outcome = self.commit(unit.clone())?;
                let mut out = Vec::new();
                if !outcome.rows.is_empty() {
                    out.push(SyncMessage::Rows {
                        rows: outcome.rows,
                        through: None,
                    });
                }
                out.push(SyncMessage::Fate {
                    tx_id: unit.tx_id,
                    fate: outcome.fate,
                });
                Ok(out)
            }
            SyncMessage::SetDesired { group_id, queries } => {
                let mut by_shard: Vec<Vec<QuerySpec>> = vec![Vec::new(); self.shard_count];
                for query in queries {
                    let shard = self.shard_for_table(&query.shape.table);
                    by_shard[shard].push(query);
                }
                let mut out = Vec::new();
                for (shard, queries) in by_shard.into_iter().enumerate() {
                    out.extend(self.shards[shard].handle_message(SyncMessage::SetDesired {
                        group_id,
                        queries,
                    })?);
                }
                Ok(out)
            }
            SyncMessage::Subscribe {
                group_id,
                query,
                since,
            } => {
                query.validate()?;
                let shard = self.shard_for_table(&query.shape.table);
                for include in &query.shape.includes {
                    if self.shard_for_table(&include.table) != shard {
                        return Err(SyncError::InvalidQuery(
                            "cross-shard query includes are not supported".to_string(),
                        ));
                    }
                }
                self.shards[shard].handle_message(SyncMessage::Subscribe {
                    group_id,
                    query,
                    since,
                })
            }
            SyncMessage::GetPolicies => {
                for shard in &mut self.shards {
                    let reply = shard.handle_message(SyncMessage::GetPolicies)?;
                    if !reply.is_empty() {
                        return Ok(reply);
                    }
                }
                Ok(Vec::new())
            }
            SyncMessage::Read { since } => {
                let mut out = Vec::new();
                for shard in &mut self.shards {
                    out.extend(shard.handle_message(SyncMessage::Read { since })?);
                }
                Ok(out)
            }
            SyncMessage::Fate { .. }
            | SyncMessage::Rows { .. }
            | SyncMessage::Settled { .. }
            | SyncMessage::QueryRows { .. }
            | SyncMessage::AccessLost { .. }
            | SyncMessage::Policies { .. } => Err(SyncError::UnexpectedMessage(
                "sharded authority received an authority-to-client message",
            )),
        }
    }
}
