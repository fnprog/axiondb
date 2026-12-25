//! Feature-gated durable workload-advisor runtime (`compiler` feature).
//!
//! Job state, query history, workload stats, and the active manifest persist
//! atomically to `<data_dir>/advisor.state` through the HAL (`OsEnv`). Step
//! execution is explicit and deterministic: the caller drives build progress,
//! validation, activation, cancellation/rollback, and crash/restart resumption
//! with no background thread.

use std::collections::BTreeSet;
use std::path::Path;

use axion_compiler::{
    apply_recommendations, preflight_manifest_application, AdvisorAuditEvent, AdvisorJob,
    AdvisorJobState, AdvisorState, AdvisorStatus, ManifestChange, QueryRecord, Recommendation,
    WorkloadStats,
};
use axion_hal::{Environment, OsEnv, StorageFile};
use axion_manifest::AxionManifest;

use crate::profile::Profile;
#[cfg(feature = "hybrid")]
use crate::profile::CapabilityId;
use crate::{Axion, AxionError, Engine};

pub const ADVISOR_STATE_FILE: &str = "advisor.state";
const ADVISOR_STATE_TMP_FILE: &str = "advisor.state.tmp";
const MAX_ADVISOR_STATE_BYTES: u64 = 64 << 20;

pub(crate) fn load_state(path: &Path) -> Result<AdvisorState, AxionError> {
    let mut env = OsEnv::new(path.to_path_buf())?;
    if !env.file_exists(ADVISOR_STATE_FILE) {
        return Ok(AdvisorState::default());
    }
    let file = env.open_file(ADVISOR_STATE_FILE)?;
    let len = file.len()?;
    if len > MAX_ADVISOR_STATE_BYTES {
        return Err(AxionError::Compiler(
            "advisor state exceeds size limit".to_string(),
        ));
    }
    let mut bytes = vec![0u8; len as usize];
    file.read_exact_at(0, &mut bytes)?;
    AdvisorState::decode(&bytes).map_err(AxionError::from)
}

pub(crate) fn persist_state(path: Option<&Path>, state: &AdvisorState) -> Result<(), AxionError> {
    let Some(path) = path else {
        return Ok(());
    };
    let bytes = state.encode().map_err(AxionError::from)?;
    let result = (|| -> Result<(), AxionError> {
        let mut env = OsEnv::new(path.to_path_buf())?;
        let mut file = env.open_file(ADVISOR_STATE_TMP_FILE)?;
        file.set_len(0)?;
        file.write_all_at(0, &bytes)?;
        file.sync_all()?;
        env.rename_file(ADVISOR_STATE_TMP_FILE, ADVISOR_STATE_FILE)?;
        Ok(())
    })();
    if result.is_err() {
        if let Ok(mut env) = OsEnv::new(path.to_path_buf()) {
            let _ = env.remove_file(ADVISOR_STATE_TMP_FILE);
        }
    }
    result
}

fn engine_table_row_count(engine: &Engine, table: &str) -> Result<u64, AxionError> {
    match engine {
        Engine::Disk(engine) => engine.table_row_count(table).map_err(AxionError::from),
        Engine::Memory(engine) => engine.table_row_count(table).map_err(AxionError::from),
        #[cfg(feature = "hybrid")]
        Engine::HybridDisk(hybrid) => hybrid
            .engine()
            .table_row_count(table)
            .map_err(AxionError::from),
        #[cfg(feature = "hybrid")]
        Engine::HybridMemory(hybrid) => hybrid
            .engine()
            .table_row_count(table)
            .map_err(AxionError::from),
    }
}

fn preflight_engine(
    engine: &Engine,
    manifest: &AxionManifest,
) -> Result<axion_compiler::ManifestApplicationPlan, AxionError> {
    let result = match engine {
        Engine::Disk(engine) => preflight_manifest_application(engine, manifest),
        Engine::Memory(engine) => preflight_manifest_application(engine, manifest),
        #[cfg(feature = "hybrid")]
        Engine::HybridDisk(table) => preflight_manifest_application(table.engine(), manifest),
        #[cfg(feature = "hybrid")]
        Engine::HybridMemory(table) => preflight_manifest_application(table.engine(), manifest),
    };
    result.map_err(AxionError::from)
}

fn apply_manifest_to_engine(
    engine: &mut Engine,
    profile: &Profile,
    manifest: &AxionManifest,
) -> Result<(), AxionError> {
    let result = match engine {
        Engine::Disk(engine) => axion_compiler::apply_manifest(engine, manifest),
        Engine::Memory(engine) => axion_compiler::apply_manifest(engine, manifest),
        #[cfg(feature = "hybrid")]
        Engine::HybridDisk(table) => axion_compiler::apply_manifest(table.engine_mut(), manifest),
        #[cfg(feature = "hybrid")]
        Engine::HybridMemory(table) => {
            axion_compiler::apply_manifest(table.engine_mut(), manifest)
        }
    };
    result.map_err(AxionError::from)?;
    #[cfg(feature = "hybrid")]
    if profile.capabilities().contains(CapabilityId::Hybrid) {
        match engine {
            Engine::HybridDisk(table) => {
                crate::hybrid_api::materialize_manifest_hints(table, manifest)?;
            }
            Engine::HybridMemory(table) => {
                crate::hybrid_api::materialize_manifest_hints(table, manifest)?;
            }
            _ => {}
        }
    }
    #[cfg(not(feature = "hybrid"))]
    let _ = profile;
    Ok(())
}

fn drop_engine_index(engine: &mut Engine, table: &str, index: &str) -> Result<(), AxionError> {
    match engine {
        Engine::Disk(engine) => engine
            .drop_index(table, index, true)
            .map_err(AxionError::from),
        Engine::Memory(engine) => engine
            .drop_index(table, index, true)
            .map_err(AxionError::from),
        #[cfg(feature = "hybrid")]
        Engine::HybridDisk(hybrid) => hybrid
            .engine_mut()
            .drop_index(table, index, true)
            .map_err(AxionError::from),
        #[cfg(feature = "hybrid")]
        Engine::HybridMemory(hybrid) => hybrid
            .engine_mut()
            .drop_index(table, index, true)
            .map_err(AxionError::from),
    }
}

#[cfg(feature = "hybrid")]
fn manifest_wants_projection(manifest: &AxionManifest, table: &str) -> bool {
    use axion_manifest::TableLayout;
    let Some(entry) = manifest.tables.get(table) else {
        return false;
    };
    matches!(
        entry.layout,
        TableLayout::Hybrid | TableLayout::Lakehouse | TableLayout::Columnar
    ) || entry.projections.iter().any(|projection| {
        projection.materialized
            && matches!(
                projection.layout,
                TableLayout::Columnar | TableLayout::Hybrid | TableLayout::Lakehouse
            )
    })
}

fn physical_index_names(manifest: &AxionManifest, table: &str) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let Some(entry) = manifest.tables.get(table) else {
        return names;
    };
    for index in &entry.schema.indexes {
        names.insert(index.name.clone());
    }
    for index in &entry.indexes {
        if matches!(
            index.kind,
            axion_manifest::IndexKind::Btree | axion_manifest::IndexKind::ZoneMap
        ) && index.columns.len() == 1
        {
            names.insert(index.name.clone());
        }
    }
    names
}

impl Axion {
    fn persist_advisor(&self) -> Result<(), AxionError> {
        persist_state(self.path.as_deref(), &self.advisor_state)
    }

    pub(crate) fn record_query_best_effort(&mut self, sql: &str) {
        if self.advisor_state.record_query(sql) {
            // Query stats are advisory: never fail an already-committed SQL
            // statement because a best-effort sidecar write failed.
            let _ = self.persist_advisor();
        }
    }

    /// Active manifest persisted by manifest application (falls back to the
    /// live catalog row manifest when no manifest has been applied yet).
    pub fn advisor_manifest(&self) -> Result<AxionManifest, AxionError> {
        if let Some(manifest) = &self.advisor_state.active_manifest {
            Ok(manifest.clone())
        } else {
            self.manifest()
        }
    }

    /// Workload counters collected from facade SQL execution and explicit input.
    pub fn advisor_stats(&self) -> WorkloadStats {
        self.advisor_state.stats.clone()
    }

    /// Bounded query-history records in chronological order.
    pub fn advisor_history(&self) -> Vec<QueryRecord> {
        self.advisor_state.history.records().iter().cloned().collect()
    }

    pub fn advisor_history_capacity(&self) -> usize {
        self.advisor_state.history.capacity()
    }

    /// Global bounded advisor audit ring.
    pub fn advisor_audit(&self) -> Vec<AdvisorAuditEvent> {
        self.advisor_state.audit.clone()
    }

    /// Deterministic recommendations from the active manifest and collected stats.
    pub fn advisor_plan(&self) -> Result<Vec<Recommendation>, AxionError> {
        let manifest = self.advisor_manifest()?;
        Ok(axion_compiler::suggest(&manifest, &self.advisor_state.stats))
    }

    /// Explicitly records/analyzes SQL without executing it.
    pub fn advisor_record_sql(&mut self, sql: &str) -> Result<bool, AxionError> {
        let recorded = self.advisor_state.record_query(sql);
        if recorded {
            self.persist_advisor()?;
        }
        Ok(recorded)
    }

    /// Merges caller-supplied workload counters (e.g. from CLI `--stats` JSON).
    pub fn advisor_record_stats(&mut self, stats: &WorkloadStats) -> Result<(), AxionError> {
        self.advisor_state.merge_stats(stats);
        self.persist_advisor()
    }

    /// Creates a pending advisor job after validating the recommendation and
    /// table existence. `total_units` is derived from current row count.
    pub fn advisor_create_job(
        &mut self,
        recommendation: Recommendation,
        chunk_units: u64,
    ) -> Result<AdvisorJob, AxionError> {
        if chunk_units == 0 {
            return Err(AxionError::Compiler(
                "advisor chunk_units must be positive".to_string(),
            ));
        }
        let manifest = self.advisor_manifest()?;
        let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
        crate::engine_get_table(engine, &recommendation.table).map_err(AxionError::from)?;
        let rows = engine_table_row_count(engine, &recommendation.table)?;
        let total_units = rows.max(1);
        let job = self
            .advisor_state
            .create_job(&manifest, recommendation, total_units, chunk_units)
            .map_err(AxionError::from)?;
        self.persist_advisor()?;
        Ok(job)
    }

    /// Plans recommendations from current stats and creates pending jobs for all.
    pub fn advisor_apply(&mut self, chunk_units: u64) -> Result<Vec<AdvisorJob>, AxionError> {
        let recommendations = self.advisor_plan()?;
        let mut jobs = Vec::with_capacity(recommendations.len());
        for recommendation in recommendations {
            jobs.push(self.advisor_create_job(recommendation, chunk_units)?);
        }
        Ok(jobs)
    }

    /// Explains why a job is not runnable / reports current state.
    pub fn advisor_job(&self, job_id: u64) -> Option<AdvisorJob> {
        self.advisor_state.job(job_id).cloned()
    }

    pub fn advisor_status(&self) -> AdvisorStatus {
        self.advisor_state.status()
    }

    /// Advances one persisted job by one deterministic step:
    /// `Pending -> Building -> (chunks) -> Validating -> Activating -> Active`.
    pub fn advisor_step(&mut self, job_id: u64) -> Result<AdvisorJob, AxionError> {
        let job = self
            .advisor_state
            .job(job_id)
            .cloned()
            .ok_or_else(|| AxionError::Compiler(format!("unknown advisor job {job_id}")))?;
        match job.state {
            AdvisorJobState::Pending => {
                let updated = self
                    .advisor_state
                    .start_building(job_id)
                    .map_err(AxionError::from)?;
                self.persist_advisor()?;
                Ok(updated)
            }
            AdvisorJobState::Building => {
                let updated = self
                    .advisor_state
                    .record_progress(job_id, job.chunk_units)
                    .map_err(AxionError::from)?;
                self.persist_advisor()?;
                Ok(updated)
            }
            AdvisorJobState::Validating => {
                let manifest = self.advisor_manifest()?;
                let recommendation = Recommendation {
                    table: job.table.clone(),
                    change: job.change.clone(),
                    reason: job.reason.clone(),
                };
                let target =
                    apply_recommendations(&manifest, std::slice::from_ref(&recommendation));
                let result = match target {
                    Ok(target) => {
                        let preflight = {
                            let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
                            preflight_engine(engine, &target)
                        };
                        preflight.map(|_| target)
                    }
                    Err(err) => Err(AxionError::from(err)),
                };
                match result {
                    Ok(_) => {
                        let updated = self
                            .advisor_state
                            .mark_activating(job_id, manifest)
                            .map_err(AxionError::from)?;
                        self.persist_advisor()?;
                        Ok(updated)
                    }
                    Err(err) => {
                        let updated = self
                            .advisor_state
                            .mark_failed(job_id, err.to_string())
                            .map_err(AxionError::from)?;
                        self.persist_advisor()?;
                        Ok(updated)
                    }
                }
            }
            AdvisorJobState::Activating => {
                let rollback = job.rollback_manifest.clone().ok_or_else(|| {
                    AxionError::Compiler(format!(
                        "advisor job {job_id} is activating without a rollback manifest"
                    ))
                })?;
                let recommendation = Recommendation {
                    table: job.table.clone(),
                    change: job.change.clone(),
                    reason: job.reason.clone(),
                };
                let current_matches = self
                    .advisor_state
                    .active_manifest
                    .as_ref()
                    .is_some_and(|current| current == &rollback);
                if !current_matches {
                    let updated = self
                        .advisor_state
                        .mark_failed(
                            job_id,
                            "active manifest changed while job was activating; refusing to overwrite"
                                .to_string(),
                        )
                        .map_err(AxionError::from)?;
                    self.persist_advisor()?;
                    return Ok(updated);
                }
                let target = apply_recommendations(
                    &rollback,
                    std::slice::from_ref(&recommendation),
                )
                .map_err(AxionError::from)?;
                let activation = match &job.change {
                    ManifestChange::Compact => self.activate_compaction(&job.table),
                    _ => {
                        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
                        apply_manifest_to_engine(engine, &self.profile, &target)
                    }
                };
                match activation {
                    Ok(()) => {
                        let fingerprint = target.fingerprint().map_err(AxionError::from)?;
                        let updated = self
                            .advisor_state
                            .mark_active(job_id, &target, fingerprint)
                            .map_err(AxionError::from)?;
                        self.persist_advisor()?;
                        Ok(updated)
                    }
                    Err(err) => {
                        // Activation is idempotent; clean any partial additive indexes.
                        if let Ok(engine) = self.engine.as_mut().ok_or(AxionError::Closed) {
                            for index in
                                physical_index_names(&target, &job.table).difference(
                                    &physical_index_names(&rollback, &job.table),
                                )
                            {
                                let _ = drop_engine_index(engine, &job.table, index);
                            }
                        }
                        let updated = self
                            .advisor_state
                            .mark_failed(job_id, err.to_string())
                            .map_err(AxionError::from)?;
                        self.persist_advisor()?;
                        Ok(updated)
                    }
                }
            }
            AdvisorJobState::Active
            | AdvisorJobState::Cancelled
            | AdvisorJobState::RolledBack
            | AdvisorJobState::Failed => Ok(job),
        }
    }

    /// Runs up to `max_steps` deterministic steps for one job, stopping early
    /// when it reaches a finished state.
    pub fn advisor_run(&mut self, job_id: u64, max_steps: usize) -> Result<AdvisorJob, AxionError> {
        if max_steps == 0 {
            return Err(AxionError::Compiler(
                "advisor max_steps must be positive".to_string(),
            ));
        }
        let mut job = self.advisor_step(job_id)?;
        let mut steps = 1;
        while !job.state.is_finished() && steps < max_steps {
            job = self.advisor_step(job_id)?;
            steps += 1;
        }
        Ok(job)
    }

    fn activate_compaction(&mut self, table: &str) -> Result<(), AxionError> {
        #[cfg(not(feature = "hybrid"))]
        let _ = table;
        #[cfg(feature = "hybrid")]
        if self.profile.capabilities().contains(CapabilityId::Hybrid) {
            match self.engine.as_mut() {
                Some(Engine::HybridDisk(hybrid)) => {
                    hybrid.switch_table(table)?;
                    hybrid.compact()?;
                    return Ok(());
                }
                Some(Engine::HybridMemory(hybrid)) => {
                    hybrid.switch_table(table)?;
                    hybrid.compact()?;
                    return Ok(());
                }
                _ => {}
            }
        }
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        match engine {
            Engine::Disk(engine) => {
                engine.checkpoint_owned()?;
            }
            Engine::Memory(engine) => {
                engine.checkpoint_owned()?;
            }
            #[cfg(feature = "hybrid")]
            Engine::HybridDisk(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.compact()?;
            }
            #[cfg(feature = "hybrid")]
            Engine::HybridMemory(hybrid) => {
                hybrid.switch_table(table)?;
                hybrid.compact()?;
            }
        }
        Ok(())
    }

    /// Cancels a job. Pre-activation jobs are cancelled with cleanup; active or
    /// activating manifest changes are rolled back (dropping newly created
    /// indexes and restoring the previous active manifest). Compaction is not
    /// reversible after activation.
    pub fn advisor_cancel(&mut self, job_id: u64) -> Result<AdvisorJob, AxionError> {
        let job = self
            .advisor_state
            .job(job_id)
            .cloned()
            .ok_or_else(|| AxionError::Compiler(format!("unknown advisor job {job_id}")))?;
        match job.state {
            AdvisorJobState::Pending
            | AdvisorJobState::Building
            | AdvisorJobState::Validating => {
                let updated = self
                    .advisor_state
                    .mark_cancelled(job_id)
                    .map_err(AxionError::from)?;
                self.persist_advisor()?;
                Ok(updated)
            }
            AdvisorJobState::Activating | AdvisorJobState::Active => {
                if matches!(job.change, ManifestChange::Compact) {
                    return Err(AxionError::Compiler(
                        "active compaction jobs cannot be rolled back".to_string(),
                    ));
                }
                let rollback = match &job.rollback_manifest {
                    Some(manifest) => manifest.clone(),
                    None => self.advisor_state.active_manifest.clone().ok_or_else(|| {
                        AxionError::Compiler(format!(
                            "advisor job {job_id} has no rollback manifest"
                        ))
                    })?,
                };
                if job.state == AdvisorJobState::Active {
                    let current_fp = self.advisor_state.active_manifest_fingerprint();
                    if job.applied_fingerprint.is_none()
                        || job.applied_fingerprint != current_fp
                    {
                        return Err(AxionError::Compiler(format!(
                            "advisor job {job_id} is not the latest active manifest change; refusing to roll back"
                        )));
                    }
                } else if !self
                    .advisor_state
                    .active_manifest
                    .as_ref()
                    .is_some_and(|current| current == &rollback)
                {
                    return Err(AxionError::Compiler(format!(
                        "advisor job {job_id} cannot be cancelled because the active manifest moved on"
                    )));
                }
                let recommendation = Recommendation {
                    table: job.table.clone(),
                    change: job.change.clone(),
                    reason: job.reason.clone(),
                };
                let target = apply_recommendations(
                    &rollback,
                    std::slice::from_ref(&recommendation),
                )
                .map_err(AxionError::from)?;
                {
                    let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
                    for index in physical_index_names(&target, &job.table)
                        .difference(&physical_index_names(&rollback, &job.table))
                    {
                        drop_engine_index(engine, &job.table, index)?;
                    }
                }
                #[cfg(feature = "hybrid")]
                if self.profile.capabilities().contains(CapabilityId::Hybrid)
                    && !manifest_wants_projection(&rollback, &job.table)
                    && manifest_wants_projection(&target, &job.table)
                {
                    match self.engine.as_mut() {
                        Some(Engine::HybridDisk(hybrid)) => {
                            hybrid.switch_table(&job.table)?;
                            hybrid.clear_projection()?;
                        }
                        Some(Engine::HybridMemory(hybrid)) => {
                            hybrid.switch_table(&job.table)?;
                            hybrid.clear_projection()?;
                        }
                        _ => {}
                    }
                }
                let updated = self
                    .advisor_state
                    .mark_rolled_back(job_id, Some(rollback))
                    .map_err(AxionError::from)?;
                self.persist_advisor()?;
                Ok(updated)
            }
            AdvisorJobState::Cancelled
            | AdvisorJobState::RolledBack
            | AdvisorJobState::Failed => Err(AxionError::Compiler(format!(
                "advisor job {job_id} is already {}",
                job.state.as_str()
            ))),
        }
    }
}
