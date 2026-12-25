//! Durable deterministic advisor job state and query-history persistence.
//!
//! The model is pure and std-only: transitions are driven by the facade through
//! explicit `step`/`cancel` calls (no background threads, wall clock, or OS I/O
//! in this crate). State encodes canonically with a checksummed envelope so the
//! facade can persist it atomically through `Environment`.

use std::collections::{BTreeMap, VecDeque};

use axion_hal::crc32c;
use axion_manifest::{
    AxionManifest, IndexDescriptor, IndexKind, ProjectionDescriptor, TableLayout, TierKind,
    TieringDescriptor,
};

use crate::advisor::{
    apply_recommendations, ManifestChange, QueryHistory, QueryRecord, Recommendation, WorkloadStats,
};
use crate::CompileError;

pub const ADVISOR_STATE_MAGIC: [u8; 4] = *b"AXAD";
pub const ADVISOR_STATE_FORMAT_VERSION: u16 = 1;
pub const MAX_JOB_AUDIT_ENTRIES: usize = 64;
pub const MAX_STATE_AUDIT_ENTRIES: usize = 256;
const HEADER_LEN: usize = 10;
const CHECKSUM_LEN: usize = 4;
const MAX_STATE_BYTES: usize = 64 << 20;
const MAX_STRING_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvisorJobState {
    Pending,
    Building,
    Validating,
    Activating,
    Active,
    Cancelled,
    RolledBack,
    Failed,
}

impl AdvisorJobState {
    pub fn as_str(self) -> &'static str {
        match self {
            AdvisorJobState::Pending => "pending",
            AdvisorJobState::Building => "building",
            AdvisorJobState::Validating => "validating",
            AdvisorJobState::Activating => "activating",
            AdvisorJobState::Active => "active",
            AdvisorJobState::Cancelled => "cancelled",
            AdvisorJobState::RolledBack => "rolled_back",
            AdvisorJobState::Failed => "failed",
        }
    }

    pub fn is_finished(self) -> bool {
        matches!(
            self,
            AdvisorJobState::Active
                | AdvisorJobState::Cancelled
                | AdvisorJobState::RolledBack
                | AdvisorJobState::Failed
        )
    }

    fn to_tag(self) -> u8 {
        match self {
            AdvisorJobState::Pending => 0,
            AdvisorJobState::Building => 1,
            AdvisorJobState::Validating => 2,
            AdvisorJobState::Activating => 3,
            AdvisorJobState::Active => 4,
            AdvisorJobState::Cancelled => 5,
            AdvisorJobState::RolledBack => 6,
            AdvisorJobState::Failed => 7,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, CompileError> {
        match tag {
            0 => Ok(AdvisorJobState::Pending),
            1 => Ok(AdvisorJobState::Building),
            2 => Ok(AdvisorJobState::Validating),
            3 => Ok(AdvisorJobState::Activating),
            4 => Ok(AdvisorJobState::Active),
            5 => Ok(AdvisorJobState::Cancelled),
            6 => Ok(AdvisorJobState::RolledBack),
            7 => Ok(AdvisorJobState::Failed),
            _ => Err(CompileError::Validation(format!(
                "invalid advisor job state tag {tag}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvisorAuditEvent {
    pub tick: u64,
    pub event: String,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvisorJob {
    pub id: u64,
    pub table: String,
    pub change: ManifestChange,
    pub reason: String,
    pub state: AdvisorJobState,
    pub total_units: u64,
    pub completed_units: u64,
    pub chunk_units: u64,
    pub steps: u64,
    pub created_tick: u64,
    pub updated_tick: u64,
    pub error: Option<String>,
    pub applied_fingerprint: Option<u32>,
    pub rollback_manifest: Option<AxionManifest>,
    pub audit: Vec<AdvisorAuditEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvisorStatus {
    pub jobs: Vec<AdvisorJob>,
    pub active_manifest_fingerprint: Option<u32>,
    pub history_len: usize,
    pub history_capacity: usize,
    pub stats: WorkloadStats,
    pub audit: Vec<AdvisorAuditEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvisorState {
    pub next_job_id: u64,
    pub logical_tick: u64,
    pub active_manifest: Option<AxionManifest>,
    pub stats: WorkloadStats,
    pub history: QueryHistory,
    pub jobs: BTreeMap<u64, AdvisorJob>,
    pub audit: Vec<AdvisorAuditEvent>,
}

impl Default for AdvisorState {
    fn default() -> Self {
        Self {
            next_job_id: 1,
            logical_tick: 0,
            active_manifest: None,
            stats: WorkloadStats::default(),
            history: QueryHistory::default(),
            jobs: BTreeMap::new(),
            audit: Vec::new(),
        }
    }
}

fn push_bounded_audit(
    audit: &mut Vec<AdvisorAuditEvent>,
    max: usize,
    tick: u64,
    event: &str,
    detail: String,
) {
    if audit.len() >= max {
        audit.remove(0);
    }
    audit.push(AdvisorAuditEvent {
        tick,
        event: event.to_string(),
        detail,
    });
}

impl AdvisorState {
    pub fn new_with_history_capacity(capacity: usize) -> Result<Self, CompileError> {
        Ok(Self {
            history: QueryHistory::new(capacity)?,
            ..Self::default()
        })
    }

    pub fn tick(&mut self) -> u64 {
        self.logical_tick = self.logical_tick.saturating_add(1);
        self.logical_tick
    }

    /// Records an executed/analyzed SQL statement in the bounded ring and
    /// updates the analyzed workload counters. Returns false for empty SQL.
    pub fn record_query(&mut self, sql: &str) -> bool {
        if !self.history.record(sql) {
            return false;
        }
        self.stats.record_sql(sql);
        true
    }

    pub fn merge_stats(&mut self, stats: &WorkloadStats) {
        self.stats.merge(stats);
    }

    pub fn job(&self, id: u64) -> Option<&AdvisorJob> {
        self.jobs.get(&id)
    }

    pub fn jobs(&self) -> Vec<AdvisorJob> {
        self.jobs.values().cloned().collect()
    }

    pub fn active_manifest_fingerprint(&self) -> Option<u32> {
        self.active_manifest
            .as_ref()
            .and_then(|manifest| manifest.fingerprint().ok())
    }

    pub fn status(&self) -> AdvisorStatus {
        AdvisorStatus {
            jobs: self.jobs(),
            active_manifest_fingerprint: self.active_manifest_fingerprint(),
            history_len: self.history.len(),
            history_capacity: self.history.capacity(),
            stats: self.stats.clone(),
            audit: self.audit.clone(),
        }
    }

    fn append_job_audit(&mut self, id: u64, event: &str, detail: String) {
        let tick = self.tick();
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        job.updated_tick = tick;
        push_bounded_audit(
            &mut job.audit,
            MAX_JOB_AUDIT_ENTRIES,
            tick,
            event,
            detail.clone(),
        );
        push_bounded_audit(
            &mut self.audit,
            MAX_STATE_AUDIT_ENTRIES,
            tick,
            event,
            format!("job {id}: {detail}"),
        );
    }

    /// Creates a pending job after validating the recommendation against
    /// `manifest` and rejecting duplicate in-flight/active changes.
    pub fn create_job(
        &mut self,
        manifest: &AxionManifest,
        recommendation: Recommendation,
        total_units: u64,
        chunk_units: u64,
    ) -> Result<AdvisorJob, CompileError> {
        if chunk_units == 0 {
            return Err(CompileError::Validation(
                "advisor job chunk_units must be positive".to_string(),
            ));
        }
        if total_units == 0 {
            return Err(CompileError::Validation(
                "advisor job total_units must be positive".to_string(),
            ));
        }
        apply_recommendations(manifest, std::slice::from_ref(&recommendation))?;
        for existing in self.jobs.values() {
            if existing.table == recommendation.table
                && existing.change == recommendation.change
                && matches!(
                    existing.state,
                    AdvisorJobState::Pending
                        | AdvisorJobState::Building
                        | AdvisorJobState::Validating
                        | AdvisorJobState::Activating
                        | AdvisorJobState::Active
                )
            {
                return Err(CompileError::Validation(format!(
                    "advisor job {} already covers an active/queued identical change on table `{}`",
                    existing.id, existing.table
                )));
            }
        }
        let id = self.next_job_id;
        self.next_job_id = self.next_job_id.saturating_add(1);
        let tick = self.tick();
        let detail = format!(
            "table `{}` {}: {}",
            recommendation.table,
            recommendation.change_kind(),
            recommendation.reason
        );
        let job = AdvisorJob {
            id,
            table: recommendation.table.clone(),
            change: recommendation.change,
            reason: recommendation.reason,
            state: AdvisorJobState::Pending,
            total_units,
            completed_units: 0,
            chunk_units,
            steps: 0,
            created_tick: tick,
            updated_tick: tick,
            error: None,
            applied_fingerprint: None,
            rollback_manifest: None,
            audit: vec![AdvisorAuditEvent {
                tick,
                event: "created".to_string(),
                detail: detail.clone(),
            }],
        };
        push_bounded_audit(
            &mut self.audit,
            MAX_STATE_AUDIT_ENTRIES,
            tick,
            "created",
            format!("job {id}: {detail}"),
        );
        self.jobs.insert(id, job.clone());
        Ok(job)
    }

    pub fn start_building(&mut self, id: u64) -> Result<AdvisorJob, CompileError> {
        let job = self.job_mut(id)?;
        if job.state != AdvisorJobState::Pending {
            return Err(CompileError::Validation(format!(
                "job {id} is {} and cannot start building",
                job.state.as_str()
            )));
        }
        job.state = AdvisorJobState::Building;
        job.steps = job.steps.saturating_add(1);
        self.append_job_audit(id, "building", "started chunked backfill".to_string());
        Ok(self.job(id).cloned().unwrap())
    }

    /// Advances backfill progress by up to `chunk_units`. Transitions to
    /// `Validating` once all units are complete.
    pub fn record_progress(&mut self, id: u64, units: u64) -> Result<AdvisorJob, CompileError> {
        let job = self.job_mut(id)?;
        if job.state != AdvisorJobState::Building {
            return Err(CompileError::Validation(format!(
                "job {id} is {} and cannot record build progress",
                job.state.as_str()
            )));
        }
        let step = units.min(job.chunk_units).max(1);
        let remaining = job.total_units.saturating_sub(job.completed_units);
        let advance = step.min(remaining);
        job.completed_units = job.completed_units.saturating_add(advance);
        job.steps = job.steps.saturating_add(1);
        let done = job.completed_units >= job.total_units;
        if done {
            job.completed_units = job.total_units;
            job.state = AdvisorJobState::Validating;
        }
        let detail = format!(
            "progress {}/{} rows_units (chunk {})",
            job.completed_units, job.total_units, job.chunk_units
        );
        self.append_job_audit(
            id,
            if done { "backfill_complete" } else { "progress" },
            detail,
        );
        Ok(self.job(id).cloned().unwrap())
    }

    /// Records successful pre-activation validation and captures the rollback
    /// manifest. Transitions `Validating -> Activating`.
    pub fn mark_activating(
        &mut self,
        id: u64,
        rollback_manifest: AxionManifest,
    ) -> Result<AdvisorJob, CompileError> {
        let job = self.job_mut(id)?;
        if job.state != AdvisorJobState::Validating {
            return Err(CompileError::Validation(format!(
                "job {id} is {} and cannot begin activation",
                job.state.as_str()
            )));
        }
        job.state = AdvisorJobState::Activating;
        job.steps = job.steps.saturating_add(1);
        job.rollback_manifest = Some(rollback_manifest);
        self.append_job_audit(
            id,
            "validated",
            "manifest and engine preflight passed; activating".to_string(),
        );
        Ok(self.job(id).cloned().unwrap())
    }

    /// Records successful activation and updates the persisted active manifest.
    pub fn mark_active(
        &mut self,
        id: u64,
        target: &AxionManifest,
        fingerprint: u32,
    ) -> Result<AdvisorJob, CompileError> {
        let job = self.job_mut(id)?;
        if job.state != AdvisorJobState::Activating {
            return Err(CompileError::Validation(format!(
                "job {id} is {} and cannot activate",
                job.state.as_str()
            )));
        }
        job.state = AdvisorJobState::Active;
        job.completed_units = job.total_units;
        job.steps = job.steps.saturating_add(1);
        job.applied_fingerprint = Some(fingerprint);
        job.error = None;
        self.active_manifest = Some(target.clone());
        self.append_job_audit(
            id,
            "activated",
            format!(
                "manifest fingerprint {fingerprint:08x} ({})",
                crate::change_summary(&self.jobs[&id].change)
            ),
        );
        Ok(self.job(id).cloned().unwrap())
    }

    pub fn mark_cancelled(&mut self, id: u64) -> Result<AdvisorJob, CompileError> {
        let state = self
            .job(id)
            .ok_or_else(|| CompileError::Validation(format!("unknown advisor job {id}")))?
            .state;
        if !matches!(
            state,
            AdvisorJobState::Pending | AdvisorJobState::Building | AdvisorJobState::Validating
        ) {
            return Err(CompileError::Validation(format!(
                "job {id} is {} and cannot be cancelled before activation",
                state.as_str()
            )));
        }
        let job = self.job_mut(id)?;
        job.state = AdvisorJobState::Cancelled;
        job.steps = job.steps.saturating_add(1);
        job.error = None;
        self.append_job_audit(
            id,
            "cancelled",
            "pre-activation job cancelled; no engine artifacts to remove".to_string(),
        );
        self.append_job_audit(id, "cleanup", "cleanup complete".to_string());
        Ok(self.job(id).cloned().unwrap())
    }

    pub fn mark_rolled_back(
        &mut self,
        id: u64,
        rollback_manifest: Option<AxionManifest>,
    ) -> Result<AdvisorJob, CompileError> {
        let job = self.job_mut(id)?;
        job.state = AdvisorJobState::RolledBack;
        job.steps = job.steps.saturating_add(1);
        job.error = None;
        if let Some(manifest) = rollback_manifest {
            self.active_manifest = Some(manifest);
        }
        self.append_job_audit(id, "rolled_back", "activation rolled back".to_string());
        self.append_job_audit(id, "cleanup", "cleanup complete".to_string());
        Ok(self.job(id).cloned().unwrap())
    }

    pub fn mark_failed(
        &mut self,
        id: u64,
        error: String,
    ) -> Result<AdvisorJob, CompileError> {
        let job = self.job_mut(id)?;
        job.state = AdvisorJobState::Failed;
        job.steps = job.steps.saturating_add(1);
        job.error = Some(error.clone());
        self.append_job_audit(id, "failed", error);
        self.append_job_audit(id, "cleanup", "failed job cleaned up".to_string());
        Ok(self.job(id).cloned().unwrap())
    }

    fn job_mut(&mut self, id: u64) -> Result<&mut AdvisorJob, CompileError> {
        self.jobs
            .get_mut(&id)
            .ok_or_else(|| CompileError::Validation(format!("unknown advisor job {id}")))
    }

    pub fn encode(&self) -> Result<Vec<u8>, CompileError> {
        self.validate_state()?;
        let mut payload = Vec::new();
        put_u64(&mut payload, self.next_job_id);
        put_u64(&mut payload, self.logical_tick);
        match &self.active_manifest {
            Some(manifest) => {
                payload.push(1);
                let bytes = manifest.encode()?;
                put_bytes(&mut payload, &bytes);
            }
            None => payload.push(0),
        }
        write_stats(&mut payload, &self.stats);
        write_history(&mut payload, &self.history);

        put_u32(&mut payload, self.jobs.len() as u32);
        for (id, job) in &self.jobs {
            if *id != job.id {
                return Err(CompileError::Validation(format!(
                    "advisor job map key {id} does not match job id {}",
                    job.id
                )));
            }
            write_job(&mut payload, job)?;
        }
        write_audit(&mut payload, &self.audit);

        let mut out = Vec::with_capacity(HEADER_LEN + payload.len() + CHECKSUM_LEN);
        out.extend_from_slice(&ADVISOR_STATE_MAGIC);
        out.extend_from_slice(&ADVISOR_STATE_FORMAT_VERSION.to_le_bytes());
        let len = u32::try_from(payload.len())
            .map_err(|_| CompileError::Validation("advisor state too large".to_string()))?;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&payload);
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CompileError> {
        if bytes.len() > MAX_STATE_BYTES {
            return Err(CompileError::Validation(
                "advisor state exceeds size limit".to_string(),
            ));
        }
        if bytes.len() < HEADER_LEN + CHECKSUM_LEN {
            return Err(CompileError::Validation("truncated advisor state".to_string()));
        }
        if bytes[..4] != ADVISOR_STATE_MAGIC {
            return Err(CompileError::Validation(
                "invalid advisor state magic".to_string(),
            ));
        }
        let version = u16::from_le_bytes([bytes[4], bytes[5]]);
        if version != ADVISOR_STATE_FORMAT_VERSION {
            return Err(CompileError::Validation(format!(
                "unsupported advisor state format version {version}"
            )));
        }
        let payload_len = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
        let expected_len = HEADER_LEN
            .checked_add(payload_len)
            .and_then(|n| n.checked_add(CHECKSUM_LEN))
            .ok_or_else(|| CompileError::Validation("truncated advisor state".to_string()))?;
        if bytes.len() < expected_len {
            return Err(CompileError::Validation("truncated advisor state".to_string()));
        }
        if bytes.len() > expected_len {
            return Err(CompileError::Validation(
                "trailing bytes after advisor state".to_string(),
            ));
        }
        let checksum_at = HEADER_LEN + payload_len;
        let expected = crc32c(&bytes[..checksum_at]);
        let actual = u32::from_le_bytes([
            bytes[checksum_at],
            bytes[checksum_at + 1],
            bytes[checksum_at + 2],
            bytes[checksum_at + 3],
        ]);
        if expected != actual {
            return Err(CompileError::Validation(format!(
                "advisor state checksum mismatch (expected {expected:#010x}, got {actual:#010x})"
            )));
        }
        let mut r = Reader::new(&bytes[HEADER_LEN..checksum_at]);
        let next_job_id = r.read_u64()?;
        let logical_tick = r.read_u64()?;
        let active_manifest = match r.read_u8()? {
            0 => None,
            1 => {
                let raw = r.read_bytes()?;
                Some(AxionManifest::decode(raw)?)
            }
            tag => {
                return Err(CompileError::Validation(format!(
                    "invalid advisor active manifest tag {tag}"
                )))
            }
        };
        let stats = read_stats(&mut r)?;
        let history = read_history(&mut r)?;
        let job_count = r.read_count()?;
        if job_count > 65_536 {
            return Err(CompileError::Validation(
                "advisor job count exceeds limit".to_string(),
            ));
        }
        let mut jobs = BTreeMap::new();
        for _ in 0..job_count {
            let job = read_job(&mut r)?;
            if jobs.contains_key(&job.id) {
                return Err(CompileError::Validation(format!(
                    "duplicate advisor job id {}",
                    job.id
                )));
            }
            jobs.insert(job.id, job);
        }
        let audit = read_audit(&mut r, MAX_STATE_AUDIT_ENTRIES)?;
        if r.remaining() != 0 {
            return Err(CompileError::Validation(
                "trailing bytes in advisor state payload".to_string(),
            ));
        }
        let state = Self {
            next_job_id,
            logical_tick,
            active_manifest,
            stats,
            history,
            jobs,
            audit,
        };
        state.validate_state()?;
        Ok(state)
    }

    fn validate_state(&self) -> Result<(), CompileError> {
        if self.next_job_id == 0 {
            return Err(CompileError::Validation(
                "advisor next_job_id must be positive".to_string(),
            ));
        }
        if self.audit.len() > MAX_STATE_AUDIT_ENTRIES {
            return Err(CompileError::Validation(
                "advisor audit ring exceeds bound".to_string(),
            ));
        }
        if self.history.capacity == 0
            || self.history.capacity > crate::advisor::MAX_QUERY_HISTORY_CAPACITY
        {
            return Err(CompileError::Validation(
                "advisor query history capacity out of range".to_string(),
            ));
        }
        if self.history.entries.len() > self.history.capacity {
            return Err(CompileError::Validation(
                "advisor query history exceeds capacity".to_string(),
            ));
        }
        if let Some(manifest) = &self.active_manifest {
            manifest.validate()?;
        }
        let mut max_id = 0;
        for (id, job) in &self.jobs {
            if *id != job.id {
                return Err(CompileError::Validation(
                    "advisor job map key mismatch".to_string(),
                ));
            }
            if *id >= self.next_job_id {
                return Err(CompileError::Validation(
                    "advisor next_job_id must exceed existing job ids".to_string(),
                ));
            }
            max_id = max_id.max(*id);
            if job.table.is_empty() {
                return Err(CompileError::Validation(
                    "advisor job table must not be empty".to_string(),
                ));
            }
            if job.total_units == 0 || job.chunk_units == 0 {
                return Err(CompileError::Validation(
                    "advisor job units must be positive".to_string(),
                ));
            }
            if job.completed_units > job.total_units {
                return Err(CompileError::Validation(
                    "advisor job completed_units exceeds total_units".to_string(),
                ));
            }
            if job.audit.len() > MAX_JOB_AUDIT_ENTRIES {
                return Err(CompileError::Validation(
                    "advisor job audit exceeds bound".to_string(),
                ));
            }
        }
        let _ = max_id;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Canonical state encoding helpers
// ---------------------------------------------------------------------------

fn write_stats(out: &mut Vec<u8>, stats: &WorkloadStats) {
    write_u64_map(out, &stats.table_scans);
    write_u64_map(out, &stats.writes);
    write_u64_map(out, &stats.deletes);
    write_nested_u64_map(out, &stats.column_reads);
    write_nested_u64_map(out, &stats.filters);
    write_u64_map(out, &stats.cold_reads);
}

fn read_stats(r: &mut Reader<'_>) -> Result<WorkloadStats, CompileError> {
    Ok(WorkloadStats {
        table_scans: read_u64_map(r)?,
        writes: read_u64_map(r)?,
        deletes: read_u64_map(r)?,
        column_reads: read_nested_u64_map(r)?,
        filters: read_nested_u64_map(r)?,
        cold_reads: read_u64_map(r)?,
    })
}

fn write_u64_map(out: &mut Vec<u8>, map: &BTreeMap<String, u64>) {
    put_u32(out, map.len() as u32);
    for (key, value) in map {
        put_str(out, key);
        put_u64(out, *value);
    }
}

fn read_u64_map(r: &mut Reader<'_>) -> Result<BTreeMap<String, u64>, CompileError> {
    let count = r.read_count()?;
    let mut out = BTreeMap::new();
    let mut last: Option<String> = None;
    for _ in 0..count {
        let key = r.read_str()?;
        check_order(&mut last, &key, "stats key")?;
        let value = r.read_u64()?;
        out.insert(key, value);
    }
    Ok(out)
}

fn write_nested_u64_map(out: &mut Vec<u8>, map: &BTreeMap<String, BTreeMap<String, u64>>) {
    put_u32(out, map.len() as u32);
    for (table, columns) in map {
        put_str(out, table);
        write_u64_map(out, columns);
    }
}

fn read_nested_u64_map(
    r: &mut Reader<'_>,
) -> Result<BTreeMap<String, BTreeMap<String, u64>>, CompileError> {
    let count = r.read_count()?;
    let mut out = BTreeMap::new();
    let mut last: Option<String> = None;
    for _ in 0..count {
        let table = r.read_str()?;
        check_order(&mut last, &table, "stats table")?;
        let columns = read_u64_map(r)?;
        out.insert(table, columns);
    }
    Ok(out)
}

fn write_history(out: &mut Vec<u8>, history: &QueryHistory) {
    put_u32(out, history.capacity as u32);
    put_u64(out, history.next_seq);
    put_u32(out, history.entries.len() as u32);
    for record in &history.entries {
        put_u64(out, record.seq);
        put_str(out, &record.sql);
    }
}

fn read_history(r: &mut Reader<'_>) -> Result<QueryHistory, CompileError> {
    let capacity = r.read_u32()? as usize;
    if capacity == 0 || capacity > crate::advisor::MAX_QUERY_HISTORY_CAPACITY {
        return Err(CompileError::Validation(
            "advisor query history capacity out of range".to_string(),
        ));
    }
    let next_seq = r.read_u64()?;
    let count = r.read_count()?;
    if count > capacity {
        return Err(CompileError::Validation(
            "advisor query history count exceeds capacity".to_string(),
        ));
    }
    let mut entries = VecDeque::with_capacity(count);
    for _ in 0..count {
        let seq = r.read_u64()?;
        let sql = r.read_str()?;
        entries.push_back(QueryRecord { seq, sql });
    }
    Ok(QueryHistory {
        capacity,
        next_seq,
        entries,
    })
}

fn write_audit(out: &mut Vec<u8>, audit: &[AdvisorAuditEvent]) {
    put_u32(out, audit.len() as u32);
    for event in audit {
        write_audit_event(out, event);
    }
}

fn write_audit_event(out: &mut Vec<u8>, event: &AdvisorAuditEvent) {
    put_u64(out, event.tick);
    put_str(out, &event.event);
    put_str(out, &event.detail);
}

fn read_audit(r: &mut Reader<'_>, max: usize) -> Result<Vec<AdvisorAuditEvent>, CompileError> {
    let count = r.read_count()?;
    if count > max {
        return Err(CompileError::Validation(format!(
            "advisor audit entry count {count} exceeds limit {max}"
        )));
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(read_audit_event(r)?);
    }
    Ok(out)
}

fn read_audit_event(r: &mut Reader<'_>) -> Result<AdvisorAuditEvent, CompileError> {
    Ok(AdvisorAuditEvent {
        tick: r.read_u64()?,
        event: r.read_str()?,
        detail: r.read_str()?,
    })
}

fn write_job(out: &mut Vec<u8>, job: &AdvisorJob) -> Result<(), CompileError> {
    put_u64(out, job.id);
    put_str(out, &job.table);
    write_change(out, &job.change)?;
    put_str(out, &job.reason);
    out.push(job.state.to_tag());
    put_u64(out, job.total_units);
    put_u64(out, job.completed_units);
    put_u64(out, job.chunk_units);
    put_u64(out, job.steps);
    put_u64(out, job.created_tick);
    put_u64(out, job.updated_tick);
    write_opt_str(out, job.error.as_deref());
    match job.applied_fingerprint {
        Some(fp) => {
            out.push(1);
            out.extend_from_slice(&fp.to_le_bytes());
        }
        None => out.push(0),
    }
    match &job.rollback_manifest {
        Some(manifest) => {
            out.push(1);
            let bytes = manifest.encode()?;
            put_bytes(out, &bytes);
        }
        None => out.push(0),
    }
    write_audit(out, &job.audit);
    Ok(())
}

fn read_job(r: &mut Reader<'_>) -> Result<AdvisorJob, CompileError> {
    let id = r.read_u64()?;
    let table = r.read_str()?;
    let change = read_change(r)?;
    let reason = r.read_str()?;
    let state = AdvisorJobState::from_tag(r.read_u8()?)?;
    let total_units = r.read_u64()?;
    let completed_units = r.read_u64()?;
    let chunk_units = r.read_u64()?;
    let steps = r.read_u64()?;
    let created_tick = r.read_u64()?;
    let updated_tick = r.read_u64()?;
    let error = read_opt_str(r)?;
    let applied_fingerprint = match r.read_u8()? {
        0 => None,
        1 => Some(r.read_u32()?),
        tag => {
            return Err(CompileError::Validation(format!(
                "invalid advisory fingerprint tag {tag}"
            )))
        }
    };
    let rollback_manifest = match r.read_u8()? {
        0 => None,
        1 => {
            let raw = r.read_bytes()?;
            Some(AxionManifest::decode(raw)?)
        }
        tag => {
            return Err(CompileError::Validation(format!(
                "invalid advisor rollback manifest tag {tag}"
            )))
        }
    };
    let audit = read_audit(r, MAX_JOB_AUDIT_ENTRIES)?;
    Ok(AdvisorJob {
        id,
        table,
        change,
        reason,
        state,
        total_units,
        completed_units,
        chunk_units,
        steps,
        created_tick,
        updated_tick,
        error,
        applied_fingerprint,
        rollback_manifest,
        audit,
    })
}

fn layout_tag(layout: TableLayout) -> u8 {
    match layout {
        TableLayout::Row => 0,
        TableLayout::Columnar => 1,
        TableLayout::Hybrid => 2,
        TableLayout::Lakehouse => 3,
    }
}

fn layout_from_tag(tag: u8) -> Result<TableLayout, CompileError> {
    match tag {
        0 => Ok(TableLayout::Row),
        1 => Ok(TableLayout::Columnar),
        2 => Ok(TableLayout::Hybrid),
        3 => Ok(TableLayout::Lakehouse),
        _ => Err(CompileError::Validation(format!(
            "invalid advisor layout tag {tag}"
        ))),
    }
}

fn index_kind_tag(kind: IndexKind) -> u8 {
    match kind {
        IndexKind::Btree => 0,
        IndexKind::FullText => 1,
        IndexKind::Vector => 2,
        IndexKind::ZoneMap => 3,
    }
}

fn index_kind_from_tag(tag: u8) -> Result<IndexKind, CompileError> {
    match tag {
        0 => Ok(IndexKind::Btree),
        1 => Ok(IndexKind::FullText),
        2 => Ok(IndexKind::Vector),
        3 => Ok(IndexKind::ZoneMap),
        _ => Err(CompileError::Validation(format!(
            "invalid advisor index kind tag {tag}"
        ))),
    }
}

fn tier_tag(tier: TierKind) -> u8 {
    match tier {
        TierKind::Hot => 0,
        TierKind::Warm => 1,
        TierKind::Cold => 2,
    }
}

fn tier_from_tag(tag: u8) -> Result<TierKind, CompileError> {
    match tag {
        0 => Ok(TierKind::Hot),
        1 => Ok(TierKind::Warm),
        2 => Ok(TierKind::Cold),
        _ => Err(CompileError::Validation(format!(
            "invalid advisor tier tag {tag}"
        ))),
    }
}

fn write_change(out: &mut Vec<u8>, change: &ManifestChange) -> Result<(), CompileError> {
    match change {
        ManifestChange::SetLayout(layout) => {
            out.push(0);
            out.push(layout_tag(*layout));
        }
        ManifestChange::AddIndex(index) => {
            out.push(1);
            put_str(out, &index.name);
            out.push(index_kind_tag(index.kind));
            put_str_list(out, &index.columns);
            out.push(u8::from(index.unique));
            write_str_map(out, &index.parameters);
        }
        ManifestChange::AddProjection(projection) => {
            out.push(2);
            put_str(out, &projection.name);
            put_str_list(out, &projection.columns);
            out.push(layout_tag(projection.layout));
            out.push(u8::from(projection.materialized));
            write_opt_str(out, projection.filter.as_deref());
        }
        ManifestChange::SetTiering(tiering) => {
            out.push(3);
            out.push(tier_tag(tiering.hot));
            match tiering.warm {
                Some(tier) => {
                    out.push(1);
                    out.push(tier_tag(tier));
                }
                None => out.push(0),
            }
            match tiering.cold {
                Some(tier) => {
                    out.push(1);
                    out.push(tier_tag(tier));
                }
                None => out.push(0),
            }
        }
        ManifestChange::Compact => out.push(4),
    }
    Ok(())
}

fn read_change(r: &mut Reader<'_>) -> Result<ManifestChange, CompileError> {
    match r.read_u8()? {
        0 => Ok(ManifestChange::SetLayout(layout_from_tag(r.read_u8()?)?)),
        1 => {
            let name = r.read_str()?;
            let kind = index_kind_from_tag(r.read_u8()?)?;
            let columns = read_str_list(r)?;
            let unique = r.read_bool()?;
            let parameters = read_str_map(r)?;
            Ok(ManifestChange::AddIndex(IndexDescriptor {
                name,
                kind,
                columns,
                unique,
                parameters,
            }))
        }
        2 => {
            let name = r.read_str()?;
            let columns = read_str_list(r)?;
            let layout = layout_from_tag(r.read_u8()?)?;
            let materialized = r.read_bool()?;
            let filter = read_opt_str(r)?;
            Ok(ManifestChange::AddProjection(ProjectionDescriptor {
                name,
                columns,
                layout,
                materialized,
                filter,
            }))
        }
        3 => {
            let hot = tier_from_tag(r.read_u8()?)?;
            let warm = match r.read_u8()? {
                0 => None,
                1 => Some(tier_from_tag(r.read_u8()?)?),
                tag => {
                    return Err(CompileError::Validation(format!(
                        "invalid advisor warm tier tag {tag}"
                    )))
                }
            };
            let cold = match r.read_u8()? {
                0 => None,
                1 => Some(tier_from_tag(r.read_u8()?)?),
                tag => {
                    return Err(CompileError::Validation(format!(
                        "invalid advisor cold tier tag {tag}"
                    )))
                }
            };
            Ok(ManifestChange::SetTiering(TieringDescriptor {
                hot,
                warm,
                cold,
            }))
        }
        4 => Ok(ManifestChange::Compact),
        tag => Err(CompileError::Validation(format!(
            "invalid advisor change tag {tag}"
        ))),
    }
}

fn write_str_map(out: &mut Vec<u8>, map: &BTreeMap<String, String>) {
    put_u32(out, map.len() as u32);
    for (key, value) in map {
        put_str(out, key);
        put_str(out, value);
    }
}

fn read_str_map(r: &mut Reader<'_>) -> Result<BTreeMap<String, String>, CompileError> {
    let count = r.read_count()?;
    let mut out = BTreeMap::new();
    let mut last: Option<String> = None;
    for _ in 0..count {
        let key = r.read_str()?;
        check_order(&mut last, &key, "change parameter")?;
        let value = r.read_str()?;
        out.insert(key, value);
    }
    Ok(out)
}

fn put_str_list(out: &mut Vec<u8>, values: &[String]) {
    put_u32(out, values.len() as u32);
    for value in values {
        put_str(out, value);
    }
}

fn read_str_list(r: &mut Reader<'_>) -> Result<Vec<String>, CompileError> {
    let count = r.read_count()?;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(r.read_str()?);
    }
    Ok(out)
}

fn write_opt_str(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => {
            out.push(1);
            put_str(out, value);
        }
        None => out.push(0),
    }
}

fn read_opt_str(r: &mut Reader<'_>) -> Result<Option<String>, CompileError> {
    match r.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(r.read_str()?)),
        tag => Err(CompileError::Validation(format!(
            "invalid advisor option string tag {tag}"
        ))),
    }
}

fn check_order(
    last: &mut Option<String>,
    key: &str,
    what: &str,
) -> Result<(), CompileError> {
    if let Some(prev) = last {
        if key == prev.as_str() {
            return Err(CompileError::Validation(format!(
                "duplicate {what} `{key}` in advisor state"
            )));
        }
        if key < prev.as_str() {
            return Err(CompileError::Validation(format!(
                "non-canonical {what} order at `{key}` in advisor state"
            )));
        }
    }
    *last = Some(key.to_string());
    Ok(())
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], CompileError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| CompileError::Validation("truncated advisor state".to_string()))?;
        if end > self.bytes.len() {
            return Err(CompileError::Validation("truncated advisor state".to_string()));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, CompileError> {
        Ok(self.take(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32, CompileError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, CompileError> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_count(&mut self) -> Result<usize, CompileError> {
        let count = self.read_u32()? as usize;
        if count > self.remaining() {
            return Err(CompileError::Validation("truncated advisor state".to_string()));
        }
        Ok(count)
    }

    fn read_bool(&mut self) -> Result<bool, CompileError> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(CompileError::Validation(format!(
                "invalid advisor boolean tag {tag}"
            ))),
        }
    }

    fn read_bytes(&mut self) -> Result<&'a [u8], CompileError> {
        let len = self.read_u32()? as usize;
        if len > self.remaining() {
            return Err(CompileError::Validation("truncated advisor state".to_string()));
        }
        self.take(len)
    }

    fn read_str(&mut self) -> Result<String, CompileError> {
        let len = self.read_u32()? as usize;
        if len > MAX_STRING_BYTES {
            return Err(CompileError::Validation(format!(
                "advisor string length {len} exceeds limit"
            )));
        }
        if len > self.remaining() {
            return Err(CompileError::Validation("truncated advisor state".to_string()));
        }
        let raw = self.take(len)?;
        std::str::from_utf8(raw)
            .map(str::to_string)
            .map_err(|_| CompileError::Validation("invalid UTF-8 in advisor state".to_string()))
    }
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(
        out,
        u32::try_from(bytes.len()).expect("advisor byte slice length fits in u32"),
    );
    out.extend_from_slice(bytes);
}

fn put_str(out: &mut Vec<u8>, value: &str) {
    put_bytes(out, value.as_bytes());
}
