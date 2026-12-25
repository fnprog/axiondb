//! Deterministic Phase 3 schema/workload compiler for AxionDB.
//!
//! Compiles `.axion` schemas (and a SQL DDL subset) into a canonical
//! [`AxionManifest`], generated typed Rust code, and a compile report. This
//! crate is std-only and depends only on workspace path crates.

mod advisor;
mod apply;
mod attrs;
mod compile;
mod job;
mod sql;

use std::collections::BTreeSet;
use std::fmt;

use axion_codegen::CodegenError;
use axion_manifest::{AxionManifest, ManifestError};

pub use advisor::{
    analyze_sql, apply_recommendations, suggest, ManifestChange, QueryHistory, QueryRecord,
    Recommendation, WorkloadStats, WorkloadTracker, DEFAULT_QUERY_HISTORY_CAPACITY,
    MAX_QUERY_HISTORY_CAPACITY,
};
pub use apply::{
    apply_manifest, preflight_manifest_application, ManifestApplicationPlan,
};
pub use job::{
    AdvisorAuditEvent, AdvisorJob, AdvisorJobState, AdvisorState, AdvisorStatus,
    ADVISOR_STATE_FORMAT_VERSION, ADVISOR_STATE_MAGIC,
};
pub use sql::compile_sql_ddl;

/// Human-readable one-line summary of a manifest change (used by job/CLI output).
pub fn change_summary(change: &ManifestChange) -> String {
    match change {
        ManifestChange::SetLayout(layout) => format!("layout {}", layout.as_str()),
        ManifestChange::AddIndex(index) => {
            format!("index {} on [{}]", index.name, index.columns.join(", "))
        }
        ManifestChange::AddProjection(projection) => format!(
            "projection {} on [{}]",
            projection.name,
            projection.columns.join(", ")
        ),
        ManifestChange::SetTiering(tiering) => format!(
            "tiering hot={:?} warm={:?} cold={:?}",
            tiering.hot, tiering.warm, tiering.cold
        ),
        ManifestChange::Compact => "compaction".to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompileError {
    Parse(CodegenError),
    Manifest(ManifestError),
    Validation(String),
    Schema(String),
    Unsupported(String),
}

impl fmt::Display for CompileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompileError::Parse(err) => write!(f, "{err}"),
            CompileError::Manifest(err) => write!(f, "manifest error: {err}"),
            CompileError::Validation(msg) => write!(f, "schema validation error: {msg}"),
            CompileError::Schema(msg) => write!(f, "schema engine error: {msg}"),
            CompileError::Unsupported(msg) => write!(f, "unsupported: {msg}"),
        }
    }
}

impl std::error::Error for CompileError {}

impl From<CodegenError> for CompileError {
    fn from(err: CodegenError) -> Self {
        CompileError::Parse(err)
    }
}

impl From<ManifestError> for CompileError {
    fn from(err: ManifestError) -> Self {
        CompileError::Manifest(err)
    }
}

/// Compile report for one schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledSchema {
    pub manifest: AxionManifest,
    pub generated_rust: String,
    /// Sorted table names present in the manifest.
    pub tables: Vec<String>,
    pub capabilities: BTreeSet<String>,
    pub warnings: Vec<String>,
}

impl CompiledSchema {
    /// CRC32C fingerprint of the canonical manifest encoding.
    pub fn fingerprint(&self) -> Result<u32, ManifestError> {
        self.manifest.fingerprint()
    }

    /// Canonical manifest bytes.
    pub fn encode(&self) -> Result<Vec<u8>, ManifestError> {
        self.manifest.encode()
    }

    /// Manifest capabilities absent from `compiled`.
    pub fn missing_capabilities<'a>(
        &self,
        compiled: impl IntoIterator<Item = &'a str>,
    ) -> Vec<String> {
        self.manifest.missing_capabilities(compiled)
    }

    /// Fails closed when the manifest requests a capability absent from
    /// `compiled` (for example a profile or compiled feature set).
    pub fn validate_capabilities<'a>(
        &self,
        compiled: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), CompileError> {
        let missing = self.missing_capabilities(compiled);
        if missing.is_empty() {
            Ok(())
        } else {
            Err(CompileError::Unsupported(format!(
                "manifest requires uncompiled capabilities: {}",
                missing.join(", ")
            )))
        }
    }
}

/// Compiles a `.axion` schema source string into a deterministic manifest,
/// generated typed Rust, and compile report.
pub fn compile_schema(source: &str) -> Result<CompiledSchema, CompileError> {
    let parsed = axion_codegen::parse_schema(source)?;
    let (manifest, warnings) = compile::build_manifest(&parsed)?;
    let generated_rust = axion_codegen::generate_rust(&parsed);
    let tables = manifest.tables.keys().cloned().collect();
    let capabilities = manifest.capabilities.clone();
    Ok(CompiledSchema {
        manifest,
        generated_rust,
        tables,
        capabilities,
        warnings,
    })
}

/// Convenience wrapper returning only the compiled manifest.
pub fn compile_manifest(source: &str) -> Result<AxionManifest, CompileError> {
    compile_schema(source).map(|report| report.manifest)
}
