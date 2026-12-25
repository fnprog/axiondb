//! Deterministic workload advisor prototype.
//!
//! Recommendations are pure functions of the manifest and caller-supplied
//! workload statistics; no wall clock, randomness, or map-order iteration.
//! Heuristics are intentionally simple and conservative.

use std::collections::{BTreeMap, BTreeSet};

use axion_manifest::{
    AxionManifest, IndexDescriptor, IndexKind, ProjectionDescriptor, TableLayout,
};

use crate::CompileError;

/// Aggregate workload counters supplied by the caller (for example from query
/// stats). Missing entries are treated as zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkloadStats {
    /// Row/table scan counts per table.
    pub table_scans: BTreeMap<String, u64>,
    /// Estimated write/mutation counts per table.
    pub writes: BTreeMap<String, u64>,
    /// Read counts per table and column.
    pub column_reads: BTreeMap<String, BTreeMap<String, u64>>,
    /// Filter predicate counts per table and column.
    pub filters: BTreeMap<String, BTreeMap<String, u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestChange {
    SetLayout(TableLayout),
    AddIndex(IndexDescriptor),
    AddProjection(ProjectionDescriptor),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recommendation {
    pub table: String,
    pub change: ManifestChange,
    pub reason: String,
}

const READ_HEAVY_MIN_SCANS: u64 = 1_000;
const COLUMNAR_MIN_SCANS: u64 = 10_000;
const FILTER_INDEX_MIN: u64 = 100;
const PROJECTION_MIN_READS: u64 = 100;
const PROJECTION_MIN_COLUMNS: usize = 2;
const PROJECTION_MAX_COLUMNS: usize = 4;

fn unique_name(base: String, taken: &BTreeSet<String>) -> String {
    if !taken.contains(&base) {
        return base;
    }
    let mut suffix = 2u64;
    loop {
        let candidate = format!("{base}_{suffix}");
        if !taken.contains(&candidate) {
            return candidate;
        }
        suffix += 1;
    }
}

/// Returns deterministic, validated-by-construction recommendations for
/// `manifest` under `stats`.
pub fn suggest(manifest: &AxionManifest, stats: &WorkloadStats) -> Vec<Recommendation> {
    let mut out = Vec::new();
    for (table, entry) in &manifest.tables {
        let column_names: BTreeSet<&str> = entry
            .schema
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        let pk_name = entry
            .schema
            .columns
            .get(entry.schema.pk_idx)
            .map(|column| column.name.as_str());
        let reads = stats.table_scans.get(table).copied().unwrap_or(0);
        let writes = stats.writes.get(table).copied().unwrap_or(0);

        // Layout: read-heavy tables benefit from a columnar projection path.
        if reads >= READ_HEAVY_MIN_SCANS
            && writes.saturating_mul(4) <= reads
            && entry.layout != TableLayout::Columnar
            && entry.layout != TableLayout::Lakehouse
        {
            let desired = if writes == 0 && reads >= COLUMNAR_MIN_SCANS {
                TableLayout::Columnar
            } else {
                TableLayout::Hybrid
            };
            if desired != entry.layout {
                out.push(Recommendation {
                    table: table.clone(),
                    change: ManifestChange::SetLayout(desired),
                    reason: format!(
                        "read-heavy workload ({reads} scans vs {writes} writes); `{}` layout avoids full row materialization",
                        desired.as_str()
                    ),
                });
            }
        }

        let mut taken_names: BTreeSet<String> = entry
            .schema
            .indexes
            .iter()
            .map(|index| index.name.clone())
            .chain(entry.indexes.iter().map(|index| index.name.clone()))
            .chain(entry.projections.iter().map(|projection| projection.name.clone()))
            .collect();

        // Secondary indexes on frequently filtered columns.
        if let Some(filters) = stats.filters.get(table) {
            for (column, count) in filters {
                if *count < FILTER_INDEX_MIN || !column_names.contains(column.as_str()) {
                    continue;
                }
                if Some(column.as_str()) == pk_name {
                    continue;
                }
                let covered = entry.indexes.iter().any(|index| {
                    index.columns.len() == 1 && index.columns[0] == *column
                }) || entry
                    .schema
                    .indexes
                    .iter()
                    .any(|index| index.column_count() == 1 && index.contains_column(
                        entry.schema.column_index(column).unwrap_or(usize::MAX),
                    ));
                if covered {
                    continue;
                }
                let name = unique_name(format!("adv_idx_{table}_{column}"), &taken_names);
                taken_names.insert(name.clone());
                out.push(Recommendation {
                    table: table.clone(),
                    change: ManifestChange::AddIndex(IndexDescriptor {
                        name,
                        kind: IndexKind::Btree,
                        columns: vec![column.clone()],
                        unique: false,
                        parameters: BTreeMap::new(),
                    }),
                    reason: format!(
                        "column `{column}` is filtered {count} times with no covering index"
                    ),
                });
            }
        }

        // Columnar projections for concentrated column reads.
        if reads >= READ_HEAVY_MIN_SCANS {
            if let Some(reads_by_column) = stats.column_reads.get(table) {
                let mut selected: Vec<(usize, String, u64)> = entry
                    .schema
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, column)| {
                        let count = reads_by_column.get(&column.name).copied().unwrap_or(0);
                        if count >= PROJECTION_MIN_READS {
                            Some((idx, column.name.clone(), count))
                        } else {
                            None
                        }
                    })
                    .collect();
                selected.sort_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(&b.0)));
                selected.truncate(PROJECTION_MAX_COLUMNS);
                selected.sort_by_key(|(idx, _, _)| *idx);
                if selected.len() >= PROJECTION_MIN_COLUMNS {
                    let columns: Vec<String> =
                        selected.iter().map(|(_, name, _)| name.clone()).collect();
                    let already = entry.projections.iter().any(|projection| {
                        let existing: BTreeSet<&str> =
                            projection.columns.iter().map(String::as_str).collect();
                        let wanted: BTreeSet<&str> =
                            columns.iter().map(String::as_str).collect();
                        projection.layout == TableLayout::Columnar && existing == wanted
                    });
                    if !already {
                        let total: u64 = selected.iter().map(|(_, _, count)| *count).sum();
                        let name = unique_name(format!("adv_proj_{table}"), &taken_names);
                        taken_names.insert(name.clone());
                        out.push(Recommendation {
                            table: table.clone(),
                            change: ManifestChange::AddProjection(ProjectionDescriptor {
                                name,
                                columns: columns.clone(),
                                layout: TableLayout::Columnar,
                                materialized: true,
                                filter: None,
                            }),
                            reason: format!(
                                "{} column reads hit {} columns; materialized columnar projection covers them",
                                total,
                                columns.len()
                            ),
                        });
                    }
                }
            }
        }
    }
    out
}

/// Applies recommendations to a clone of `manifest` and validates the result.
pub fn apply_recommendations(
    manifest: &AxionManifest,
    recommendations: &[Recommendation],
) -> Result<AxionManifest, CompileError> {
    let mut next = manifest.clone();
    for rec in recommendations {
        let entry = next.tables.get_mut(&rec.table).ok_or_else(|| {
            CompileError::Validation(format!(
                "recommendation targets unknown table `{}`",
                rec.table
            ))
        })?;
        match &rec.change {
            ManifestChange::SetLayout(layout) => entry.layout = *layout,
            ManifestChange::AddIndex(index) => entry.indexes.push(index.clone()),
            ManifestChange::AddProjection(projection) => {
                entry.projections.push(projection.clone())
            }
        }
    }
    next.validate()?;
    Ok(next)
}
