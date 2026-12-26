//! Deterministic workload advisor and query-history collection.
//!
//! Recommendations are pure functions of the manifest and caller-supplied
//! workload statistics; no wall clock, randomness, or map-order iteration.
//! Heuristics are intentionally simple and conservative.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use axion_manifest::{
    AxionManifest, IndexDescriptor, IndexKind, ProjectionDescriptor, TableLayout, TierKind,
    TieringDescriptor,
};
use axion_schema::IndexDef;

use crate::CompileError;

/// Aggregate workload counters supplied by the caller (for example from query
/// stats). Missing entries are treated as zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkloadStats {
    /// Row/table scan counts per table.
    pub table_scans: BTreeMap<String, u64>,
    /// Estimated write/mutation counts per table.
    pub writes: BTreeMap<String, u64>,
    /// Delete counts per table (compaction pressure).
    pub deletes: BTreeMap<String, u64>,
    /// Read counts per table and column.
    pub column_reads: BTreeMap<String, BTreeMap<String, u64>>,
    /// Filter predicate counts per table and column.
    pub filters: BTreeMap<String, BTreeMap<String, u64>>,
    /// Cold/lakehouse read counts per table (tiering pressure).
    pub cold_reads: BTreeMap<String, u64>,
}

impl WorkloadStats {
    /// Deterministically adds `other` into `self` with saturating counters.
    pub fn merge(&mut self, other: &WorkloadStats) {
        merge_flat_map(&mut self.table_scans, &other.table_scans);
        merge_flat_map(&mut self.writes, &other.writes);
        merge_flat_map(&mut self.deletes, &other.deletes);
        merge_flat_map(&mut self.cold_reads, &other.cold_reads);
        merge_nested_map(&mut self.column_reads, &other.column_reads);
        merge_nested_map(&mut self.filters, &other.filters);
    }

    /// Analyzes a single SQL string heuristically and adds its counters.
    pub fn record_sql(&mut self, sql: &str) {
        self.merge(&analyze_sql(sql));
    }

    /// Consumes structured EQP JSON from `EXPLAIN (FORMAT JSON)`.
    pub fn record_eqp_json(&mut self, json: &str) -> Result<(), CompileError> {
        let summary = axion_schema::parse_eqp_json(json).map_err(CompileError::Validation)?;
        if let Some(table) = &summary.table {
            match summary.operation.as_str() {
                "select" => {
                    *self.table_scans.entry(table.clone()).or_insert(0) += 1;
                    let cols = self.column_reads.entry(table.clone()).or_default();
                    for col in &summary.required_columns {
                        *cols.entry(col.clone()).or_insert(0) += 1;
                    }
                }
                "insert" | "update" => {
                    *self.writes.entry(table.clone()).or_insert(0) += 1;
                }
                "delete" | "erase" | "truncate" => {
                    *self.writes.entry(table.clone()).or_insert(0) += 1;
                    *self.deletes.entry(table.clone()).or_insert(0) += 1;
                }
                _ => {}
            }
        }
        Ok(())
    }
}

fn merge_flat_map(target: &mut BTreeMap<String, u64>, source: &BTreeMap<String, u64>) {
    for (key, value) in source {
        let entry = target.entry(key.clone()).or_insert(0);
        *entry = entry.saturating_add(*value);
    }
}

fn merge_nested_map(
    target: &mut BTreeMap<String, BTreeMap<String, u64>>,
    source: &BTreeMap<String, BTreeMap<String, u64>>,
) {
    for (table, columns) in source {
        let target_columns = target.entry(table.clone()).or_default();
        merge_flat_map(target_columns, columns);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryRecord {
    pub seq: u64,
    pub sql: String,
}

pub const DEFAULT_QUERY_HISTORY_CAPACITY: usize = 256;
pub const MAX_QUERY_HISTORY_CAPACITY: usize = 1_000_000;
const MAX_RECORDED_SQL_CHARS: usize = 4096;

/// Bounded deterministic FIFO ring of executed/analyzed SQL statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryHistory {
    pub(crate) capacity: usize,
    pub(crate) next_seq: u64,
    pub(crate) entries: VecDeque<QueryRecord>,
}

impl Default for QueryHistory {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_QUERY_HISTORY_CAPACITY,
            next_seq: 1,
            entries: VecDeque::new(),
        }
    }
}

impl QueryHistory {
    pub fn new(capacity: usize) -> Result<Self, CompileError> {
        if capacity == 0 || capacity > MAX_QUERY_HISTORY_CAPACITY {
            return Err(CompileError::Validation(format!(
                "query history capacity must be in 1..={MAX_QUERY_HISTORY_CAPACITY}"
            )));
        }
        Ok(Self {
            capacity,
            next_seq: 1,
            entries: VecDeque::new(),
        })
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn records(&self) -> &VecDeque<QueryRecord> {
        &self.entries
    }

    /// Records one non-empty SQL string, keeping at most `capacity` entries.
    pub fn record(&mut self, sql: &str) -> bool {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return false;
        }
        let bounded: String = trimmed.chars().take(MAX_RECORDED_SQL_CHARS).collect();
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.entries.push_back(QueryRecord { seq, sql: bounded });
        true
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

/// Query statistics + bounded history collected together for the advisor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadTracker {
    pub stats: WorkloadStats,
    pub history: QueryHistory,
}

impl Default for WorkloadTracker {
    fn default() -> Self {
        Self {
            stats: WorkloadStats::default(),
            history: QueryHistory::default(),
        }
    }
}

impl WorkloadTracker {
    pub fn with_history_capacity(capacity: usize) -> Result<Self, CompileError> {
        Ok(Self {
            stats: WorkloadStats::default(),
            history: QueryHistory::new(capacity)?,
        })
    }

    /// Records SQL into the bounded history and updates analyzed counters.
    pub fn record_sql(&mut self, sql: &str) -> bool {
        if !self.history.record(sql) {
            return false;
        }
        self.stats.record_sql(sql);
        true
    }

    /// Records EQP JSON produced by the schema engine into workload statistics.
    pub fn record_eqp_json(&mut self, json: &str) -> Result<(), CompileError> {
        self.stats.record_eqp_json(json)
    }

    pub fn merge_stats(&mut self, stats: &WorkloadStats) {
        self.stats.merge(stats);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestChange {
    SetLayout(TableLayout),
    AddIndex(IndexDescriptor),
    AddProjection(ProjectionDescriptor),
    SetTiering(TieringDescriptor),
    /// Runtime-only compaction request; does not mutate the manifest.
    Compact,
}

impl ManifestChange {
    pub fn kind(&self) -> &'static str {
        match self {
            ManifestChange::SetLayout(_) => "layout",
            ManifestChange::AddIndex(_) => "index",
            ManifestChange::AddProjection(_) => "projection",
            ManifestChange::SetTiering(_) => "tiering",
            ManifestChange::Compact => "compaction",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recommendation {
    pub table: String,
    pub change: ManifestChange,
    pub reason: String,
}

impl Recommendation {
    pub fn change_kind(&self) -> &'static str {
        self.change.kind()
    }
}

const READ_HEAVY_MIN_SCANS: u64 = 1_000;
const COLUMNAR_MIN_SCANS: u64 = 10_000;
const FILTER_INDEX_MIN: u64 = 100;
const PROJECTION_MIN_READS: u64 = 100;
const PROJECTION_MIN_COLUMNS: usize = 2;
const PROJECTION_MAX_COLUMNS: usize = 4;
const COLD_READ_MIN: u64 = 1_000;
const COMPACT_MIN_DELETES: u64 = 1_000;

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
        let deletes = stats.deletes.get(table).copied().unwrap_or(0);
        let cold_reads = stats.cold_reads.get(table).copied().unwrap_or(0);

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

        // Tiering: cold-read pressure requests hot/warm/cold tiering metadata.
        if cold_reads >= COLD_READ_MIN {
            let desired = TieringDescriptor {
                hot: TierKind::Hot,
                warm: Some(TierKind::Warm),
                cold: Some(TierKind::Cold),
            };
            if entry.tiering.as_ref() != Some(&desired) {
                out.push(Recommendation {
                    table: table.clone(),
                    change: ManifestChange::SetTiering(desired),
                    reason: format!(
                        "{cold_reads} cold reads; tier hot/warm/cold layout keeps hot rows local"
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

        // Compaction: high delete counts on a mutable table suggest rewriting segments.
        if deletes >= COMPACT_MIN_DELETES {
            out.push(Recommendation {
                table: table.clone(),
                change: ManifestChange::Compact,
                reason: format!(
                    "{deletes} deletes recorded; compaction reclaims deleted rows/segments"
                ),
            });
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
            ManifestChange::AddIndex(index) => {
                entry.indexes.push(index.clone());
                // Single-column B-tree/zone-map recommendations are also
                // physical schema indexes so apply_manifest materializes them.
                if index.columns.len() == 1
                    && matches!(index.kind, IndexKind::Btree | IndexKind::ZoneMap)
                    && !entry.schema.indexes.iter().any(|idx| idx.name == index.name)
                {
                    if let Some(column_idx) = entry.schema.column_index(&index.columns[0]) {
                        let id = entry.schema.next_index_id;
                        entry.schema.next_index_id = id.checked_add(1).ok_or_else(|| {
                            CompileError::Validation("index id overflow".to_string())
                        })?;
                        entry.schema.indexes.push(IndexDef {
                            id,
                            name: index.name.clone(),
                            column_idx,
                            extra_column_indices: Vec::new(),
                            unique: index.unique,
                            jsonb_path: None,
                            expr_func: None,
                            zone_map: index.kind == IndexKind::ZoneMap,
                            collation: None,
                        });
                    }
                }
            }
            ManifestChange::AddProjection(projection) => {
                entry.projections.push(projection.clone())
            }
            ManifestChange::SetTiering(tiering) => entry.tiering = Some(tiering.clone()),
            ManifestChange::Compact => {}
        }
    }
    next.validate()?;
    Ok(next)
}

// ---------------------------------------------------------------------------
// Deterministic SQL workload heuristic
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum SqlToken {
    Word(String),
    Str,
    Number,
    Punct(char),
}

fn tokenize_sql(sql: &str) -> Vec<SqlToken> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(SqlToken::Str);
            continue;
        }
        if b == b'"' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            let word = String::from_utf8_lossy(&bytes[start..i]).to_ascii_lowercase();
            if i < bytes.len() {
                i += 1;
            }
            out.push(SqlToken::Word(word));
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            let word = String::from_utf8_lossy(&bytes[start..i]).to_ascii_lowercase();
            out.push(SqlToken::Word(word));
            continue;
        }
        if b.is_ascii_digit() {
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            out.push(SqlToken::Number);
            continue;
        }
        out.push(SqlToken::Punct(b as char));
        i += 1;
    }
    out
}

fn word_at(tokens: &[SqlToken], idx: usize) -> Option<&str> {
    match tokens.get(idx) {
        Some(SqlToken::Word(word)) => Some(word.as_str()),
        _ => None,
    }
}

fn is_clause_keyword(word: &str) -> bool {
    matches!(
        word,
        "where"
            | "group"
            | "order"
            | "limit"
            | "offset"
            | "having"
            | "union"
            | "intersect"
            | "except"
            | "join"
            | "inner"
            | "left"
            | "right"
            | "full"
            | "cross"
            | "outer"
            | "on"
            | "window"
            | "for"
            | "values"
            | "set"
            | "returning"
    )
}

fn is_sql_keyword(word: &str) -> bool {
    is_clause_keyword(word)
        || matches!(
            word,
            "select"
                | "distinct"
                | "all"
                | "from"
                | "as"
                | "and"
                | "or"
                | "not"
                | "null"
                | "is"
                | "in"
                | "like"
                | "ilike"
                | "between"
                | "true"
                | "false"
                | "case"
                | "when"
                | "then"
                | "else"
                | "end"
                | "cast"
                | "collate"
                | "asc"
                | "desc"
                | "with"
                | "insert"
                | "into"
                | "update"
                | "delete"
                | "create"
                | "drop"
                | "alter"
                | "table"
                | "index"
                | "primary"
                | "key"
                | "default"
                | "check"
                | "unique"
                | "references"
                | "foreign"
                | "constraint"
                | "view"
                | "explain"
                | "analyze"
                | "begin"
                | "commit"
                | "rollback"
                | "savepoint"
                | "escape"
                | "exists"
                | "any"
                | "some"
        )
}

fn next_word(tokens: &[SqlToken], start: usize) -> Option<(usize, &str)> {
    (start..tokens.len()).find_map(|idx| word_at(tokens, idx).map(|word| (idx, word)))
}

fn previous_word_is_as(tokens: &[SqlToken], idx: usize) -> bool {
    idx > 0 && word_at(tokens, idx - 1) == Some("as")
}

fn next_is_open_paren(tokens: &[SqlToken], idx: usize) -> bool {
    matches!(tokens.get(idx + 1), Some(SqlToken::Punct('(')))
}

fn next_is_dot(tokens: &[SqlToken], idx: usize) -> bool {
    matches!(tokens.get(idx + 1), Some(SqlToken::Punct('.')))
}

fn collect_where_columns(
    tokens: &[SqlToken],
    start: usize,
    end: usize,
    columns: &mut BTreeSet<String>,
) {
    let mut idx = start;
    while idx < end {
        let Some(word) = word_at(tokens, idx) else {
            idx += 1;
            continue;
        };
        if is_sql_keyword(word)
            || next_is_open_paren(tokens, idx)
            || next_is_dot(tokens, idx)
            || previous_word_is_as(tokens, idx)
        {
            idx += 1;
            continue;
        }
        columns.insert(word.to_string());
        idx += 1;
    }
}

fn analyze_select(tokens: &[SqlToken], stats: &mut WorkloadStats) {
    let Some(from_idx) = (0..tokens.len()).find(|&idx| word_at(tokens, idx) == Some("from"))
    else {
        return;
    };
    let mut tables = Vec::new();
    let mut push_table = |name: &str| {
        if !tables.iter().any(|existing: &String| existing == name) {
            tables.push(name.to_string());
        }
    };
    // First table after FROM (handles comma-separated tables and aliases).
    let mut idx = from_idx + 1;
    while idx < tokens.len() {
        let Some((word_idx, word)) = next_word(tokens, idx) else {
            break;
        };
        if is_clause_keyword(word) {
            break;
        }
        if word == "as" {
            idx = word_idx + 2;
            continue;
        }
        if matches!(tokens.get(word_idx), Some(SqlToken::Word(_))) {
            push_table(word);
            // Skip alias if it directly follows.
            if let Some(next) = word_at(tokens, word_idx + 1) {
                if !is_clause_keyword(next) && next != "as" {
                    idx = word_idx + 2;
                    continue;
                }
            }
            idx = word_idx + 1;
        } else {
            idx = word_idx + 1;
        }
        if idx < tokens.len() && matches!(tokens.get(idx), Some(SqlToken::Punct(','))) {
            idx += 1;
            continue;
        }
        break;
    }
    // JOIN targets.
    idx = from_idx + 1;
    while idx < tokens.len() {
        if word_at(tokens, idx) == Some("join") {
            if let Some((word_idx, word)) = next_word(tokens, idx + 1) {
                if !matches!(tokens.get(word_idx), Some(SqlToken::Punct('('))) {
                    push_table(word);
                    idx = word_idx;
                }
            }
        }
        idx += 1;
    }
    if tables.is_empty() {
        return;
    }
    for table in &tables {
        *stats.table_scans.entry(table.clone()).or_insert(0) += 1;
    }
    let primary = tables[0].clone();

    // Projection columns between SELECT and FROM (skip functions/aliases).
    let projection_start = (0..from_idx)
        .find(|&idx| word_at(tokens, idx) == Some("select"))
        .map(|idx| idx + 1)
        .unwrap_or(0);
    let mut columns = BTreeSet::new();
    for idx in projection_start..from_idx {
        let Some(word) = word_at(tokens, idx) else {
            continue;
        };
        if is_sql_keyword(word)
            || next_is_open_paren(tokens, idx)
            || next_is_dot(tokens, idx)
            || previous_word_is_as(tokens, idx)
        {
            continue;
        }
        columns.insert(word.to_string());
    }
    let where_end = (from_idx + 1..tokens.len())
        .find(|&idx| {
            let word = word_at(tokens, idx);
            matches!(
                word,
                Some("group" | "order" | "limit" | "offset" | "having" | "union" | "intersect" | "except")
            )
        })
        .unwrap_or(tokens.len());
    if let Some(where_idx) = (from_idx..where_end).find(|&idx| word_at(tokens, idx) == Some("where"))
    {
        collect_where_columns(tokens, where_idx + 1, where_end, &mut columns);
        let mut filters = BTreeSet::new();
        for idx in (where_idx + 1)..where_end {
            let Some(word) = word_at(tokens, idx) else {
                continue;
            };
            if is_sql_keyword(word)
                || next_is_open_paren(tokens, idx)
                || next_is_dot(tokens, idx)
                || previous_word_is_as(tokens, idx)
            {
                continue;
            }
            filters.insert(word.to_string());
        }
        for column in filters {
            *stats
                .filters
                .entry(primary.clone())
                .or_default()
                .entry(column)
                .or_insert(0) += 1;
        }
    }
    for column in columns {
        *stats
            .column_reads
            .entry(primary.clone())
            .or_default()
            .entry(column)
            .or_insert(0) += 1;
    }
}

fn analyze_statement(tokens: &[SqlToken], stats: &mut WorkloadStats) {
    let Some((_, first)) = next_word(tokens, 0) else {
        return;
    };
    match first {
        "select" => analyze_select(tokens, stats),
        "insert" => {
            if let Some(into_idx) =
                (0..tokens.len()).find(|&idx| word_at(tokens, idx) == Some("into"))
            {
                if let Some((_, table)) = next_word(tokens, into_idx + 1) {
                    if !is_sql_keyword(table) {
                        *stats.writes.entry(table.to_string()).or_insert(0) += 1;
                    }
                }
            }
        }
        "update" => {
            if let Some((word_idx, table)) = next_word(tokens, 1) {
                if table != "or" && !is_sql_keyword(table) {
                    let _ = word_idx;
                    *stats.writes.entry(table.to_string()).or_insert(0) += 1;
                }
            }
        }
        "delete" => {
            if let Some(from_idx) = (0..tokens.len()).find(|&idx| word_at(tokens, idx) == Some("from"))
            {
                if let Some((_, table)) = next_word(tokens, from_idx + 1) {
                    if !is_sql_keyword(table) {
                        let table = table.to_string();
                        *stats.writes.entry(table.clone()).or_insert(0) += 1;
                        *stats.deletes.entry(table).or_insert(0) += 1;
                    }
                }
            }
        }
        _ => {}
    }
}

/// Deterministic heuristic extraction of table scans/writes/filters/columns.
pub fn analyze_sql(sql: &str) -> WorkloadStats {
    let mut stats = WorkloadStats::default();
    let tokens = tokenize_sql(sql);
    let mut start = 0;
    for idx in 0..=tokens.len() {
        let boundary = idx == tokens.len() || matches!(tokens.get(idx), Some(SqlToken::Punct(';')));
        if boundary {
            if start < idx {
                analyze_statement(&tokens[start..idx], &mut stats);
            }
            start = idx + 1;
        }
    }
    stats
}
