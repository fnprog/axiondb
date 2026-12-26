//! Versioned, deterministic `AxionManifest` (v1).
//!
//! A manifest is the compiled, checksummed description of a database: active
//! capabilities, tables (using the existing `axion-schema` `TableSchema` codec),
//! layouts, and minimal typed descriptors for indexes, projections, policies,
//! replication, tiering, and retention. All collections are ordered
//! canonically (`BTreeMap`/`BTreeSet` or descriptors sorted by name) so equal
//! manifests always produce identical bytes and fingerprints.
//!
//! Wire format (little-endian):
//!
//! ```text
//! "AXMF" | format_version u16 (=1) | payload_len u32 | payload | crc32c u32
//! ```
//!
//! The CRC32C covers the 10-byte header and the payload. Any structural change
//! to the payload bumps `format_version`; v1 readers fail closed on a newer
//! version instead of guessing. Extensible `extensions` maps on the manifest
//! and each table carry forward-compatible key/value metadata without a format
//! bump, and unknown extension keys are preserved round-trip.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub use axion_schema::TableSchema;

pub const MANIFEST_MAGIC: [u8; 4] = *b"AXMF";
pub const MANIFEST_FORMAT_VERSION: u16 = 1;
/// Every manifest wire version this build can read (oldest to newest).
pub const SUPPORTED_MANIFEST_FORMAT_VERSIONS: &[u16] = &[1];
const HEADER_LEN: usize = 10;
const CHECKSUM_LEN: usize = 4;
const MAX_STRING_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestError {
    InvalidMagic,
    UnsupportedVersion(u16),
    ChecksumMismatch { expected: u32, actual: u32 },
    Truncated,
    TrailingBytes,
    Malformed(String),
    Duplicate(String),
    Validation(String),
}

impl fmt::Display for ManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ManifestError::InvalidMagic => write!(f, "invalid AxionManifest magic"),
            ManifestError::UnsupportedVersion(v) => {
                write!(f, "unsupported AxionManifest format version {v}")
            }
            ManifestError::ChecksumMismatch { expected, actual } => write!(
                f,
                "AxionManifest checksum mismatch (expected {expected:#010x}, got {actual:#010x})"
            ),
            ManifestError::Truncated => write!(f, "truncated AxionManifest"),
            ManifestError::TrailingBytes => write!(f, "trailing bytes after AxionManifest"),
            ManifestError::Malformed(msg) => write!(f, "malformed AxionManifest: {msg}"),
            ManifestError::Duplicate(msg) => write!(f, "duplicate AxionManifest entry: {msg}"),
            ManifestError::Validation(msg) => write!(f, "invalid AxionManifest: {msg}"),
        }
    }
}

impl std::error::Error for ManifestError {}

/// One explicit wire-format migration step applied while decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestMigrationStep {
    pub from_version: u16,
    pub to_version: u16,
    pub description: String,
}

/// Result of running the manifest envelope migration pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestMigrationReport {
    pub original_version: u16,
    pub current_version: u16,
    pub applied: Vec<ManifestMigrationStep>,
}

impl ManifestMigrationReport {
    pub fn is_noop(&self) -> bool {
        self.applied.is_empty() && self.original_version == self.current_version
    }
}

/// Physical layout for a table. `Row` is the embedded default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TableLayout {
    #[default]
    Row,
    Columnar,
    Hybrid,
    /// External/object-store backed lakehouse tier.
    Lakehouse,
}

impl TableLayout {
    pub fn as_str(self) -> &'static str {
        match self {
            TableLayout::Row => "row",
            TableLayout::Columnar => "columnar",
            TableLayout::Hybrid => "hybrid",
            TableLayout::Lakehouse => "lakehouse",
        }
    }

    fn to_tag(self) -> u8 {
        match self {
            TableLayout::Row => 0,
            TableLayout::Columnar => 1,
            TableLayout::Hybrid => 2,
            TableLayout::Lakehouse => 3,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, ManifestError> {
        match tag {
            0 => Ok(TableLayout::Row),
            1 => Ok(TableLayout::Columnar),
            2 => Ok(TableLayout::Hybrid),
            3 => Ok(TableLayout::Lakehouse),
            _ => Err(ManifestError::Malformed(format!(
                "unsupported table layout tag {tag}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IndexKind {
    Btree,
    FullText,
    Vector,
    ZoneMap,
}

impl IndexKind {
    pub fn as_str(self) -> &'static str {
        match self {
            IndexKind::Btree => "btree",
            IndexKind::FullText => "fulltext",
            IndexKind::Vector => "vector",
            IndexKind::ZoneMap => "zonemap",
        }
    }

    fn to_tag(self) -> u8 {
        match self {
            IndexKind::Btree => 0,
            IndexKind::FullText => 1,
            IndexKind::Vector => 2,
            IndexKind::ZoneMap => 3,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, ManifestError> {
        match tag {
            0 => Ok(IndexKind::Btree),
            1 => Ok(IndexKind::FullText),
            2 => Ok(IndexKind::Vector),
            3 => Ok(IndexKind::ZoneMap),
            _ => Err(ManifestError::Malformed(format!(
                "unsupported index kind tag {tag}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDescriptor {
    pub name: String,
    pub kind: IndexKind,
    pub columns: Vec<String>,
    pub unique: bool,
    /// Index-specific knobs (e.g. vector dimensions); sorted on encode.
    pub parameters: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionDescriptor {
    pub name: String,
    pub columns: Vec<String>,
    pub layout: TableLayout,
    pub materialized: bool,
    pub filter: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PolicyKind {
    Rls,
    Conflict,
    Consistency,
}

impl PolicyKind {
    fn to_tag(self) -> u8 {
        match self {
            PolicyKind::Rls => 0,
            PolicyKind::Conflict => 1,
            PolicyKind::Consistency => 2,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, ManifestError> {
        match tag {
            0 => Ok(PolicyKind::Rls),
            1 => Ok(PolicyKind::Conflict),
            2 => Ok(PolicyKind::Consistency),
            _ => Err(ManifestError::Malformed(format!(
                "unsupported policy kind tag {tag}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDescriptor {
    pub name: String,
    pub kind: PolicyKind,
    pub expression: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReplicationMode {
    Sync,
    Async,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReadConsistency {
    Strong,
    Snapshot,
    FollowerRead,
    Local,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationDescriptor {
    pub mode: ReplicationMode,
    pub factor: u8,
    pub read_consistency: ReadConsistency,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TierKind {
    Hot,
    Warm,
    Cold,
}

impl TierKind {
    fn to_tag(self) -> u8 {
        match self {
            TierKind::Hot => 0,
            TierKind::Warm => 1,
            TierKind::Cold => 2,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, ManifestError> {
        match tag {
            0 => Ok(TierKind::Hot),
            1 => Ok(TierKind::Warm),
            2 => Ok(TierKind::Cold),
            _ => Err(ManifestError::Malformed(format!(
                "unsupported tier kind tag {tag}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TieringDescriptor {
    pub hot: TierKind,
    pub warm: Option<TierKind>,
    pub cold: Option<TierKind>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionDescriptor {
    pub max_rows: Option<u64>,
    pub max_age_secs: Option<u64>,
    pub erase_on_delete: bool,
}

/// Property-graph schema descriptor stored in manifest extensions under the
/// reserved `graph.<name>.*` namespace so v1 wire format stays unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphDescriptor {
    pub name: String,
    pub snapshot_path: String,
    pub node_labels: Vec<String>,
    pub edge_labels: Vec<String>,
}

/// Per-table manifest entry. Typed descriptors cover today's planning surface;
/// `extensions` carries forward-compatible metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableEntry {
    pub schema: TableSchema,
    pub layout: TableLayout,
    pub indexes: Vec<IndexDescriptor>,
    pub projections: Vec<ProjectionDescriptor>,
    pub policies: Vec<PolicyDescriptor>,
    pub replication: Option<ReplicationDescriptor>,
    pub tiering: Option<TieringDescriptor>,
    pub retention: Option<RetentionDescriptor>,
    pub extensions: BTreeMap<String, String>,
}

impl TableEntry {
    pub fn new(schema: TableSchema) -> Self {
        Self {
            schema,
            layout: TableLayout::Row,
            indexes: Vec::new(),
            projections: Vec::new(),
            policies: Vec::new(),
            replication: None,
            tiering: None,
            retention: None,
            extensions: BTreeMap::new(),
        }
    }

    pub fn with_layout(mut self, layout: TableLayout) -> Self {
        self.layout = layout;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AxionManifest {
    /// User schema/workload revision (0 when unset).
    pub schema_version: u32,
    pub capabilities: BTreeSet<String>,
    pub tables: BTreeMap<String, TableEntry>,
    pub extensions: BTreeMap<String, String>,
}

impl Default for AxionManifest {
    fn default() -> Self {
        Self::new()
    }
}

impl AxionManifest {
    pub const FORMAT_VERSION: u16 = MANIFEST_FORMAT_VERSION;

    pub fn new() -> Self {
        Self {
            schema_version: 0,
            capabilities: BTreeSet::new(),
            tables: BTreeMap::new(),
            extensions: BTreeMap::new(),
        }
    }

    /// Validates schemas, names, references, and duplicate descriptors.
    /// Canonical ordering is applied by [`Self::encode`], so callers may
    /// construct collections in any order.
    pub fn validate(&self) -> Result<(), ManifestError> {
        for cap in &self.capabilities {
            if cap.is_empty() || cap.trim() != cap {
                return Err(ManifestError::Validation(format!(
                    "invalid capability name `{cap}`"
                )));
            }
        }
        validate_extensions(&self.extensions, "manifest")?;
        let graphs = parse_graph_descriptors(&self.extensions)?;
        if !graphs.is_empty() && !self.capabilities.contains("graph") {
            return Err(ManifestError::Validation(
                "graph descriptors require capability `graph`".to_string(),
            ));
        }
        for (name, table) in &self.tables {
            if name.is_empty() {
                return Err(ManifestError::Validation(
                    "table name must not be empty".to_string(),
                ));
            }
            if table.schema.name != *name {
                return Err(ManifestError::Validation(format!(
                    "table key `{name}` does not match schema name `{}`",
                    table.schema.name
                )));
            }
            validate_schema(&table.schema)?;
            validate_extensions(&table.extensions, name)?;
            validate_table_descriptors(name, table)?;
        }
        Ok(())
    }

    /// Encodes the manifest deterministically (canonical order, CRC32C).
    pub fn encode(&self) -> Result<Vec<u8>, ManifestError> {
        self.validate()?;
        let payload = encode_payload(self);
        let total = HEADER_LEN + payload.len() + CHECKSUM_LEN;
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| ManifestError::Validation("manifest payload too large".to_string()))?;
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&MANIFEST_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&payload_len.to_le_bytes());
        out.extend_from_slice(&payload);
        let checksum = axion_hal::crc32c(&out);
        out.extend_from_slice(&checksum.to_le_bytes());
        Ok(out)
    }

    /// Strictly decodes and validates a canonical manifest envelope.
    ///
    /// Supported wire versions are migrated through the explicit envelope
    /// migration pipeline; unknown or newer versions fail closed.
    pub fn decode(bytes: &[u8]) -> Result<Self, ManifestError> {
        Self::decode_with_migration(bytes).map(|(manifest, _)| manifest)
    }

    /// Decodes a manifest and returns the migration report for its envelope.
    ///
    /// The v1 payload layout is unchanged today, so supported v1 inputs decode
    /// directly and report a zero-step migration. Future breaking payload
    /// changes add an explicit step to `MIGRATIONS` and bump
    /// `MANIFEST_FORMAT_VERSION`; older manifests are migrated in-memory
    /// before canonical validation.
    pub fn decode_with_migration(
        bytes: &[u8],
    ) -> Result<(Self, ManifestMigrationReport), ManifestError> {
        let original_version = inspect_envelope_version(bytes)?;
        if original_version == 0 || !SUPPORTED_MANIFEST_FORMAT_VERSIONS.contains(&original_version) {
            return Err(ManifestError::UnsupportedVersion(original_version));
        }
        if original_version > MANIFEST_FORMAT_VERSION {
            return Err(ManifestError::UnsupportedVersion(original_version));
        }
        let payload = verify_envelope_payload(bytes)?;
        let mut version = original_version;
        let mut payload_bytes = payload.to_vec();
        let mut applied = Vec::new();
        while version < MANIFEST_FORMAT_VERSION {
            let migration = MIGRATIONS
                .iter()
                .find(|migration| migration.from == version)
                .ok_or(ManifestError::UnsupportedVersion(version))?;
            payload_bytes = (migration.apply)(&payload_bytes)?;
            applied.push(ManifestMigrationStep {
                from_version: migration.from,
                to_version: migration.to,
                description: migration.description.to_string(),
            });
            version = migration.to;
        }
        if version != MANIFEST_FORMAT_VERSION {
            return Err(ManifestError::UnsupportedVersion(version));
        }
        let manifest = decode_payload(&payload_bytes)?;
        manifest.validate()?;
        let report = ManifestMigrationReport {
            original_version,
            current_version: version,
            applied,
        };
        Ok((manifest, report))
    }

    /// Runs the migration pipeline and re-encodes the canonical current bytes.
    pub fn migrate(bytes: &[u8]) -> Result<(Vec<u8>, ManifestMigrationReport), ManifestError> {
        let (manifest, report) = Self::decode_with_migration(bytes)?;
        Ok((manifest.encode()?, report))
    }

    /// CRC32C fingerprint of the canonical encoding.
    pub fn fingerprint(&self) -> Result<u32, ManifestError> {
        let bytes = self.encode()?;
        Ok(axion_hal::crc32c(&bytes))
    }

    /// Capabilities named by this manifest that are absent from `compiled`.
    /// Used by the facade to fail closed when a manifest requests a capability
    /// that was not compiled into the current profile.
    pub fn missing_capabilities<'a>(
        &self,
        compiled: impl IntoIterator<Item = &'a str>,
    ) -> Vec<String> {
        let set: BTreeSet<&str> = compiled.into_iter().collect();
        self.capabilities
            .iter()
            .filter(|cap| !set.contains(cap.as_str()))
            .cloned()
            .collect()
    }

    /// Adds/updates a property-graph descriptor in the reserved manifest
    /// extension namespace (`graph.<name>.*`) and ensures capability `graph`
    /// is requested. Existing descriptors for the same name are replaced.
    pub fn set_graph_descriptor(&mut self, descriptor: &GraphDescriptor) -> Result<(), ManifestError> {
        validate_graph_descriptor(descriptor)?;
        let prefix = format!("graph.{}.", descriptor.name);
        self.extensions.retain(|key, _| !key.starts_with(&prefix));
        self.extensions.insert(
            format!("{prefix}snapshot"),
            descriptor.snapshot_path.clone(),
        );
        for label in &descriptor.node_labels {
            self.extensions
                .insert(format!("{prefix}node.{label}"), "node".to_string());
        }
        for label in &descriptor.edge_labels {
            self.extensions
                .insert(format!("{prefix}edge.{label}"), "edge".to_string());
        }
        self.capabilities.insert("graph".to_string());
        Ok(())
    }

    /// Returns all property-graph descriptors in ascending name order.
    pub fn graph_descriptors(&self) -> Result<Vec<GraphDescriptor>, ManifestError> {
        parse_graph_descriptors(&self.extensions)
    }
}

struct EnvelopeMigration {
    from: u16,
    to: u16,
    description: &'static str,
    apply: fn(&[u8]) -> Result<Vec<u8>, ManifestError>,
}

/// Ordered wire-format migration chain. Structural payload changes append a
/// step here; v1 is the current format so the chain is intentionally empty.
const MIGRATIONS: &[EnvelopeMigration] = &[];

fn inspect_envelope_version(bytes: &[u8]) -> Result<u16, ManifestError> {
    if bytes.len() < HEADER_LEN + CHECKSUM_LEN {
        return Err(ManifestError::Truncated);
    }
    if bytes[..4] != MANIFEST_MAGIC {
        return Err(ManifestError::InvalidMagic);
    }
    Ok(u16::from_le_bytes([bytes[4], bytes[5]]))
}

fn verify_envelope_payload(bytes: &[u8]) -> Result<&[u8], ManifestError> {
    let payload_len = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
    let expected_len = HEADER_LEN
        .checked_add(payload_len)
        .and_then(|n| n.checked_add(CHECKSUM_LEN))
        .ok_or(ManifestError::Truncated)?;
    if bytes.len() < expected_len {
        return Err(ManifestError::Truncated);
    }
    if bytes.len() > expected_len {
        return Err(ManifestError::TrailingBytes);
    }
    let checksum_at = HEADER_LEN + payload_len;
    let expected = axion_hal::crc32c(&bytes[..checksum_at]);
    let actual = u32::from_le_bytes([
        bytes[checksum_at],
        bytes[checksum_at + 1],
        bytes[checksum_at + 2],
        bytes[checksum_at + 3],
    ]);
    if expected != actual {
        return Err(ManifestError::ChecksumMismatch { expected, actual });
    }
    Ok(&bytes[HEADER_LEN..checksum_at])
}

fn validate_graph_descriptor(descriptor: &GraphDescriptor) -> Result<(), ManifestError> {
    if descriptor.name.is_empty()
        || descriptor.name.trim() != descriptor.name
        || descriptor.name.contains('.')
        || descriptor.name.chars().any(char::is_whitespace)
    {
        return Err(ManifestError::Validation(format!(
            "invalid graph name `{}`",
            descriptor.name
        )));
    }
    if descriptor.snapshot_path.trim().is_empty() {
        return Err(ManifestError::Validation(format!(
            "graph `{}` snapshot path must not be empty",
            descriptor.name
        )));
    }
    for label in descriptor
        .node_labels
        .iter()
        .chain(descriptor.edge_labels.iter())
    {
        if label.is_empty() || label.trim() != label {
            return Err(ManifestError::Validation(format!(
                "graph `{}` has an invalid label `{label}`",
                descriptor.name
            )));
        }
    }
    Ok(())
}

fn parse_graph_descriptors(
    extensions: &BTreeMap<String, String>,
) -> Result<Vec<GraphDescriptor>, ManifestError> {
    struct Partial {
        snapshot: Option<String>,
        nodes: BTreeSet<String>,
        edges: BTreeSet<String>,
    }
    let mut partials: BTreeMap<String, Partial> = BTreeMap::new();
    for (key, _) in extensions {
        let Some(rest) = key.strip_prefix("graph.") else {
            continue;
        };
        let Some((name, field)) = rest.split_once('.') else {
            return Err(ManifestError::Malformed(format!(
                "invalid graph extension key `{key}`"
            )));
        };
        let entry = partials.entry(name.to_string()).or_insert_with(|| Partial {
            snapshot: None,
            nodes: BTreeSet::new(),
            edges: BTreeSet::new(),
        });
        if field == "snapshot" {
            entry.snapshot = Some(extensions[key].clone());
        } else if let Some(label) = field.strip_prefix("node.") {
            entry.nodes.insert(label.to_string());
        } else if let Some(label) = field.strip_prefix("edge.") {
            entry.edges.insert(label.to_string());
        } else {
            return Err(ManifestError::Malformed(format!(
                "unknown graph extension key `{key}`"
            )));
        }
    }
    let mut out = Vec::with_capacity(partials.len());
    for (name, partial) in partials {
        let descriptor = GraphDescriptor {
            name,
            snapshot_path: partial.snapshot.unwrap_or_default(),
            node_labels: partial.nodes.into_iter().collect(),
            edge_labels: partial.edges.into_iter().collect(),
        };
        validate_graph_descriptor(&descriptor)?;
        out.push(descriptor);
    }
    Ok(out)
}

fn validate_schema(schema: &TableSchema) -> Result<(), ManifestError> {
    if schema.name.is_empty() {
        return Err(ManifestError::Validation(
            "schema name must not be empty".to_string(),
        ));
    }
    if schema.id == 0 {
        return Err(ManifestError::Validation(format!(
            "table `{}` must have a positive id",
            schema.name
        )));
    }
    if schema.columns.is_empty() {
        return Err(ManifestError::Validation(format!(
            "table `{}` must define at least one column",
            schema.name
        )));
    }
    if schema.pk_idx >= schema.columns.len() {
        return Err(ManifestError::Validation(format!(
            "table `{}` primary key index {} out of range",
            schema.name, schema.pk_idx
        )));
    }
    let mut columns = BTreeSet::new();
    for column in &schema.columns {
        if column.name.is_empty() {
            return Err(ManifestError::Validation(format!(
                "table `{}` has an empty column name",
                schema.name
            )));
        }
        if !columns.insert(column.name.as_str()) {
            return Err(ManifestError::Duplicate(format!(
                "column `{}` in table `{}`",
                column.name, schema.name
            )));
        }
    }
    let mut index_names = BTreeSet::new();
    let mut index_ids = BTreeSet::new();
    for index in &schema.indexes {
        if index.name.is_empty() || !index_names.insert(index.name.as_str()) {
            return Err(ManifestError::Duplicate(format!(
                "schema index `{}` in table `{}`",
                index.name, schema.name
            )));
        }
        if !index_ids.insert(index.id) {
            return Err(ManifestError::Duplicate(format!(
                "schema index id {} in table `{}`",
                index.id, schema.name
            )));
        }
        if index
            .all_column_indices()
            .any(|idx| idx >= schema.columns.len())
        {
            return Err(ManifestError::Validation(format!(
                "schema index `{}` in table `{}` references a missing column",
                index.name, schema.name
            )));
        }
    }
    for fk in &schema.foreign_keys {
        // Foreign keys only need names to be present; table resolution is a
        // runtime catalog concern.
        if fk.name.is_empty() {
            return Err(ManifestError::Validation(format!(
                "table `{}` has an unnamed foreign key",
                schema.name
            )));
        }
    }
    Ok(())
}

fn validate_extensions(
    extensions: &BTreeMap<String, String>,
    owner: &str,
) -> Result<(), ManifestError> {
    for key in extensions.keys() {
        if key.is_empty() || key.trim() != key {
            return Err(ManifestError::Validation(format!(
                "invalid extension key `{key}` on `{owner}`"
            )));
        }
    }
    Ok(())
}

fn validate_table_descriptors(table_name: &str, entry: &TableEntry) -> Result<(), ManifestError> {
    let column_set: BTreeSet<&str> = entry
        .schema
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();

    let mut names = BTreeSet::new();
    for index in &entry.indexes {
        if index.name.is_empty() || !names.insert(index.name.as_str()) {
            return Err(ManifestError::Duplicate(format!(
                "index `{}` in table `{table_name}`",
                index.name
            )));
        }
        if index.columns.is_empty() {
            return Err(ManifestError::Validation(format!(
                "index `{}` in table `{table_name}` must reference at least one column",
                index.name
            )));
        }
        for col in &index.columns {
            if !column_set.contains(col.as_str()) {
                return Err(ManifestError::Validation(format!(
                    "index `{}` in table `{table_name}` references missing column `{col}`",
                    index.name
                )));
            }
        }
        for key in index.parameters.keys() {
            if key.is_empty() {
                return Err(ManifestError::Validation(format!(
                    "index `{}` in table `{table_name}` has an empty parameter key",
                    index.name
                )));
            }
        }
    }

    let mut projection_names = BTreeSet::new();
    for projection in &entry.projections {
        if projection.name.is_empty() || !projection_names.insert(projection.name.as_str()) {
            return Err(ManifestError::Duplicate(format!(
                "projection `{}` in table `{table_name}`",
                projection.name
            )));
        }
        if projection.columns.is_empty() {
            return Err(ManifestError::Validation(format!(
                "projection `{}` in table `{table_name}` must have at least one column",
                projection.name
            )));
        }
        for col in &projection.columns {
            if !column_set.contains(col.as_str()) {
                return Err(ManifestError::Validation(format!(
                    "projection `{}` in table `{table_name}` references missing column `{col}`",
                    projection.name
                )));
            }
        }
        if projection
            .filter
            .as_deref()
            .is_some_and(|filter| filter.trim().is_empty())
        {
            return Err(ManifestError::Validation(format!(
                "projection `{}` in table `{table_name}` has an empty filter",
                projection.name
            )));
        }
        if projection.materialized && projection.layout == TableLayout::Row {
            return Err(ManifestError::Validation(format!(
                "materialized projection `{}` in table `{table_name}` must use a columnar/hybrid/lakehouse layout",
                projection.name
            )));
        }
    }

    let mut policy_names = BTreeSet::new();
    for policy in &entry.policies {
        if policy.name.is_empty() || !policy_names.insert(policy.name.as_str()) {
            return Err(ManifestError::Duplicate(format!(
                "policy `{}` in table `{table_name}`",
                policy.name
            )));
        }
        if policy.expression.trim().is_empty() {
            return Err(ManifestError::Validation(format!(
                "policy `{}` in table `{table_name}` has an empty expression",
                policy.name
            )));
        }
    }

    if let Some(replication) = &entry.replication {
        if replication.factor == 0 {
            return Err(ManifestError::Validation(format!(
                "replication factor for table `{table_name}` must be at least 1"
            )));
        }
    }

    if let Some(tiering) = &entry.tiering {
        let mut tiers = vec![tiering.hot];
        if let Some(warm) = tiering.warm {
            tiers.push(warm);
        }
        if let Some(cold) = tiering.cold {
            tiers.push(cold);
        }
        let distinct: BTreeSet<u8> = tiers.iter().map(|tier| tier.to_tag()).collect();
        if distinct.len() != tiers.len() {
            return Err(ManifestError::Validation(format!(
                "tiering descriptor for table `{table_name}` lists a tier twice"
            )));
        }
    }

    if let Some(retention) = &entry.retention {
        if matches!(retention.max_rows, Some(0)) {
            return Err(ManifestError::Validation(format!(
                "retention max_rows for table `{table_name}` must be positive"
            )));
        }
        if matches!(retention.max_age_secs, Some(0)) {
            return Err(ManifestError::Validation(format!(
                "retention max_age_secs for table `{table_name}` must be positive"
            )));
        }
    }
    Ok(())
}

fn encode_payload(manifest: &AxionManifest) -> Vec<u8> {
    let mut out = Vec::new();
    put_u32(&mut out, manifest.schema_version);

    put_u32(&mut out, manifest.capabilities.len() as u32);
    for cap in &manifest.capabilities {
        put_str(&mut out, cap);
    }

    put_u32(&mut out, manifest.tables.len() as u32);
    for (name, entry) in &manifest.tables {
        write_table_entry(&mut out, name, entry);
    }

    write_extensions(&mut out, &manifest.extensions);
    out
}

fn write_table_entry(out: &mut Vec<u8>, name: &str, entry: &TableEntry) {
    put_str(out, name);
    let schema_bytes = entry.schema.encode();
    put_bytes(out, &schema_bytes);
    out.push(entry.layout.to_tag());

    let mut indexes: Vec<&IndexDescriptor> = entry.indexes.iter().collect();
    indexes.sort_by(|a, b| a.name.cmp(&b.name));
    put_u32(out, indexes.len() as u32);
    for index in indexes {
        put_str(out, &index.name);
        out.push(index.kind.to_tag());
        put_u32(out, index.columns.len() as u32);
        for col in &index.columns {
            put_str(out, col);
        }
        put_bool(out, index.unique);
        write_extensions(out, &index.parameters);
    }

    let mut projections: Vec<&ProjectionDescriptor> = entry.projections.iter().collect();
    projections.sort_by(|a, b| a.name.cmp(&b.name));
    put_u32(out, projections.len() as u32);
    for projection in projections {
        put_str(out, &projection.name);
        put_u32(out, projection.columns.len() as u32);
        for col in &projection.columns {
            put_str(out, col);
        }
        out.push(projection.layout.to_tag());
        put_bool(out, projection.materialized);
        match &projection.filter {
            Some(filter) => {
                out.push(1);
                put_str(out, filter);
            }
            None => out.push(0),
        }
    }

    let mut policies: Vec<&PolicyDescriptor> = entry.policies.iter().collect();
    policies.sort_by(|a, b| a.name.cmp(&b.name));
    put_u32(out, policies.len() as u32);
    for policy in policies {
        put_str(out, &policy.name);
        out.push(policy.kind.to_tag());
        put_str(out, &policy.expression);
    }

    match &entry.replication {
        Some(rep) => {
            out.push(1);
            out.push(match rep.mode {
                ReplicationMode::Sync => 0,
                ReplicationMode::Async => 1,
            });
            out.push(rep.factor);
            out.push(match rep.read_consistency {
                ReadConsistency::Strong => 0,
                ReadConsistency::Snapshot => 1,
                ReadConsistency::FollowerRead => 2,
                ReadConsistency::Local => 3,
            });
        }
        None => out.push(0),
    }

    match &entry.tiering {
        Some(tiering) => {
            out.push(1);
            out.push(tiering.hot.to_tag());
            write_opt_u8(out, tiering.warm.map(TierKind::to_tag));
            write_opt_u8(out, tiering.cold.map(TierKind::to_tag));
        }
        None => out.push(0),
    }

    match &entry.retention {
        Some(retention) => {
            out.push(1);
            write_opt_u64(out, retention.max_rows);
            write_opt_u64(out, retention.max_age_secs);
            put_bool(out, retention.erase_on_delete);
        }
        None => out.push(0),
    }

    write_extensions(out, &entry.extensions);
}

fn write_extensions(out: &mut Vec<u8>, extensions: &BTreeMap<String, String>) {
    put_u32(out, extensions.len() as u32);
    for (key, value) in extensions {
        put_str(out, key);
        put_str(out, value);
    }
}

fn write_opt_u8(out: &mut Vec<u8>, value: Option<u8>) {
    match value {
        Some(v) => {
            out.push(1);
            out.push(v);
        }
        None => out.push(0),
    }
}

fn write_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        None => out.push(0),
    }
}

fn decode_payload(payload: &[u8]) -> Result<AxionManifest, ManifestError> {
    let mut r = Reader::new(payload);
    let schema_version = r.read_u32()?;

    let caps_len = r.read_count()?;
    let mut capabilities = BTreeSet::new();
    let mut last_cap: Option<String> = None;
    for _ in 0..caps_len {
        let cap = r.read_str()?;
        check_order(&mut last_cap, &cap, "capability")?;
        capabilities.insert(cap);
    }

    let table_count = r.read_count()?;
    let mut tables = BTreeMap::new();
    let mut last_table: Option<String> = None;
    for _ in 0..table_count {
        let (name, entry) = read_table_entry(&mut r)?;
        if entry.schema.name != name {
            return Err(ManifestError::Validation(format!(
                "table key `{name}` does not match schema name `{}`",
                entry.schema.name
            )));
        }
        check_order(&mut last_table, &name, "table")?;
        tables.insert(name, entry);
    }

    let extensions = read_extensions(&mut r, "manifest")?;
    if r.remaining() != 0 {
        return Err(ManifestError::TrailingBytes);
    }
    Ok(AxionManifest {
        schema_version,
        capabilities,
        tables,
        extensions,
    })
}

fn read_table_entry(r: &mut Reader<'_>) -> Result<(String, TableEntry), ManifestError> {
    let name = r.read_str()?;
    let schema_bytes = r.read_bytes()?;
    let schema = TableSchema::decode(schema_bytes)
        .map_err(|err| ManifestError::Malformed(format!("invalid TableSchema: {err}")))?;
    let layout = TableLayout::from_tag(r.read_u8()?)?;

    let index_count = r.read_count()?;
    let mut indexes = Vec::with_capacity(index_count);
    let mut last_name: Option<String> = None;
    for _ in 0..index_count {
        let index_name = r.read_str()?;
        check_order(&mut last_name, &index_name, "index")?;
        let kind = IndexKind::from_tag(r.read_u8()?)?;
        let col_count = r.read_count()?;
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            columns.push(r.read_str()?);
        }
        let unique = r.read_bool()?;
        let parameters = read_extensions(r, "index")?;
        indexes.push(IndexDescriptor {
            name: index_name,
            kind,
            columns,
            unique,
            parameters,
        });
    }

    let projection_count = r.read_count()?;
    let mut projections = Vec::with_capacity(projection_count);
    last_name = None;
    for _ in 0..projection_count {
        let projection_name = r.read_str()?;
        check_order(&mut last_name, &projection_name, "projection")?;
        let col_count = r.read_count()?;
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            columns.push(r.read_str()?);
        }
        let projection_layout = TableLayout::from_tag(r.read_u8()?)?;
        let materialized = r.read_bool()?;
        let filter = match r.read_u8()? {
            0 => None,
            1 => Some(r.read_str()?),
            tag => {
                return Err(ManifestError::Malformed(format!(
                    "invalid projection filter option tag {tag}"
                )))
            }
        };
        projections.push(ProjectionDescriptor {
            name: projection_name,
            columns,
            layout: projection_layout,
            materialized,
            filter,
        });
    }

    let policy_count = r.read_count()?;
    let mut policies = Vec::with_capacity(policy_count);
    last_name = None;
    for _ in 0..policy_count {
        let policy_name = r.read_str()?;
        check_order(&mut last_name, &policy_name, "policy")?;
        let kind = PolicyKind::from_tag(r.read_u8()?)?;
        let expression = r.read_str()?;
        policies.push(PolicyDescriptor {
            name: policy_name,
            kind,
            expression,
        });
    }

    let replication = match r.read_u8()? {
        0 => None,
        1 => {
            let mode = match r.read_u8()? {
                0 => ReplicationMode::Sync,
                1 => ReplicationMode::Async,
                tag => {
                    return Err(ManifestError::Malformed(format!(
                        "unsupported replication mode tag {tag}"
                    )))
                }
            };
            let factor = r.read_u8()?;
            let read_consistency = match r.read_u8()? {
                0 => ReadConsistency::Strong,
                1 => ReadConsistency::Snapshot,
                2 => ReadConsistency::FollowerRead,
                3 => ReadConsistency::Local,
                tag => {
                    return Err(ManifestError::Malformed(format!(
                        "unsupported read consistency tag {tag}"
                    )))
                }
            };
            Some(ReplicationDescriptor {
                mode,
                factor,
                read_consistency,
            })
        }
        tag => {
            return Err(ManifestError::Malformed(format!(
                "invalid replication option tag {tag}"
            )))
        }
    };

    let tiering = match r.read_u8()? {
        0 => None,
        1 => {
            let hot = TierKind::from_tag(r.read_u8()?)?;
            let warm = r.read_opt_u8()?.map(TierKind::from_tag).transpose()?;
            let cold = r.read_opt_u8()?.map(TierKind::from_tag).transpose()?;
            Some(TieringDescriptor { hot, warm, cold })
        }
        tag => {
            return Err(ManifestError::Malformed(format!(
                "invalid tiering option tag {tag}"
            )))
        }
    };

    let retention = match r.read_u8()? {
        0 => None,
        1 => Some(RetentionDescriptor {
            max_rows: r.read_opt_u64()?,
            max_age_secs: r.read_opt_u64()?,
            erase_on_delete: r.read_bool()?,
        }),
        tag => {
            return Err(ManifestError::Malformed(format!(
                "invalid retention option tag {tag}"
            )))
        }
    };

    let extensions = read_extensions(r, &name)?;
    Ok((
        name,
        TableEntry {
            schema,
            layout,
            indexes,
            projections,
            policies,
            replication,
            tiering,
            retention,
            extensions,
        },
    ))
}

fn read_extensions(
    r: &mut Reader<'_>,
    owner: &str,
) -> Result<BTreeMap<String, String>, ManifestError> {
    let count = r.read_count()?;
    let mut map = BTreeMap::new();
    let mut last_key: Option<String> = None;
    for _ in 0..count {
        let key = r.read_str()?;
        check_order(&mut last_key, &key, "extension key")?;
        if key.is_empty() {
            return Err(ManifestError::Validation(format!(
                "extension key on `{owner}` must not be empty"
            )));
        }
        let value = r.read_str()?;
        map.insert(key, value);
    }
    Ok(map)
}

fn check_order(last: &mut Option<String>, name: &str, kind: &str) -> Result<(), ManifestError> {
    if let Some(prev) = last {
        if name == prev {
            return Err(ManifestError::Duplicate(format!("{kind} `{name}`")));
        }
        if name < prev.as_str() {
            return Err(ManifestError::Malformed(format!(
                "non-canonical {kind} order at `{name}`"
            )));
        }
    }
    *last = Some(name.to_string());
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

    fn take(&mut self, len: usize) -> Result<&'a [u8], ManifestError> {
        let end = self.pos.checked_add(len).ok_or(ManifestError::Truncated)?;
        if end > self.bytes.len() {
            return Err(ManifestError::Truncated);
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, ManifestError> {
        Ok(self.take(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32, ManifestError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, ManifestError> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_count(&mut self) -> Result<usize, ManifestError> {
        let count = self.read_u32()? as usize;
        if count > self.remaining() {
            return Err(ManifestError::Truncated);
        }
        Ok(count)
    }

    fn read_bool(&mut self) -> Result<bool, ManifestError> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(ManifestError::Malformed(format!(
                "invalid boolean tag {tag}"
            ))),
        }
    }

    fn read_opt_u8(&mut self) -> Result<Option<u8>, ManifestError> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.read_u8()?)),
            tag => Err(ManifestError::Malformed(format!(
                "invalid option tag {tag}"
            ))),
        }
    }

    fn read_opt_u64(&mut self) -> Result<Option<u64>, ManifestError> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.read_u64()?)),
            tag => Err(ManifestError::Malformed(format!(
                "invalid option tag {tag}"
            ))),
        }
    }

    fn read_bytes(&mut self) -> Result<&'a [u8], ManifestError> {
        let len = self.read_u32()? as usize;
        if len > self.remaining() {
            return Err(ManifestError::Truncated);
        }
        self.take(len)
    }

    fn read_str(&mut self) -> Result<String, ManifestError> {
        let len = self.read_u32()? as usize;
        if len > MAX_STRING_BYTES {
            return Err(ManifestError::Malformed(format!(
                "string length {len} exceeds limit"
            )));
        }
        if len > self.remaining() {
            return Err(ManifestError::Truncated);
        }
        let raw = self.take(len)?;
        std::str::from_utf8(raw)
            .map(str::to_string)
            .map_err(|_| ManifestError::Malformed("invalid UTF-8 string".to_string()))
    }
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(
        out,
        u32::try_from(bytes.len()).expect("manifest byte slice length fits in u32"),
    );
    out.extend_from_slice(bytes);
}

fn put_str(out: &mut Vec<u8>, value: &str) {
    put_bytes(out, value.as_bytes());
}

fn put_bool(out: &mut Vec<u8>, value: bool) {
    out.push(u8::from(value));
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_schema::{TextCollation, ColumnDef, ColumnType, IndexDef};

    fn sample_schema(name: &str) -> TableSchema {
        TableSchema {
            id: 1,
            name: name.to_string(),
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    col_type: ColumnType::Int,
                    nullable: false,
                    primary_key: true,
                    unique: true,
                    default: None,
                    generated: None,

                    collation: TextCollation::Binary,
},
                ColumnDef {
                    name: "body".to_string(),
                    col_type: ColumnType::Text,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: None,
                    generated: None,

                    collation: TextCollation::Binary,
},
            ],
            pk_idx: 0,
            indexes: vec![IndexDef {
                id: 1,
                name: "idx_body".to_string(),
                column_idx: 1,
                extra_column_indices: Vec::new(),
                unique: false,
                jsonb_path: None,
                expr_func: None,
                zone_map: false,

                collation: None,
}],
            next_index_id: 2,
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            valid_time: None,
            system_time: None,
        }
    }

    pub(super) fn sample_manifest() -> AxionManifest {
        let mut entry = TableEntry::new(sample_schema("docs")).with_layout(TableLayout::Hybrid);
        entry.indexes.push(IndexDescriptor {
            name: "docs_body_fts".to_string(),
            kind: IndexKind::FullText,
            columns: vec!["body".to_string()],
            unique: false,
            parameters: BTreeMap::from([("tokenizer".to_string(), "unicode".to_string())]),
        });
        entry.projections.push(ProjectionDescriptor {
            name: "docs_analytics".to_string(),
            columns: vec!["id".to_string(), "body".to_string()],
            layout: TableLayout::Columnar,
            materialized: true,
            filter: Some("id > 0".to_string()),
        });
        entry.policies.push(PolicyDescriptor {
            name: "tenant_rls".to_string(),
            kind: PolicyKind::Rls,
            expression: "tenant_id = current_tenant()".to_string(),
        });
        entry.replication = Some(ReplicationDescriptor {
            mode: ReplicationMode::Sync,
            factor: 3,
            read_consistency: ReadConsistency::FollowerRead,
        });
        entry.tiering = Some(TieringDescriptor {
            hot: TierKind::Hot,
            warm: Some(TierKind::Warm),
            cold: Some(TierKind::Cold),
        });
        entry.retention = Some(RetentionDescriptor {
            max_rows: Some(1_000),
            max_age_secs: Some(86_400),
            erase_on_delete: true,
        });
        entry
            .extensions
            .insert("future.hint".to_string(), "preserved".to_string());

        let mut manifest = AxionManifest::new();
        manifest.schema_version = 7;
        manifest.capabilities = BTreeSet::from([
            "embedded".to_string(),
            "search".to_string(),
            "analytics".to_string(),
        ]);
        manifest.tables.insert("docs".to_string(), entry);
        manifest
            .extensions
            .insert("generator".to_string(), "axion-test".to_string());
        manifest
    }

    #[test]
    fn roundtrip_preserves_everything() {
        let manifest = sample_manifest();
        manifest.validate().unwrap();
        let bytes = manifest.encode().unwrap();
        let decoded = AxionManifest::decode(&bytes).unwrap();
        assert_eq!(manifest, decoded);
        assert_eq!(manifest.encode().unwrap(), bytes);
        assert_eq!(
            manifest.fingerprint().unwrap(),
            decoded.fingerprint().unwrap()
        );
        assert_eq!(&bytes[..4], &MANIFEST_MAGIC);
        assert_eq!(
            u16::from_le_bytes([bytes[4], bytes[5]]),
            MANIFEST_FORMAT_VERSION
        );
    }

    #[test]
    fn tampering_is_rejected() {
        let manifest = sample_manifest();
        let bytes = manifest.encode().unwrap();

        let mut bad_payload = bytes.clone();
        bad_payload[HEADER_LEN] ^= 0x01;
        assert!(matches!(
            AxionManifest::decode(&bad_payload),
            Err(ManifestError::ChecksumMismatch { .. })
        ));

        let mut bad_checksum = bytes.clone();
        let last = bad_checksum.len() - 1;
        bad_checksum[last] ^= 0xff;
        assert!(matches!(
            AxionManifest::decode(&bad_checksum),
            Err(ManifestError::ChecksumMismatch { .. })
        ));

        let mut bad_magic = bytes.clone();
        bad_magic[0] = b'Z';
        assert!(matches!(
            AxionManifest::decode(&bad_magic),
            Err(ManifestError::InvalidMagic)
        ));

        let mut truncated = bytes.clone();
        truncated.pop();
        assert!(matches!(
            AxionManifest::decode(&truncated),
            Err(ManifestError::Truncated)
        ));

        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(matches!(
            AxionManifest::decode(&trailing),
            Err(ManifestError::TrailingBytes)
        ));
    }

    #[test]
    fn unsupported_version_is_rejected() {
        let bytes = sample_manifest().encode().unwrap();
        let mut future = bytes.clone();
        future[4..6].copy_from_slice(&(MANIFEST_FORMAT_VERSION + 1).to_le_bytes());
        // Recompute checksum so only the version gates decoding.
        let payload_len = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
        let checksum_at = HEADER_LEN + payload_len;
        future[checksum_at..checksum_at + 3].fill(0);
        assert_eq!(
            AxionManifest::decode(&future),
            Err(ManifestError::UnsupportedVersion(
                MANIFEST_FORMAT_VERSION + 1
            ))
        );
    }

    #[test]
    fn canonical_order_is_independent_of_insertion_order() {
        let mut a = sample_manifest();
        let mut b = sample_manifest();

        let entry_a = a.tables.get_mut("docs").unwrap();
        entry_a.indexes.push(IndexDescriptor {
            name: "a_first".to_string(),
            kind: IndexKind::Btree,
            columns: vec!["id".to_string()],
            unique: true,
            parameters: BTreeMap::new(),
        });
        entry_a.policies.push(PolicyDescriptor {
            name: "a_policy".to_string(),
            kind: PolicyKind::Conflict,
            expression: "lww".to_string(),
        });
        entry_a.policies.push(PolicyDescriptor {
            name: "z_policy".to_string(),
            kind: PolicyKind::Conflict,
            expression: "add".to_string(),
        });
        entry_a.extensions.insert("a".to_string(), "1".to_string());
        entry_a.extensions.insert("z".to_string(), "2".to_string());

        let entry_b = b.tables.get_mut("docs").unwrap();
        // Insert the same descriptors in the opposite order.
        entry_b.policies.push(PolicyDescriptor {
            name: "z_policy".to_string(),
            kind: PolicyKind::Conflict,
            expression: "add".to_string(),
        });
        entry_b.policies.push(PolicyDescriptor {
            name: "a_policy".to_string(),
            kind: PolicyKind::Conflict,
            expression: "lww".to_string(),
        });
        entry_b.indexes.push(IndexDescriptor {
            name: "a_first".to_string(),
            kind: IndexKind::Btree,
            columns: vec!["id".to_string()],
            unique: true,
            parameters: BTreeMap::new(),
        });
        entry_b.extensions.insert("z".to_string(), "2".to_string());
        entry_b.extensions.insert("a".to_string(), "1".to_string());

        assert_eq!(a.encode().unwrap(), b.encode().unwrap());
        assert_eq!(a.fingerprint().unwrap(), b.fingerprint().unwrap());
    }

    #[test]
    fn duplicate_entries_are_rejected_on_validation() {
        let mut manifest = sample_manifest();
        let entry = manifest.tables.get_mut("docs").unwrap();
        entry.indexes.push(entry.indexes[0].clone());
        assert!(matches!(
            manifest.validate(),
            Err(ManifestError::Duplicate(_))
        ));
        assert!(manifest.encode().is_err());

        let mut dup_column = sample_manifest();
        let schema = &mut dup_column.tables.get_mut("docs").unwrap().schema;
        let col = schema.columns[0].clone();
        schema.columns.push(col);
        assert!(matches!(
            dup_column.validate(),
            Err(ManifestError::Duplicate(_))
        ));

        let mut bad_name = sample_manifest();
        let entry = bad_name.tables.get_mut("docs").unwrap();
        entry.schema.name = "other".to_string();
        assert!(matches!(
            bad_name.validate(),
            Err(ManifestError::Validation(_))
        ));
    }

    #[test]
    fn decode_rejects_duplicate_and_unsorted_capabilities() {
        let mut payload = Vec::new();
        put_u32(&mut payload, 0);
        put_u32(&mut payload, 2);
        put_str(&mut payload, "embedded");
        put_str(&mut payload, "embedded");
        assert!(matches!(
            decode_payload(&payload),
            Err(ManifestError::Duplicate(_))
        ));

        let mut payload = Vec::new();
        put_u32(&mut payload, 0);
        put_u32(&mut payload, 2);
        put_str(&mut payload, "search");
        put_str(&mut payload, "embedded");
        assert!(matches!(
            decode_payload(&payload),
            Err(ManifestError::Malformed(_))
        ));
    }

    #[test]
    fn decode_rejects_duplicate_tables() {
        let entry = TableEntry::new(sample_schema("docs"));
        let mut payload = Vec::new();
        put_u32(&mut payload, 0);
        put_u32(&mut payload, 0);
        put_u32(&mut payload, 2);
        write_table_entry(&mut payload, "docs", &entry);
        write_table_entry(&mut payload, "docs", &entry);
        assert!(matches!(
            decode_payload(&payload),
            Err(ManifestError::Duplicate(_))
        ));
    }

    #[test]
    fn decode_rejects_unknown_layout_and_bad_utf8() {
        // Invalid UTF-8 in the payload bypassing checksum through the private decoder.
        let bytes = sample_manifest().encode().unwrap();
        let payload_len = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
        let mut corrupted = bytes[HEADER_LEN..HEADER_LEN + payload_len].to_vec();
        let last = corrupted.len() - 1;
        corrupted[last] = 0xff;
        assert!(matches!(
            decode_payload(&corrupted),
            Err(ManifestError::Malformed(_))
        ));

        // Synthetic payload with an unsupported layout tag (9).
        let mut payload = Vec::new();
        put_u32(&mut payload, 0);
        put_u32(&mut payload, 0);
        put_u32(&mut payload, 1);
        put_str(&mut payload, "t");
        put_bytes(&mut payload, &sample_schema("t").encode());
        payload.push(9);
        assert!(matches!(
            decode_payload(&payload),
            Err(ManifestError::Malformed(_))
        ));
    }

    #[test]
    fn missing_capabilities_reports_only_absent() {
        let manifest = sample_manifest();
        let missing = manifest.missing_capabilities(["embedded", "analytics"]);
        assert_eq!(missing, vec!["search".to_string()]);
        assert!(manifest
            .missing_capabilities(["embedded", "search", "analytics"])
            .is_empty());
    }

    #[test]
    fn empty_manifest_roundtrips() {
        let manifest = AxionManifest::new();
        let bytes = manifest.encode().unwrap();
        assert_eq!(AxionManifest::decode(&bytes).unwrap(), manifest);
    }

    #[test]
    fn graph_descriptor_and_capability_roundtrip() {
        let mut manifest = AxionManifest::new();
        let descriptor = GraphDescriptor {
            name: "social".to_string(),
            snapshot_path: "graph.snap".to_string(),
            node_labels: vec!["Company".to_string(), "Person".to_string()],
            edge_labels: vec!["KNOWS".to_string(), "WORKS_AT".to_string()],
        };
        manifest.set_graph_descriptor(&descriptor).unwrap();
        assert!(manifest.capabilities.contains("graph"));
        assert_eq!(manifest.graph_descriptors().unwrap(), vec![descriptor.clone()]);
        let bytes = manifest.encode().unwrap();
        let decoded = AxionManifest::decode(&bytes).unwrap();
        assert_eq!(decoded.graph_descriptors().unwrap(), vec![descriptor]);
        assert!(decoded.capabilities.contains("graph"));
        assert_eq!(decoded.missing_capabilities(["embedded"]), vec!["graph".to_string()]);
    }

    #[test]
    fn graph_descriptors_require_capability_and_valid_extensions() {
        let mut manifest = AxionManifest::new();
        manifest.extensions.insert(
            "graph.social.snapshot".to_string(),
            "graph.snap".to_string(),
        );
        assert!(matches!(
            manifest.validate(),
            Err(ManifestError::Validation(_))
        ));

        let mut bad = sample_manifest();
        bad.capabilities.insert("graph".to_string());
        bad.extensions
            .insert("graph.social.unknown".to_string(), "x".to_string());
        assert!(matches!(
            bad.validate(),
            Err(ManifestError::Malformed(_))
        ));

        let mut bad_name = AxionManifest::new();
        let descriptor = GraphDescriptor {
            name: "bad.name".to_string(),
            snapshot_path: "graph.snap".to_string(),
            node_labels: Vec::new(),
            edge_labels: Vec::new(),
        };
        assert!(bad_name.set_graph_descriptor(&descriptor).is_err());
    }
}

#[cfg(test)]
mod migration_tests {
    use super::tests::*;
    use super::*;

    #[test]
    fn v1_migration_pipeline_is_noop_and_canonical() {
        let manifest = sample_manifest();
        let bytes = manifest.encode().unwrap();
        assert_eq!(SUPPORTED_MANIFEST_FORMAT_VERSIONS, &[1]);
        let (decoded, report) = AxionManifest::decode_with_migration(&bytes).unwrap();
        assert_eq!(decoded, manifest);
        assert!(report.is_noop());
        assert_eq!(report.original_version, 1);
        assert_eq!(report.current_version, MANIFEST_FORMAT_VERSION);
        assert!(report.applied.is_empty());

        let (migrated, report) = AxionManifest::migrate(&bytes).unwrap();
        assert_eq!(migrated, bytes);
        assert!(report.is_noop());
        AxionManifest::decode(&migrated).unwrap();
    }

    #[test]
    fn unknown_or_future_versions_fail_closed() {
        let bytes = sample_manifest().encode().unwrap();
        for version in [0u16, MANIFEST_FORMAT_VERSION + 1, u16::MAX] {
            let mut candidate = bytes.clone();
            candidate[4..6].copy_from_slice(&version.to_le_bytes());
            let payload_len =
                u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
            let checksum_at = HEADER_LEN + payload_len;
            let crc = axion_hal::crc32c(&candidate[..checksum_at]);
            candidate[checksum_at..checksum_at + 4].copy_from_slice(&crc.to_le_bytes());
            assert!(matches!(
                AxionManifest::decode(&candidate),
                Err(ManifestError::UnsupportedVersion(v)) if v == version
            ));
            assert!(matches!(
                AxionManifest::migrate(&candidate),
                Err(ManifestError::UnsupportedVersion(v)) if v == version
            ));
        }
    }

    #[test]
    fn materialized_row_projection_is_rejected() {
        let mut manifest = sample_manifest();
        let entry = manifest.tables.get_mut("docs").unwrap();
        entry.projections[0].materialized = true;
        entry.projections[0].layout = TableLayout::Row;
        assert!(matches!(
            manifest.validate(),
            Err(ManifestError::Validation(_))
        ));
    }
}
