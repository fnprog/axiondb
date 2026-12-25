//! Shared search types: documents, filters, queries, hits, and configuration.

use std::collections::BTreeMap;
use std::fmt;

use axion_hal::IoError;
use axion_schema::{cmp_value, Value};

#[derive(Debug, Clone, PartialEq)]
pub enum SearchError {
    InvalidDocument(String),
    InvalidVector(String),
    InvalidVectorDim { expected: usize, got: usize },
    InvalidConfig(String),
    InvalidQuery(String),
    Io(IoError),
    CorruptSnapshot(String),
}

impl fmt::Display for SearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SearchError::InvalidDocument(msg) => write!(f, "invalid document: {msg}"),
            SearchError::InvalidVector(msg) => write!(f, "invalid vector: {msg}"),
            SearchError::InvalidVectorDim { expected, got } => {
                write!(f, "vector dimension mismatch: expected {expected}, got {got}")
            }
            SearchError::InvalidConfig(msg) => write!(f, "invalid search config: {msg}"),
            SearchError::InvalidQuery(msg) => write!(f, "invalid search query: {msg}"),
            SearchError::Io(err) => write!(f, "search storage error: {err}"),
            SearchError::CorruptSnapshot(msg) => write!(f, "corrupt search snapshot: {msg}"),
        }
    }
}

impl std::error::Error for SearchError {}

impl From<IoError> for SearchError {
    fn from(value: IoError) -> Self {
        SearchError::Io(value)
    }
}

pub type Result<T> = std::result::Result<T, SearchError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistanceMetric {
    Cosine,
    Dot,
    L2,
}

impl DistanceMetric {
    pub fn tag(self) -> u8 {
        match self {
            DistanceMetric::Cosine => 1,
            DistanceMetric::Dot => 2,
            DistanceMetric::L2 => 3,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(DistanceMetric::Cosine),
            2 => Ok(DistanceMetric::Dot),
            3 => Ok(DistanceMetric::L2),
            _ => Err(SearchError::CorruptSnapshot(format!(
                "unknown distance metric tag {tag}"
            ))),
        }
    }

    /// Similarity score where larger always means closer.
    pub fn score(self, a: &[f32], b: &[f32]) -> f64 {
        debug_assert_eq!(a.len(), b.len());
        match self {
            DistanceMetric::Cosine => {
                let mut dot = 0.0f64;
                let mut na = 0.0f64;
                let mut nb = 0.0f64;
                for (x, y) in a.iter().zip(b.iter()) {
                    let x = *x as f64;
                    let y = *y as f64;
                    dot += x * y;
                    na += x * x;
                    nb += y * y;
                }
                if na == 0.0 || nb == 0.0 {
                    0.0
                } else {
                    dot / (na.sqrt() * nb.sqrt())
                }
            }
            DistanceMetric::Dot => a
                .iter()
                .zip(b.iter())
                .map(|(x, y)| (*x as f64) * (*y as f64))
                .sum(),
            DistanceMetric::L2 => {
                let mut d = 0.0f64;
                for (x, y) in a.iter().zip(b.iter()) {
                    let diff = (*x as f64) - (*y as f64);
                    d += diff * diff;
                }
                -d.sqrt()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Document {
    pub id: String,
    pub text: Option<String>,
    pub vector: Option<Vec<f32>>,
    pub attributes: BTreeMap<String, Value>,
}

impl Document {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            text: None,
            vector: None,
            attributes: BTreeMap::new(),
        }
    }

    pub fn with_text(mut self, text: impl Into<String>) -> Self {
        self.text = Some(text.into());
        self
    }

    pub fn with_vector(mut self, vector: Vec<f32>) -> Self {
        self.vector = Some(vector);
        self
    }

    pub fn with_attribute(mut self, column: impl Into<String>, value: Value) -> Self {
        self.attributes.insert(column.into(), value);
        self
    }
}

/// A WGS84-style latitude/longitude point used by geospatial filters.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GeoPoint {
    pub lat: f64,
    pub lon: f64,
}

impl GeoPoint {
    pub fn new(lat: f64, lon: f64) -> Result<Self> {
        if !lat.is_finite() || !(-90.0..=90.0).contains(&lat) {
            return Err(SearchError::InvalidQuery(format!(
                "geo latitude must be finite and between -90 and 90, got {lat}"
            )));
        }
        if !lon.is_finite() || !(-180.0..=180.0).contains(&lon) {
            return Err(SearchError::InvalidQuery(format!(
                "geo longitude must be finite and between -180 and 180, got {lon}"
            )));
        }
        Ok(Self { lat, lon })
    }

    /// Parses a text attribute formatted as `"lat,lon"` (whitespace allowed around values).
    pub fn parse(text: &str) -> Option<Self> {
        let (lat, lon) = text.trim().split_once(',')?;
        let lat = lat.trim().parse::<f64>().ok()?;
        let lon = lon.trim().parse::<f64>().ok()?;
        Self::new(lat, lon).ok()
    }

    /// Great-circle distance in kilometers using the haversine formula.
    pub fn distance_km(self, other: GeoPoint) -> f64 {
        const EARTH_RADIUS_KM: f64 = 6371.0088;
        let lat1 = self.lat.to_radians();
        let lat2 = other.lat.to_radians();
        let dlat = lat2 - lat1;
        let dlon = (other.lon - self.lon).to_radians();
        let a = (dlat / 2.0).sin().powi(2)
            + lat1.cos() * lat2.cos() * (dlon / 2.0).sin().powi(2);
        2.0 * EARTH_RADIUS_KM * a.clamp(0.0, 1.0).sqrt().asin()
    }
}

fn geo_point_from_value(value: &Value) -> Option<GeoPoint> {
    match value {
        Value::Text(text) => GeoPoint::parse(text),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    Eq(String, Value),
    Ne(String, Value),
    Lt(String, Value),
    Le(String, Value),
    Gt(String, Value),
    Ge(String, Value),
    In(String, Vec<Value>),
    /// Matches text attributes containing a `"lat,lon"` point within `radius_km`.
    GeoRadius {
        column: String,
        center: GeoPoint,
        radius_km: f64,
    },
    /// Matches text attributes containing a `"lat,lon"` point inside an inclusive bbox.
    GeoBoundingBox {
        column: String,
        min: GeoPoint,
        max: GeoPoint,
    },
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
}

impl Filter {
    pub fn eq(column: impl Into<String>, value: Value) -> Self {
        Filter::Eq(column.into(), value)
    }

    pub fn ne(column: impl Into<String>, value: Value) -> Self {
        Filter::Ne(column.into(), value)
    }

    pub fn lt(column: impl Into<String>, value: Value) -> Self {
        Filter::Lt(column.into(), value)
    }

    pub fn le(column: impl Into<String>, value: Value) -> Self {
        Filter::Le(column.into(), value)
    }

    pub fn gt(column: impl Into<String>, value: Value) -> Self {
        Filter::Gt(column.into(), value)
    }

    pub fn ge(column: impl Into<String>, value: Value) -> Self {
        Filter::Ge(column.into(), value)
    }

    pub fn in_list(column: impl Into<String>, values: Vec<Value>) -> Self {
        Filter::In(column.into(), values)
    }

    pub fn geo_radius(
        column: impl Into<String>,
        center: GeoPoint,
        radius_km: f64,
    ) -> Result<Self> {
        let filter = Filter::GeoRadius {
            column: column.into(),
            center,
            radius_km,
        };
        filter.validate()?;
        Ok(filter)
    }

    pub fn geo_bbox(column: impl Into<String>, min: GeoPoint, max: GeoPoint) -> Result<Self> {
        let filter = Filter::GeoBoundingBox {
            column: column.into(),
            min,
            max,
        };
        filter.validate()?;
        Ok(filter)
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Filter::GeoRadius {
                center, radius_km, ..
            } => {
                GeoPoint::new(center.lat, center.lon)?;
                if !radius_km.is_finite() || *radius_km < 0.0 {
                    return Err(SearchError::InvalidQuery(
                        "geo radius must be finite and non-negative".to_string(),
                    ));
                }
                Ok(())
            }
            Filter::GeoBoundingBox { min, max, .. } => {
                let min = GeoPoint::new(min.lat, min.lon)?;
                let max = GeoPoint::new(max.lat, max.lon)?;
                if min.lat > max.lat || min.lon > max.lon {
                    return Err(SearchError::InvalidQuery(
                        "geo bounding box minimum must not exceed maximum".to_string(),
                    ));
                }
                Ok(())
            }
            Filter::And(filters) | Filter::Or(filters) => {
                for filter in filters {
                    filter.validate()?;
                }
                Ok(())
            }
            Filter::Not(filter) => filter.validate(),
            _ => Ok(()),
        }
    }

    pub fn and(filters: Vec<Filter>) -> Self {
        Filter::And(filters)
    }

    pub fn or(filters: Vec<Filter>) -> Self {
        Filter::Or(filters)
    }

    pub fn not(filter: Filter) -> Self {
        Filter::Not(Box::new(filter))
    }

    pub fn matches(&self, doc: &Document) -> bool {
        match self {
            Filter::Eq(column, value) => doc
                .attributes
                .get(column)
                .is_some_and(|v| cmp_value(v, value) == std::cmp::Ordering::Equal),
            Filter::Ne(column, value) => doc
                .attributes
                .get(column)
                .is_some_and(|v| cmp_value(v, value) != std::cmp::Ordering::Equal),
            Filter::Lt(column, value) => doc
                .attributes
                .get(column)
                .is_some_and(|v| cmp_value(v, value) == std::cmp::Ordering::Less),
            Filter::Le(column, value) => doc
                .attributes
                .get(column)
                .is_some_and(|v| cmp_value(v, value) != std::cmp::Ordering::Greater),
            Filter::Gt(column, value) => doc
                .attributes
                .get(column)
                .is_some_and(|v| cmp_value(v, value) == std::cmp::Ordering::Greater),
            Filter::Ge(column, value) => doc
                .attributes
                .get(column)
                .is_some_and(|v| cmp_value(v, value) != std::cmp::Ordering::Less),
            Filter::In(column, values) => doc.attributes.get(column).is_some_and(|v| {
                values
                    .iter()
                    .any(|candidate| cmp_value(v, candidate) == std::cmp::Ordering::Equal)
            }),
            Filter::GeoRadius {
                column,
                center,
                radius_km,
            } => {
                if !radius_km.is_finite() || *radius_km < 0.0 {
                    return false;
                }
                doc.attributes
                    .get(column)
                    .and_then(geo_point_from_value)
                    .is_some_and(|point| center.distance_km(point) <= *radius_km)
            }
            Filter::GeoBoundingBox { column, min, max } => {
                if min.lat > max.lat || min.lon > max.lon {
                    return false;
                }
                doc.attributes
                    .get(column)
                    .and_then(geo_point_from_value)
                    .is_some_and(|point| {
                        point.lat >= min.lat
                            && point.lat <= max.lat
                            && point.lon >= min.lon
                            && point.lon <= max.lon
                    })
            }
            Filter::And(filters) => filters.iter().all(|f| f.matches(doc)),
            Filter::Or(filters) => filters.iter().any(|f| f.matches(doc)),
            Filter::Not(filter) => !filter.matches(doc),
        }
    }
}

pub(crate) fn geo_value_matches(filter: &Filter, value: &Value) -> bool {
    match filter {
        Filter::GeoRadius {
            center, radius_km, ..
        } => {
            if !radius_km.is_finite() || *radius_km < 0.0 {
                return false;
            }
            geo_point_from_value(value)
                .is_some_and(|point| center.distance_km(point) <= *radius_km)
        }
        Filter::GeoBoundingBox { min, max, .. } => {
            if min.lat > max.lat || min.lon > max.lon {
                return false;
            }
            geo_point_from_value(value).is_some_and(|point| {
                point.lat >= min.lat
                    && point.lat <= max.lat
                    && point.lon >= min.lon
                    && point.lon <= max.lon
            })
        }
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum HybridMethod {
    Rrf { k: f64 },
    Weighted { vector_weight: f64, text_weight: f64 },
}

impl Default for HybridMethod {
    fn default() -> Self {
        HybridMethod::Rrf { k: 60.0 }
    }
}

impl HybridMethod {
    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            HybridMethod::Rrf { k } => {
                if !k.is_finite() || *k < 0.0 {
                    return Err(SearchError::InvalidQuery(
                        "RRF k must be finite and non-negative".to_string(),
                    ));
                }
            }
            HybridMethod::Weighted {
                vector_weight,
                text_weight,
            } => {
                if !vector_weight.is_finite()
                    || !text_weight.is_finite()
                    || *vector_weight < 0.0
                    || *text_weight < 0.0
                    || *vector_weight + *text_weight <= 0.0
                {
                    return Err(SearchError::InvalidQuery(
                        "hybrid weights must be finite, non-negative, and not both zero".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct SearchQuery {
    pub vector: Option<Vec<f32>>,
    pub text: Option<String>,
    pub filter: Option<Filter>,
    pub limit: usize,
    pub hybrid: HybridMethod,
}

impl Default for SearchQuery {
    fn default() -> Self {
        Self {
            vector: None,
            text: None,
            filter: None,
            limit: 10,
            hybrid: HybridMethod::default(),
        }
    }
}

impl SearchQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn by_vector(mut self, vector: Vec<f32>) -> Self {
        self.vector = Some(vector);
        self
    }

    pub fn by_text(mut self, text: impl Into<String>) -> Self {
        self.text = Some(text.into());
        self
    }

    pub fn filter(mut self, filter: Filter) -> Self {
        self.filter = Some(filter);
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub fn hybrid(mut self, hybrid: HybridMethod) -> Self {
        self.hybrid = hybrid;
        self
    }
}

/// Full-text regular expression query over document text.
#[derive(Debug, Clone, PartialEq)]
pub struct RegexQuery {
    pub pattern: String,
    pub case_insensitive: bool,
    pub filter: Option<Filter>,
    pub limit: usize,
}

impl Default for RegexQuery {
    fn default() -> Self {
        Self {
            pattern: String::new(),
            case_insensitive: true,
            filter: None,
            limit: 10,
        }
    }
}

impl RegexQuery {
    pub fn new(pattern: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
            ..Self::default()
        }
    }

    pub fn case_insensitive(mut self, case_insensitive: bool) -> Self {
        self.case_insensitive = case_insensitive;
        self
    }

    pub fn filter(mut self, filter: Filter) -> Self {
        self.filter = Some(filter);
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }
}

/// One deterministic facet counting request over metadata attributes.
#[derive(Debug, Clone, PartialEq)]
pub enum FacetRequest {
    /// Count attribute values, ordered by count descending then value ascending.
    Terms { column: String, limit: usize },
    /// Fixed-width numeric histogram over `[start, end)` with ascending buckets.
    Range {
        column: String,
        start: f64,
        end: f64,
        width: f64,
    },
}

impl FacetRequest {
    pub fn terms(column: impl Into<String>, limit: usize) -> Self {
        FacetRequest::Terms {
            column: column.into(),
            limit,
        }
    }

    pub fn range(column: impl Into<String>, start: f64, end: f64, width: f64) -> Self {
        FacetRequest::Range {
            column: column.into(),
            start,
            end,
            width,
        }
    }

    pub fn column(&self) -> &str {
        match self {
            FacetRequest::Terms { column, .. } | FacetRequest::Range { column, .. } => column,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            FacetRequest::Terms { limit, .. } => {
                if *limit == 0 {
                    return Err(SearchError::InvalidQuery(
                        "terms facet limit must be >= 1".to_string(),
                    ));
                }
                Ok(())
            }
            FacetRequest::Range {
                start,
                end,
                width,
                ..
            } => {
                if !start.is_finite() || !end.is_finite() || !width.is_finite() {
                    return Err(SearchError::InvalidQuery(
                        "range facet bounds and width must be finite".to_string(),
                    ));
                }
                if *width <= 0.0 {
                    return Err(SearchError::InvalidQuery(
                        "range facet width must be > 0".to_string(),
                    ));
                }
                if start >= end {
                    return Err(SearchError::InvalidQuery(
                        "range facet start must be < end".to_string(),
                    ));
                }
                let buckets = ((*end - *start) / *width).ceil();
                if !buckets.is_finite() || buckets < 1.0 || buckets > 1024.0 {
                    return Err(SearchError::InvalidQuery(
                        "range facet must produce between 1 and 1024 buckets".to_string(),
                    ));
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FacetBucket {
    pub key: Value,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FacetResult {
    pub column: String,
    pub buckets: Vec<FacetBucket>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryStrategy {
    /// Evaluate the attribute filter with bitmap indexes and restrict search candidates.
    FilterFirst,
    /// Run the search unfiltered and apply the filter to over-fetched results.
    SearchFirst,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPlan {
    pub strategy: QueryStrategy,
    pub filter_matches: usize,
    pub total_docs: usize,
    pub oversample: usize,
    /// Set when a search-first plan had too few filtered hits and fell back to filter-first.
    pub fallback: bool,
}

impl QueryPlan {
    pub(crate) fn for_query(
        total_docs: usize,
        filter_matches: usize,
        has_filter: bool,
        hybrid: bool,
    ) -> Self {
        // Hybrid fusion folds candidate ranks (and the score range for weighted
        // fusion), so filtering after fusion is not equivalent to fusing only
        // the filtered candidates. Always restrict the candidate set first.
        let (strategy, oversample) = if !has_filter {
            (QueryStrategy::SearchFirst, 1)
        } else if hybrid || filter_matches.saturating_mul(2) <= total_docs {
            (QueryStrategy::FilterFirst, 1)
        } else {
            (QueryStrategy::SearchFirst, 4)
        };
        Self {
            strategy,
            filter_matches,
            total_docs,
            oversample,
            fallback: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
    pub id: String,
    pub score: f64,
    pub vector_score: Option<f64>,
    pub text_score: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bm25Params {
    pub k1: f64,
    pub b: f64,
}

impl Default for Bm25Params {
    fn default() -> Self {
        Self { k1: 1.2, b: 0.75 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IvfConfig {
    /// `None` = exact flat scan; `Some(0)` = auto `ceil(sqrt(n))` clusters.
    pub clusters: Option<usize>,
    pub nprobe: usize,
    /// Candidates kept for exact reranking after the binary prefilter; `None` = auto.
    pub rerank: Option<usize>,
}

impl Default for IvfConfig {
    fn default() -> Self {
        Self {
            clusters: None,
            nprobe: 3,
            rerank: None,
        }
    }
}

impl IvfConfig {
    pub fn approximate(clusters: usize) -> Self {
        Self {
            clusters: Some(clusters),
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchIndexConfig {
    pub metric: DistanceMetric,
    pub bm25: Bm25Params,
    pub ivf: IvfConfig,
}

impl Default for SearchIndexConfig {
    fn default() -> Self {
        Self {
            metric: DistanceMetric::Cosine,
            bm25: Bm25Params::default(),
            ivf: IvfConfig::default(),
        }
    }
}

impl SearchIndexConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.bm25.k1.is_finite() || self.bm25.k1 < 0.0 {
            return Err(SearchError::InvalidConfig(
                "BM25 k1 must be finite and non-negative".to_string(),
            ));
        }
        if !self.bm25.b.is_finite() || !(0.0..=1.0).contains(&self.bm25.b) {
            return Err(SearchError::InvalidConfig(
                "BM25 b must be finite and between 0 and 1".to_string(),
            ));
        }
        if self.ivf.nprobe == 0 {
            return Err(SearchError::InvalidConfig(
                "IVF nprobe must be >= 1".to_string(),
            ));
        }
        if let Some(rerank) = self.ivf.rerank {
            if rerank == 0 {
                return Err(SearchError::InvalidConfig(
                    "IVF rerank must be >= 1".to_string(),
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_vector(vector: &[f32]) -> Result<()> {
    if vector.is_empty() {
        return Err(SearchError::InvalidVector(
            "vector must not be empty".to_string(),
        ));
    }
    if vector.iter().any(|v| !v.is_finite()) {
        return Err(SearchError::InvalidVector(
            "vector must contain only finite values".to_string(),
        ));
    }
    Ok(())
}
