//! Optional deterministic search module for AxionDB.
//!
//! Provides a `std`-only document store with BM25 full-text indexing, exact or
//! centroid/IVF vector search with binary residual prefilters, metadata filters,
//! hybrid rank fusion, and checksummed snapshots over the HAL environment.

pub mod bm25;
pub mod filter_index;
pub mod graph;
pub mod index;
pub mod regex;
pub mod snapshot;
pub mod sql;
pub mod tokenize;
pub mod types;
pub mod vector;

pub use bm25::{Bm25Index, TextQuery};
pub use filter_index::{BitmapFilterIndex, Bitset};
pub use graph::{HnswConfig, HnswIndex, Quantization};
pub use index::SearchIndex;
pub use regex::Regex;
pub use snapshot::{
    decode_snapshot, encode_snapshot, SNAPSHOT_MAGIC, SNAPSHOT_VERSION, SNAPSHOT_VERSION_V1,
};
pub use tokenize::tokenize;
pub use types::{
    Bm25Params, DistanceMetric, Document, FacetBucket, FacetRequest, FacetResult, Filter,
    GeoPoint, HybridMethod, IvfConfig, QueryPlan, QueryStrategy, RegexQuery, Result, SearchError,
    SearchHit, SearchIndexConfig, SearchQuery,
};
pub use vector::VectorIndex;
