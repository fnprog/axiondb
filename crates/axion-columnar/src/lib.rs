//! Arrow-layout columnar buffers, `.axcol` segments, and vectorized execution (`axion-columnar`).

pub mod array;
pub mod exec;
pub mod export;
pub mod expr;
pub mod join;
pub mod segment;
pub mod selection;
pub mod sort;

pub use array::{ColumnArray, ColumnBatch, NullBitmap};
pub use exec::{
    aggregate, filter_batch, filter_batch_expr, filter_bitmap, filter_bitmap_expr,
    group_by_aggregate, hash_group_by_aggregate, try_filter_batch_expr, try_filter_bitmap_expr,
    AggFunc, ColumnPredicate, CompareOp, FilterExpr,
};
pub use export::{pivot_rows_to_batch, TableColumnarExport};
pub use expr::{
    eval_expr, infer_expr_type, like_match, project_batch, project_batch_named,
    project_batch_selected, BinaryOp, ScalarExpr, ScalarFunc,
};
pub use join::{hash_join, hash_join_batch, hash_join_indices, JoinResult, JoinType};
pub use segment::{
    decode_segment_stats, read_segment, read_segment_projected, read_segment_stats,
    row_group_stats_for_batch, write_segment, write_segment_with_row_group_rows, ColumnStats,
    RowGroupStats, SegmentReader, SegmentStats, DEFAULT_AXCOL_ROW_GROUP_ROWS,
};
pub use selection::SelectionBitmap;
pub use sort::{
    sort_batch, sort_batch_with_memory_limit, sort_indices, sort_selection, take_batch, top_k,
    top_k_batch, top_k_batch_with_memory_limit, SortKey,
};
