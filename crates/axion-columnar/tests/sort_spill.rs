use axion_columnar::{
    sort_batch, sort_batch_with_memory_limit, top_k_batch_with_memory_limit, ColumnArray,
    ColumnBatch, NullBitmap, SortKey,
};
use axion_hal::{Environment, FaultConfig, SimEnv};
use axion_schema::{ColumnType, Value};

fn sample_batch() -> ColumnBatch {
    let n = 120usize;
    let mut validity = NullBitmap::new_empty();
    let mut ids = Vec::with_capacity(n);
    let mut groups = Vec::with_capacity(n);
    for i in 0..n {
        ids.push(i as i64);
        let is_null = i % 11 == 0;
        validity.push(!is_null);
        groups.push(if is_null { 0 } else { ((i * 17) % 23) as i64 });
    }
    let schema = vec![
        ("id".to_string(), ColumnType::Int),
        ("grp".to_string(), ColumnType::Int),
    ];
    ColumnBatch::new(
        schema,
        vec![
            ColumnArray::Int64 {
                values: ids,
                validity: NullBitmap::new_all_valid(n),
            },
            ColumnArray::Int64 {
                values: groups,
                validity,
            },
        ],
        n,
    )
}

fn batch_rows(batch: &ColumnBatch) -> Vec<Vec<Value>> {
    (0..batch.num_rows)
        .map(|r| (0..batch.columns.len()).map(|c| batch.get_value(c, r)).collect())
        .collect()
}

#[test]
fn columnar_sort_spills_with_identical_order_nulls_and_cleanup() {
    let batch = sample_batch();
    let keys = vec![SortKey::desc(1), SortKey::asc(0)];
    let expected = sort_batch(&batch, &keys).unwrap();
    let mut env = SimEnv::new(4242, FaultConfig::lossless());
    let spilled =
        sort_batch_with_memory_limit(&mut env, "col/runs", &batch, &keys, 400).unwrap();
    assert_eq!(batch_rows(&spilled), batch_rows(&expected));
    assert_eq!(spilled.num_rows, batch.num_rows);
    assert!(
        env.list_files().is_empty(),
        "columnar spill files must be removed: {:?}",
        env.list_files()
    );

    let top_expected = axion_columnar::top_k_batch(&batch, &keys, 10).unwrap();
    let top_spilled =
        top_k_batch_with_memory_limit(&mut env, "col/top", &batch, &keys, 10, 400).unwrap();
    assert_eq!(batch_rows(&top_spilled), batch_rows(&top_expected));

    // Small enough working set stays on the in-memory path and leaves no files.
    let in_memory =
        sort_batch_with_memory_limit(&mut env, "col/mem", &batch, &keys, 1_000_000).unwrap();
    assert_eq!(batch_rows(&in_memory), batch_rows(&expected));
    assert!(env.list_files().is_empty());
}
