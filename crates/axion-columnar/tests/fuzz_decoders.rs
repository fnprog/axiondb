use axion_columnar::{
    read_segment, read_segment_projected, write_segment, ColumnArray, ColumnBatch, NullBitmap,
};
use axion_hal::{DeterministicRng, Environment, FaultConfig, SimEnv, StorageFile};
use axion_schema::ColumnType;

fn valid_batch() -> ColumnBatch {
    let mut validity = NullBitmap::new_empty();
    let mut validity_f = NullBitmap::new_empty();
    let mut vals = Vec::new();
    let mut fvals = Vec::new();
    let mut uoffsets = vec![0u32];
    let mut udata = Vec::new();
    for i in 0..24 {
        let is_null = i % 7 == 0;
        validity.push(!is_null);
        vals.push(if is_null { 0 } else { i * 13 - 7 });
        validity_f.push(!is_null);
        fvals.push(if is_null { 0.0 } else { i as f64 * 1.25 });
        if !is_null {
            udata.extend_from_slice(format!("row-{i}").as_bytes());
        }
        uoffsets.push(udata.len() as u32);
    }
    ColumnBatch::new(
        vec![
            ("id".to_string(), ColumnType::Int),
            ("score".to_string(), ColumnType::Float),
            ("name".to_string(), ColumnType::Text),
        ],
        vec![
            ColumnArray::Int64 {
                values: vals,
                validity,
            },
            ColumnArray::Float64 {
                values: fvals,
                validity: validity_f,
            },
            ColumnArray::Utf8 {
                offsets: uoffsets,
                data: udata,
                validity: NullBitmap::new_all_valid(24),
            },
        ],
        24,
    )
}

#[test]
fn test_columnar_segment_decoder_fuzz_never_panics() {
    let mut env = SimEnv::new(9200, FaultConfig::lossless());
    let path = "valid.axcol";
    write_segment(&mut env, path, &valid_batch()).unwrap();
    let valid_file = env.open_file(path).unwrap();
    let valid_len = valid_file.len().unwrap() as usize;
    let mut valid_bytes = vec![0u8; valid_len];
    valid_file.read_exact_at(0, &mut valid_bytes).unwrap();
    drop(valid_file);

    let mut rng = DeterministicRng::new(0xF00D_0424);
    for case in 0..1_200u64 {
        env.reset_disk();
        let bytes = if case % 5 == 0 {
            let len = rng.gen_range(320) as usize;
            let mut raw = vec![0u8; len];
            rng.fill_bytes(&mut raw);
            raw
        } else {
            let mut mutated = valid_bytes.clone();
            for _ in 0..(1 + rng.gen_range(6)) {
                let idx = rng.gen_range(mutated.len() as u64) as usize;
                mutated[idx] ^= (1 + rng.gen_range(255)) as u8;
            }
            if rng.gen_bool(1, 4) {
                let cut = rng.gen_range(mutated.len() as u64) as usize;
                mutated.truncate(cut);
            }
            mutated
        };
        let mut file = env.open_file("fuzz.axcol").unwrap();
        file.set_len(0).unwrap();
        if !bytes.is_empty() {
            file.write_all_at(0, &bytes).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);

        let _ = read_segment(&mut env, "fuzz.axcol");
        let _ = read_segment_projected(&mut env, "fuzz.axcol", &["id", "name", "score"]);
    }
}
