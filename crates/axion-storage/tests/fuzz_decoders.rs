use std::collections::BTreeMap;

use axion_hal::DeterministicRng;
use axion_storage::{decode_snapshot_bytes, encode_snapshot_bytes};

#[test]
fn test_snapshot_decoder_fuzz_never_panics() {
    let mut rng = DeterministicRng::new(0xF00D_0423);
    let mut live = BTreeMap::new();
    for i in 0..16u32 {
        live.insert(
            format!("key:{i:02}").into_bytes(),
            vec![(i % 251) as u8; 8 + (i as usize % 24)],
        );
    }
    let valid = encode_snapshot_bytes(77, &live).unwrap();

    for _ in 0..2_000u64 {
        let len = rng.gen_range(320) as usize;
        let mut bytes = vec![0u8; len];
        rng.fill_bytes(&mut bytes);
        let _ = decode_snapshot_bytes(&bytes, None);
        let _ = decode_snapshot_bytes(&bytes, Some(77));
    }

    for _ in 0..1_500u64 {
        let mut mutated = valid.clone();
        for _ in 0..(1 + rng.gen_range(8)) {
            let idx = rng.gen_range(mutated.len() as u64) as usize;
            mutated[idx] ^= (1 + rng.gen_range(255)) as u8;
        }
        if rng.gen_bool(1, 4) {
            let cut = rng.gen_range(mutated.len() as u64) as usize;
            mutated.truncate(cut);
        }
        if let Ok((lsn, data)) = decode_snapshot_bytes(&mutated, None) {
            assert_eq!(lsn, 77);
            assert_eq!(data.len(), live.len());
        }
    }
}
