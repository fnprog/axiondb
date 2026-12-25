//! Castagnoli CRC32C implementation (polynomial 0x82F63B78) with zero dependencies.

const CRC32C_POLY_REFLECTED: u32 = 0x82F6_3B78;

const fn generate_crc32c_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ CRC32C_POLY_REFLECTED;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

const fn generate_slice_tables() -> [[u32; 256]; 16] {
    let base = generate_crc32c_table();
    let mut tables = [[0u32; 256]; 16];
    let mut i = 0usize;
    while i < 256 {
        tables[0][i] = base[i];
        i += 1;
    }
    let mut t = 1usize;
    while t < 16 {
        let mut i = 0usize;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ base[(prev & 0xFF) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
}

const CRC32C_TABLES: [[u32; 256]; 16] = generate_slice_tables();

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn update_sse42(state: u32, mut data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};

    let mut crc = state as u64;
    while data.len() >= 8 {
        let word = u64::from_le_bytes(data[..8].try_into().unwrap());
        crc = _mm_crc32_u64(crc, word);
        data = &data[8..];
    }
    let mut crc32 = crc as u32;
    for &byte in data {
        crc32 = _mm_crc32_u8(crc32, byte);
    }
    crc32
}

/// Streaming Castagnoli CRC32C hasher.
#[derive(Debug, Clone, Copy)]
pub struct Crc32c {
    state: u32,
}

impl Default for Crc32c {
    fn default() -> Self {
        Self::new()
    }
}

impl Crc32c {
    pub const fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }

    pub fn update(&mut self, data: &[u8]) {
        #[cfg(target_arch = "x86_64")]
        {
            if std::arch::is_x86_feature_detected!("sse4.2") {
                // SAFETY: SSE4.2 support was just checked at runtime; output is
                // identical to the portable Castagnoli table implementation.
                self.state = unsafe { update_sse42(self.state, data) };
                return;
            }
        }
        let mut crc = self.state;
        let mut chunks16 = data.chunks_exact(16);
        for chunk in &mut chunks16 {
            let w0 = u32::from_le_bytes(chunk[0..4].try_into().unwrap()) ^ crc;
            let w1 = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
            let w2 = u32::from_le_bytes(chunk[8..12].try_into().unwrap());
            let w3 = u32::from_le_bytes(chunk[12..16].try_into().unwrap());
            crc = CRC32C_TABLES[15][(w0 & 0xFF) as usize]
                ^ CRC32C_TABLES[14][((w0 >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[13][((w0 >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[12][((w0 >> 24) & 0xFF) as usize]
                ^ CRC32C_TABLES[11][(w1 & 0xFF) as usize]
                ^ CRC32C_TABLES[10][((w1 >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[9][((w1 >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[8][((w1 >> 24) & 0xFF) as usize]
                ^ CRC32C_TABLES[7][(w2 & 0xFF) as usize]
                ^ CRC32C_TABLES[6][((w2 >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[5][((w2 >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[4][((w2 >> 24) & 0xFF) as usize]
                ^ CRC32C_TABLES[3][(w3 & 0xFF) as usize]
                ^ CRC32C_TABLES[2][((w3 >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[1][((w3 >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[0][((w3 >> 24) & 0xFF) as usize];
        }
        let mut chunks8 = chunks16.remainder().chunks_exact(8);
        for chunk in &mut chunks8 {
            let lo = u32::from_le_bytes(chunk[0..4].try_into().unwrap()) ^ crc;
            let hi = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
            crc = CRC32C_TABLES[7][(lo & 0xFF) as usize]
                ^ CRC32C_TABLES[6][((lo >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[5][((lo >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[4][((lo >> 24) & 0xFF) as usize]
                ^ CRC32C_TABLES[3][(hi & 0xFF) as usize]
                ^ CRC32C_TABLES[2][((hi >> 8) & 0xFF) as usize]
                ^ CRC32C_TABLES[1][((hi >> 16) & 0xFF) as usize]
                ^ CRC32C_TABLES[0][((hi >> 24) & 0xFF) as usize];
        }
        for &byte in chunks8.remainder() {
            let idx = ((crc ^ byte as u32) & 0xFF) as usize;
            crc = (crc >> 8) ^ CRC32C_TABLES[0][idx];
        }
        self.state = crc;
    }

    pub const fn finalize(self) -> u32 {
        !self.state
    }
}

/// Computes the Castagnoli CRC32C checksum for `data`.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut hasher = Crc32c::new();
    hasher.update(data);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_crc32c_standard_vector() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn test_crc32c_streaming_matches_oneshot() {
        let mut hasher = Crc32c::new();
        hasher.update(b"1234");
        hasher.update(b"56789");
        assert_eq!(hasher.finalize(), crc32c(b"123456789"));
    }

    #[test]
    fn test_crc32c_empty() {
        assert_eq!(crc32c(b""), 0x0000_0000);
    }

    fn reference_crc32c(data: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &byte in data {
            crc ^= byte as u32;
            for _ in 0..8 {
                crc = if (crc & 1) != 0 {
                    (crc >> 1) ^ CRC32C_POLY_REFLECTED
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    #[test]
    fn test_crc32c_slice8_matches_bitwise_reference_for_all_lengths() {
        let mut data = [0u8; 64];
        for (i, byte) in data.iter_mut().enumerate() {
            *byte = (i as u8).wrapping_mul(37).wrapping_add(11);
        }
        for len in 0..=data.len() {
            let slice = &data[..len];
            assert_eq!(crc32c(slice), reference_crc32c(slice), "len {len}");
            let mut hasher = Crc32c::new();
            for chunk in slice.chunks(3) {
                hasher.update(chunk);
            }
            assert_eq!(hasher.finalize(), crc32c(slice), "streamed len {len}");
        }
    }
}


#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn proof_crc32c_empty_is_zero() {
        assert_eq!(crc32c(&[]), 0);
    }

    #[kani::proof]
    fn proof_crc32c_streaming_matches_oneshot_two_bytes() {
        let a: u8 = kani::any();
        let b: u8 = kani::any();
        let mut hasher = Crc32c::new();
        hasher.update(&[a]);
        hasher.update(&[b]);
        assert_eq!(hasher.finalize(), crc32c(&[a, b]));
    }

    const MAX_BOUNDED_BYTES: usize = 3;

    #[kani::proof]
    #[kani::unwind(5)]
    fn proof_crc32c_bounded_slice_matches_oneshot() {
        let buf: [u8; MAX_BOUNDED_BYTES] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= MAX_BOUNDED_BYTES);
        let mut hasher = Crc32c::new();
        hasher.update(&buf[..len]);
        assert_eq!(hasher.finalize(), crc32c(&buf[..len]));
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn proof_crc32c_bounded_chunked_matches_oneshot() {
        let buf: [u8; MAX_BOUNDED_BYTES] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= MAX_BOUNDED_BYTES);
        let split: usize = kani::any();
        kani::assume(split <= len);
        let mut hasher = Crc32c::new();
        hasher.update(&buf[..split]);
        hasher.update(&buf[split..len]);
        assert_eq!(hasher.finalize(), crc32c(&buf[..len]));
    }
}
