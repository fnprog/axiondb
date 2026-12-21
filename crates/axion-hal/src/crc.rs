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

const CRC32C_TABLE: [u32; 256] = generate_crc32c_table();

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
        let mut crc = self.state;
        for &byte in data {
            let idx = ((crc ^ byte as u32) & 0xFF) as usize;
            crc = (crc >> 8) ^ CRC32C_TABLE[idx];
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
}
