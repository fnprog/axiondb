//! Deterministic pseudo-random number generator (SplitMix64 seeder + Xoshiro256++).

#[derive(Debug, Clone)]
pub struct DeterministicRng {
    state: [u64; 4],
}

fn splitmix64(x: &mut u64) -> u64 {
    *x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl DeterministicRng {
    /// Creates a new generator seeded via SplitMix64.
    pub fn new(seed: u64) -> Self {
        let mut sm = seed;
        let mut state = [
            splitmix64(&mut sm),
            splitmix64(&mut sm),
            splitmix64(&mut sm),
            splitmix64(&mut sm),
        ];
        if state == [0; 4] {
            state[0] = 1;
        }
        Self { state }
    }

    /// Generates the next 64-bit unsigned integer (Xoshiro256++).
    pub fn next_u64(&mut self) -> u64 {
        let result = (self.state[0].wrapping_add(self.state[3]))
            .rotate_left(23)
            .wrapping_add(self.state[0]);

        let t = self.state[1] << 17;

        self.state[2] ^= self.state[0];
        self.state[3] ^= self.state[1];
        self.state[1] ^= self.state[2];
        self.state[0] ^= self.state[3];

        self.state[2] ^= t;
        self.state[3] = self.state[3].rotate_left(45);

        result
    }

    /// Returns a uniformly distributed integer in `[0, upper)`.
    ///
    /// # Panics
    /// Panics if `upper == 0`.
    pub fn gen_range(&mut self, upper: u64) -> u64 {
        assert!(upper > 0, "gen_range upper bound must be > 0");
        if upper == 1 {
            return 0;
        }
        let threshold = upper.wrapping_neg() % upper;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return r % upper;
            }
        }
    }

    /// Returns `true` with probability `num / den`.
    ///
    /// # Panics
    /// Panics if `den == 0`.
    pub fn gen_bool(&mut self, num: u32, den: u32) -> bool {
        assert!(den > 0, "denominator must be > 0");
        if num == 0 {
            return false;
        }
        if num >= den {
            return true;
        }
        self.gen_range(den as u64) < (num as u64)
    }

    /// Fills `buf` with deterministic pseudo-random bytes.
    pub fn fill_bytes(&mut self, buf: &mut [u8]) {
        let mut i = 0;
        while i < buf.len() {
            let word = self.next_u64().to_le_bytes();
            let take = (buf.len() - i).min(8);
            buf[i..i + take].copy_from_slice(&word[..take]);
            i += take;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rng_reproducible_for_same_seed() {
        let mut a = DeterministicRng::new(123_456_789);
        let mut b = DeterministicRng::new(123_456_789);
        for _ in 0..1000 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
    }

    #[test]
    fn test_rng_different_seeds_diverge() {
        let mut a = DeterministicRng::new(1);
        let mut b = DeterministicRng::new(2);
        let diffs = (0..16).filter(|_| a.next_u64() != b.next_u64()).count();
        assert!(diffs > 0);
    }

    #[test]
    fn test_rng_range_and_fill_bytes() {
        let mut rng = DeterministicRng::new(42);
        for _ in 0..500 {
            assert!(rng.gen_range(17) < 17);
        }
        let mut buf = [0u8; 37];
        rng.fill_bytes(&mut buf);
        assert!(buf.iter().any(|&b| b != 0));
    }
}
