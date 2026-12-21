//! Additive homomorphic Paillier encryption for server-side encrypted integer
//! sums. Ciphertexts are self-describing envelopes carrying the public modulus,
//! so authorities can combine them without any secret key while clients holding
//! the keypair decrypt the aggregate.

use std::collections::BTreeSet;

use axion_hal::{DeterministicRng, Environment, IoError, IoResult};
use axion_schema::Value;
use axion_sync::{QuerySpec, RowImage, RowPatch};
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{One, Zero};

pub const PAILLIER_MAGIC: u32 = 0x4158_5048; // "AXPH"
pub const PAILLIER_VERSION: u8 = 1;
const HEADER_LEN: usize = 4 + 1 + 4;

#[derive(Debug, Clone)]
pub struct PaillierKeypair {
    n: BigUint,
    n2: BigUint,
    lambda: BigUint,
    mu: BigUint,
}

fn random_biguint(rng: &mut DeterministicRng, bytes: usize) -> BigUint {
    let mut buf = vec![0u8; bytes];
    for chunk in buf.chunks_mut(8) {
        let value = rng.next_u64().to_le_bytes();
        let take = chunk.len().min(8);
        chunk[..take].copy_from_slice(&value[..take]);
    }
    BigUint::from_bytes_be(&buf)
}

fn is_probable_prime(n: &BigUint) -> bool {
    let zero = BigUint::zero();
    let one = BigUint::one();
    let two = BigUint::from(2u32);
    if n <= &one {
        return false;
    }
    for small in [2u32, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37] {
        let p = BigUint::from(small);
        if n == &p {
            return true;
        }
        if (n % &p) == zero {
            return false;
        }
    }
    let n_minus_one = n - &one;
    let mut d = n_minus_one.clone();
    let mut s = 0usize;
    while (&d % &two).is_zero() {
        d >>= 1usize;
        s += 1;
    }
    'outer: for base in [41u32, 43, 47, 53, 59, 61, 67, 71, 73, 79, 83, 89] {
        let a = BigUint::from(base) % n;
        if a.is_zero() {
            continue;
        }
        let mut x = a.modpow(&d, n);
        if x == one || x == n_minus_one {
            continue;
        }
        for _ in 1..s {
            x = x.modpow(&two, n);
            if x == n_minus_one {
                continue 'outer;
            }
        }
        return false;
    }
    true
}

fn gcd(mut a: BigUint, mut b: BigUint) -> BigUint {
    while !b.is_zero() {
        let r = a % &b;
        a = b;
        b = r;
    }
    a
}

fn mod_inverse(a: &BigUint, modulus: &BigUint) -> IoResult<BigUint> {
    let m = BigInt::from(modulus.clone());
    let mut t = BigInt::zero();
    let mut new_t = BigInt::one();
    let mut r = m.clone();
    let mut new_r = BigInt::from(a.clone());
    while new_r != BigInt::zero() {
        let q = &r / &new_r;
        let next_t = &t - &q * &new_t;
        t = new_t;
        new_t = next_t;
        let next_r = &r - &q * &new_r;
        r = new_r;
        new_r = next_r;
    }
    if r != BigInt::one() {
        return Err(IoError::InvalidInput(
            "value is not invertible modulo Paillier modulus".to_string(),
        ));
    }
    let res = t % &m;
    let res = if res.sign() == Sign::Minus {
        res + &m
    } else {
        res
    };
    Ok(res.to_biguint().unwrap())
}

impl PaillierKeypair {
    /// Deterministically generates a 512-bit modulus keypair from the
    /// environment RNG. Suitable for simulation/tests; production deployments
    /// should supply externally generated keys.
    pub fn generate<E: Environment>(env: &mut E) -> IoResult<Self> {
        let mut rng = DeterministicRng::new(env.random_u64());
        let p = Self::next_prime(&mut rng, 256);
        let mut q = Self::next_prime(&mut rng, 256);
        while q == p {
            q = Self::next_prime(&mut rng, 256);
        }
        Self::from_primes(p, q)
    }

    pub fn from_primes(p: BigUint, q: BigUint) -> IoResult<Self> {
        let one = BigUint::one();
        if p <= one || q <= one || p == q || !is_probable_prime(&p) || !is_probable_prime(&q) {
            return Err(IoError::InvalidInput(
                "invalid Paillier primes".to_string(),
            ));
        }
        let n = &p * &q;
        let n2 = &n * &n;
        let pm1 = &p - &one;
        let qm1 = &q - &one;
        let g = gcd(pm1.clone(), qm1.clone());
        let lambda = (&pm1 / g) * &qm1;
        let mu = mod_inverse(&lambda, &n)?;
        Ok(Self {
            n,
            n2,
            lambda,
            mu,
        })
    }

    fn next_prime(rng: &mut DeterministicRng, bits: usize) -> BigUint {
        let bytes = bits.div_ceil(8);
        loop {
            let mut candidate = random_biguint(rng, bytes);
            // Set top and bottom bits, then increment by 2.
            let one = BigUint::one();
            let high_bit = BigUint::one() << (bytes * 8 - 1);
            candidate |= high_bit;
            candidate |= &one;
            loop {
                if is_probable_prime(&candidate) {
                    return candidate;
                }
                candidate += BigUint::from(2u32);
            }
        }
    }

    pub fn modulus(&self) -> &BigUint {
        &self.n
    }

    pub fn modulus_bytes(&self) -> Vec<u8> {
        self.n.to_bytes_be()
    }

    fn encode_signed(value: i64) -> IoResult<(BigUint, bool)> {
        // Caller maps negative values against the modulus.
        Ok((BigUint::from(value.unsigned_abs()), value < 0))
    }

    pub fn encrypt_int<E: Environment>(
        &self,
        env: &mut E,
        value: i64,
    ) -> IoResult<Value> {
        let (abs, negative) = Self::encode_signed(value)?;
        let m = if negative {
            if abs >= self.n {
                return Err(IoError::InvalidInput(
                    "integer too large for Paillier modulus".to_string(),
                ));
            }
            &self.n - abs
        } else {
            if abs >= self.n {
                return Err(IoError::InvalidInput(
                    "integer too large for Paillier modulus".to_string(),
                ));
            }
            abs
        };
        let mut rng = DeterministicRng::new(env.random_u64());
        let r = loop {
            let candidate = random_biguint(&mut rng, self.n.bits().div_ceil(8) as usize) % &self.n;
            if candidate > BigUint::zero() && gcd(candidate.clone(), self.n.clone()).is_one() {
                break candidate;
            }
        };
        let one = BigUint::one();
        let g_m = (&one + &m * &self.n) % &self.n2;
        let r_n = r.modpow(&self.n, &self.n2);
        let c = (g_m * r_n) % &self.n2;
        encode_ciphertext(&self.n, &c)
    }

    pub fn decrypt_value(&self, value: &Value) -> IoResult<Value> {
        let (n, c) = parse_ciphertext(value)?;
        if n != self.n {
            return Err(IoError::InvalidInput(
                "Paillier ciphertext modulus mismatch".to_string(),
            ));
        }
        let one = BigUint::one();
        let c_lambda = c.modpow(&self.lambda, &self.n2);
        let l = (&c_lambda - &one) / &self.n;
        let m = (l * &self.mu) % &self.n;
        let half = &self.n >> 1usize;
        let signed = if m > half {
            let magnitude = &self.n - &m;
            let mag = magnitude
                .to_u64_digits()
                .first()
                .copied()
                .unwrap_or(0);
            if magnitude.bits() > 63 {
                return Err(IoError::InvalidInput(
                    "decrypted Paillier value out of i64 range".to_string(),
                ));
            }
            -(mag as i64)
        } else {
            if m.bits() > 63 {
                return Err(IoError::InvalidInput(
                    "decrypted Paillier value out of i64 range".to_string(),
                ));
            }
            m.to_u64_digits().first().copied().unwrap_or(0) as i64
        };
        Ok(Value::Int(signed))
    }

    /// Encrypts declared integer cells of a patch with Paillier.
    pub fn seal_patch<E: Environment>(
        &self,
        env: &mut E,
        patch: &RowPatch,
        columns: &BTreeSet<(String, String)>,
    ) -> IoResult<RowPatch> {
        let mut sealed = patch.clone();
        for (column, value) in &patch.cells {
            if columns.contains(&(patch.key.table.clone(), column.clone())) {
                match value {
                    Value::Null => {}
                    Value::Int(v) => {
                        let encrypted = self.encrypt_int(env, *v)?;
                        sealed.cells.insert(column.clone(), encrypted);
                    }
                    _ => {
                        return Err(IoError::InvalidInput(format!(
                            "homomorphic column '{}.{}' requires integer values",
                            patch.key.table, column
                        )))
                    }
                }
            }
        }
        Ok(sealed)
    }
}

fn encode_ciphertext(n: &BigUint, c: &BigUint) -> IoResult<Value> {
    let n_bytes = n.to_bytes_be();
    let c_bytes = c.to_bytes_be();
    let n_len = u32::try_from(n_bytes.len())
        .map_err(|_| IoError::InvalidInput("Paillier modulus too large".to_string()))?;
    let c_len = u32::try_from(c_bytes.len())
        .map_err(|_| IoError::InvalidInput("Paillier ciphertext too large".to_string()))?;
    let mut out = Vec::with_capacity(HEADER_LEN + 4 + n_bytes.len() + c_bytes.len());
    out.extend_from_slice(&PAILLIER_MAGIC.to_le_bytes());
    out.push(PAILLIER_VERSION);
    out.extend_from_slice(&n_len.to_le_bytes());
    out.extend_from_slice(&n_bytes);
    out.extend_from_slice(&c_len.to_le_bytes());
    out.extend_from_slice(&c_bytes);
    Ok(Value::Blob(out))
}

fn parse_ciphertext(value: &Value) -> IoResult<(BigUint, BigUint)> {
    let Value::Blob(bytes) = value else {
        return Err(IoError::InvalidInput(
            "expected Paillier ciphertext blob".to_string(),
        ));
    };
    if bytes.len() < HEADER_LEN + 8 {
        return Err(IoError::InvalidInput(
            "Paillier ciphertext too small".to_string(),
        ));
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    if magic != PAILLIER_MAGIC {
        return Err(IoError::InvalidInput(
            "invalid Paillier ciphertext magic".to_string(),
        ));
    }
    if bytes[4] != PAILLIER_VERSION {
        return Err(IoError::InvalidInput(
            "unsupported Paillier ciphertext version".to_string(),
        ));
    }
    let n_len = u32::from_le_bytes(bytes[5..9].try_into().unwrap()) as usize;
    let n_start = HEADER_LEN;
    let n_end = n_start.checked_add(n_len).ok_or_else(|| {
        IoError::InvalidInput("Paillier modulus length overflow".to_string())
    })?;
    if n_end + 4 > bytes.len() {
        return Err(IoError::InvalidInput(
            "truncated Paillier modulus".to_string(),
        ));
    }
    let n = BigUint::from_bytes_be(&bytes[n_start..n_end]);
    let c_len = u32::from_le_bytes(bytes[n_end..n_end + 4].try_into().unwrap()) as usize;
    let c_start = n_end + 4;
    let c_end = c_start.checked_add(c_len).ok_or_else(|| {
        IoError::InvalidInput("Paillier ciphertext length overflow".to_string())
    })?;
    if c_end != bytes.len() {
        return Err(IoError::InvalidInput(
            "invalid Paillier ciphertext length".to_string(),
        ));
    }
    let c = BigUint::from_bytes_be(&bytes[c_start..c_end]);
    if n <= BigUint::one() || c >= &n * &n {
        return Err(IoError::InvalidInput(
            "invalid Paillier ciphertext values".to_string(),
        ));
    }
    Ok((n, c))
}

/// Server-side homomorphic sum over a query's matching rows. The authority can
/// execute this with only ciphertexts (no secret key) and obtain an encrypted
/// sum that clients decrypt with `PaillierKeypair::decrypt_value`.
pub fn homomorphic_sum_encrypted(
    rows: &[RowImage],
    spec: &QuerySpec,
    column: &str,
) -> IoResult<Option<Value>> {
    let mut acc: Option<(BigUint, BigUint, BigUint)> = None; // (n, n2, ciphertext sum)
    for row in rows {
        if !spec.matches_row(&row.key, &row.cells, row.deleted) {
            continue;
        }
        let Some(cell) = row.cells.get(column) else {
            continue;
        };
        if cell.is_null() {
            continue;
        }
        let (n, c) = parse_ciphertext(cell)?;
        match &mut acc {
            None => {
                let n2 = &n * &n;
                acc = Some((n, n2, c));
            }
            Some((acc_n, n2, sum)) => {
                if acc_n != &n {
                    return Err(IoError::InvalidInput(
                        "mixed Paillier moduli in aggregate".to_string(),
                    ));
                }
                *sum = (&*sum * c) % &*n2;
            }
        }
    }
    match acc {
        Some((n, _n2, sum)) => Ok(Some(encode_ciphertext(&n, &sum)?)),
        None => Ok(None),
    }
}
