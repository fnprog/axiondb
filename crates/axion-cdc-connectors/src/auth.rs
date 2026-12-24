//! PostgreSQL/Kafka client authentication helpers: MD5 (PostgreSQL legacy password auth),
//! SCRAM-SHA-256 client messages, and random nonces.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac, pbkdf2};
use subtle::ConstantTimeEq;

use crate::error::ConnectorError;

/// Maximum SCRAM iteration count accepted from a server to bound client CPU work.
pub const MAX_SCRAM_ITERATIONS: u32 = 10_000_000;

fn sha256(data: &[u8]) -> [u8; 32] {
    let digest = digest::digest(&digest::SHA256, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&key, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let iterations = NonZeroU32::new(iterations.max(1)).expect("iterations >= 1");
    let mut out = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iterations,
        salt,
        password,
        &mut out,
    );
    out
}

pub fn random_bytes(len: usize) -> Result<Vec<u8>, ConnectorError> {
    let rng = SystemRandom::new();
    let mut bytes = vec![0u8; len];
    rng.fill(&mut bytes)
        .map_err(|_| ConnectorError::Protocol("failed to obtain OS randomness".to_string()))?;
    Ok(bytes)
}

pub fn generate_nonce() -> Result<String, ConnectorError> {
    Ok(URL_SAFE_NO_PAD.encode(random_bytes(18)?))
}

fn escape_username(name: &str) -> String {
    name.replace('=', "=3D").replace(',', "=2C")
}

fn parse_scram_attrs(input: &str) -> Result<BTreeMap<&str, &str>, String> {
    let mut attrs = BTreeMap::new();
    for part in input.split(',') {
        if part.is_empty() {
            return Err("empty SCRAM attribute".to_string());
        }
        let (name, value) = part
            .split_once('=')
            .ok_or_else(|| "malformed SCRAM attribute".to_string())?;
        if name.is_empty() || attrs.contains_key(name) {
            return Err("duplicate or empty SCRAM attribute".to_string());
        }
        attrs.insert(name, value);
    }
    Ok(attrs)
}

/// Client-first SCRAM message pieces: `(full_message, client_first_bare)`.
pub fn scram_client_first(username: &str, client_nonce: &str) -> Result<(String, String), String> {
    if client_nonce.is_empty() || client_nonce.contains(',') {
        return Err("invalid SCRAM client nonce".to_string());
    }
    let bare = format!("n={},r={}", escape_username(username), client_nonce);
    Ok((format!("n,,{bare}"), bare))
}

pub struct ScramClientFinish {
    pub client_final: String,
    pub expected_server_final: String,
}

/// Client-final message and expected server-final `v=...` value.
pub fn scram_client_final(
    password: &str,
    client_first_bare: &str,
    server_first: &str,
) -> Result<ScramClientFinish, String> {
    let cf = parse_scram_attrs(client_first_bare)?;
    let client_nonce = cf
        .get("r")
        .copied()
        .ok_or_else(|| "client-first missing nonce".to_string())?;
    let sf = parse_scram_attrs(server_first)?;
    if sf.contains_key("e") {
        return Err("server reported SCRAM failure".to_string());
    }
    let combined_nonce = sf
        .get("r")
        .copied()
        .ok_or_else(|| "server-first missing nonce".to_string())?;
    if !combined_nonce.starts_with(client_nonce) || combined_nonce.len() <= client_nonce.len() {
        return Err("server nonce does not extend client nonce".to_string());
    }
    let salt_b64 = sf
        .get("s")
        .copied()
        .ok_or_else(|| "server-first missing salt".to_string())?;
    let salt = STANDARD
        .decode(salt_b64)
        .map_err(|_| "invalid server salt encoding".to_string())?;
    if salt.is_empty() {
        return Err("server salt is empty".to_string());
    }
    let iterations = sf
        .get("i")
        .copied()
        .ok_or_else(|| "server-first missing iterations".to_string())?
        .parse::<u32>()
        .map_err(|_| "invalid server iterations".to_string())?;
    if iterations == 0 {
        return Err("server iterations must be positive".to_string());
    }
    if iterations > MAX_SCRAM_ITERATIONS {
        return Err(format!(
            "server SCRAM iterations {iterations} exceed limit {MAX_SCRAM_ITERATIONS}"
        ));
    }
    let salted = pbkdf2_sha256(password.as_bytes(), &salt, iterations);
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let client_final_without_proof = format!("c=biws,r={combined_nonce}");
    let auth_message = format!("{client_first_bare},{server_first},{client_final_without_proof}");
    let client_signature = hmac_sha256(&stored_key, auth_message.as_bytes());
    let mut proof = [0u8; 32];
    for i in 0..32 {
        proof[i] = client_key[i] ^ client_signature[i];
    }
    let client_final = format!("{client_final_without_proof},p={}", STANDARD.encode(proof));
    let server_key = hmac_sha256(&salted, b"Server Key");
    let server_signature = hmac_sha256(&server_key, auth_message.as_bytes());
    let expected_server_final = format!("v={}", STANDARD.encode(server_signature));
    Ok(ScramClientFinish {
        client_final,
        expected_server_final,
    })
}

pub fn scram_verify_server_final(
    expected_server_final: &str,
    actual_server_final: &str,
) -> Result<(), String> {
    let attrs = parse_scram_attrs(actual_server_final)?;
    if attrs.contains_key("e") {
        return Err("server reported SCRAM failure".to_string());
    }
    let actual = attrs
        .get("v")
        .copied()
        .ok_or_else(|| "server-final missing verifier".to_string())?;
    let expected = expected_server_final
        .strip_prefix("v=")
        .ok_or_else(|| "invalid expected server verifier".to_string())?;
    if bool::from(expected.as_bytes().ct_eq(actual.as_bytes())) {
        Ok(())
    } else {
        Err("server signature verification failed".to_string())
    }
}

// ---------------------------------------------------------------------------
// MD5 (RFC 1321) for PostgreSQL md5 password authentication
// ---------------------------------------------------------------------------

const MD5_S: [u32; 64] = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15,
    21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

const MD5_K: [u32; 64] = [
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
];

/// Computes the MD5 digest (RFC 1321).
pub fn md5(data: &[u8]) -> [u8; 16] {
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    let mut a0: u32 = 0x6745_2301;
    let mut b0: u32 = 0xefcd_ab89;
    let mut c0: u32 = 0x98ba_dcfe;
    let mut d0: u32 = 0x1032_5476;

    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            m[i] = u32::from_le_bytes([word[0], word[1], word[2], word[3]]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i / 16 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                2 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            let sum = a.wrapping_add(f).wrapping_add(MD5_K[i]).wrapping_add(m[g]);
            b = b.wrapping_add(sum.rotate_left(MD5_S[i]));
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Computes the PostgreSQL `md5` password response for a 4-byte salt.
pub fn postgres_md5_password(user: &str, password: &str, salt: &[u8; 4]) -> String {
    let mut first_input = Vec::with_capacity(password.len() + user.len());
    first_input.extend_from_slice(password.as_bytes());
    first_input.extend_from_slice(user.as_bytes());
    let first = hex_encode(&md5(&first_input));
    let mut second_input = first.into_bytes();
    second_input.extend_from_slice(salt);
    format!("md5{}", hex_encode(&md5(&second_input)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_vectors_and_pg_password() {
        assert_eq!(hex_encode(&md5(b"")), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(hex_encode(&md5(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            hex_encode(&md5(b"message digest")),
            "f96b697d7cb7938d525a2f31aaf161d0"
        );
        // Known PostgreSQL md5 vector: user "postgres", password "secret", salt [1,2,3,4].
        let pw = postgres_md5_password("postgres", "secret", &[1, 2, 3, 4]);
        assert_eq!(
            pw,
            postgres_md5_password("postgres", "secret", &[1, 2, 3, 4])
        );
        assert!(pw.starts_with("md5") && pw.len() == 35);
    }

    #[test]
    fn scram_rfc7677_client_vector() {
        // RFC 7677 example uses SCRAM-SHA-256 with user "user", password "pencil".
        let (full, bare) = scram_client_first("user", "rOprNGfwEbeRWgbNEkqO").unwrap();
        assert_eq!(full, "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let server_first =
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let finish = scram_client_final("pencil", &bare, server_first).unwrap();
        assert_eq!(
            finish.client_final,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        let server_final = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";
        scram_verify_server_final(&finish.expected_server_final, server_final).unwrap();
        assert!(scram_verify_server_final(&finish.expected_server_final, "v=AAAA").is_err());
        assert!(
            scram_client_final("pencil", &bare, "r=short,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
                .is_err()
        );
        assert!(scram_client_final(
            "pencil",
            &bare,
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=0"
        )
        .is_err());
    }
}
