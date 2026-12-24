//! Std-only AWS Signature Version 4 request signer.
//!
//! Implements SHA-256, HMAC-SHA256, canonical requests, string-to-sign, and signing-key
//! derivation without external dependencies. Works with [`crate::HttpObjectStore`] through the
//! [`RequestSigner`] hook. Supports region/service/credential scope, optional session tokens,
//! `x-amz-date`, and `x-amz-content-sha256` (enabled by default for S3 compatibility).
//!
//! The URI is taken from [`HttpRequest::path`] as an already percent-encoded absolute path;
//! query keys/values are canonicalized by percent-encoding and sorting per SigV4 rules.
//! Header values are trimmed and runs of ASCII whitespace collapsed for the canonical request.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::StoreError;
use crate::http_store::{HttpRequest, RequestSigner};

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
    0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
    0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
    0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
    0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
    0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
    0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
    0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
    0xc67178f2,
];

/// Computes SHA-256 over `data`.
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = [
        0x6a09e667u32,
        0xbb67ae85,
        0x3c6ef372,
        0xa54ff53a,
        0x510e527f,
        0x9b05688c,
        0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let mut a = h[0];
        let mut b = h[1];
        let mut c = h[2];
        let mut d = h[3];
        let mut e = h[4];
        let mut f = h[5];
        let mut g = h[6];
        let mut hh = h[7];
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Hex-encodes bytes with lowercase digits.
pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Lowercase hex SHA-256 digest of `data`.
pub fn sha256_hex(data: &[u8]) -> String {
    hex_encode(&sha256(data))
}

/// Computes HMAC-SHA256 using `key` and `data`.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let digest = sha256(key);
        block[..32].copy_from_slice(&digest);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0u8; 64];
    let mut opad = [0u8; 64];
    for i in 0..64 {
        ipad[i] = block[i] ^ 0x36;
        opad[i] = block[i] ^ 0x5c;
    }
    let mut inner = Vec::with_capacity(64 + data.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(data);
    let inner_hash = sha256(&inner);
    let mut outer = Vec::with_capacity(96);
    outer.extend_from_slice(&opad);
    outer.extend_from_slice(&inner_hash);
    sha256(&outer)
}

/// Static AWS credentials used for SigV4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

impl AwsCredentials {
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Self {
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            session_token: None,
        }
    }

    pub fn with_session_token(mut self, token: impl Into<String>) -> Self {
        self.session_token = Some(token.into());
        self
    }
}

/// AWS SigV4 request signer usable as an [`HttpObjectStore`](crate::HttpObjectStore) signer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsSigV4Signer {
    credentials: AwsCredentials,
    region: String,
    service: String,
    host: Option<String>,
    timestamp: String,
    include_content_sha256: bool,
}

/// Alias kept for callers that prefer the shorter name.
pub type SigV4Signer = AwsSigV4Signer;

impl AwsSigV4Signer {
    /// Creates a signer using the current UTC time. Use [`Self::with_timestamp`] for fixed
    /// deterministic signing times.
    pub fn new(
        credentials: AwsCredentials,
        region: impl Into<String>,
        service: impl Into<String>,
    ) -> Self {
        Self {
            credentials,
            region: region.into(),
            service: service.into(),
            host: None,
            timestamp: current_utc_timestamp(),
            include_content_sha256: true,
        }
    }

    /// Overrides the timestamp (`YYYYMMDDTHHMMSSZ`); invalid values fail at signing time.
    pub fn with_timestamp(mut self, timestamp: impl Into<String>) -> Self {
        self.timestamp = timestamp.into();
        self
    }

    /// Sets the `Host` header value used when the request does not already include one.
    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// Disables adding/signing `x-amz-content-sha256` for non-S3 SigV4 services.
    pub fn with_content_sha256(mut self, include: bool) -> Self {
        self.include_content_sha256 = include;
        self
    }

    pub fn credentials(&self) -> &AwsCredentials {
        &self.credentials
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    pub fn service(&self) -> &str {
        &self.service
    }

    pub fn timestamp(&self) -> &str {
        &self.timestamp
    }

    /// Derives the SigV4 signing key for `date` (`YYYYMMDD`).
    pub fn signing_key(&self, date: &str) -> [u8; 32] {
        let k_date = hmac_sha256(
            format!("AWS4{}", self.credentials.secret_key).as_bytes(),
            date.as_bytes(),
        );
        let k_region = hmac_sha256(&k_date, self.region.as_bytes());
        let k_service = hmac_sha256(&k_region, self.service.as_bytes());
        hmac_sha256(&k_service, b"aws4_request")
    }

    /// Signs `request` in place, inserting SigV4 headers and `Authorization`.
    pub fn sign_request(&self, request: &mut HttpRequest) -> Result<(), StoreError> {
        validate_timestamp(&self.timestamp)?;
        let date = &self.timestamp[..8];
        if self.region.is_empty() || self.service.is_empty() {
            return Err(StoreError::InvalidInput(
                "SigV4 region and service must not be empty".to_string(),
            ));
        }
        if self.credentials.access_key.is_empty() || self.credentials.secret_key.is_empty() {
            return Err(StoreError::InvalidInput(
                "SigV4 credentials must not be empty".to_string(),
            ));
        }

        request.headers.remove("authorization");
        if request.header("host").is_none() {
            if let Some(host) = &self.host {
                request
                    .headers
                    .insert("host".to_string(), host.clone());
            } else {
                return Err(StoreError::InvalidInput(
                    "SigV4 signing requires a Host header or signer.with_host(...)".to_string(),
                ));
            }
        }
        request
            .headers
            .insert("x-amz-date".to_string(), self.timestamp.clone());
        let payload_hash = sha256_hex(&request.body);
        if self.include_content_sha256 {
            request.headers.insert(
                "x-amz-content-sha256".to_string(),
                payload_hash.clone(),
            );
        }
        if let Some(token) = &self.credentials.session_token {
            request
                .headers
                .insert("x-amz-security-token".to_string(), token.clone());
        }

        let mut canonical_headers: BTreeMap<String, String> = BTreeMap::new();
        for (name, value) in &request.headers {
            let key = name.to_ascii_lowercase();
            let normalized = normalize_header_value(value);
            canonical_headers
                .entry(key)
                .and_modify(|existing| {
                    if !existing.is_empty() && !normalized.is_empty() {
                        existing.push(',');
                        existing.push_str(&normalized);
                    } else if existing.is_empty() {
                        *existing = normalized.clone();
                    }
                })
                .or_insert(normalized);
        }
        let signed_headers = canonical_headers
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .join(";");
        let mut canonical_header_block = String::new();
        for (name, value) in &canonical_headers {
            canonical_header_block.push_str(name);
            canonical_header_block.push(':');
            canonical_header_block.push_str(value);
            canonical_header_block.push('\n');
        }

        let canonical_uri = if request.path.is_empty() {
            "/".to_string()
        } else if request.path.starts_with('/') {
            request.path.clone()
        } else {
            format!("/{}", request.path)
        };
        let mut query_pairs: Vec<(String, String)> = request
            .query
            .iter()
            .map(|(k, v)| (uri_encode(k), uri_encode(v)))
            .collect();
        query_pairs.sort();
        let canonical_query = query_pairs
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            request.method.to_ascii_uppercase(),
            canonical_uri,
            canonical_query,
            canonical_header_block,
            signed_headers,
            payload_hash
        );
        let scope = format!("{date}/{}/{}/aws4_request", self.region, self.service);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            self.timestamp,
            scope,
            sha256_hex(canonical_request.as_bytes())
        );
        let signing_key = self.signing_key(date);
        let signature = hex_encode(&hmac_sha256(&signing_key, string_to_sign.as_bytes()));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.credentials.access_key, scope, signed_headers, signature
        );
        request
            .headers
            .insert("authorization".to_string(), authorization);
        Ok(())
    }
}

impl RequestSigner for AwsSigV4Signer {
    fn sign(&self, request: &mut HttpRequest) -> Result<(), StoreError> {
        self.sign_request(request)
    }
}

fn validate_timestamp(timestamp: &str) -> Result<(), StoreError> {
    let bytes = timestamp.as_bytes();
    if bytes.len() != 16 || bytes[8] != b'T' || bytes[15] != b'Z' {
        return Err(StoreError::InvalidInput(format!(
            "invalid SigV4 timestamp {timestamp:?}; expected YYYYMMDDTHHMMSSZ"
        )));
    }
    if !bytes[..8].iter().all(u8::is_ascii_digit)
        || !bytes[9..15].iter().all(u8::is_ascii_digit)
    {
        return Err(StoreError::InvalidInput(format!(
            "invalid SigV4 timestamp {timestamp:?}; expected YYYYMMDDTHHMMSSZ"
        )));
    }
    Ok(())
}

fn normalize_header_value(value: &str) -> String {
    let mut out = String::new();
    let mut in_space = false;
    for ch in value.trim().chars() {
        if ch.is_ascii_whitespace() {
            if !in_space {
                out.push(' ');
                in_space = true;
            }
        } else {
            out.push(ch);
            in_space = false;
        }
    }
    out
}

fn uri_encode(text: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(text.len());
    for &byte in text.as_bytes() {
        let unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if unreserved {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}

fn current_utc_timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format_amz_timestamp(secs)
}

/// Formats Unix seconds as an AWS `x-amz-date` (`YYYYMMDDTHHMMSSZ`).
pub fn format_amz_timestamp(unix_secs: u64) -> String {
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_known_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn hmac_sha256_rfc4231_vectors() {
        assert_eq!(
            hex_encode(&hmac_sha256(&[0x0b; 20], b"Hi There")),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        assert_eq!(
            hex_encode(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn signing_key_matches_aws_documentation_vector() {
        let signer = AwsSigV4Signer::new(
            AwsCredentials::new(
                "AKIDEXAMPLE",
                "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            ),
            "us-east-1",
            "iam",
        );
        assert_eq!(
            hex_encode(&signer.signing_key("20150830")),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
    }

    #[test]
    fn aws_get_vanilla_vector_without_content_hash() {
        let signer = AwsSigV4Signer::new(
            AwsCredentials::new(
                "AKIDEXAMPLE",
                "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            ),
            "us-east-1",
            "service",
        )
        .with_timestamp("20150830T123600Z")
        .with_content_sha256(false);
        let mut request = HttpRequest::new("GET", "/")
            .with_header("host", "example.amazonaws.com");
        signer.sign_request(&mut request).unwrap();
        assert_eq!(
            request.header("authorization"),
            Some("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31")
        );
        assert!(request.header("x-amz-content-sha256").is_none());
        assert_eq!(request.header("x-amz-date"), Some("20150830T123600Z"));
    }

    #[test]
    fn aws_get_vanilla_query_order_vector() {
        let signer = AwsSigV4Signer::new(
            AwsCredentials::new(
                "AKIDEXAMPLE",
                "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            ),
            "us-east-1",
            "service",
        )
        .with_timestamp("20150830T123600Z")
        .with_content_sha256(false);
        let mut request = HttpRequest::new("GET", "/")
            .with_header("host", "example.amazonaws.com");
        request
            .query
            .insert("Param2".to_string(), "value2".to_string());
        request
            .query
            .insert("Param1".to_string(), "value1".to_string());
        signer.sign_request(&mut request).unwrap();
        assert_eq!(
            request.header("authorization"),
            Some("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500")
        );
    }

    #[test]
    fn aws_s3_get_object_vector_with_content_sha256() {
        let signer = AwsSigV4Signer::new(
            AwsCredentials::new(
                "AKIAIOSFODNN7EXAMPLE",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            ),
            "us-east-1",
            "s3",
        )
        .with_timestamp("20130524T000000Z");
        let mut request = HttpRequest::new("GET", "/test.txt")
            .with_header("host", "examplebucket.s3.amazonaws.com")
            .with_header("range", "bytes=0-9");
        signer.sign_request(&mut request).unwrap();
        assert_eq!(
            request.header("authorization"),
            Some("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41")
        );
        assert_eq!(
            request.header("x-amz-content-sha256"),
            Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
        );
    }

    #[test]
    fn session_token_is_sent_and_signed_and_invalid_inputs_rejected() {
        let signer = AwsSigV4Signer::new(
            AwsCredentials::new("AKID", "SECRET").with_session_token("tok"),
            "us-east-1",
            "s3",
        )
        .with_timestamp("20150830T123600Z")
        .with_host("bucket.example");
        let mut request = HttpRequest::new("PUT", "/key");
        request.body = b"hello".to_vec();
        signer.sign_request(&mut request).unwrap();
        assert_eq!(request.header("x-amz-security-token"), Some("tok"));
        assert!(request
            .header("authorization")
            .unwrap()
            .contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token"));
        assert_eq!(
            request.header("x-amz-content-sha256"),
            Some("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
        );

        let bad_time = AwsSigV4Signer::new(AwsCredentials::new("a", "b"), "us-east-1", "s3")
            .with_timestamp("not-a-timestamp")
            .with_host("h");
        let mut request = HttpRequest::new("GET", "/");
        assert!(matches!(
            bad_time.sign_request(&mut request),
            Err(StoreError::InvalidInput(_))
        ));
        let no_host = AwsSigV4Signer::new(AwsCredentials::new("a", "b"), "us-east-1", "s3")
            .with_timestamp("20150830T123600Z");
        let mut request = HttpRequest::new("GET", "/");
        assert!(matches!(
            no_host.sign_request(&mut request),
            Err(StoreError::InvalidInput(_))
        ));
        assert_eq!(format_amz_timestamp(0), "19700101T000000Z");
        assert_eq!(format_amz_timestamp(1_440_000_000), "20150819T160000Z");
    }
}
