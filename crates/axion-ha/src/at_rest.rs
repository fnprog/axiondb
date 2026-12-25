//! Authenticated encryption at rest for HA metadata, log, and snapshot files.
//!
//! HA files use a self-describing versioned container (`AXHE` magic, container
//! version, cipher id, random nonce) with the header and a per-file domain string
//! bound as AEAD associated data. Nonces come from the OS RNG via `ring`; the HA
//! edge is not part of the deterministic kernel. The plaintext formats remain
//! decoded unchanged for legacy plaintext HA data directories.

use std::fmt;

use axion_crypto::{
    open_bytes_with_algorithm, seal_bytes_with_algorithm, CryptoAlgorithm, CryptoKey, AEAD_TAG_SIZE,
};
use ring::rand::{SecureRandom, SystemRandom};

use crate::HaError;

pub const HA_ENCRYPTION_MAGIC: [u8; 4] = *b"AXHE";
pub const HA_ENCRYPTION_VERSION: u16 = 1;
const HEADER_FIXED: usize = 8;

pub(crate) const DOMAIN_STATE: &[u8] = b"axion-ha:state:v1";
pub(crate) const DOMAIN_SNAPSHOT: &[u8] = b"axion-ha:snapshot:v1";
pub(crate) const DOMAIN_LOG_HEADER: &[u8] = b"axion-ha:log-header:v1";
pub(crate) const DOMAIN_LOG_RECORD: &[u8] = b"axion-ha:log-record:v1";

/// At-rest encryption key/cipher for HA metadata, log, and snapshot files.
#[derive(Clone)]
pub struct HaEncryption {
    key: CryptoKey,
    algorithm: CryptoAlgorithm,
}

impl fmt::Debug for HaEncryption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HaEncryption")
            .field("algorithm", &self.algorithm.config_name())
            .field("key", &"<redacted>")
            .finish()
    }
}

impl HaEncryption {
    pub fn new(key: CryptoKey, algorithm: CryptoAlgorithm) -> Self {
        Self { key, algorithm }
    }

    pub fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }

    /// Compares the key bytes in constant time (used for reload/key validation).
    pub fn key_matches(&self, key: &CryptoKey) -> bool {
        crate::constant_time_eq(&self.key, key)
    }

    pub(crate) fn with_algorithm(&self, algorithm: CryptoAlgorithm) -> Self {
        Self {
            key: self.key,
            algorithm,
        }
    }
}

fn cipher_id(algorithm: CryptoAlgorithm) -> u16 {
    match algorithm {
        CryptoAlgorithm::XChaCha20Poly1305 => 1,
        CryptoAlgorithm::Aes256Gcm => 2,
    }
}

fn algorithm_from_cipher_id(id: u16) -> Result<CryptoAlgorithm, HaError> {
    match id {
        1 => Ok(CryptoAlgorithm::XChaCha20Poly1305),
        2 => Ok(CryptoAlgorithm::Aes256Gcm),
        other => Err(HaError::Corrupt(format!(
            "unsupported HA encrypted-file cipher id {other}"
        ))),
    }
}

fn random_nonce(algorithm: CryptoAlgorithm) -> Result<Vec<u8>, HaError> {
    let mut nonce = vec![0u8; algorithm.nonce_len()];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| HaError::Io("OS random source failed for HA nonce".to_string()))?;
    Ok(nonce)
}

fn build_aad(header: &[u8], domain: &[u8]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(header.len() + 1 + domain.len());
    aad.extend_from_slice(header);
    aad.push(0);
    aad.extend_from_slice(domain);
    aad
}

fn auth_error(domain: &[u8]) -> HaError {
    let kind = if domain == DOMAIN_STATE {
        "state"
    } else if domain == DOMAIN_SNAPSHOT {
        "snapshot"
    } else {
        "log"
    };
    HaError::Corrupt(format!(
        "HA {kind} authentication failed (wrong key or tampered/truncated data)"
    ))
}

pub(crate) fn is_encrypted_ha_bytes(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes[..4] == HA_ENCRYPTION_MAGIC
}

fn encode_header_prefix(algorithm: CryptoAlgorithm, nonce: &[u8]) -> Vec<u8> {
    let mut header = Vec::with_capacity(HEADER_FIXED + nonce.len());
    header.extend_from_slice(&HA_ENCRYPTION_MAGIC);
    header.extend_from_slice(&HA_ENCRYPTION_VERSION.to_le_bytes());
    header.extend_from_slice(&cipher_id(algorithm).to_le_bytes());
    header.extend_from_slice(nonce);
    header
}

fn parse_header_prefix(bytes: &[u8]) -> Result<(CryptoAlgorithm, Vec<u8>, usize), HaError> {
    if bytes.len() < HEADER_FIXED {
        return Err(HaError::Corrupt(
            "HA encrypted file header is truncated".to_string(),
        ));
    }
    if bytes[..4] != HA_ENCRYPTION_MAGIC {
        return Err(HaError::Corrupt(
            "invalid HA encrypted-file magic".to_string(),
        ));
    }
    let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
    if version != HA_ENCRYPTION_VERSION {
        return Err(HaError::Corrupt(format!(
            "unsupported HA encrypted-file version {version}"
        )));
    }
    let cipher = u16::from_le_bytes(bytes[6..8].try_into().unwrap());
    let algorithm = algorithm_from_cipher_id(cipher)?;
    let header_len = HEADER_FIXED + algorithm.nonce_len();
    if bytes.len() < header_len {
        return Err(HaError::Corrupt(
            "HA encrypted file header is truncated".to_string(),
        ));
    }
    Ok((algorithm, bytes[..header_len].to_vec(), header_len))
}

/// Encrypts a single HA state/snapshot blob with a fresh random nonce and
/// domain-separated AAD.
pub(crate) fn encrypt_ha_blob(
    domain: &[u8],
    enc: &HaEncryption,
    plaintext: &[u8],
) -> Result<Vec<u8>, HaError> {
    let nonce = random_nonce(enc.algorithm)?;
    let header = encode_header_prefix(enc.algorithm, &nonce);
    let aad = build_aad(&header, domain);
    let ciphertext = seal_bytes_with_algorithm(&enc.key, enc.algorithm, &nonce, &aad, plaintext)
        .map_err(|e| HaError::Io(format!("HA at-rest encryption failed: {e}")))?;
    let mut out = Vec::with_capacity(header.len() + ciphertext.len());
    out.extend_from_slice(&header);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Decrypts and authenticates a single HA state/snapshot blob.
pub(crate) fn decrypt_ha_blob(
    domain: &[u8],
    enc: &HaEncryption,
    bytes: &[u8],
) -> Result<Vec<u8>, HaError> {
    let (algorithm, header, header_len) = parse_header_prefix(bytes)?;
    if bytes.len() < header_len + AEAD_TAG_SIZE {
        return Err(auth_error(domain));
    }
    let nonce = &header[HEADER_FIXED..header_len];
    let aad = build_aad(&header, domain);
    open_bytes_with_algorithm(&enc.key, algorithm, nonce, &aad, &bytes[header_len..])
        .map_err(|_| auth_error(domain))
}

pub(crate) fn encode_encrypted_log_header(enc: &HaEncryption) -> Result<Vec<u8>, HaError> {
    let nonce = random_nonce(enc.algorithm)?;
    let prefix = encode_header_prefix(enc.algorithm, &nonce);
    let aad = build_aad(&prefix, DOMAIN_LOG_HEADER);
    let tag = seal_bytes_with_algorithm(&enc.key, enc.algorithm, &nonce, &aad, &[])
        .map_err(|e| HaError::Io(format!("HA log header encryption failed: {e}")))?;
    let mut header = prefix;
    header.extend_from_slice(&tag);
    Ok(header)
}

pub(crate) fn decode_encrypted_log_header(
    enc: &HaEncryption,
    bytes: &[u8],
) -> Result<(Vec<u8>, usize), HaError> {
    let (algorithm, prefix, prefix_len) = parse_header_prefix(bytes)?;
    let header_len = prefix_len + AEAD_TAG_SIZE;
    if bytes.len() < header_len {
        return Err(auth_error(DOMAIN_LOG_RECORD));
    }
    let nonce = &prefix[HEADER_FIXED..prefix_len];
    let aad = build_aad(&prefix, DOMAIN_LOG_HEADER);
    let plain = open_bytes_with_algorithm(
        &enc.key,
        algorithm,
        nonce,
        &aad,
        &bytes[prefix_len..header_len],
    )
    .map_err(|_| auth_error(DOMAIN_LOG_RECORD))?;
    if !plain.is_empty() {
        return Err(auth_error(DOMAIN_LOG_RECORD));
    }
    Ok((bytes[..header_len].to_vec(), header_len))
}

pub(crate) fn encrypted_log_header_algorithm(header: &[u8]) -> Result<CryptoAlgorithm, HaError> {
    parse_header_prefix(header).map(|(algorithm, _, _)| algorithm)
}

pub(crate) fn encrypt_log_record(
    enc: &HaEncryption,
    header: &[u8],
    offset: u64,
    plaintext: &[u8],
) -> Result<Vec<u8>, HaError> {
    let plain_len = u32::try_from(plaintext.len())
        .map_err(|_| HaError::InvalidArgument("HA log record too large".to_string()))?;
    let nonce = random_nonce(enc.algorithm)?;
    let mut aad = build_aad(header, DOMAIN_LOG_RECORD);
    aad.extend_from_slice(&offset.to_le_bytes());
    aad.extend_from_slice(&plain_len.to_le_bytes());
    let ciphertext = seal_bytes_with_algorithm(&enc.key, enc.algorithm, &nonce, &aad, plaintext)
        .map_err(|e| HaError::Io(format!("HA log record encryption failed: {e}")))?;
    let mut out = Vec::with_capacity(4 + nonce.len() + ciphertext.len());
    out.extend_from_slice(&plain_len.to_le_bytes());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

pub(crate) fn decrypt_log_record(
    enc: &HaEncryption,
    header: &[u8],
    offset: u64,
    bytes: &[u8],
) -> Result<(Vec<u8>, usize), HaError> {
    if bytes.len() < 4 {
        return Err(HaError::Corrupt(
            "HA encrypted log record frame is truncated".to_string(),
        ));
    }
    let plain_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let (algorithm, _, _) = parse_header_prefix(header)?;
    let nonce_len = algorithm.nonce_len();
    let record_len = 4usize
        .checked_add(nonce_len)
        .and_then(|n| n.checked_add(plain_len))
        .and_then(|n| n.checked_add(AEAD_TAG_SIZE))
        .ok_or_else(|| HaError::Corrupt("HA encrypted log record length overflow".to_string()))?;
    if bytes.len() < record_len {
        return Err(HaError::Corrupt(
            "HA encrypted log record is truncated".to_string(),
        ));
    }
    let nonce = &bytes[4..4 + nonce_len];
    let ciphertext = &bytes[4 + nonce_len..record_len];
    let mut aad = build_aad(header, DOMAIN_LOG_RECORD);
    aad.extend_from_slice(&offset.to_le_bytes());
    aad.extend_from_slice(&(plain_len as u32).to_le_bytes());
    let plain = open_bytes_with_algorithm(&enc.key, algorithm, nonce, &aad, ciphertext)
        .map_err(|_| auth_error(DOMAIN_LOG_RECORD))?;
    Ok((plain, record_len))
}
