//! Authenticated encryption at rest for AxionDB exports, snapshots, and files.
//!
//! The legacy/default cipher is XChaCha20-Poly1305 (`AXCE`/`AXEF`/`AXKE` version 1,
//! byte-compatible with earlier releases). AES-256-GCM (via `ring`) is available on
//! explicit request and uses self-describing version 2 formats. Nonces are drawn
//! deterministically from `Environment::random_u64()` so simulation runs are
//! reproducible; every format binds its header/version/nonce (and key id) as AAD.

use std::collections::BTreeMap;

mod encrypted_env;
pub mod kms;
mod kms_http;

use axion_hal::{Environment, IoError, IoResult, StorageFile};
use axion_storage::RowStore;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use ring::aead::{Aad, LessSafeKey, Nonce as RingNonce, UnboundKey, AES_256_GCM};

pub use encrypted_env::{
    validate_encrypted_file_header, EncryptedEnv, EncryptedFile, BLOCK_PLAINTEXT_SIZE,
    ENCRYPTED_FILE_HEADER_SIZE, ENCRYPTED_FILE_MAGIC, ENCRYPTED_FILE_VERSION,
    ENCRYPTED_FILE_VERSION_AES256_GCM,
};
pub use kms::{
    decrypt_file_envelope, encrypt_file_envelope, encrypt_file_envelope_with_algorithm,
    envelope_key_algorithm, envelope_key_id, envelope_open, envelope_seal,
    envelope_seal_with_algorithm, is_key_envelope, key_envelope_algorithm, rewrap_envelope,
    rewrap_envelope_with_algorithm, CryptoAlgorithm, EnvKeyProvider, FipsAttestation,
    FileKeyProvider, FipsPolicy, InMemoryKeyProvider, KeyProvider, ENVELOPE_KEY_MAGIC,
    ENVELOPE_KEY_VERSION, ENVELOPE_KEY_VERSION_AES256_GCM,
};
pub use kms_http::{
    HttpKmsProvider, HttpKmsTransport, KmsRequest, KmsResponse, KmsTransport,
};

pub const ENVELOPE_MAGIC: u32 = 0x4158_4345; // "AXCE"
/// Version 1 is the legacy/default XChaCha20-Poly1305 raw envelope.
pub const ENVELOPE_VERSION: u32 = 1;
/// Version 2 is the self-describing AES-256-GCM raw envelope.
pub const ENVELOPE_VERSION_AES256_GCM: u32 = 2;
pub const NONCE_SIZE: usize = 24;
pub const AES_GCM_NONCE_SIZE: usize = 12;
pub const KEY_SIZE: usize = 32;
pub const AEAD_TAG_SIZE: usize = 16;

pub type CryptoKey = [u8; KEY_SIZE];
pub type Nonce = [u8; NONCE_SIZE];
pub type AesNonce = [u8; AES_GCM_NONCE_SIZE];

pub(crate) fn random_key_bytes<E: Environment>(env: &mut E) -> CryptoKey {
    let mut key = [0u8; KEY_SIZE];
    for chunk in key.chunks_mut(8) {
        chunk.copy_from_slice(&env.random_u64().to_le_bytes());
    }
    key
}

fn cipher(key: &CryptoKey) -> IoResult<XChaCha20Poly1305> {
    XChaCha20Poly1305::new_from_slice(key)
        .map_err(|_| IoError::InvalidInput("invalid XChaCha20-Poly1305 key length".to_string()))
}

fn aes_cipher(key: &CryptoKey) -> IoResult<LessSafeKey> {
    let unbound = UnboundKey::new(&AES_256_GCM, key)
        .map_err(|_| IoError::InvalidInput("invalid AES-256-GCM key length".to_string()))?;
    Ok(LessSafeKey::new(unbound))
}

/// Draws a deterministic 24-byte legacy XChaCha20 nonce from the environment RNG.
pub fn generate_nonce<E: Environment>(env: &mut E) -> Nonce {
    let mut nonce = [0u8; NONCE_SIZE];
    for chunk in nonce.chunks_mut(8) {
        chunk.copy_from_slice(&env.random_u64().to_le_bytes());
    }
    nonce
}

/// Draws a deterministic 12-byte AES-256-GCM nonce from the environment RNG.
pub fn generate_aes_nonce<E: Environment>(env: &mut E) -> AesNonce {
    let mut nonce = [0u8; AES_GCM_NONCE_SIZE];
    for chunk in nonce.chunks_mut(8) {
        let bytes = env.random_u64().to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
    nonce
}

/// Deterministic algorithm-sized nonce (24 bytes XChaCha, 12 bytes AES-GCM).
pub fn generate_nonce_for<E: Environment>(env: &mut E, algorithm: CryptoAlgorithm) -> Vec<u8> {
    match algorithm {
        CryptoAlgorithm::XChaCha20Poly1305 => generate_nonce(env).to_vec(),
        CryptoAlgorithm::Aes256Gcm => generate_aes_nonce(env).to_vec(),
    }
}

/// Encrypts with the legacy/default XChaCha20-Poly1305 cipher.
pub fn seal_bytes(
    key: &CryptoKey,
    nonce: &Nonce,
    aad: &[u8],
    plaintext: &[u8],
) -> IoResult<Vec<u8>> {
    seal_bytes_with_algorithm(key, CryptoAlgorithm::XChaCha20Poly1305, nonce, aad, plaintext)
}

/// Decrypts with the legacy/default XChaCha20-Poly1305 cipher.
pub fn open_bytes(
    key: &CryptoKey,
    nonce: &Nonce,
    aad: &[u8],
    ciphertext: &[u8],
) -> IoResult<Vec<u8>> {
    open_bytes_with_algorithm(key, CryptoAlgorithm::XChaCha20Poly1305, nonce, aad, ciphertext)
}

/// Encrypts using the selected AEAD. Returns ciphertext || 16-byte authentication tag.
pub fn seal_bytes_with_algorithm(
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    nonce: &[u8],
    aad: &[u8],
    plaintext: &[u8],
) -> IoResult<Vec<u8>> {
    if nonce.len() != algorithm.nonce_len() {
        return Err(IoError::InvalidInput(format!(
            "invalid {} nonce length {} (expected {})",
            algorithm.as_str(),
            nonce.len(),
            algorithm.nonce_len()
        )));
    }
    match algorithm {
        CryptoAlgorithm::XChaCha20Poly1305 => {
            let cipher = cipher(key)?;
            cipher
                .encrypt(
                    XNonce::from_slice(nonce),
                    Payload {
                        msg: plaintext,
                        aad,
                    },
                )
                .map_err(|_| IoError::InvalidInput("encryption failed".to_string()))
        }
        CryptoAlgorithm::Aes256Gcm => {
            let cipher = aes_cipher(key)?;
            let nonce = RingNonce::try_assume_unique_for_key(nonce).map_err(|_| {
                IoError::InvalidInput("invalid AES-256-GCM nonce length".to_string())
            })?;
            let mut out = plaintext.to_vec();
            cipher
                .seal_in_place_append_tag(nonce, Aad::from(aad), &mut out)
                .map_err(|_| IoError::InvalidInput("encryption failed".to_string()))?;
            Ok(out)
        }
    }
}

/// Decrypts and authenticates ciphertext produced by `seal_bytes_with_algorithm`.
pub fn open_bytes_with_algorithm(
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    nonce: &[u8],
    aad: &[u8],
    ciphertext: &[u8],
) -> IoResult<Vec<u8>> {
    if nonce.len() != algorithm.nonce_len() {
        return Err(IoError::InvalidInput(format!(
            "invalid {} nonce length {} (expected {})",
            algorithm.as_str(),
            nonce.len(),
            algorithm.nonce_len()
        )));
    }
    match algorithm {
        CryptoAlgorithm::XChaCha20Poly1305 => {
            let cipher = cipher(key)?;
            cipher
                .decrypt(
                    XNonce::from_slice(nonce),
                    Payload {
                        msg: ciphertext,
                        aad,
                    },
                )
                .map_err(|_| {
                    IoError::InvalidInput("encrypted data authentication failed".to_string())
                })
        }
        CryptoAlgorithm::Aes256Gcm => {
            let cipher = aes_cipher(key)?;
            let nonce = RingNonce::try_assume_unique_for_key(nonce).map_err(|_| {
                IoError::InvalidInput("invalid AES-256-GCM nonce length".to_string())
            })?;
            let mut out = ciphertext.to_vec();
            let plain_len = {
                let plain = cipher
                    .open_in_place(nonce, Aad::from(aad), &mut out)
                    .map_err(|_| {
                        IoError::InvalidInput("encrypted data authentication failed".to_string())
                    })?;
                plain.len()
            };
            out.truncate(plain_len);
            Ok(out)
        }
    }
}

fn raw_envelope_header_len(algorithm: CryptoAlgorithm) -> usize {
    8 + algorithm.nonce_len()
}

/// Encodes and encrypts a raw AXCE envelope with a caller-provided nonce.
pub fn encrypt_envelope_bytes_with_algorithm(
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    nonce: &[u8],
    plaintext: &[u8],
) -> IoResult<Vec<u8>> {
    if nonce.len() != algorithm.nonce_len() {
        return Err(IoError::InvalidInput(format!(
            "invalid {} nonce length {} (expected {})",
            algorithm.as_str(),
            nonce.len(),
            algorithm.nonce_len()
        )));
    }
    let header_len = raw_envelope_header_len(algorithm);
    let mut header = vec![0u8; header_len];
    header[0..4].copy_from_slice(&ENVELOPE_MAGIC.to_le_bytes());
    header[4..8].copy_from_slice(&algorithm.envelope_version().to_le_bytes());
    header[8..header_len].copy_from_slice(nonce);
    let ciphertext = seal_bytes_with_algorithm(key, algorithm, nonce, &header, plaintext)?;
    let mut out = Vec::with_capacity(header_len + ciphertext.len());
    out.extend_from_slice(&header);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Returns the algorithm identified by a raw AXCE envelope header.
pub fn raw_envelope_algorithm(bytes: &[u8]) -> IoResult<CryptoAlgorithm> {
    if bytes.len() < 8 {
        return Err(IoError::InvalidInput(
            "encrypted envelope too small".to_string(),
        ));
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    if magic != ENVELOPE_MAGIC {
        return Err(IoError::InvalidInput(
            "invalid encrypted envelope magic".to_string(),
        ));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    CryptoAlgorithm::from_envelope_version(version)
}

/// True when `bytes` starts with a supported raw AXCE envelope header.
pub fn is_raw_envelope(bytes: &[u8]) -> bool {
    raw_envelope_algorithm(bytes).is_ok()
}

/// Decrypts a raw AXCE envelope, selecting the cipher from its authenticated version tag.
pub fn decrypt_envelope_bytes(key: &CryptoKey, bytes: &[u8]) -> IoResult<Vec<u8>> {
    let algorithm = raw_envelope_algorithm(bytes)?;
    let header_len = raw_envelope_header_len(algorithm);
    if bytes.len() < header_len + AEAD_TAG_SIZE {
        return Err(IoError::InvalidInput(
            "encrypted envelope too small".to_string(),
        ));
    }
    let header = &bytes[..header_len];
    let nonce = &header[8..header_len];
    open_bytes_with_algorithm(key, algorithm, nonce, header, &bytes[header_len..])
}

/// Encrypts a raw AXCE envelope with the selected algorithm and a fresh deterministic nonce.
pub fn encrypt_envelope_bytes_with_nonce<E: Environment>(
    env: &mut E,
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    plaintext: &[u8],
) -> IoResult<(Vec<u8>, Vec<u8>)> {
    let nonce = generate_nonce_for(env, algorithm);
    let bytes = encrypt_envelope_bytes_with_algorithm(key, algorithm, &nonce, plaintext)?;
    Ok((nonce, bytes))
}

/// Atomically writes an encrypted envelope with the selected algorithm;
/// returns the generated nonce bytes.
pub fn encrypt_file_with_algorithm<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    plaintext: &[u8],
) -> IoResult<Vec<u8>> {
    let (nonce, bytes) =
        encrypt_envelope_bytes_with_nonce(env, key, algorithm, plaintext)?;
    let tmp = format!("{path}.tmp");
    {
        let mut file = env.open_file(&tmp)?;
        file.set_len(0)?;
        file.write_all_at(0, &bytes)?;
        file.sync_all()?;
    }
    env.rename_file(&tmp, path)?;
    Ok(nonce)
}

/// Atomically writes a legacy/default XChaCha20-Poly1305 encrypted envelope to `path`.
pub fn encrypt_file<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
    plaintext: &[u8],
) -> IoResult<Nonce> {
    let nonce = encrypt_file_with_algorithm(
        env,
        path,
        key,
        CryptoAlgorithm::XChaCha20Poly1305,
        plaintext,
    )?;
    let mut out = [0u8; NONCE_SIZE];
    out.copy_from_slice(&nonce);
    Ok(out)
}

/// Reads and authenticates/decrypts an envelope written by `encrypt_file` or
/// `encrypt_file_with_algorithm`; the header version selects the cipher.
pub fn decrypt_file<E: Environment>(env: &mut E, path: &str, key: &CryptoKey) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("encrypted file too large".to_string()))?;
    let mut bytes = vec![0u8; len_usize];
    if len_usize > 0 {
        file.read_exact_at(0, &mut bytes)?;
    }
    decrypt_envelope_bytes(key, &bytes)
}

/// Encrypts a `RowStore` snapshot with an explicit cipher.
pub fn encrypt_snapshot_at_rest_with_algorithm<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    store: &RowStore<E>,
) -> IoResult<(u64, Vec<u8>)> {
    let (lsn, snapshot_bytes) = store.export_snapshot_bytes()?;
    let nonce =
        encrypt_file_with_algorithm(env, path, key, algorithm, &snapshot_bytes)?;
    Ok((lsn, nonce))
}

/// Encrypts a `RowStore` snapshot export to an authenticated file at rest (legacy default).
pub fn encrypt_snapshot_at_rest<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
    store: &RowStore<E>,
) -> IoResult<(u64, Nonce)> {
    let (lsn, nonce) = encrypt_snapshot_at_rest_with_algorithm(
        env,
        path,
        key,
        CryptoAlgorithm::XChaCha20Poly1305,
        store,
    )?;
    let mut out = [0u8; NONCE_SIZE];
    out.copy_from_slice(&nonce);
    Ok((lsn, out))
}

/// Decrypts and decodes a snapshot file created by `encrypt_snapshot_at_rest*`.
pub fn decrypt_snapshot_at_rest<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
) -> IoResult<(u64, BTreeMap<Vec<u8>, Vec<u8>>)> {
    let snapshot_bytes = decrypt_file(env, path, key)?;
    axion_storage::decode_snapshot_bytes(&snapshot_bytes, None)
}
