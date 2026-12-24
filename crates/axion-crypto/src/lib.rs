//! XChaCha20-Poly1305 authenticated encryption at rest for AxionDB exports and snapshots.
//!
//! Nonces are drawn deterministically from `Environment::random_u64()` so simulation
//! runs are reproducible; the envelope binds the magic, version, and nonce as AAD.

use std::collections::BTreeMap;

mod encrypted_env;
pub mod kms;

use axion_hal::{Environment, IoError, IoResult, StorageFile};
use axion_storage::RowStore;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};

pub use encrypted_env::{
    validate_encrypted_file_header, EncryptedEnv, EncryptedFile, BLOCK_PLAINTEXT_SIZE,
    ENCRYPTED_FILE_HEADER_SIZE, ENCRYPTED_FILE_MAGIC, ENCRYPTED_FILE_VERSION,
};
pub use kms::{
    decrypt_file_envelope, encrypt_file_envelope, envelope_key_id, envelope_open, envelope_seal,
    rewrap_envelope, CryptoAlgorithm, EnvKeyProvider, FileKeyProvider, FipsPolicy,
    InMemoryKeyProvider, KeyProvider, ENVELOPE_KEY_MAGIC, ENVELOPE_KEY_VERSION,
};

pub const ENVELOPE_MAGIC: u32 = 0x4158_4345; // "AXCE"
pub const ENVELOPE_VERSION: u32 = 1;
pub const NONCE_SIZE: usize = 24;
pub const KEY_SIZE: usize = 32;
const HEADER_SIZE: usize = 4 + 4 + NONCE_SIZE;

pub type CryptoKey = [u8; KEY_SIZE];
pub type Nonce = [u8; NONCE_SIZE];

fn cipher(key: &CryptoKey) -> IoResult<XChaCha20Poly1305> {
    XChaCha20Poly1305::new_from_slice(key)
        .map_err(|_| IoError::InvalidInput("invalid XChaCha20-Poly1305 key length".to_string()))
}

/// Draws a deterministic 24-byte XChaCha20 nonce from the environment RNG.
pub fn generate_nonce<E: Environment>(env: &mut E) -> Nonce {
    let mut nonce = [0u8; NONCE_SIZE];
    for chunk in nonce.chunks_mut(8) {
        chunk.copy_from_slice(&env.random_u64().to_le_bytes());
    }
    nonce
}

pub fn seal_bytes(
    key: &CryptoKey,
    nonce: &Nonce,
    aad: &[u8],
    plaintext: &[u8],
) -> IoResult<Vec<u8>> {
    let cipher = cipher(key)?;
    let nonce = XNonce::from_slice(nonce);
    cipher
        .encrypt(
            nonce,
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| IoError::InvalidInput("encryption failed".to_string()))
}

pub fn open_bytes(
    key: &CryptoKey,
    nonce: &Nonce,
    aad: &[u8],
    ciphertext: &[u8],
) -> IoResult<Vec<u8>> {
    let cipher = cipher(key)?;
    let nonce = XNonce::from_slice(nonce);
    cipher
        .decrypt(
            nonce,
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| IoError::InvalidInput("encrypted data authentication failed".to_string()))
}

fn encode_envelope(key: &CryptoKey, nonce: &Nonce, plaintext: &[u8]) -> IoResult<Vec<u8>> {
    let mut header = [0u8; HEADER_SIZE];
    header[0..4].copy_from_slice(&ENVELOPE_MAGIC.to_le_bytes());
    header[4..8].copy_from_slice(&ENVELOPE_VERSION.to_le_bytes());
    header[8..HEADER_SIZE].copy_from_slice(nonce);
    let ciphertext = seal_bytes(key, nonce, &header, plaintext)?;
    let mut out = Vec::with_capacity(HEADER_SIZE + ciphertext.len());
    out.extend_from_slice(&header);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

fn decode_envelope(key: &CryptoKey, bytes: &[u8]) -> IoResult<Vec<u8>> {
    if bytes.len() < HEADER_SIZE + 16 {
        return Err(IoError::InvalidInput(
            "encrypted envelope too small".to_string(),
        ));
    }
    let header = &bytes[..HEADER_SIZE];
    let magic = u32::from_le_bytes(header[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
    if magic != ENVELOPE_MAGIC {
        return Err(IoError::InvalidInput(
            "invalid encrypted envelope magic".to_string(),
        ));
    }
    if version != ENVELOPE_VERSION {
        return Err(IoError::InvalidInput(format!(
            "unsupported encrypted envelope version {version}"
        )));
    }
    let mut nonce = [0u8; NONCE_SIZE];
    nonce.copy_from_slice(&header[8..HEADER_SIZE]);
    open_bytes(key, &nonce, header, &bytes[HEADER_SIZE..])
}

/// Atomically writes an encrypted envelope to `path` using a fresh environment nonce.
pub fn encrypt_file<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
    plaintext: &[u8],
) -> IoResult<Nonce> {
    let nonce = generate_nonce(env);
    let bytes = encode_envelope(key, &nonce, plaintext)?;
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

/// Reads and authenticates/decrypts an envelope written by `encrypt_file`.
pub fn decrypt_file<E: Environment>(env: &mut E, path: &str, key: &CryptoKey) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("encrypted file too large".to_string()))?;
    let mut bytes = vec![0u8; len_usize];
    if len_usize > 0 {
        file.read_exact_at(0, &mut bytes)?;
    }
    decode_envelope(key, &bytes)
}

/// Encrypts a `RowStore` snapshot export to an authenticated file at rest.
pub fn encrypt_snapshot_at_rest<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
    store: &RowStore<E>,
) -> IoResult<(u64, Nonce)> {
    let (lsn, snapshot_bytes) = store.export_snapshot_bytes()?;
    let nonce = encrypt_file(env, path, key, &snapshot_bytes)?;
    Ok((lsn, nonce))
}

/// Decrypts and decodes a snapshot file created by `encrypt_snapshot_at_rest`.
pub fn decrypt_snapshot_at_rest<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
) -> IoResult<(u64, BTreeMap<Vec<u8>, Vec<u8>>)> {
    let snapshot_bytes = decrypt_file(env, path, key)?;
    axion_storage::decode_snapshot_bytes(&snapshot_bytes, None)
}
