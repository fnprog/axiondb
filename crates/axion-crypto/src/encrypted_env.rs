//! Transparent encrypted `Environment` wrapper with fixed-size authenticated blocks.
//!
//! File layout (versioned/self-describing):
//! - Header: magic `AXEF` (4B), version (4B), file nonce (24B for v1 XChaCha20-Poly1305,
//!   12B for v2 AES-256-GCM), logical plaintext len (8B), header tag (16B),
//!   with the header prefix (everything before the tag) authenticated as AAD.
//! - Data blocks: 4096-byte plaintext blocks sealed with the algorithm selected by the
//!   header version; each ciphertext block is plaintext_len + 16-byte tag. Block nonces
//!   and AAD bind file nonce, block index, magic, and version.

use axion_hal::{
    Environment, IoError, IoResult, Network, Scheduler, StorageFile, VirtualTimestamp,
};

use crate::kms::{CryptoAlgorithm, FipsPolicy};
use crate::{
    generate_nonce_for, open_bytes_with_algorithm, seal_bytes_with_algorithm, CryptoKey,
};

pub const ENCRYPTED_FILE_MAGIC: u32 = 0x4158_4546; // "AXEF"
/// Version 1 is the legacy/default XChaCha20-Poly1305 encrypted file header.
pub const ENCRYPTED_FILE_VERSION: u32 = 1;
/// Version 2 is the AES-256-GCM encrypted file header.
pub const ENCRYPTED_FILE_VERSION_AES256_GCM: u32 = 2;
pub const BLOCK_PLAINTEXT_SIZE: usize = 4096;
const AEAD_TAG_SIZE: usize = 16;
const LOGICAL_LEN_SIZE: usize = 8;
/// Legacy v1 XChaCha header size (32-byte binding + 8-byte length + 16-byte tag).
pub const ENCRYPTED_FILE_HEADER_SIZE: usize = 56;

fn header_parts(algorithm: CryptoAlgorithm) -> (usize, usize, usize) {
    let binding = 8 + algorithm.nonce_len();
    let prefix = binding + LOGICAL_LEN_SIZE;
    (binding, prefix, prefix + AEAD_TAG_SIZE)
}

fn block_nonce(base: &[u8], block_index: u64) -> Vec<u8> {
    let mut nonce = base.to_vec();
    let len = nonce.len();
    let tail = u64::from_le_bytes(nonce[len - 8..].try_into().unwrap())
        ^ block_index.wrapping_add(1);
    nonce[len - 8..].copy_from_slice(&tail.to_le_bytes());
    nonce
}

fn block_aad(binding: &[u8], block_index: u64) -> Vec<u8> {
    let mut aad = Vec::with_capacity(binding.len() + 8);
    aad.extend_from_slice(binding);
    aad.extend_from_slice(&block_index.to_le_bytes());
    aad
}

fn make_binding(algorithm: CryptoAlgorithm, nonce: &[u8]) -> Vec<u8> {
    let mut binding = Vec::with_capacity(8 + nonce.len());
    binding.extend_from_slice(&ENCRYPTED_FILE_MAGIC.to_le_bytes());
    binding.extend_from_slice(&algorithm.envelope_version().to_le_bytes());
    binding.extend_from_slice(nonce);
    binding
}

fn make_prefix(binding: &[u8], logical_len: u64) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(binding.len() + LOGICAL_LEN_SIZE);
    prefix.extend_from_slice(binding);
    prefix.extend_from_slice(&logical_len.to_le_bytes());
    prefix
}

fn header_tag(
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    nonce: &[u8],
    prefix: &[u8],
) -> IoResult<[u8; AEAD_TAG_SIZE]> {
    let tag = seal_bytes_with_algorithm(key, algorithm, nonce, prefix, &[])?;
    if tag.len() != AEAD_TAG_SIZE {
        return Err(IoError::InvalidInput(
            "unexpected header tag length".to_string(),
        ));
    }
    let mut out = [0u8; AEAD_TAG_SIZE];
    out.copy_from_slice(&tag);
    Ok(out)
}

fn encode_header(
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    nonce: &[u8],
    logical_len: u64,
) -> IoResult<Vec<u8>> {
    let binding = make_binding(algorithm, nonce);
    let prefix = make_prefix(&binding, logical_len);
    let tag = header_tag(key, algorithm, nonce, &prefix)?;
    let mut header = Vec::with_capacity(prefix.len() + AEAD_TAG_SIZE);
    header.extend_from_slice(&prefix);
    header.extend_from_slice(&tag);
    Ok(header)
}

fn decode_file_format(bytes: &[u8]) -> IoResult<(CryptoAlgorithm, usize)> {
    if bytes.len() < 8 {
        return Err(IoError::InvalidInput(
            "invalid encrypted file header magic or version".to_string(),
        ));
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if magic != ENCRYPTED_FILE_MAGIC {
        return Err(IoError::InvalidInput(
            "invalid encrypted file header magic or version".to_string(),
        ));
    }
    let algorithm = CryptoAlgorithm::from_envelope_version(version).map_err(|_| {
        IoError::InvalidInput("invalid encrypted file header magic or version".to_string())
    })?;
    let (_, _, header_len) = header_parts(algorithm);
    Ok((algorithm, header_len))
}

struct ParsedHeader {
    algorithm: CryptoAlgorithm,
    binding: Vec<u8>,
    nonce: Vec<u8>,
    logical_len: u64,
}

fn decode_header(key: &CryptoKey, header: &[u8]) -> IoResult<ParsedHeader> {
    let (algorithm, header_len) = decode_file_format(header)?;
    if header.len() != header_len {
        return Err(IoError::InvalidInput(
            "encrypted file header authentication failed".to_string(),
        ));
    }
    let (binding_len, prefix_len, _) = header_parts(algorithm);
    let prefix = &header[..prefix_len];
    let nonce_len = algorithm.nonce_len();
    let nonce = prefix[8..8 + nonce_len].to_vec();
    let binding = prefix[..binding_len].to_vec();
    let logical_len =
        u64::from_le_bytes(prefix[binding_len..prefix_len].try_into().unwrap());
    let tag = &header[prefix_len..];
    open_bytes_with_algorithm(key, algorithm, &nonce, prefix, tag).map_err(|_| {
        IoError::InvalidInput("encrypted file header authentication failed".to_string())
    })?;
    Ok(ParsedHeader {
        algorithm,
        binding,
        nonce,
        logical_len,
    })
}

fn block_plain_len(logical_len: u64, block_index: u64) -> usize {
    let start = block_index.saturating_mul(BLOCK_PLAINTEXT_SIZE as u64);
    if start >= logical_len {
        0
    } else {
        (logical_len - start).min(BLOCK_PLAINTEXT_SIZE as u64) as usize
    }
}

fn physical_len(algorithm: CryptoAlgorithm, logical_len: u64) -> u64 {
    let block = BLOCK_PLAINTEXT_SIZE as u64;
    let full_blocks = logical_len / block;
    let remainder = logical_len % block;
    let (_, _, header_len) = header_parts(algorithm);
    header_len as u64
        + full_blocks * (block + AEAD_TAG_SIZE as u64)
        + if remainder > 0 {
            remainder + AEAD_TAG_SIZE as u64
        } else {
            0
        }
}

fn block_physical_offset(algorithm: CryptoAlgorithm, block_index: u64) -> u64 {
    let (_, _, header_len) = header_parts(algorithm);
    header_len as u64 + block_index * (BLOCK_PLAINTEXT_SIZE as u64 + AEAD_TAG_SIZE as u64)
}

fn write_initial_header<F: StorageFile>(
    file: &mut F,
    key: &CryptoKey,
    algorithm: CryptoAlgorithm,
    nonce: &[u8],
) -> IoResult<Vec<u8>> {
    let binding = make_binding(algorithm, nonce);
    let header = encode_header(key, algorithm, nonce, 0)?;
    loop {
        match file.write_all_at(0, &header) {
            Ok(()) => break,
            Err(IoError::Interrupted) => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(binding)
}

/// Encrypted positional file implementing `StorageFile`.
#[derive(Debug)]
pub struct EncryptedFile<F: StorageFile> {
    inner: F,
    key: CryptoKey,
    algorithm: CryptoAlgorithm,
    nonce: Vec<u8>,
    binding: Vec<u8>,
    logical_len: u64,
}

impl<F: StorageFile> EncryptedFile<F> {
    pub fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }

    fn read_block(&self, block_index: u64, plain_len: usize) -> IoResult<Vec<u8>> {
        let ct_len = plain_len + AEAD_TAG_SIZE;
        let mut ciphertext = vec![0u8; ct_len];
        self.inner.read_exact_at(
            block_physical_offset(self.algorithm, block_index),
            &mut ciphertext,
        )?;
        let nonce = block_nonce(&self.nonce, block_index);
        let aad = block_aad(&self.binding, block_index);
        open_bytes_with_algorithm(&self.key, self.algorithm, &nonce, &aad, &ciphertext)
            .map_err(|_| {
                IoError::InvalidInput(format!(
                    "encrypted block {block_index} authentication failed"
                ))
            })
    }

    fn seal_block(&self, block_index: u64, plaintext: &[u8]) -> IoResult<Vec<u8>> {
        let nonce = block_nonce(&self.nonce, block_index);
        let aad = block_aad(&self.binding, block_index);
        seal_bytes_with_algorithm(&self.key, self.algorithm, &nonce, &aad, plaintext)
    }

    fn write_header_for(&mut self, logical_len: u64) -> IoResult<()> {
        let header = encode_header(
            &self.key,
            self.algorithm,
            &self.nonce,
            logical_len,
        )?;
        self.inner.write_all_at(0, &header)
    }
}

impl<F: StorageFile> StorageFile for EncryptedFile<F> {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> IoResult<usize> {
        if offset >= self.logical_len || buf.is_empty() {
            return Ok(0);
        }
        let available = (self.logical_len - offset).min(buf.len() as u64) as usize;
        let mut copied = 0usize;
        let mut cursor = offset;
        while copied < available {
            let block_index = cursor / BLOCK_PLAINTEXT_SIZE as u64;
            let block_start = block_index * BLOCK_PLAINTEXT_SIZE as u64;
            let within = (cursor - block_start) as usize;
            let plain_len = block_plain_len(self.logical_len, block_index);
            if within >= plain_len {
                return Err(IoError::InvalidInput(
                    "encrypted file block bounds invariant violated".to_string(),
                ));
            }
            let plain = self.read_block(block_index, plain_len)?;
            let take = (plain_len - within).min(available - copied);
            buf[copied..copied + take].copy_from_slice(&plain[within..within + take]);
            copied += take;
            cursor += take as u64;
        }
        Ok(copied)
    }

    fn write_at(&mut self, offset: u64, data: &[u8]) -> IoResult<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| IoError::InvalidInput("encrypted write offset overflow".to_string()))?;
        let old_len = self.logical_len;
        let new_len = old_len.max(end);
        let first_block = if offset < old_len {
            offset / BLOCK_PLAINTEXT_SIZE as u64
        } else if old_len == 0 {
            0
        } else if old_len % BLOCK_PLAINTEXT_SIZE as u64 == 0 && offset >= old_len {
            old_len / BLOCK_PLAINTEXT_SIZE as u64
        } else {
            (old_len - 1) / BLOCK_PLAINTEXT_SIZE as u64
        };
        let last_block = (end - 1) / BLOCK_PLAINTEXT_SIZE as u64;

        for block_index in first_block..=last_block {
            let block_start = block_index * BLOCK_PLAINTEXT_SIZE as u64;
            let new_plain_len = block_plain_len(new_len, block_index);
            let mut plain = vec![0u8; new_plain_len];
            if block_start < old_len {
                let old_plain_len = block_plain_len(old_len, block_index);
                if old_plain_len > 0 {
                    let old_plain = self.read_block(block_index, old_plain_len)?;
                    let copy_len = old_plain.len().min(plain.len());
                    plain[..copy_len].copy_from_slice(&old_plain[..copy_len]);
                }
            }
            let overlap_start = offset.max(block_start);
            let block_end = block_start + new_plain_len as u64;
            let overlap_end = end.min(block_end);
            if overlap_start < overlap_end {
                let dst_start = (overlap_start - block_start) as usize;
                let src_start = (overlap_start - offset) as usize;
                let len = (overlap_end - overlap_start) as usize;
                plain[dst_start..dst_start + len]
                    .copy_from_slice(&data[src_start..src_start + len]);
            }
            let ciphertext = self.seal_block(block_index, &plain)?;
            self.inner.write_all_at(
                block_physical_offset(self.algorithm, block_index),
                &ciphertext,
            )?;
        }

        self.write_header_for(new_len)?;
        self.logical_len = new_len;
        Ok(data.len())
    }

    fn sync_all(&mut self) -> IoResult<()> {
        self.inner.sync_all()
    }

    fn len(&self) -> IoResult<u64> {
        Ok(self.logical_len)
    }

    fn set_len(&mut self, size: u64) -> IoResult<()> {
        if size == self.logical_len {
            return Ok(());
        }
        if size > self.logical_len {
            let mut pos = self.logical_len;
            let zeros = vec![0u8; BLOCK_PLAINTEXT_SIZE];
            while pos < size {
                let chunk = ((size - pos) as usize).min(BLOCK_PLAINTEXT_SIZE);
                self.write_at(pos, &zeros[..chunk])?;
                pos += chunk as u64;
            }
            return Ok(());
        }

        let old_len = self.logical_len;
        if size > 0 && size % BLOCK_PLAINTEXT_SIZE as u64 != 0 {
            let block_index = size / BLOCK_PLAINTEXT_SIZE as u64;
            let old_plain_len = block_plain_len(old_len, block_index);
            let old_plain = self.read_block(block_index, old_plain_len)?;
            let new_plain_len = (size % BLOCK_PLAINTEXT_SIZE as u64) as usize;
            let ciphertext = self.seal_block(block_index, &old_plain[..new_plain_len])?;
            self.inner.write_all_at(
                block_physical_offset(self.algorithm, block_index),
                &ciphertext,
            )?;
        }
        self.write_header_for(size)?;
        self.inner.set_len(physical_len(self.algorithm, size))?;
        self.logical_len = size;
        Ok(())
    }
}

/// Validates a raw file's AXEF header (v1 XChaCha or v2 AES-256-GCM) without creating,
/// truncating, or modifying it. Used by offline key rotation to fail closed on plaintext,
/// short, corrupt, or wrong-key files before any encrypted environment can lazily
/// initialize them.
pub fn validate_encrypted_file_header<E: Environment>(
    env: &mut E,
    path: &str,
    key: &CryptoKey,
) -> IoResult<u64> {
    if !env.file_exists(path) {
        return Err(IoError::NotFound);
    }
    let file = env.open_file(path)?;
    let len = file.len()?;
    if len < 8 {
        return Err(IoError::InvalidInput(format!(
            "file {path} is too small to be an encrypted AXEF file"
        )));
    }
    let mut prefix = [0u8; 8];
    file.read_exact_at(0, &mut prefix)?;
    let (algorithm, header_len) = decode_file_format(&prefix)?;
    if len < header_len as u64 {
        return Err(IoError::InvalidInput(format!(
            "file {path} is too small to be an encrypted AXEF file"
        )));
    }
    let mut header = vec![0u8; header_len];
    header[..8].copy_from_slice(&prefix);
    if header_len > 8 {
        file.read_exact_at(8, &mut header[8..])?;
    }
    let parsed = decode_header(key, &header)?;
    debug_assert!(parsed.algorithm == algorithm);
    Ok(parsed.logical_len)
}

/// `Environment` wrapper that transparently encrypts every file at rest.
#[derive(Debug)]
pub struct EncryptedEnv<E: Environment> {
    inner: E,
    key: CryptoKey,
    policy: FipsPolicy,
    algorithm: CryptoAlgorithm,
}

impl<E: Environment> EncryptedEnv<E> {
    /// Legacy/default constructor: new files use XChaCha20-Poly1305, while existing
    /// files remain readable according to their self-describing header version.
    pub fn new(inner: E, key: CryptoKey) -> Self {
        Self {
            inner,
            key,
            policy: FipsPolicy::standard(),
            algorithm: CryptoAlgorithm::XChaCha20Poly1305,
        }
    }

    /// Selects the cipher for newly created files (existing files self-describe).
    pub fn new_with_algorithm(inner: E, key: CryptoKey, algorithm: CryptoAlgorithm) -> Self {
        Self {
            inner,
            key,
            policy: FipsPolicy::standard(),
            algorithm,
        }
    }

    /// Constructs an encrypted environment after enforcing the supplied FIPS policy.
    /// Strict mode fails closed because a raw software key is not an attested provider.
    pub fn new_with_policy(inner: E, key: CryptoKey, policy: FipsPolicy) -> IoResult<Self> {
        Self::new_with_algorithm_and_policy(
            inner,
            key,
            CryptoAlgorithm::XChaCha20Poly1305,
            policy,
        )
    }

    /// Explicit algorithm + policy constructor. FIPS strict mode cannot be satisfied by
    /// a raw key; it requires an attested external key provider path.
    pub fn new_with_algorithm_and_policy(
        inner: E,
        key: CryptoKey,
        algorithm: CryptoAlgorithm,
        policy: FipsPolicy,
    ) -> IoResult<Self> {
        policy.ensure_allowed_with_attestation(algorithm, None)?;
        Ok(Self {
            inner,
            key,
            policy,
            algorithm,
        })
    }

    pub fn policy(&self) -> FipsPolicy {
        self.policy
    }

    pub fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }

    pub fn inner(&self) -> &E {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut E {
        &mut self.inner
    }

    pub fn into_inner(self) -> E {
        self.inner
    }
}

impl<E: Environment> Environment for EncryptedEnv<E> {
    type File = EncryptedFile<E::File>;

    fn now(&self) -> VirtualTimestamp {
        self.inner.now()
    }

    fn advance_time(&mut self, ticks: u64) {
        self.inner.advance_time(ticks);
    }

    fn random_u64(&mut self) -> u64 {
        self.inner.random_u64()
    }

    fn open_file(&mut self, path: &str) -> IoResult<Self::File> {
        let mut inner = self.inner.open_file(path)?;
        let len = inner.len()?;
        if len == 0 {
            let nonce = generate_nonce_for(&mut self.inner, self.algorithm);
            let binding = write_initial_header(&mut inner, &self.key, self.algorithm, &nonce)?;
            return Ok(EncryptedFile {
                inner,
                key: self.key,
                algorithm: self.algorithm,
                nonce,
                binding,
                logical_len: 0,
            });
        }
        if len < 8 {
            return Err(IoError::InvalidInput(
                "encrypted file header is truncated".to_string(),
            ));
        }
        let mut prefix = [0u8; 8];
        inner.read_exact_at(0, &mut prefix)?;
        let (_algorithm, header_len) = decode_file_format(&prefix)?;
        if len < header_len as u64 {
            return Err(IoError::InvalidInput(
                "encrypted file header authentication failed".to_string(),
            ));
        }
        let mut header = vec![0u8; header_len];
        header[..8].copy_from_slice(&prefix);
        inner.read_exact_at(8, &mut header[8..])?;
        let parsed = decode_header(&self.key, &header)?;
        Ok(EncryptedFile {
            inner,
            key: self.key,
            algorithm: parsed.algorithm,
            nonce: parsed.nonce,
            binding: parsed.binding,
            logical_len: parsed.logical_len,
        })
    }

    fn file_exists(&self, path: &str) -> bool {
        self.inner.file_exists(path)
    }

    fn remove_file(&mut self, path: &str) -> IoResult<()> {
        self.inner.remove_file(path)
    }

    fn rename_file(&mut self, from: &str, to: &str) -> IoResult<()> {
        self.inner.rename_file(from, to)
    }

    fn list_files(&self) -> Vec<String> {
        self.inner.list_files()
    }

    fn scheduler(&mut self) -> &mut dyn Scheduler {
        self.inner.scheduler()
    }

    fn network(&mut self) -> &mut dyn Network {
        self.inner.network()
    }
}
