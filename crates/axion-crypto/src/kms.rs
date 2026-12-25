//! Key-provider abstraction (KMS/HSM hooks) and envelope encryption for data and backups.
//!
//! Key material is 32 bytes for XChaCha20-Poly1305 and AES-256-GCM. Software providers keep
//! a current (active) key id plus retired keys needed to decrypt older envelopes and never
//! claim FIPS validation. External KMS/HSM providers can override the wrap/unwrap hooks so
//! long-term key material stays outside the process, and can supply an operator-declared
//! `FipsAttestation` required by `FipsPolicy::fips_strict()`.
//!
//! Formats are versioned/self-describing: version 1 is the legacy XChaCha20-Poly1305 layout
//! (byte-compatible with earlier releases), version 2 is AES-256-GCM via `ring`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::RwLock;

use axion_hal::{Environment, IoError, IoResult, StorageFile};

use crate::{
    generate_nonce_for, open_bytes_with_algorithm, random_key_bytes, seal_bytes_with_algorithm,
    CryptoKey, KEY_SIZE,
};

pub const ENVELOPE_KEY_MAGIC: u32 = 0x4158_4B45; // "AXKE"
/// Version 1 is the legacy/default XChaCha20-Poly1305 key envelope.
pub const ENVELOPE_KEY_VERSION: u32 = 1;
/// Version 2 is the AES-256-GCM key envelope.
pub const ENVELOPE_KEY_VERSION_AES256_GCM: u32 = 2;
const WRAPPED_KEY_SIZE: usize = KEY_SIZE + 16;
const HEADER_FIXED: usize = 4 + 4 + 2;

/// Cryptographic algorithm identifiers governed by FIPS policy hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CryptoAlgorithm {
    XChaCha20Poly1305,
    Aes256Gcm,
}

impl CryptoAlgorithm {
    pub const ALL: [CryptoAlgorithm; 2] = [
        CryptoAlgorithm::XChaCha20Poly1305,
        CryptoAlgorithm::Aes256Gcm,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            CryptoAlgorithm::XChaCha20Poly1305 => "XChaCha20-Poly1305",
            CryptoAlgorithm::Aes256Gcm => "AES-256-GCM",
        }
    }

    /// Stable configuration spelling (`xchacha20-poly1305` / `aes-256-gcm`).
    pub fn config_name(self) -> &'static str {
        match self {
            CryptoAlgorithm::XChaCha20Poly1305 => "xchacha20-poly1305",
            CryptoAlgorithm::Aes256Gcm => "aes-256-gcm",
        }
    }

    pub fn parse(value: &str) -> IoResult<Self> {
        let normalized = value.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "xchacha20-poly1305" | "xchacha20poly1305" | "xchacha" => {
                Ok(CryptoAlgorithm::XChaCha20Poly1305)
            }
            "aes-256-gcm" | "aes256gcm" | "aes-gcm" | "aes256" => {
                Ok(CryptoAlgorithm::Aes256Gcm)
            }
            _ => Err(IoError::InvalidInput(format!(
                "unsupported cipher {value:?} (expected xchacha20-poly1305 or aes-256-gcm)"
            ))),
        }
    }

    pub fn nonce_len(self) -> usize {
        match self {
            CryptoAlgorithm::XChaCha20Poly1305 => crate::NONCE_SIZE,
            CryptoAlgorithm::Aes256Gcm => crate::AES_GCM_NONCE_SIZE,
        }
    }

    pub fn tag_len(self) -> usize {
        crate::AEAD_TAG_SIZE
    }

    /// Version tag used by AXCE/AXEF/AXKE self-describing headers.
    pub fn envelope_version(self) -> u32 {
        match self {
            CryptoAlgorithm::XChaCha20Poly1305 => 1,
            CryptoAlgorithm::Aes256Gcm => 2,
        }
    }

    pub fn from_envelope_version(version: u32) -> IoResult<Self> {
        match version {
            1 => Ok(CryptoAlgorithm::XChaCha20Poly1305),
            2 => Ok(CryptoAlgorithm::Aes256Gcm),
            other => Err(IoError::InvalidInput(format!(
                "unsupported cipher/envelope version {other}"
            ))),
        }
    }

    /// True for algorithms approved for FIPS use (AES-256-GCM). This says nothing about
    /// module validation or certification; that requires an externally validated module/HSM.
    pub fn is_fips_approved_algorithm(self) -> bool {
        matches!(self, CryptoAlgorithm::Aes256Gcm)
    }
}

/// Operator-declared FIPS 140 validation attestation for an external KMS/HSM provider.
///
/// AxionDB cannot verify certificates or compliance; these fields are recorded from the
/// operator's provider integration and are only meaningful when backed by a real validated
/// module/HSM and external compliance audit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FipsAttestation {
    pub provider: String,
    pub module: String,
    pub certificate: String,
}

impl FipsAttestation {
    pub fn new(
        provider: impl Into<String>,
        module: impl Into<String>,
        certificate: impl Into<String>,
    ) -> Self {
        Self {
            provider: provider.into(),
            module: module.into(),
            certificate: certificate.into(),
        }
    }

    pub fn is_complete(&self) -> bool {
        !self.provider.trim().is_empty()
            && !self.module.trim().is_empty()
            && !self.certificate.trim().is_empty()
    }
}

/// FIPS policy hook.
///
/// `FipsStrict` fails closed by default: it rejects XChaCha20-Poly1305 and requires
/// AES-256-GCM plus an operator-attested external key provider path. Raw keys and built-in
/// software providers carry no attestation and are therefore rejected. Passing this check
/// is a configuration policy gate, not FIPS 140 certification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FipsPolicy {
    pub fips_mode: bool,
}

impl FipsPolicy {
    pub fn standard() -> Self {
        Self { fips_mode: false }
    }

    pub fn fips_strict() -> Self {
        Self { fips_mode: true }
    }

    pub fn is_strict(&self) -> bool {
        self.fips_mode
    }

    /// Checks an algorithm without a provider attestation (raw-key paths).
    pub fn ensure_allowed(&self, algorithm: CryptoAlgorithm) -> IoResult<()> {
        self.ensure_allowed_with_attestation(algorithm, None)
    }

    pub fn ensure_allowed_with_attestation(
        &self,
        algorithm: CryptoAlgorithm,
        attestation: Option<&FipsAttestation>,
    ) -> IoResult<()> {
        if !self.fips_mode {
            return Ok(());
        }
        if !algorithm.is_fips_approved_algorithm() {
            return Err(IoError::InvalidInput(format!(
                "FIPS mode policy rejects {}: only AES-256-GCM is permitted in fips_strict mode",
                algorithm.as_str()
            )));
        }
        match attestation {
            Some(attestation) if attestation.is_complete() => Ok(()),
            _ => Err(IoError::InvalidInput(
                "FIPS mode strict policy requires an operator-attested external KMS/HSM key provider; built-in software providers and raw keys are not FIPS 140 validated".to_string(),
            )),
        }
    }

    /// Checks an algorithm together with the provider's operator-declared attestation.
    pub fn ensure_allowed_with_provider(
        &self,
        algorithm: CryptoAlgorithm,
        provider: &dyn KeyProvider,
    ) -> IoResult<()> {
        let attestation = provider.fips_attestation();
        self.ensure_allowed_with_attestation(algorithm, attestation.as_ref())
    }

    pub fn is_allowed(&self, algorithm: CryptoAlgorithm) -> bool {
        self.ensure_allowed(algorithm).is_ok()
    }
}

/// Pluggable key provider used by envelope encryption and backup rotation hooks.
///
/// The default `wrap_key`/`unwrap_key` hooks implement local software wrapping using
/// `resolve()`. External KMS/HSM providers should override them so long-term key material
/// never leaves the module; `resolve()` may then fail closed if raw export is unsupported.
pub trait KeyProvider: fmt::Debug + Send + Sync {
    /// Identifier of the key used for new encryptions.
    fn active_key_id(&self) -> IoResult<String>;
    /// Resolves a key by id (active or retired). Remote providers may return an error
    /// instructing callers to use the wrap/unwrap hooks instead.
    fn resolve(&self, key_id: &str) -> IoResult<CryptoKey>;
    /// Sorted list of known key ids.
    fn key_ids(&self) -> Vec<String>;
    /// FIPS policy hook applied to envelope operations.
    fn policy(&self) -> FipsPolicy {
        FipsPolicy::standard()
    }
    /// Default cipher for new envelopes created through this provider. Built-in providers
    /// preserve the legacy XChaCha20-Poly1305 default; operators opt in to AES-256-GCM.
    fn algorithm(&self) -> CryptoAlgorithm {
        CryptoAlgorithm::XChaCha20Poly1305
    }
    /// Operator-declared FIPS validation attestation. Built-in software providers return
    /// `None`; only operator-supplied external providers may override this.
    fn fips_attestation(&self) -> Option<FipsAttestation> {
        None
    }
    /// Wraps a 32-byte data key under `key_id` with the requested AEAD algorithm/AAD.
    fn wrap_key(
        &self,
        key_id: &str,
        algorithm: CryptoAlgorithm,
        nonce: &[u8],
        aad: &[u8],
        data_key: &CryptoKey,
    ) -> IoResult<Vec<u8>> {
        let master = self.resolve(key_id)?;
        seal_bytes_with_algorithm(&master, algorithm, nonce, aad, data_key)
    }
    /// Unwraps a data key wrapped by `wrap_key`.
    fn unwrap_key(
        &self,
        key_id: &str,
        algorithm: CryptoAlgorithm,
        nonce: &[u8],
        aad: &[u8],
        wrapped_key: &[u8],
    ) -> IoResult<CryptoKey> {
        let master = self.resolve(key_id)?;
        let plain = open_bytes_with_algorithm(&master, algorithm, nonce, aad, wrapped_key)
            .map_err(|_| IoError::InvalidInput("envelope key unwrap failed".to_string()))?;
        if plain.len() != KEY_SIZE {
            return Err(IoError::InvalidInput(
                "envelope data key has invalid length".to_string(),
            ));
        }
        let mut out = [0u8; KEY_SIZE];
        out.copy_from_slice(&plain);
        Ok(out)
    }
}

#[derive(Clone)]
struct KeyRing {
    active: String,
    keys: BTreeMap<String, CryptoKey>,
}

impl fmt::Debug for KeyRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyRing")
            .field("active", &self.active)
            .field("keys", &self.keys.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl KeyRing {
    fn new(active: String, keys: BTreeMap<String, CryptoKey>) -> IoResult<Self> {
        if !keys.contains_key(&active) {
            return Err(IoError::InvalidInput(format!(
                "active key id {:?} not present in key ring",
                active
            )));
        }
        Ok(Self { active, keys })
    }

    fn parse(text: &str) -> IoResult<Self> {
        let mut active: Option<String> = None;
        let mut keys = BTreeMap::new();
        for raw_line in text.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (name, value) = line.split_once('=').ok_or_else(|| {
                IoError::InvalidInput(format!("malformed key ring line: {line:?}"))
            })?;
            let name = name.trim();
            let value = value.trim();
            if name == "active" {
                if !valid_key_id(value) {
                    return Err(IoError::InvalidInput("invalid active key id".to_string()));
                }
                active = Some(value.to_string());
                continue;
            }
            if !valid_key_id(name) {
                return Err(IoError::InvalidInput(format!("invalid key id {name:?}")));
            }
            let key = decode_hex_key(value)?;
            keys.insert(name.to_string(), key);
        }
        let active = active.ok_or_else(|| {
            IoError::InvalidInput("key ring is missing `active=<id>`".to_string())
        })?;
        Self::new(active, keys)
    }
}

pub(crate) fn valid_key_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn decode_hex_key(hex: &str) -> IoResult<CryptoKey> {
    let hex = hex.trim();
    if hex.len() != KEY_SIZE * 2 {
        return Err(IoError::InvalidInput(format!(
            "key must be {} hex characters",
            KEY_SIZE * 2
        )));
    }
    let mut key = [0u8; KEY_SIZE];
    for (i, chunk) in hex.as_bytes().chunks_exact(2).enumerate() {
        let hi = hex_nibble(chunk[0])?;
        let lo = hex_nibble(chunk[1])?;
        key[i] = (hi << 4) | lo;
    }
    Ok(key)
}

fn hex_nibble(byte: u8) -> IoResult<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(IoError::InvalidInput(
            "invalid hex key material".to_string(),
        )),
    }
}

/// In-memory key provider with rotate/retain hooks. `Debug` never exposes keys.
pub struct InMemoryKeyProvider {
    ring: RwLock<KeyRing>,
    policy: FipsPolicy,
    algorithm: CryptoAlgorithm,
}

impl fmt::Debug for InMemoryKeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ring = self.ring.read().unwrap_or_else(|p| p.into_inner());
        f.debug_struct("InMemoryKeyProvider")
            .field("active", &ring.active)
            .field("key_ids", &ring.keys.keys().collect::<Vec<_>>())
            .field("policy", &self.policy)
            .field("algorithm", &self.algorithm)
            .finish()
    }
}

impl InMemoryKeyProvider {
    pub fn new(active_key_id: impl Into<String>, key: CryptoKey) -> Self {
        let active = active_key_id.into();
        let mut keys = BTreeMap::new();
        keys.insert(active.clone(), key);
        Self {
            ring: RwLock::new(KeyRing { active, keys }),
            policy: FipsPolicy::standard(),
            algorithm: CryptoAlgorithm::XChaCha20Poly1305,
        }
    }

    pub fn with_policy(mut self, policy: FipsPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_algorithm(mut self, algorithm: CryptoAlgorithm) -> Self {
        self.algorithm = algorithm;
        self
    }

    /// Installs/updates a key without changing the active pointer.
    pub fn insert_key(&self, key_id: &str, key: CryptoKey) -> IoResult<()> {
        if !valid_key_id(key_id) {
            return Err(IoError::InvalidInput("invalid key id".to_string()));
        }
        let mut ring = self.ring.write().unwrap_or_else(|p| p.into_inner());
        ring.keys.insert(key_id.to_string(), key);
        Ok(())
    }

    /// Adds `key_id` and makes it active; older keys remain for decryption.
    pub fn rotate(&self, key_id: &str, key: CryptoKey) -> IoResult<()> {
        if !valid_key_id(key_id) {
            return Err(IoError::InvalidInput("invalid key id".to_string()));
        }
        let mut ring = self.ring.write().unwrap_or_else(|p| p.into_inner());
        ring.keys.insert(key_id.to_string(), key);
        ring.active = key_id.to_string();
        Ok(())
    }

    /// Drains a fresh key from the deterministic environment RNG and activates it.
    pub fn rotate_random<E: Environment>(&self, env: &mut E, key_id: &str) -> IoResult<()> {
        let key = random_key_bytes(env);
        self.rotate(key_id, key)
    }

    /// Removes a discarded key id. Refuses to remove the active key.
    pub fn remove_key(&self, key_id: &str) -> IoResult<bool> {
        let mut ring = self.ring.write().unwrap_or_else(|p| p.into_inner());
        if ring.active == key_id {
            return Err(IoError::InvalidInput(
                "cannot remove the active key".to_string(),
            ));
        }
        Ok(ring.keys.remove(key_id).is_some())
    }

    pub fn set_active(&self, key_id: &str) -> IoResult<()> {
        let mut ring = self.ring.write().unwrap_or_else(|p| p.into_inner());
        if !ring.keys.contains_key(key_id) {
            return Err(IoError::InvalidInput(format!("unknown key id {key_id:?}")));
        }
        ring.active = key_id.to_string();
        Ok(())
    }
}

impl KeyProvider for InMemoryKeyProvider {
    fn active_key_id(&self) -> IoResult<String> {
        Ok(self
            .ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .clone())
    }

    fn resolve(&self, key_id: &str) -> IoResult<CryptoKey> {
        self.ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys
            .get(key_id)
            .copied()
            .ok_or_else(|| IoError::InvalidInput(format!("unknown key id {key_id:?}")))
    }

    fn key_ids(&self) -> Vec<String> {
        self.ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys
            .keys()
            .cloned()
            .collect()
    }

    fn policy(&self) -> FipsPolicy {
        self.policy
    }

    fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }
}

/// Key provider backed by an environment variable holding a key ring:
/// `active=<id>\n<id>=<64-hex>\n...` (newlines may be `;`).
pub struct EnvKeyProvider {
    var: String,
    ring: RwLock<KeyRing>,
    policy: FipsPolicy,
    algorithm: CryptoAlgorithm,
}

impl fmt::Debug for EnvKeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ring = self.ring.read().unwrap_or_else(|p| p.into_inner());
        f.debug_struct("EnvKeyProvider")
            .field("var", &self.var)
            .field("active", &ring.active)
            .field("key_ids", &ring.keys.keys().collect::<Vec<_>>())
            .field("policy", &self.policy)
            .field("algorithm", &self.algorithm)
            .finish()
    }
}

impl EnvKeyProvider {
    pub fn from_env(var: impl Into<String>) -> IoResult<Self> {
        let var = var.into();
        let raw = std::env::var(&var)
            .map_err(|_| IoError::InvalidInput(format!("environment variable {var} is not set")))?;
        let normalized = raw.replace(';', "\n");
        let ring = KeyRing::parse(&normalized)?;
        Ok(Self {
            var,
            ring: RwLock::new(ring),
            policy: FipsPolicy::standard(),
            algorithm: CryptoAlgorithm::XChaCha20Poly1305,
        })
    }

    pub fn with_policy(mut self, policy: FipsPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_algorithm(mut self, algorithm: CryptoAlgorithm) -> Self {
        self.algorithm = algorithm;
        self
    }

    /// Re-reads the environment variable to pick up rotated key rings.
    pub fn reload(&self) -> IoResult<()> {
        let raw = std::env::var(&self.var).map_err(|_| {
            IoError::InvalidInput(format!("environment variable {} is not set", self.var))
        })?;
        let ring = KeyRing::parse(&raw.replace(';', "\n"))?;
        *self.ring.write().unwrap_or_else(|p| p.into_inner()) = ring;
        Ok(())
    }
}

impl KeyProvider for EnvKeyProvider {
    fn active_key_id(&self) -> IoResult<String> {
        Ok(self
            .ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .clone())
    }

    fn resolve(&self, key_id: &str) -> IoResult<CryptoKey> {
        self.ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys
            .get(key_id)
            .copied()
            .ok_or_else(|| IoError::InvalidInput(format!("unknown key id {key_id:?}")))
    }

    fn key_ids(&self) -> Vec<String> {
        self.ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys
            .keys()
            .cloned()
            .collect()
    }

    fn policy(&self) -> FipsPolicy {
        self.policy
    }

    fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }
}

/// Key provider backed by a file containing the same key-ring format as `EnvKeyProvider`.
pub struct FileKeyProvider {
    path: String,
    ring: RwLock<KeyRing>,
    policy: FipsPolicy,
    algorithm: CryptoAlgorithm,
}

impl fmt::Debug for FileKeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ring = self.ring.read().unwrap_or_else(|p| p.into_inner());
        f.debug_struct("FileKeyProvider")
            .field("path", &self.path)
            .field("active", &ring.active)
            .field("key_ids", &ring.keys.keys().collect::<Vec<_>>())
            .field("policy", &self.policy)
            .field("algorithm", &self.algorithm)
            .finish()
    }
}

impl FileKeyProvider {
    pub fn from_path(path: impl Into<String>) -> IoResult<Self> {
        let path = path.into();
        let ring = Self::load_ring(&path)?;
        Ok(Self {
            path,
            ring: RwLock::new(ring),
            policy: FipsPolicy::standard(),
            algorithm: CryptoAlgorithm::XChaCha20Poly1305,
        })
    }

    pub fn with_policy(mut self, policy: FipsPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_algorithm(mut self, algorithm: CryptoAlgorithm) -> Self {
        self.algorithm = algorithm;
        self
    }

    fn load_ring(path: &str) -> IoResult<KeyRing> {
        let bytes = std::fs::read(path).map_err(|err| {
            IoError::InvalidInput(format!("failed to read key file {path}: {err}"))
        })?;
        let text = String::from_utf8(bytes)
            .map_err(|_| IoError::InvalidInput(format!("key file {path} is not UTF-8")))?;
        KeyRing::parse(&text)
    }

    /// Re-reads the key file to pick up rotated key rings.
    pub fn reload(&self) -> IoResult<()> {
        let ring = Self::load_ring(&self.path)?;
        *self.ring.write().unwrap_or_else(|p| p.into_inner()) = ring;
        Ok(())
    }
}

impl KeyProvider for FileKeyProvider {
    fn active_key_id(&self) -> IoResult<String> {
        Ok(self
            .ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .active
            .clone())
    }

    fn resolve(&self, key_id: &str) -> IoResult<CryptoKey> {
        self.ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys
            .get(key_id)
            .copied()
            .ok_or_else(|| IoError::InvalidInput(format!("unknown key id {key_id:?}")))
    }

    fn key_ids(&self) -> Vec<String> {
        self.ring
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys
            .keys()
            .cloned()
            .collect()
    }

    fn policy(&self) -> FipsPolicy {
        self.policy
    }

    fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }
}

fn encode_envelope(
    algorithm: CryptoAlgorithm,
    key_id: &str,
    wrap_nonce: &[u8],
    wrapped_key: &[u8],
    payload_nonce: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let key_id_bytes = key_id.as_bytes();
    let mut out = Vec::with_capacity(
        HEADER_FIXED
            + key_id_bytes.len()
            + wrap_nonce.len()
            + wrapped_key.len()
            + payload_nonce.len()
            + payload.len(),
    );
    out.extend_from_slice(&ENVELOPE_KEY_MAGIC.to_le_bytes());
    out.extend_from_slice(&algorithm.envelope_version().to_le_bytes());
    out.extend_from_slice(&(key_id_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(key_id_bytes);
    out.extend_from_slice(wrap_nonce);
    out.extend_from_slice(wrapped_key);
    out.extend_from_slice(payload_nonce);
    out.extend_from_slice(payload);
    out
}

struct ParsedEnvelope<'a> {
    algorithm: CryptoAlgorithm,
    key_id: String,
    prefix_len: usize,
    wrap_nonce: &'a [u8],
    wrapped_key: &'a [u8],
    payload_nonce: &'a [u8],
    payload: &'a [u8],
}

fn parse_envelope_version(bytes: &[u8]) -> IoResult<CryptoAlgorithm> {
    if bytes.len() < 8 {
        return Err(IoError::InvalidInput("key envelope too small".to_string()));
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    if magic != ENVELOPE_KEY_MAGIC {
        return Err(IoError::InvalidInput(
            "invalid key envelope magic".to_string(),
        ));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    CryptoAlgorithm::from_envelope_version(version).map_err(|_| {
        IoError::InvalidInput(format!("unsupported key envelope version {version}"))
    })
}

/// True when `bytes` starts with a supported AXKE key-envelope header.
pub fn is_key_envelope(bytes: &[u8]) -> bool {
    parse_envelope_version(bytes).is_ok()
}

/// Returns the cipher identified by an AXKE key-envelope header without decrypting.
pub fn key_envelope_algorithm(bytes: &[u8]) -> IoResult<CryptoAlgorithm> {
    parse_envelope_version(bytes)
}

/// Alias for [`key_envelope_algorithm`].
pub fn envelope_key_algorithm(bytes: &[u8]) -> IoResult<CryptoAlgorithm> {
    key_envelope_algorithm(bytes)
}

fn parse_envelope(bytes: &[u8]) -> IoResult<ParsedEnvelope<'_>> {
    let algorithm = parse_envelope_version(bytes)?;
    let nonce_len = algorithm.nonce_len();
    if bytes.len() < HEADER_FIXED + nonce_len + WRAPPED_KEY_SIZE + nonce_len {
        return Err(IoError::InvalidInput("key envelope too small".to_string()));
    }
    let key_id_len = u16::from_le_bytes(bytes[8..10].try_into().unwrap()) as usize;
    if key_id_len == 0 || key_id_len > 64 {
        return Err(IoError::InvalidInput(
            "invalid key envelope key id length".to_string(),
        ));
    }
    let prefix_len = HEADER_FIXED + key_id_len;
    let min_len = prefix_len + nonce_len + WRAPPED_KEY_SIZE + nonce_len + 16;
    if bytes.len() < min_len {
        return Err(IoError::InvalidInput("truncated key envelope".to_string()));
    }
    let key_id = std::str::from_utf8(&bytes[HEADER_FIXED..prefix_len])
        .map_err(|_| IoError::InvalidInput("key id is not UTF-8".to_string()))?
        .to_string();
    if !valid_key_id(&key_id) {
        return Err(IoError::InvalidInput(
            "invalid key id in envelope".to_string(),
        ));
    }
    let wrap_start = prefix_len;
    let wrap_nonce = &bytes[wrap_start..wrap_start + nonce_len];
    let wrapped_start = wrap_start + nonce_len;
    let wrapped_key = &bytes[wrapped_start..wrapped_start + WRAPPED_KEY_SIZE];
    let payload_nonce_start = wrapped_start + WRAPPED_KEY_SIZE;
    let payload_nonce = &bytes[payload_nonce_start..payload_nonce_start + nonce_len];
    let payload = &bytes[payload_nonce_start + nonce_len..];
    Ok(ParsedEnvelope {
        algorithm,
        key_id,
        prefix_len,
        wrap_nonce,
        wrapped_key,
        payload_nonce,
        payload,
    })
}

/// Returns the key id embedded in an envelope without decrypting it.
pub fn envelope_key_id(bytes: &[u8]) -> IoResult<String> {
    Ok(parse_envelope(bytes)?.key_id)
}

fn envelope_aad(prefix: &[u8], external_aad: &[u8]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(prefix.len() + 8 + external_aad.len());
    aad.extend_from_slice(prefix);
    aad.extend_from_slice(&(external_aad.len() as u64).to_le_bytes());
    aad.extend_from_slice(external_aad);
    aad
}

/// Encrypts `plaintext` with the provider's default algorithm and a fresh envelope data key
/// wrapped by the provider's active key. Returns `(key_id, envelope_bytes)`.
pub fn envelope_seal<E: Environment>(
    env: &mut E,
    provider: &dyn KeyProvider,
    aad: &[u8],
    plaintext: &[u8],
) -> IoResult<(String, Vec<u8>)> {
    envelope_seal_with_algorithm(env, provider, provider.algorithm(), aad, plaintext)
}

/// Encrypts with an explicit algorithm (v1 XChaCha20-Poly1305 or v2 AES-256-GCM).
pub fn envelope_seal_with_algorithm<E: Environment>(
    env: &mut E,
    provider: &dyn KeyProvider,
    algorithm: CryptoAlgorithm,
    aad: &[u8],
    plaintext: &[u8],
) -> IoResult<(String, Vec<u8>)> {
    provider
        .policy()
        .ensure_allowed_with_provider(algorithm, provider)?;
    let key_id = provider.active_key_id()?;
    if !valid_key_id(&key_id) {
        return Err(IoError::InvalidInput(
            "provider returned invalid key id".to_string(),
        ));
    }
    let mut prefix = Vec::with_capacity(HEADER_FIXED + key_id.len());
    prefix.extend_from_slice(&ENVELOPE_KEY_MAGIC.to_le_bytes());
    prefix.extend_from_slice(&algorithm.envelope_version().to_le_bytes());
    prefix.extend_from_slice(&(key_id.len() as u16).to_le_bytes());
    prefix.extend_from_slice(key_id.as_bytes());

    let data_key = random_key_bytes(env);
    let wrap_nonce = generate_nonce_for(env, algorithm);
    let wrapped_key = provider.wrap_key(&key_id, algorithm, &wrap_nonce, &prefix, &data_key)?;
    if wrapped_key.len() != WRAPPED_KEY_SIZE {
        return Err(IoError::InvalidInput(format!(
            "provider returned invalid wrapped key length {} (expected {WRAPPED_KEY_SIZE})",
            wrapped_key.len()
        )));
    }
    let payload_nonce = generate_nonce_for(env, algorithm);
    let payload_aad = envelope_aad(&prefix, aad);
    let payload = seal_bytes_with_algorithm(
        &data_key,
        algorithm,
        &payload_nonce,
        &payload_aad,
        plaintext,
    )?;
    let bytes = encode_envelope(
        algorithm,
        &key_id,
        &wrap_nonce,
        &wrapped_key,
        &payload_nonce,
        &payload,
    );
    Ok((key_id, bytes))
}

/// Decrypts an envelope by resolving/wrapping through `provider`; the cipher comes from
/// the authenticated envelope version and is checked against the provider's FIPS policy.
pub fn envelope_open<E: Environment>(
    _env: &mut E,
    provider: &dyn KeyProvider,
    aad: &[u8],
    envelope: &[u8],
) -> IoResult<Vec<u8>> {
    let parsed = parse_envelope(envelope)?;
    provider
        .policy()
        .ensure_allowed_with_provider(parsed.algorithm, provider)?;
    let prefix = &envelope[..parsed.prefix_len];
    let data_key = provider.unwrap_key(
        &parsed.key_id,
        parsed.algorithm,
        parsed.wrap_nonce,
        prefix,
        parsed.wrapped_key,
    )?;
    let payload_aad = envelope_aad(prefix, aad);
    open_bytes_with_algorithm(
        &data_key,
        parsed.algorithm,
        parsed.payload_nonce,
        &payload_aad,
        parsed.payload,
    )
}

/// Decrypts with the envelope's original key id and re-encrypts under the provider's active
/// key and default algorithm. Returns `(new_key_id, new_envelope_bytes)`.
pub fn rewrap_envelope<E: Environment>(
    env: &mut E,
    provider: &dyn KeyProvider,
    aad: &[u8],
    envelope: &[u8],
) -> IoResult<(String, Vec<u8>)> {
    rewrap_envelope_with_algorithm(env, provider, provider.algorithm(), aad, envelope)
}

/// Rewraps an envelope to an explicit target algorithm under the active key.
pub fn rewrap_envelope_with_algorithm<E: Environment>(
    env: &mut E,
    provider: &dyn KeyProvider,
    algorithm: CryptoAlgorithm,
    aad: &[u8],
    envelope: &[u8],
) -> IoResult<(String, Vec<u8>)> {
    let plain = envelope_open(env, provider, aad, envelope)?;
    envelope_seal_with_algorithm(env, provider, algorithm, aad, &plain)
}

/// Atomically writes an envelope-encrypted file using the provider's default algorithm.
pub fn encrypt_file_envelope<E: Environment>(
    env: &mut E,
    path: &str,
    provider: &dyn KeyProvider,
    aad: &[u8],
    plaintext: &[u8],
) -> IoResult<String> {
    encrypt_file_envelope_with_algorithm(env, path, provider, provider.algorithm(), aad, plaintext)
}

/// Atomically writes an envelope-encrypted file using an explicit algorithm.
pub fn encrypt_file_envelope_with_algorithm<E: Environment>(
    env: &mut E,
    path: &str,
    provider: &dyn KeyProvider,
    algorithm: CryptoAlgorithm,
    aad: &[u8],
    plaintext: &[u8],
) -> IoResult<String> {
    let (key_id, bytes) = envelope_seal_with_algorithm(env, provider, algorithm, aad, plaintext)?;
    let tmp = format!("{path}.tmp");
    {
        let mut file = env.open_file(&tmp)?;
        file.set_len(0)?;
        file.write_all_at(0, &bytes)?;
        file.sync_all()?;
    }
    env.rename_file(&tmp, path)?;
    Ok(key_id)
}

/// Reads and decrypts an envelope-encrypted file via `provider`.
pub fn decrypt_file_envelope<E: Environment>(
    env: &mut E,
    path: &str,
    provider: &dyn KeyProvider,
    aad: &[u8],
) -> IoResult<Vec<u8>> {
    let file = env.open_file(path)?;
    let len = file.len()?;
    let len_usize = usize::try_from(len)
        .map_err(|_| IoError::InvalidInput("encrypted file too large".to_string()))?;
    let mut bytes = vec![0u8; len_usize];
    if len_usize > 0 {
        file.read_exact_at(0, &mut bytes)?;
    }
    envelope_open(env, provider, aad, &bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_hal::{FaultConfig, SimEnv};

    #[test]
    fn envelope_roundtrip_rotation_and_fips_policy() {
        let mut env = SimEnv::new(9100, FaultConfig::lossless());
        let provider = InMemoryKeyProvider::new("k1", [0x11; 32]);
        let (id, sealed) = envelope_seal(&mut env, &provider, b"aad", b"secret").unwrap();
        assert_eq!(id, "k1");
        assert_eq!(envelope_key_id(&sealed).unwrap(), "k1");
        assert_eq!(
            envelope_open(&mut env, &provider, b"aad", &sealed).unwrap(),
            b"secret"
        );
        assert!(envelope_open(&mut env, &provider, b"other", &sealed).is_err());

        provider.rotate("k2", [0x22; 32]).unwrap();
        assert_eq!(
            envelope_open(&mut env, &provider, b"aad", &sealed).unwrap(),
            b"secret"
        );
        let (new_id, rewrapped) = rewrap_envelope(&mut env, &provider, b"aad", &sealed).unwrap();
        assert_eq!(new_id, "k2");
        assert_eq!(envelope_key_id(&rewrapped).unwrap(), "k2");
        assert_eq!(
            envelope_open(&mut env, &provider, b"aad", &rewrapped).unwrap(),
            b"secret"
        );
        assert!(provider.remove_key("k1").unwrap());
        assert!(envelope_open(&mut env, &provider, b"aad", &sealed).is_err());
        assert_eq!(
            envelope_open(&mut env, &provider, b"aad", &rewrapped).unwrap(),
            b"secret"
        );

        let fips = InMemoryKeyProvider::new("k", [0x33; 32]).with_policy(FipsPolicy::fips_strict());
        let err = envelope_seal(&mut env, &fips, b"", b"x").unwrap_err();
        assert!(err.to_string().contains("FIPS mode"));
    }

    #[test]
    fn key_ring_file_and_env_providers_parse_and_reload() {
        let hex1 = "11".repeat(32);
        let hex2 = "22".repeat(32);
        let text = format!("active=k1\nk1={hex1}\nk2={hex2}\n");
        let ring = KeyRing::parse(&text).unwrap();
        assert_eq!(ring.active, "k1");
        assert_eq!(ring.keys.len(), 2);
        assert!(KeyRing::parse(&format!("active=k3\nk1={hex1}")).is_err());
        assert!(KeyRing::parse("active=k1\nk1=zz").is_err());

        let dir = std::env::temp_dir().join(format!("axion_kms_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("keys.txt");
        std::fs::write(&path, &text).unwrap();
        let provider = FileKeyProvider::from_path(path.to_string_lossy()).unwrap();
        assert_eq!(provider.active_key_id().unwrap(), "k1");
        assert_eq!(provider.resolve("k2").unwrap(), [0x22; 32]);
        std::fs::write(&path, format!("active=k2\nk1={hex1}\nk2={hex2}\n")).unwrap();
        provider.reload().unwrap();
        assert_eq!(provider.active_key_id().unwrap(), "k2");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
