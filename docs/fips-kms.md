# FIPS 140, AES-256-GCM, and External KMS/HSM Integration

This document describes AxionDB's crypto policy hooks, AES-256-GCM support, external
KMS/HSM key-provider path, deployment checklist, test evidence, and explicit limitations.

## Honest FIPS statement (read first)

**AxionDB does not self-certify FIPS 140 validation.** The Rust code, `ring` crate/build,
built-in software providers, and `FipsPolicy`/`FipsAttestation` checks are **not** a FIPS 140
validation or certification. True FIPS 140 compliance requires:

1. Using a cryptographic module (hardware HSM, validated software module, or validated
   provider service) whose exact version/build and operational environment are on the
   relevant NIST CMVP/implementation validation list.
2. Keeping long-term keys and cryptographic operations inside that validated module
   boundary, with the operator's HSM/KMS provider performing the FIPS-relevant operations.
3. Completing the operator's own security architecture review and external compliance
   audit/certification process for the deployed system.

The code can enforce a configuration policy (for example only AES-256-GCM plus an
operator-attested external provider), but it cannot verify a vendor certificate, module
boundary, or audit claim. `FipsAttestation` fields are operator-declared configuration
metadata, not a code-verified certificate. Built-in providers (`InMemoryKeyProvider`,
`FileKeyProvider`, `EnvKeyProvider`) always return no attestation and can never satisfy
`fips_strict`.

## Algorithms and self-describing formats

Defaults are unchanged: XChaCha20-Poly1305 remains the default for existing APIs and
commands unless AES-256-GCM is explicitly selected.

| Cipher | Enum | Version/tag | Nonce | Implementation |
| --- | --- | --- | --- | --- |
| XChaCha20-Poly1305 (legacy/default) | `CryptoAlgorithm::XChaCha20Poly1305` | v1 (`..._VERSION`) | 24 B | `chacha20poly1305` |
| AES-256-GCM | `CryptoAlgorithm::Aes256Gcm` | v2 (`..._VERSION_AES256_GCM`) | 12 B | `ring::aead::AES_256_GCM` |

Version 1 byte layouts are preserved exactly and covered by a legacy fixture test.

### Raw envelope `AXCE` (blobs/manifests, snapshots)

- Header: magic `AXCE` (4 B LE) + version (4 B LE) + nonce (24 B v1 / 12 B v2).
- Body: AEAD ciphertext + 16 B tag. Header bytes are authenticated as AAD.
- APIs: `seal_bytes_with_algorithm`, `open_bytes_with_algorithm`,
  `encrypt_file_with_algorithm`, `decrypt_file`, `decrypt_envelope_bytes`,
  `is_raw_envelope`, `raw_envelope_algorithm`, `encrypt_envelope_bytes_with_algorithm`.
- Defaults: `seal_bytes`/`open_bytes`/`encrypt_file`/`encrypt_snapshot_at_rest` remain v1
  XChaCha20-Poly1305. Write operations use temp-file + `sync_all` + atomic rename.

### Transparent data-dir files `AXEF` (`EncryptedEnv`)

- Header: magic `AXEF` (4 B LE) + version (4 B LE) + file nonce (24 B v1 / 12 B v2) +
  logical plaintext length (8 B LE) + header tag (16 B). The header prefix is authenticated
  as AAD. Header sizes: 56 B (v1) and 44 B (v2).
- Blocks: 4096 B plaintext blocks, each sealed to plaintext_len + 16 B tag. Block nonce =
  file nonce with `block_index + 1` XORed into its last 8 bytes. Block AAD = binding
  (magic + version + file nonce) + `block_index` (8 B LE).
- Existing files are opened by their self-describing version; a v2 file can be read through
  an env configured for v1 writes and vice versa. New files use the env's configured
  algorithm: `EncryptedEnv::new` stays v1 XChaCha; `EncryptedEnv::new_with_algorithm(env,
  key, algorithm)` opts into AES-256-GCM. `validate_encrypted_file_header` accepts both.
- Truncated headers fail closed instead of silently reinitializing.

### Key envelope `AXKE` (backup/data key wrapping)

- Header: magic `AXKE` (4 B LE) + version (4 B LE) + key_id length (2 B LE) + key_id +
  wrap_nonce (24 B v1 / 12 B v2) + wrapped 32 B data key + 16 B tag + payload_nonce
  (24 B v1 / 12 B v2) + payload ciphertext + 16 B tag.
- Wrap AAD = header prefix through key_id; payload AAD = prefix + `u64` little-endian
  external AAD length + external AAD. Both are authenticated with the version tag.
- APIs: `envelope_seal_with_algorithm`, `envelope_seal` (provider default),
  `envelope_open`, `envelope_key_id`, `key_envelope_algorithm`/`envelope_key_algorithm`,
  `rewrap_envelope_with_algorithm`, `encrypt_file_envelope_with_algorithm`,
  `decrypt_file_envelope`. Existing `envelope_seal`/`rewrap_envelope` bytes remain
  byte-compatible for v1 providers.
- Any version/algorithm flip, header/tag/key-id tamper, wrong AAD/key, or truncated file
  fails closed with authentication/invalid-input errors.

### Nonces and determinism

Nonces are drawn from `Environment::random_u64()` through `generate_nonce` (v1, 3 draws),
`generate_aes_nonce` (v2, 8 B + 4 B from two draws), or `generate_nonce_for`. Same seed =
same bytes for reproducible simulation/tests. Production `OsEnv` uses OS entropy. AES-GCM
nonce uniqueness under a key is mandatory; never reuse a nonce with the same key.

## KeyProvider, wrap hooks, attestation, and FIPS policy

`axion_crypto::KeyProvider` now has:

```rust
trait KeyProvider {
    fn active_key_id(&self) -> IoResult<String>;
    fn resolve(&self, key_id: &str) -> IoResult<CryptoKey>;
    fn key_ids(&self) -> Vec<String>;
    fn policy(&self) -> FipsPolicy;                       // default standard
    fn algorithm(&self) -> CryptoAlgorithm;               // default XChaCha20Poly1305
    fn fips_attestation(&self) -> Option<FipsAttestation>; // default None
    fn wrap_key(&self, key_id: &str, algorithm: CryptoAlgorithm, nonce: &[u8],
                aad: &[u8], data_key: &CryptoKey) -> IoResult<Vec<u8>>;
    fn unwrap_key(&self, key_id: &str, algorithm: CryptoAlgorithm, nonce: &[u8],
                  aad: &[u8], wrapped_key: &[u8]) -> IoResult<CryptoKey>;
}
```

The default wrap/unwrap hooks call `resolve()` and local AEAD for software providers.
External providers override them so long-term keys stay inside the module; remote
providers should fail `resolve()` instead of exporting key material. Built-in providers
also expose `.with_algorithm(CryptoAlgorithm::Aes256Gcm)` for explicit selection.

`FipsPolicy`:

- `FipsPolicy::standard()` permits both algorithms (default).
- `FipsPolicy::fips_strict()` rejects XChaCha20-Poly1305 and requires AES-256-GCM **plus**
  a complete `FipsAttestation { provider, module, certificate }` supplied by the provider.
- `ensure_allowed(algorithm)` (no attestation) fails closed under strict for all algorithms;
  `ensure_allowed_with_attestation` / `ensure_allowed_with_provider` is the attested path.
- `EncryptedEnv::new_with_policy` / `new_with_algorithm_and_policy` use raw keys with no
  provider attestation, so strict mode always rejects them. `axion serve --fips-mode` also
  fails closed for raw/plaintext data-dir paths. The supported strict path is the
  envelope/key-provider path (backups and `envelope_seal/open`).

## External HTTP KMS/HSM provider subset (`HttpKmsProvider`)

Blocking HTTP/1.1 subset using std TCP, optional bearer token, configurable socket
timeout, and an injectable `KmsTransport` trait for TLS/mTLS/custom SDK integration.
Only `http://` is built-in; `https://` is rejected by the built-in parser. Non-loopback
plain HTTP is refused unless explicitly allowed (`new_allow_insecure_remote`), so remote
deployments must terminate TLS in a local loopback proxy/sidecar or provide a custom
`KmsTransport`. No new external crate was added for HTTP.

Wire protocol (JSON; hex-encoded byte fields):

- `GET /v1/keys/active` -> `{"key_id":"k1"}`
- `GET /v1/keys` -> `{"key_ids":["k1","k2"]}`
- `POST /v1/wrap` `{"key_id","algorithm","nonce","aad","plaintext"}` -> `{"wrapped":hex}`
- `POST /v1/unwrap` `{"key_id","algorithm","nonce","aad","wrapped"}` -> `{"plaintext":hex}`
- `POST /v1/rotate` `{"key_id":"k2"}`; `HttpKmsProvider::rotate("k2")`
- `POST /v1/keys/{id}/revoke`; `HttpKmsProvider::revoke("k1")`

Provider methods: `new(base_url, algorithm, timeout_ms)`,
`new_allow_insecure_remote`, `with_transport`, `with_policy`, `with_fips_attestation`,
`with_bearer_token`, `rotate`, `revoke`, `reload`, `endpoint`, `timeout`. It implements
`KeyProvider`; `resolve()` fails closed (no raw key export), while `wrap_key`/`unwrap_key`
call the remote endpoints. Non-2xx statuses, malformed JSON/HTTP, chunked responses,
oversized bodies, and socket timeouts fail closed as errors. No chunked transfer encoding,
proxy, or automatic retry is implemented.

## Backup, restore, rewrap, rekey, and CLI/config wiring

- `BackupOptions.algorithm: Option<CryptoAlgorithm>` selects new object cipher for raw keys
  or providers; `None` preserves legacy XChaCha or the provider's configured algorithm.
  Restore/list/verify/prune auto-detect v1/v2 headers. DR agent uses the same decode path.
- `RewrapOptions.new_algorithm: Option<CryptoAlgorithm>` (or a new provider's configured
  algorithm) migrates repositories across ciphers and keys, including same-key-id
  XChaCha <-> AES migration and mixed repositories. `rewrap_repository_with_options`
  verifies preflight/postflight; `--cipher` on CLI sets it. `axion rekey --data-cipher`
  migrates data-dir files; old source headers are auto-detected.
- CLI backup/restore flags: `--cipher xchacha20-poly1305|aes-256-gcm`,
  `--data-cipher ...`, `--fips-mode`, `--kms-url`, `--kms-timeout-ms`, `--kms-token-env`,
  `--kms-attestation-provider`, `--kms-attestation-module`,
  `--kms-attestation-certificate`. `--fips-mode` requires AES-256-GCM + KMS URL + complete
  attestation and rejects raw `--data-key-*` encryption; software key files/env/raw keys are
  refused. List/verify/prune/restore/rewrap accept the same KMS/attestation options.
- `axion serve` config/CLI: `data_cipher`/`--data-cipher`, `fips_mode`/`--fips-mode`
  (fail closed for raw data-dir keys), and online backup keys
  `online_backup_cipher`, `online_backup_kms_url`, `online_backup_kms_timeout_ms`,
  `online_backup_kms_token_env`, `online_backup_fips_mode`,
  `online_backup_kms_attestation_provider/module/certificate` (plus matching CLI flags).
  Online backup `--online-backup-fips-mode` requires KMS URL + AES + attestation, and
  configures `HttpKmsProvider` with strict policy + attestation.
- `axion rekey --fips-mode` is rejected (raw data keys are not attested);
  `--data-cipher aes-256-gcm` is supported for non-strict AES migration.

Example strict backup flow (attestation values are operator claims, not verified by code):

```bash
axion backup create --data-dir ./data --repo ./repo \
  --kms-url http://127.0.0.1:8443 \
  --cipher aes-256-gcm \
  --fips-mode \
  --kms-attestation-provider my-hsm-gateway \
  --kms-attestation-module "Vendor HSM firmware X (validated build)" \
  --kms-attestation-certificate "CMVP certificate #..."
```

## Threat model and limitations

- **What is protected**: file/backup confidentiality and integrity at rest via AEAD;
  header/version binding; key id binding; tamper/wrong-key/cross-algorithm rejection;
  fail-closed FIPS policy; remote wrap/unwrap with no long-term key export from the
  provider interface; atomic temp-file + sync + rename writes.
- **Not provided by this code**: FIPS 140 module validation/certification or any guarantee
  the HSM/KMS is actually compliant; certificate verification; attested remote-key proof;
  secure key erasure/zeroization guarantees; side-channel resistance beyond underlying
  crates; key rotation scheduling; multi-tenant KMS authorization; audit logging of KMS
  calls; backup of HSM key material. `FipsAttestation` is metadata.
- **Transport**: built-in KMS HTTP is plaintext. On loopback it is exposed to local
  processes; run a local TLS/mTLS proxy or provide a custom `KmsTransport` (e.g. rustls/SDK).
  KMS wrap requests carry the data key (plaintext) to the wrap endpoint; the long-term KEK
  remains remote. Do not point plaintext HTTP at non-loopback networks without an explicit
  insecure flag and compensating controls.
- **KMS subset**: JSON parser supports simple string/array fields used by the protocol;
  no chunked responses, compression, redirects, retries, HTTP/2, or cloud-vendor protocols.
  Errors/timeouts fail the operation closed (no fallback to software wrapping).
- **Data-dir / serve**: AES data-dir encryption is available via `data_cipher` but is a
  local raw-key path (not provider-attested). `fips_mode` on `serve` fails closed; full
  FIPS data-dir operation requires a validated module integration outside this path (or
  use backup KMS path + external validated volume encryption). `EncryptedEnv` strict
  constructors reject raw keys.
- **Deterministic simulation nonces**: reproducible by design for tests/SimEnv; production
  must use a live OS entropy environment and never copy/reuse keys or nonce states across
  files. Nonce reuse with AES-GCM is catastrophic.
- **CLI/self-test**: no FIPS CLI self-test (`--selftest`) or deployment-specific CMVP
  operational-environment checks are implemented.

## Deployment checklist

1. Select a CMVP-validated HSM/KMS/module and record its exact validation certificate/build.
2. Keep long-term KEKs and wrap/unwrap in that module; expose a wrap/unwrap/rotate/revoke
   service speaking the subset (or integrate via custom `KmsTransport` with TLS/mTLS).
3. Terminate TLS/mTLS on loopback; never use plaintext HTTP to non-loopback unless
   explicitly risk-accepted.
4. Configure `--cipher aes-256-gcm` + `--fips-mode` + KMS URL + complete operator
   attestation metadata for backup operations; do not use raw `--data-key-*` under strict mode.
5. Create encrypted backup, verify, rewrap/rotate keys, test restore to an empty target;
   confirm revoked keys fail closed.
6. Ensure OS entropy is healthy in production; protect key-ring/KMS tokens (`600`, secret
   managers); monitor KMS timeouts/errors and backup verification.
7. Review remaining gaps with security/compliance and complete external audit/certification.
   Treat `docs/fips-kms.md` as engineering evidence, not a certification statement.

## Test evidence

Run (with isolated target dir):

```bash
cargo test -p axion-crypto
cargo test -p axion-backup
cargo test -p axion-cli
cargo test --workspace
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

Coverage added:

- `crates/axion-crypto/tests/algorithms_fips.rs`: legacy v1 byte fixtures (byte-compatible
  decode of raw/file/key-envelope/encrypted-file), AES-256-GCM NIST vectors (known
  ciphertext/tag and empty-plaintext tag), deterministic roundtrip, tamper/version-flip/AAD/
  wrong-key/wrong-nonce failures, raw envelope + `EncryptedEnv` + key envelope AES paths,
  cross-version reads, XChaCha<->AES rewrap, strict policy with attested provider vs
  built-in providers, incomplete attestation.
- `crates/axion-crypto/tests/http_kms.rs`: deterministic local mock HTTP KMS server tests
  for wrap/unwrap, rotate, revoke, strict FIPS with/without attestation, bearer token,
  HTTP 500/403 errors, malformed HTTP, socket timeout, https/non-loopback/malformed URL
  rejection.
- `crates/axion-backup/tests/algorithms.rs`: XChaCha<->AES same-key-id and cross-key
  rewrap, raw-key AES backup/restore/rewrap, strict attested-provider backup/restore,
  software strict fail-closed, tamper/version mismatch.
- `crates/axion-cli/tests/backup_cli.rs`, `rekey_cli.rs`, `serve.rs` unit tests:
  `--cipher`/`--data-cipher` AES backup/restore/rekey, mixed XChaCha/AES migration,
  fips-mode fail-closed CLI/config validation, online backup KMS/attestation config.
