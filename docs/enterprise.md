# Enterprise Security & Operations (Second Slice)

No new external dependencies were added. JWT validation uses the already-approved
`ring`/`base64`/`subtle`; KMS/envelope code uses `std` + the existing `chacha20poly1305`
dependency in `axion-crypto`.

## JWT / OIDC-style Authentication (`axion-pgwire::jwt`)

- Algorithms: **HS256** (HMAC-SHA256) and **RS256** (RSA PKCS#1 v1.5 SHA-256, 2048-8192 bit).
  `none` and any other `alg` are rejected (`JwtError::UnsupportedAlgorithm`).
- Static key configuration only (no network discovery/JWKS fetch):
  - `JwtConfig::new().with_hs256_secret(secret)` / `.with_hs256_key(kid, secret)`
  - `.with_rs256_key(kid, pkcs1_der)` or `.with_rs256_jwk(kid, n_b64url, e_b64url)`
  - `.with_jwks_json(json)` parses static JWKS `{"keys":[{"kty":"oct",...}, {"kty":"RSA","n":...,"e":...}]}`.
  - Keys are selected by header `kid`; a token without `kid` uses `default` or the sole key.
- Claim validation (`JwtConfig::validate(token, now_unix_secs)`):
  - configurable `iss` exact match and `aud` string-or-array membership;
  - `exp` required by default (`with_require_exp(false)` to relax), `nbf` and future `iat`
    rejected; `leeway_secs` applies to `exp`/`nbf`/`iat`;
  - `sub` required and non-empty;
  - role mapping from `role` (string) and `roles` (array/string) using built-in names
    (`admin`, `read_write`, `read_only`, etc.) plus `with_role_mapping(claim_value, PgRole)`;
    highest mapped role wins; unknown role names fail closed; no role claim uses
    `default_role` (default `ReadOnly`);
  - `tenant` claim (configurable) maps to session tenant and RLS `tenant`;
  - all scalar/array claims are copied to `PgSession.claims` for `with_claim_row_policy`;
    optional `with_table_scopes_claim`/`with_index_scopes_claim` map scopes;
    `with_service_class_claim` maps priority class (`low`/`normal`/`high`).
- PGWire startup parameter: `jwt=<compact-token>` (`PgClient::connect_with_jwt`).
  External `Authorization` header/JWKS/OIDC discovery fetching is **not** implemented;
  configure static keys/secrets or rotate them out of band.

## Pluggable Authenticator & LDAP Simple Bind (`axion-pgwire::ldap`)

- `PasswordAuthenticator` trait (`authenticate(user, password) -> AuthenticatedIdentity`)
  used by PostgreSQL cleartext-password auth (`AuthenticationCleartextPassword`) and
  `PgClient::connect_with_password`. Use TLS (`require_tls`) in production.
- `StaticAuthenticator`: deterministic in-memory users, optional group-to-role mapping
  (`with_group_role`); highest mapped group role wins; constant-time password compare.
- `LdapAuthenticator` / `LdapConfig`: LDAP v3 **simple bind only** over plain `std::net::TcpStream`
  with BER BindRequest/BindResponse and connect/read timeouts. Supported: result code 0
  (success), 49 (invalid credentials), other codes denied. **Not supported**: StartTLS/LDAPS,
  SASL, LDAP search, referrals, password changes, unauthenticated/empty-password bind.
  Group membership is mapped from static `with_group_membership(user, groups)` plus
  `with_group_role` / `with_group_tenant`; optional `with_service_class`.
- Result codes map to PGWire `28000` login rejection; metrics label method `ldap` or
  `static_password`; audit records the failed authentication.

## KMS / Key Provider & Envelope Encryption (`axion-crypto::kms`, `axion-backup`)

- `KeyProvider` trait: `active_key_id()`, `resolve(key_id)`, `key_ids()`, `policy()`.
- Providers:
  - `InMemoryKeyProvider` (`new`, `insert_key`, `rotate`, `rotate_random`, `set_active`,
    `remove_key`) keeps retired keys for decryption;
  - `EnvKeyProvider::from_env(var)` reads `active=<id>;<id>=<64 hex>;...` (`reload()` picks up
    rotation);
  - `FileKeyProvider::from_path(path)` reads the same format from a file (`reload()`).
- Envelope format `AXKE` v1: random 32-byte data key (deterministic `Environment` RNG) wraps
  payload with XChaCha20-Poly1305; data key is wrapped by the active provider key and the
  embedded key id is authenticated as AAD. APIs: `envelope_seal`, `envelope_open`,
  `envelope_key_id`, `rewrap_envelope`, `encrypt_file_envelope`, `decrypt_file_envelope`.
- Backup integration: new optional `BackupOptions.key_provider` and
  `RestoreOptions.key_provider` fields (type `Option<Arc<dyn KeyProvider>>`), plus
  `list_backups_with_provider`, `verify_backup_with_provider`,
  `prune_backups_with_provider`, `backup_chain_with_provider`. Raw `key: Option<CryptoKey>`
  paths remain supported. Rotation: create new backups under new active key while retaining
  old keys; use `rewrap_envelope` for external rewrap hooks. Retired keys must be kept while
  any manifest/blob still references them (backup repository rewrap is not automated).
- FIPS policy hook: `FipsPolicy::standard()` / `FipsPolicy::fips_strict()` and
  `CryptoAlgorithm::XChaCha20Poly1305`. **Actual constraint**: AxionDB's at-rest cipher is
  XChaCha20-Poly1305 and the ring build is not a FIPS 140 validated module, so
  `FipsPolicy::fips_strict()` fails closed for envelope operations and
  `EncryptedEnv::new_with_policy`; there is no AES-GCM/FIPS-validated cipher path.

## Service-Level / QoS Controls (`axion-metrics::qos`, PGWire integration)

- `ServiceClass` (`Low`/`Normal`/`High`, priority 0/1/2; aliases `batch`, `interactive`),
  from session `service_class` claim or `PgServerConfig.default_service_class`.
- `QosLimits`: `max_concurrent`, `max_rows_per_query`, `max_bytes_per_query`,
  `query_timeout_ms`; configured via `with_qos_subject`, `with_qos_tenant`,
  `with_qos_class` on `PgServerConfig` (component-wise minimum wins).
- Enforcement:
  - concurrency lease via `QosRegistry::try_acquire` (subject + tenant scopes) around each
    simple/extended query; rejection SQLSTATE `53400`;
  - per-query row/byte caps checked after execution before sending results; SQLSTATE `53400`;
  - timeout checked pre-execution (timeout `0` expires immediately) and post-execution; only
    the synchronous engine call cannot be preempted mid-statement, so non-zero timeouts are
    observed after execution completes — documented hook limitation. SQLSTATE `57014`;
  - cancellation via `CancellationToken` / `QosRegistry::cancel_session(id)`; sticky until
    `clear_session_cancel(id)`. Session id is returned as BackendKeyData pid.
    Rejected with SQLSTATE `57014`.
  - Service class priority labels are recorded in `pgwire_queries_by_class_total{class}`
    and higher classes sort first within each group-commit batch.
- Admin/introspection:
  - HTTP: `GET /qos` (policies, active counters, sessions), `POST /qos/cancel/{id}`,
    `POST /qos/clear/{id}`, `POST /qos/cancel-all`; `/config` includes `jwt_enabled` and
    `authenticator`.
  - SQL: `SHOW QOS` (admins see all configured class/tenant/subject policies + active counts;
    other sessions see their effective policy).
  - metrics: `pgwire_qos_rejections_total{reason,subject}`, `pgwire_query_timeouts_total`,
    `pgwire_query_cancelled_total`, `pgwire_queries_by_class_total{class}`; rejections audited
    with SQLSTATE/detail.

## Known Limitations

- JWT: static keys only, no OIDC discovery/JWKS network fetch, no key rotation timer, no
  ES256/EdDSA/PS256, no JWE/encrypted tokens, no `jti` replay cache. RS256 keys must be
  PKCS#1 DER or JWK `n`/`e`; x5c/PEM JWKS entries are ignored/rejected.
- LDAP: simple bind only (no TLS/SASL/search), static group membership mapping.
- KMS: envelope keys are XChaCha20-Poly1305 (not FIPS approved); no HSM/KMS network client;
  file/env providers reload only on explicit `reload()`. Backup repository rewrap is not
  automated.
- QoS: direct `serve_stream_with_config` (no `PgServer`) uses a per-config `QosRegistry`
  default; timeout cannot interrupt a running engine statement synchronously; concurrency
  is per process (not distributed).
