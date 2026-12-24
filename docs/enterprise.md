# Enterprise Security & Operations (Second Slice)

No new external dependencies were added. JWT validation uses the already-approved
`ring`/`base64`/`subtle`; KMS/envelope code uses `std` + the existing `chacha20poly1305`
dependency in `axion-crypto`.

## JWT / OIDC-style Authentication (`axion-pgwire::jwt`, `axion-pgwire::oidc`)

- Algorithms: **HS256** (HMAC-SHA256), **RS256** (RSA PKCS#1 v1.5 SHA-256, 2048-8192 bit),
  and **ES256** (ECDSA P-256 / SHA-256, raw JWT `r||s` signatures). `none` and any other
  `alg` are rejected (`JwtError::UnsupportedAlgorithm`).
- Static key configuration:
  - `JwtConfig::new().with_hs256_secret(secret)` / `.with_hs256_key(kid, secret)`
  - `.with_rs256_key(kid, pkcs1_der)` or `.with_rs256_jwk(kid, n_b64url, e_b64url)`
  - `.with_es256_key(kid, sec1_uncompressed_point)` or
    `.with_es256_jwk(kid, x_b64url, y_b64url)` (P-256 only)
  - `.with_jwks_json(json)` parses static JWKS
    `{"keys":[{"kty":"oct",...}, {"kty":"RSA","n":...,"e":...},
    {"kty":"EC","crv":"P-256","x":...,"y":...}]}`.
  - Keys are selected by header `kid`; a token without `kid` uses `default` or the sole key
    for that algorithm. Unknown/missing keys fail closed (`JwtError::UnknownKey`).
- OIDC discovery/JWKS fetch (`OidcConfig`, `.with_oidc(oidc)` on `JwtConfig`):
  - `OidcConfig::discovery(url)` fetches `{issuer, jwks_uri}`; `OidcConfig::jwks(url)`
    fetches a JWKS directly (if both are set, `jwks_url` overrides discovered `jwks_uri`).
  - Configuration: `.with_issuer(expected)` (required discovery `issuer` match),
    `.with_cache_ttl_secs(secs)`, `.with_min_refresh_interval_secs(secs)` (default 5),
    `.with_timeout(Duration)`, `.with_tls_config(Arc<ClientConfig>)`,
    `.with_tls_ca_pem(pem)` (trusts PEM CA roots via `load_client_tls_config`), and
    `.with_transport(Arc<dyn OidcHttpTransport>)` for deterministic/injected transports.
  - Default `StdOidcHttpTransport` is a blocking std HTTP/1.1 client (`std::net::TcpStream`
    for `http://`, `rustls` for `https://`; no async runtime). HTTPS **requires** an
    explicit `ClientConfig`/CA config (no implicit webpki root store); HTTP redirects,
    proxies, and client certificates are not handled. HTTP GET adds `If-None-Match` when an
    ETag is cached.
  - Deterministic cache/refresh (`JwtConfig::validate(token, now)` accepts caller Unix
    seconds; no wall clock inside the cache):
    - discovery/JWKS responses are cached until `expires_at = now + ttl`, where `ttl` is
      `Cache-Control: max-age` capped by `cache_ttl_secs`, or `cache_ttl_secs` when absent;
    - an optional JSON top-level `next_update` (Unix seconds) or HTTP `X-Next-Update`
      header forces an earlier refresh;
    - `304 Not Modified` updates expiry/ETag while retaining cached keys; `ETag` is
      revalidated via `If-None-Match`;
    - an unknown `kid` triggers one forced conditional refresh, rate-limited by
      `min_refresh_interval_secs` using the supplied `now` (per `JwtConfig` clone shared
      through an `Arc` cache);
    - rotated JWKS documents replace the cached key set atomically (`kid` selection uses
      the new set); malformed JSON/JWKS, unsupported key types/curves, empty key sets,
      non-200/304 statuses, timeouts, and network/TLS errors return `JwtError::Oidc(...)`
      and **fail closed** (no stale keys are accepted past expiry, and an invalid JWKS never
      replaces the previous key set).
  - Claim validation (`JwtConfig::validate(token, now_unix_secs)`):
    - configurable `iss` exact match and `aud` string-or-array membership (configure
      `JwtConfig::with_issuer` for token `iss`; configure `OidcConfig::with_issuer` to
      enforce discovery document issuer equality, which is always present in discovery);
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
  - PGWire startup integration: `PgServerConfig::with_jwt(jwt)` + standard
    `PgClient::connect_with_jwt` (`jwt=<compact-token>` startup parameter). Validation runs
    on startup with the current Unix time; `JwtError::Oidc`/invalid tokens reject the login
    with SQLSTATE `28000`, increment `pgwire_auth_failures_total{method="jwt"}`, and record
    an audit entry. No new `PgClient` API is required for OIDC (static and OIDC configs use
    the same startup path).

## Pluggable Authenticator & LDAP (`axion-pgwire::ldap`)

- `PasswordAuthenticator` trait (`authenticate(user, password) -> AuthenticatedIdentity`)
  used by PostgreSQL cleartext-password auth (`AuthenticationCleartextPassword`) and
  `PgClient::connect_with_password`. Use PGWire TLS (`require_tls`) in production.
- `StaticAuthenticator`: deterministic in-memory users, optional group-to-role mapping
  (`with_group_role`); highest mapped group role wins; constant-time password compare.
- `LdapAuthenticator` / `LdapConfig`: LDAP v3 subset over `std::net::TcpStream` with BER:
  - Transport: `tls_mode: LdapTlsMode::{Plain, StartTls, Ldaps}`. Plain is the legacy
    default. Builders: `.with_starttls(Arc<ClientConfig>)` (LDAP ExtendedOperation StartTLS
    OID `1.3.6.1.4.1.1466.20037`, requires success result code 0 before continuing) and
    `.with_ldaps(Arc<ClientConfig>)` (TLS immediately after TCP). Configure TLS with
    lazy `load_client_tls_config(ca_pem)` or a custom `ClientConfig` (including a custom
    `ServerCertVerifier`) via `.tls_client_config`; `.with_tls_server_name(name)` overrides
    the SNI/verification name (default: host from `server`). Missing TLS config, handshake
    failures, and StartTLS rejection return clear `AuthError::Unavailable` errors.
  - Bind/search modes (all remain compatible with legacy direct simple bind):
    - direct bind uses `bind_dn_template` (`{user}`, `{base_dn}`) and `bind_dn_template`
      defaults to `uid={user},{base_dn}`;
    - search/bind-or-search: when `user_search_base` is non-empty,
      `.with_user_search(base, filter)` searches for the user entry (filter template
      `{user}`/`{base_dn}`, LDAP-filter-escaped) using `.with_search_bind(dn, password)`
      if configured or an anonymous simple bind otherwise, requires exactly one entry,
      then simple-binds as that entry DN with the supplied password;
    - groups come from static `.with_group_membership(user, groups)` plus the user entry
      attribute `user_groups_attribute` (default `memberOf`) plus, when
      `group_search_base` is non-empty, `.with_group_search(base, filter, attribute)`
      (filter templates `{dn}`/`{user}`/`{base_dn}` filter-escaped; serviced by the
      search account if configured, otherwise the user's bound session; `group_attribute`
      default `cn`, or `dn` to use the group entry DN). Only simple equality
      `(attr=value)` and present `(attr=*)` filters are supported; compound/complex
      filters fail closed with a clear malformed error.
    - group→role/tenant mapping uses `.with_group_role(group, role)` (highest mapped role
      wins, unknown groups ignored, `default_role` fallback), `.with_group_tenant(group,
      tenant)` (lexicographically first matching tenant), plus optional
      `.with_tenant_attribute(attr)` on the user entry (takes precedence over the group
      tenant map). Optional `.with_service_class(class)`. Result codes: bind 0 success,
      49 `InvalidCredentials`; other bind/search/StartTLS failures return `Denied`/
      `Unavailable` with result code + diagnostic. Connect/read/write timeouts are
      `connect_timeout`/`io_timeout` (builders `with_connect_timeout`/`with_io_timeout`).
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

- JWT: HS256/RS256/ES256 (P-256 only; no ES384/ES512, EdDSA, PS256), no JWE/encrypted
  tokens, no `jti` replay cache. RS256 keys must be PKCS#1 DER or JWK `n`/`e`; ES256 JWKs
  must be `crv: "P-256"`; x5c/PEM JWKS entries are ignored/rejected.
- OIDC: refreshes are synchronous on the validation path (no background refresh thread),
  cache is in-process per `JwtConfig`/`OidcRuntime` (not distributed), and `validate`
  blocks on HTTP/TLS up to the transport timeout while the cache lock is held. HTTPS
  requires an explicit trusted `ClientConfig` (no bundled root CA store); HTTP redirects,
  proxy configuration, HTTP/2, and HTTPS client certificates are not implemented. HTTP
  discovery/JWKS documents are cached separately; discovery expiry alone does not force a
  JWKS refresh while the cached JWKS is still fresh.
- LDAP: no SASL, referrals (SearchResultReference is ignored/not followed), password
  change, or complex/compound search filters; group search is a single-level equality/
  present subset, no nested groups or paging controls. StartTLS/LDAPS require an explicit
  rustls `ClientConfig` (no implicit system CA store); TLS client certificates are not
  built-in (only via a custom `ClientConfig`/verifier hook).
- KMS: envelope keys are XChaCha20-Poly1305 (not FIPS approved); no HSM/KMS network client;
  file/env providers reload only on explicit `reload()`. Backup repository rewrap is a manual
  resumable operation (`rewrap_repository` / `axion backup rewrap`), not automatically scheduled.
- QoS: direct `serve_stream_with_config` (no `PgServer`) uses a per-config `QosRegistry`
  default; timeout cannot interrupt a running engine statement synchronously; concurrency
  is per process (not distributed). QoS limits and session cancellation/active-count state
  remain in memory and are not persisted by operational state files.
