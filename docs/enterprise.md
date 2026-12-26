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
    `.with_tls_ca_pem(pem)`, `.with_tls_ca_file(path)` (trusts PEM CA roots via
    `load_client_tls_config`), `.with_tls_ca_pem_and_client_identity(ca, cert, key)` (mTLS
    client certificate/key), `.with_system_roots()` and
    `.with_system_roots_and_client_identity(cert, key)` (load `SSL_CERT_FILE` when set,
    otherwise `/etc/ssl/certs/ca-certificates.crt` via std + `rustls-pemfile`; explicit
    `with_tls_config`/`with_tls_ca_*` always wins), `.with_http_proxy(url)` /
    `.with_https_proxy(url)` (explicit proxy override), `.with_max_redirects(n)` (default
    5), `.with_background_refresh(interval)` (default disabled), and
    `.with_transport(Arc<dyn OidcHttpTransport>)` for deterministic/injected transports.
    Standalone TLS loaders: `load_client_tls_config`, `load_client_tls_config_with_identity`,
    `load_system_client_tls_config`, `load_system_client_tls_config_with_identity`.
  - Default `StdOidcHttpTransport` is a blocking std HTTP/1.1 client (`std::net::TcpStream`
    for `http://`, `rustls` for `https://`; no async runtime). HTTPS **requires** an
    explicit `ClientConfig`, CA PEM/file, client identity, or system-roots config (no
    implicit webpki root store); without one HTTPS fails closed before connecting.
    - Redirects: follows 301/302/303/307/308 up to `max_redirects` (default 5; exceeding
      fails closed), resolves absolute/relative `Location`, rejects HTTPS->HTTP downgrades,
      strips `Authorization`/`Cookie`/`Proxy-Authorization` whenever scheme/host/port
      authority changes, and preserves `If-None-Match`/`If-Modified-Since` only when the
      target URL is identical.
    - Proxies: `HTTP_PROXY`/`http_proxy` and `HTTPS_PROXY`/`https_proxy` env vars (or
      explicit config, which overrides env; lowercase aliases and `NO_PROXY`/`no_proxy`
      suffix/`host:port`/`*` bypass for env proxies) support `http://` and `https://`
      proxies: `http://` targets use absolute-form GET, `https://` targets use `CONNECT`
      then target TLS (TLS-over-TLS when the proxy itself is `https://`), and proxy URLs
      may include `user:password@` basic proxy authentication (percent-encoded). Proxy
      credentials are sent only to the proxy, never inside the tunneled target request,
      and HTTPS proxies are verified with the configured rustls client roots; no HTTP/2.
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
      replaces the previous key set);
    - optional background refresh (`with_background_refresh(interval)`) spawns one
      `axion-oidc-refresh` thread that wakes on the interval using edge wall-clock time,
      performs conditional discovery/JWKS refreshes with the cache/HTTP lock not held across
      network I/O (so validation of fresh cached keys is not blocked), rotates keys into the
      cache, ignores failed refresh attempts (cache expiry still fails closed at validate),
      and is cancelled/joined when the last `OidcRuntime`/`JwtConfig` clone is dropped.
      `OidcRuntime::refresh_now(now_unix_secs)` exposes deterministic manual refresh for
      tests/injected transports; worker shutdown joins any in-flight request (bounded by
      transport timeout). `axion serve` config exposes `oidc_tls_ca_file`,
      `oidc_system_roots`, `oidc_http_proxy`, `oidc_https_proxy`, and
      `oidc_background_refresh_secs` (reloadable on SIGHUP).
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
    - direct bind uses `bind_dn_template` (`{user}` is RFC 4514 DN-escaped, `{base_dn}` is
      substituted) and `bind_dn_template` defaults to `uid={user},{base_dn}`;
    - `.with_sasl_plain()` (or `ldap_sasl: "plain"`) sends an LDAP v3 SASL PLAIN BindRequest
      and is refused unless `tls_mode` is `StartTls` or `Ldaps`;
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
      default `cn`, or `dn` to use the group entry DN).
    - Filters (`encode_filter`/`escape_filter_value` public helpers): AND `(&...)`,
      OR `(|...)`, NOT `(!...)`, equality `(attr=value)`, present `(attr=*)`,
      substring `(attr=a*b)` (initial/any/final), `>=`, `<=`, and approximate `~=` are
      encoded to BER; values support `\xx` escapes (injection-safe). Malformed filters,
      unescaped `(`, too few/many compound children, nesting depth > 32, input > 16 KiB,
      or encoded size > 64 KiB fail closed with `AuthError::Malformed`.
    - RFC 2696 paged results (`1.2.840.113556.1.4.319`): `.with_page_size(n)` enables
      paging (default 0/disabled) with the paged-results control on search; cookies are
      followed across pages until empty, bounded by `.with_max_search_entries(n)` (default
      1024 total entries) and `.with_max_search_pages(n)` (default 64; repeated cookies
      also fail closed). Servers omitting the response control end paging.
    - Referrals (`SearchResultReference`): default `follow_referrals=false` parses but never
      follows/connects (entries from the primary server are still used). When
      `.with_follow_referrals(true)` is set, `ldap://`/`ldaps://` referral URLs are parsed
      (percent-decoded base/attributes/scope/filter), limited to 8 per search response, and
      followed with a fresh connection that always binds anonymously (credentials are
      stripped across all referral hops); TLS->plain downgrade is refused when the primary
      mode is StartTLS/LDAPS, `ldaps://` requires `tls_client_config`, non-LDAP schemes are
      denied, and nested referrals are followed recursively up to 16 total hops per search
      with loop detection (repeated server/base/scope/filter referrals fail closed) and the
      total search-entry cap enforced across all hops.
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
- `axion serve` wires this authenticator through strict JSON/CLI settings: `ldap_url`
  (`ldap://` or `ldaps://`, default ports 389/636), required `ldap_base_dn`, optional
  `ldap_tls_mode` (`plain`/`start_tls`/`ldaps`, consistent with the URL scheme),
  `ldap_tls_ca_file`, `ldap_tls_system_roots` (falls back to `SSL_CERT_FILE` or
  `/etc/ssl/certs/ca-certificates.crt`; explicit CA wins), paired `ldap_tls_client_cert`/
  `ldap_tls_client_key` (mTLS via `load_client_tls_config_with_identity` or
  `load_system_client_tls_config_with_identity`), `ldap_tls_server_name`,
  `ldap_connect_timeout_secs`/`ldap_io_timeout_secs`, `ldap_bind_dn_template` or paired
  `ldap_search_bind_dn`/`ldap_search_bind_password`, `ldap_user_search_base`/
  `ldap_user_search_filter`/`ldap_user_groups_attribute`, `ldap_group_search_base`/
  `ldap_group_search_filter`/`ldap_group_attribute`, `ldap_group_roles`, `ldap_group_tenants`,
  `ldap_tenant_attribute`, `ldap_page_size`, `ldap_max_search_entries`,
  `ldap_max_search_pages`, and `ldap_follow_referrals`. Filters, maps, timeouts, caps, TLS
  files, and URL/pairing rules fail closed during `prepare_serve`. All `ldap_*` fields are
  mutable on SIGHUP (authenticator is rebuilt and swapped for new connections; clients keep
  the old `Arc`). `require_auth` accepts LDAP alone or combined with JWT/API keys/SCRAM.
  Precedence for a startup packet: API key/tenant token, then JWT startup token, then the
  pluggable password authenticator (LDAP), then SCRAM password; LDAP therefore shadows SCRAM
  for password logins if both are configured. Library callers still build TLS configs
  explicitly (`load_client_tls_config`/`load_client_tls_config_with_identity`/
  `load_system_client_tls_config*`).

## KMS / Key Provider, AES-256-GCM & FIPS Policy (`axion-crypto::kms`, `axion-backup`)

See `docs/fips-kms.md` for the full threat model, wire protocol, deployment checklist, test
evidence, and limitations. Summary:

- `KeyProvider` trait: `active_key_id()`, `resolve(key_id)`, `key_ids()`, `policy()`,
  `algorithm()`, `fips_attestation()`, plus `wrap_key`/`unwrap_key` hooks (default local
  software wrapping via `resolve`; external providers override so long-term keys stay in
  the module and may make `resolve()` fail closed).
- Providers: `InMemoryKeyProvider` (`new`, `insert_key`, `rotate`, `rotate_random`,
  `set_active`, `remove_key`, `.with_algorithm`), `EnvKeyProvider::from_env(var)`,
  `FileKeyProvider::from_path(path)` (same key-ring format, explicit `reload()`), and
  `HttpKmsProvider` (blocking std TCP HTTP/1.1 wrap/unwrap/rotate/revoke subset, loopback
  default, optional bearer token/timeouts, injectable `KmsTransport` for TLS/mTLS; no new
  crate dependency). Built-in software providers never claim FIPS validation.
- Algorithms/formats: legacy/default XChaCha20-Poly1305 remains v1 (`AXCE` raw envelopes,
  `AXEF` encrypted data-dir blocks, `AXKE` key envelopes, byte-compatible). AES-256-GCM
  (`CryptoAlgorithm::Aes256Gcm` via `ring`) uses self-describing v2 headers/tags for raw
  envelopes, `EncryptedEnv`, and key envelopes; existing files remain readable and
  version/algorithm/tamper mismatches fail closed. Nonces remain deterministic from
  `Environment::random_u64()`; header/nonce/key-id AAD layouts are authenticated; file
  writes use temp + sync + atomic rename.
- APIs: `seal_bytes_with_algorithm`, `open_bytes_with_algorithm`, `encrypt_file_with_algorithm`,
  `decrypt_file`/`decrypt_envelope_bytes`, `EncryptedEnv::new_with_algorithm`,
  `envelope_seal_with_algorithm`, `envelope_open`, `envelope_key_id`,
  `rewrap_envelope_with_algorithm`, `encrypt_file_envelope_with_algorithm`,
  `decrypt_file_envelope`, `validate_encrypted_file_header`.
- Backup integration: optional `BackupOptions.key` / `key_provider` / `algorithm` and
  `RestoreOptions.key` / `key_provider`; `RewrapOptions.new_algorithm` (or new provider's
  algorithm) migrates repositories across ciphers/keys including same-key-id
  XChaCha<->AES; `list/verify/prune/backup_chain_with_provider`; DR agent decodes both
  versions. CLI `--cipher`/`--data-cipher`, `axion rekey --data-cipher`, serve
  `data_cipher`; online backup supports provider algorithm selection, KMS URL, and strict
  FIPS flags/config fields. Raw key backup envelopes remain supported.
- FIPS policy: `FipsPolicy::standard()` permits both; `FipsPolicy::fips_strict()` fails
  closed by default, rejects XChaCha20-Poly1305 and any raw/software path, and permits only
  AES-256-GCM plus an operator-attested external provider (`FipsAttestation`, declared via
  `KeyProvider::fips_attestation` / `HttpKmsProvider::with_fips_attestation`). Attestation
  is operator-declared metadata and is not verified by code; **FIPS 140 validation and
  certification require a validated module/HSM and external compliance audit** — AxionDB
  does not self-certify. `EncryptedEnv` raw-key strict constructors and `axion serve
  --fips-mode` fail closed; strict serve data-dir support is not provided by a validated
  module integration.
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
- OIDC: cache is in-process per `JwtConfig`/`OidcRuntime` (not distributed); synchronous
  cold/expired refreshes on the validation path block up to the transport timeout (fresh
  cached keys are not blocked by background HTTP I/O), and a background refresh failure is
  retried on the next interval (stale keys are never served past expiry). Background
  refresh uses wall-clock time while `validate(token, now)` uses caller time. Proxy support
  covers `http://` and `https://` proxies with `CONNECT` for HTTPS targets and optional
  basic proxy auth, with no HTTP/2. System roots read `SSL_CERT_FILE` or `/etc/ssl/certs/ca-certificates.crt` (other
  OS bundle paths are not probed); no certificate revocation checking. HTTP discovery/JWKS
  documents are cached separately; discovery expiry alone does not force a JWKS refresh
  while the cached JWKS is still fresh.
- LDAP: SASL PLAIN is supported only over StartTLS/LDAPS (`with_sasl_plain`, `ldap_sasl: "plain"`); SASL EXTERNAL, other SASL mechanisms, and password change are not implemented;
  referrals require opting in, follow nested hops recursively up to bounded per-response and total-hop limits with loop detection, and always use anonymous binds on referral connections.
  Paged search does not reuse the paging cookie across reconnect; search scope is fixed to
  wholeSubtree for primary searches (referral URLs may specify base/one/sub). StartTLS/LDAPS
  require an explicit rustls `ClientConfig` at the library layer; `axion serve` builds it
  from `ldap_tls_ca_file` or `ldap_tls_system_roots` (no implicit system roots without the
  flag), with client certs via paired `ldap_tls_client_cert`/`ldap_tls_client_key` or
  library `load_client_tls_config_with_identity`/custom config. No nested groups; default
  role is `read_only`. LDAP shadows SCRAM password auth when both are configured (JWT and
  API-key startup parameters still work). No `base_dn` search-scope override, SASL
  EXTERNAL/other mechanisms, or password-change operations; `{user}` in `bind_dn_template`
  is RFC 4514-escaped. SIGHUP swaps the whole authenticator for new connections only.
- KMS: legacy/default envelope cipher remains XChaCha20-Poly1305 (not FIPS-approved);
  explicit AES-256-GCM v2 envelopes and an HTTP KMS/HSM wrap-unwrap provider subset are
  available (see `docs/fips-kms.md`). The built-in HTTP transport is plaintext HTTP for
  loopback/TLS-proxy deployments (no built-in TLS); file/env providers reload only on
  explicit `reload()`. Backup repository rewrap is a manual resumable operation
  (`rewrap_repository` / `axion backup rewrap`), not automatically scheduled. FIPS strict
  is a fail-closed policy gate over AES-256-GCM + operator-attested provider only; no code
  path constitutes FIPS 140 certification.
- QoS: direct `serve_stream_with_config` (no `PgServer`) uses a per-config `QosRegistry`
  default; timeout cannot interrupt a running engine statement synchronously; concurrency
  is per process (not distributed). QoS limits and session cancellation/active-count state
  remain in memory and are not persisted by operational state files.
