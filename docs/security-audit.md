# Internal Security Audit & Hardening (feat/secaudit)

Date: 2026-12-25. Scope: AxionDB authentication/authorization and edge HTTP/backup
surfaces in this repository. This is an **internal engineering audit** with fixes and
regression tests, not an independent third-party penetration test or security
certification (see "Explicit non-certification and residual risk" below).

## Threat Model

- **Untrusted network clients** on the PGWire listener: malformed startup/frontend
  messages, malformed SASL/SCRAM exchanges, invalid/forged JWTs/JWKS, invalid API keys /
  tenant tokens, malicious LDAP usernames/filters/search results, and password-guessing or
  credential-stuffing attempts.
- **Untrusted or compromised HTTP clients** on the admin and SQL-over-HTTP listeners:
  header/body smuggling or malformed HTTP, oversized/malformed JSON, unauthorized or
  over-scoped bearer tokens, token brute-force/timing observation, and route abuse.
- **Malicious or corrupted data/config/backup inputs**: strict config JSON, JWKS JSON,
  LDAP filters/URLs, COPY/CSV payloads, backup manifests/repositories, storage/backup/
  restore path prefixes, and static-file paths on the sync example server.
- **Host/co-tenant exposure through files**: secret-bearing key/token/password files
  accidentally group/world-readable, and secrets leaking through logs, errors, audit
  records, or `Debug` formatting.
- **Out of scope / assumed trusted:** the operating system, process memory, local
  filesystem write access to the data directory, the Rust compiler/standard library, the
  vetted `ring`/`rustls`/`subtle`/`base64`/`chacha20poly1305` dependencies (no independent
  cryptographic implementation audit), upstream identity providers/IAM, TLS private keys
  in production, and network perimeter controls.

## Review Checklist & Results

| Area | Reviewed | Result / notes |
|---|---|---|
| PGWire startup/auth framing | `protocol.rs` startup packets, length caps (startup ≤1 MiB, frontend message ≤16 MiB), startup parameter NUL parsing, SASL/SCRAM and cleartext password flows | No panic/overflow found in malformed framing; fixed SCRAM auth failure metrics/audit + failed-login limiting |
| SCRAM-SHA-256 | `auth.rs` nonce/PBKDF2/HMAC/SCRAM server/client, stored-key comparison | Uses `ring` + `subtle` constant-time comparisons on fixed-length hashes; added success/failure metrics + failure audit + limiter hooks |
| JWT/OIDC | `jwt.rs`, `oidc.rs` alg allowlist (HS256/RS256/ES256 only), signature/claims/time checks, redirects, proxy, TLS, cache fail-closed | Existing hardening verified: alg confusion/`none`/malformed/base64/JSON depth reject; OIDC TLS/proxy/redirect tests pass; no revocation/OCSP (documented) |
| LDAP | `ldap.rs` BER filter/search/bind/referrals/paging/TLS, `serve.rs` config validation | Fixed DN injection in direct `bind_dn_template` (`{user}` escaped RFC 4514), added SASL PLAIN over TLS only, recursive referral following with loop/hop/entry caps; malformed filter fuzz existing; EXTERNAL remains unsupported |
| Static authenticator | `ldap.rs` | Fixed password length timing leak by hashing both sides (SHA-256) before fixed-length compare |
| API keys / tenant tokens | `auth.rs` key format/PBKDF2/salt/hash/expiry/revocation, `SHOW API_KEYS`, table/index scope extraction | No secret storage/leak found; token comparisons on fixed-size hashes; table/index/RLS extraction tests pass; revocation/expiry is re-checked per query for existing API-key sessions (42501) |
| PGWire RLS/tenant scopes | `auth.rs` row filter resolution, CTE/view/materialized-view/search/COPY/SHOW CHANGES coverage | Existing tests + bug-hunt2 regression tests pass; no new bypass found |
| Admin HTTP | `admin.rs`, `admin_auth.rs` auth/scopes/body/header parsing/headers/TLS/audit/metrics | Fixed token length timing leak; hardened malformed/duplicate header rejection; added security headers; existing route scopes + audit/metrics verified |
| SQL HTTP | `axion-sql-http` auth, body/statement/row/response limits, read-only gate, headers | Fixed token length timing leak (std-only SHA-256); hardened duplicate/control headers; added security headers; `WITH` parser currently supports only SELECT CTE bodies (checked); wildcard CORS remains residual |
| Sync server | `axion-sync-server` static file serving, sync/search endpoints, auth/TLS/mTLS/encrypted store/SQL mirror | Fixed symlink/outside-root static file escape via canonical-path containment; added optional constant-time bearer auth (public `GET /health` only), bounded per-peer failed-auth rate limiting/lockout (429/Retry-After), rustls TLS-only listener with fail-closed key parsing/permissions plus optional client-certificate CA verification/mTLS and SIGHUP TLS hot reload, `EncryptedEnv` authority/search store with fail-closed marker and no plaintext downgrade, non-loopback bind guard, and fail-closed full SQL mirror reconciliation (declarative typed rows, CRC32C/versioned state+search snapshots, no client mutator replay, automatic retry/reconcile after mirror apply failure); token/key redaction in Debug; `axion rekey` migrates/verifies encrypted sync subtree |
| Settings/config | `serve.rs` strict JSON/CLI validation, SIGHUP/reload, secret file loading | Added secret/key file permission checks and new auth rate-limit/LDAP SASL fields validation; config debug redaction added |
| Backup/restore & DR | `axion-backup`, `axion-storage`, `axion-cli`, `axion-dr-agent` | Fixed path traversal via storage/backup/restore prefixes; manifest suffix/blob already validated; added key/token file permission checks; DR token compare hashes before compare |
| COPY/CSV | `copy.rs` parser/controller/literal encoding | No file paths in COPY (STDIN/STDOUT only); deterministic fuzz regression added, malformed input errors without panic |
| Panic/DoS vectors | Length/count/depth caps across startup/frontend messages, JSON parser, admin HTTP (8 KiB header/body, 64 connections, 5s timeouts), SQL HTTP limits, LDAP filter/search/referral caps, SCRAM nonce/SASL bounds | Existing caps verified; new failed-login lockout limits password guessing; bounded limiter map resists username-spray memory growth |
| Secret leakage | Logs/errors/audit/Debug across pgwire, CLI, SQL HTTP, DR agent | Fixed `Debug` leaks in `PgAuthConfig`, `LdapConfig`/`StaticUser`, `SqlHttpConfig`, `ServeConfig`/`ServeAdminTokenSpec`, DR `PromoteConfig`; audit tests assert tokens/passwords absent |

## Findings and Fixes

1. **Mode-dependent token/password comparisons leaked length** (`admin_auth.rs`,
   `ldap.rs::StaticAuthenticator`, `axion-sql-http::is_authorized`,
   `axion-dr-agent::constant_time_eq`). Comparisons either checked lengths before `ct_eq`
   or looped to `max(len)` (revealing configured secret length). Fixed by hashing both
   sides to fixed-length SHA-256 digests (`ring::digest` in pgwire/dr-agent; std-only
   SHA-256 implementation in `axion-sql-http`) and comparing fixed 32-byte outputs
   without early exit. Admin token matching still checks all configured entries in
   deterministic order. Regression tests: hashed length-difference cases + SQL-http
   long/short/oversized token integration test.

2. **No failed-login rate limiting/lockout and incomplete SCRAM auth telemetry.**
   Added shared per-username `AuthRateLimiter` (`auth.rs`, wired into `PgServer`,
   `PgServerConfig`, `protocol.rs`) with sliding window + lockout, deterministic unit
   tests, bounded map (≤4096 entries), success reset, and defaults
   (`auth_max_failures=10`, window 300s, lockout 30s; `0` disables). Added config/CLI
   fields `auth_max_failures`, `auth_failure_window_secs`, `auth_lockout_secs`
   (`--auth-max-failures`, `--auth-failure-window-secs`, `--auth-lockout-secs`, immutable
   across SIGHUP). SCRAM failures now increment `pgwire_auth_failures_total{method="scram"}`,
   record an audit entry, and successes increment `pgwire_auth_success_total{method="scram"}`.
   Locked-out attempts return SQLSTATE `28000`, increment
   `pgwire_auth_rate_limited_total{method}`, audit the block without secret material, and
   triggering failures increment `pgwire_auth_lockouts_total{method}`. Tests:
   `security_hardening_e2e` lockout/reset/metrics/audit + limiter unit test.

3. **Secret/key files lacked permission enforcement (only `user_file` was checked).**
   Replaced the one-off check with `check_secret_file_permissions` (Unix: regular file,
   no group/world bits; non-Unix regular-file check) and applied it to `user_file`,
   `data_key_file`/offline `--*-data-key-file`, `jwt_hs256_secret_file`, `jwks_file`,
   `tls_key`, `admin_tls_key`, `admin_token_file`, `admin_tokens_file`/per-entry
   `token_file`, `ldap_tls_client_key`, `online_backup_key_file`, existing
   `api_keys_file`, CLI backup key files, and DR token/key/TLS key files. Failures report
   path/mode without reading contents. Tests: `serve.rs` permissions matrix + CLI/DR tests
   keep fixtures at 0600.

4. **Secret material exposed by `Debug` formatting.** Added custom redacting `Debug`
   implementations for `PgAuthConfig`, `LdapConfig`, `StaticUser`,
   `SqlHttpConfig`, `ServeConfig`, `ServeAdminTokenSpec`, DR `PromoteConfig` (plus existing
   redaction in admin token/config/DR primary/standby/backup-key types). Regression tests
   assert passwords/tokens/keys are absent from `Debug` output.

5. **Admin/SQL HTTP lacked defense-in-depth headers and accepted ambiguous headers.**
   Admin and SQL HTTP responses now send `X-Content-Type-Options: nosniff`,
   `Cache-Control: no-store`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`,
   restrictive `Content-Security-Policy`; admin rejects non-UTF8 headers, malformed/empty
   header lines, control characters, duplicate headers and conflicting Content-Length;
   SQL HTTP rejects empty/duplicate headers, control characters, and still requires
   `Content-Length` (no Transfer-Encoding). Tests in both crates' HTTP suites.

6. **LDAP direct-bind DN injection and SASL gap.** `bind_dn_template` now RFC 4514-escapes
   `{user}` before substitution (commas/plus/quote/backslash/angle brackets/semicolon/
   equals/leading/trailing space/`#`/NUL), preventing username-driven DN restructuring.
   Added LDAP v3 SASL PLAIN bind (`encode_sasl_bind_request`, `LdapBindMode::SaslPlain`,
   `.with_sasl_plain()`, config `ldap_sasl: "plain"`, CLI `--ldap-sasl`), **only** over
   StartTLS/LDAPS (plaintext rejected both at `serve` validation and authenticator use).
   Mock LDAPS integration test verifies SASL PLAIN bind + group/tenant mapping; `external`
   fails closed as unsupported.

7. **Path traversal through storage/backup/restore prefixes and sync static symlinks.**
   `axion-storage` now rejects empty/`.`/`..`/separator/NUL/control/overlong storage
   prefixes in `RowStore`/`LsmStore` open/verify/repair; `axion-backup` validates repo and
   restore target prefixes (allowing empty repo-root prefix only) across list/create/
   restore/verify/prune/rewrap; `axion-sync-server` canonicalizes static paths and refuses
   resolved paths outside the canonical `--static-root` (including symlink escapes).
   Tests: storage prefix unit test, backup prefix integration test, sync static path test.

8. **Malformed COPY/CSV fuzz coverage.** Added deterministic seeded fuzz test for
   `parse_copy_statement` and `parse_copy_input` (text/CSV/UTF-8 errors), alongside existing
   auth/JWKS/LDAP-filter/protocol/config fuzz suites. No panic or unbounded allocation found;
   COPY uses only STDIN/STDOUT (no server file path access).

## Test Evidence

Commands executed in the worktree with:

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-secaudit \
  cargo test --workspace
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-secaudit \
  cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

All workspace unit/integration tests and the 100,000-cycle deterministic simulation pass.
Security-specific regression tests include:

- `axion-pgwire` unit: `admin_auth::token_matching_hashes_before_compare_independent_of_length`,
  `auth::auth_rate_limiter_locks_and_resets_deterministically`,
  `auth::auth_config_debug_redacts_passwords_and_limiter_and_ldap_redact_secrets`,
  `ldap::dn_escaping_sasl_encoding_and_plain_requires_tls`,
  `copy::malformed_copy_statements_and_payloads_never_panic`,
  `ldap::ldap_filter_escaping_round_trips_and_blocks_injection`,
  `jwt::jwks_json_parses_oct_and_rs256_jwk_shapes`.
- `axion-pgwire/tests/security_hardening_e2e.rs`: failed-login lockout + metrics + audit,
  success reset, admin HTTP security headers/malformed-header rejection, Debug redaction.
- `axion-pgwire/tests/ldap_tls_search_e2e.rs::ldap_ldaps_sasl_plain_bind`.
- Existing `bughunt2_auth_fuzz.rs`, protocol conformance, admin scopes/TLS, SQL/RLS/COPY,
  OIDC/JWT/LDAP/backup-security suites all pass.
- `axion-sql-http` unit SHA-256 vectors/token compare + HTTP integration
  `security_headers_strict_header_parsing_and_token_length_independence`.
- `axion-cli` unit `secret_and_key_files_reject_group_or_world_accessible_permissions`,
  `auth_rate_limit_and_ldap_sasl_config_parse_validate_and_redact`, plus all CLI
  integration suites (`backup_cli`, `rekey_cli`, `serve_cli`, etc.).
- `axion-backup/tests/prefix_security.rs`, `axion-storage` prefix unit test,
  `axion-sync-server` static path/symlink test, `axion-dr-agent` token/key/TLS permission
  and constant-time equality tests.

## Explicit Non-Certification and Residual Risks

This audit does **not** constitute or imply independent certification. In particular:

- **Not an external penetration test or audit:** no third-party review, red-team exercise,
  vulnerability scan, or formal security attestation (ISO 27001, SOC 2, PCI, etc.) was
  performed. No coverage-guided/continuous fuzzing or lab timing-side-channel
  measurement was performed; constant-time claims rest on source review and standard
  library primitives (`ring`/`subtle`) plus algorithmic fixed-length digest comparison.
- **Cryptography/FIPS:** no independent cryptographic review of `ring`/`rustls` or
  `chacha20poly1305`/`ring`; synchronous HA metadata/log/snapshot files use
  domain-separated `AXHE` AEAD containers (XChaCha20-Poly1305/AES-256-GCM, OS RNG nonces,
  fail-closed wrong key/tamper/truncation, encrypted `EncryptedEnv` data-dir support) and
  at-rest/backup encryption supports XChaCha20-Poly1305
  (default) and AES-256-GCM v2 envelopes plus an optional plaintext-HTTP external KMS
  wrap/unwrap provider with operator-declared attestation metadata. AxionDB is not FIPS 140
  certified/validated; strict FIPS policy is a fail-closed configuration gate, KMS is not an
  in-process TLS/HSM client, and `serve` `fips_mode` rejects raw data keys.
- **PGWire availability/rate limiting:** failed-login lockout is per username, in-memory,
  per process, not shared across nodes, not keyed by client IP, and resets on restart.
  It can temporarily lock a targeted account (account-DoS tradeoff); username spraying
  across many accounts or API-key/JWT failures with attacker-chosen startup usernames
  are not globally/peer-rate-limited. No MFA, password history/complexity policy, or
  breach-list checks.
- **Admin HTTP:** route-level scopes (`read`/`ops`/`keys`/`backup`/`full`) exist, but there
  are no per-resource/per-key ACLs; admin failed-auth attempts are now rate-limited/locked
  out per peer IP with the shared auth rate-limit settings (in-memory per process; `429` with
  `retry_after`), and plaintext admin HTTP remains possible when TLS is not configured
  (non-loopback bind without token/TLS is refused, loopback plaintext with token remains
  allowed); no mTLS or HSTS/browser session features.
- **SQL HTTP / analytics / sync server:** SQL HTTP and analytics auth use a single shared
  bearer token/API-key header (no multi-user roles/scopes); CORS headers remain
  `Access-Control-Allow-Origin: *`; both listeners can be TLS-only via the shared
  `tls_cert`/`tls_key` pair, and otherwise plaintext HTTP is allowed when configured.
  `axion-sync-server` supports a single shared
  bearer token, rustls TLS with optional client-certificate verification/mTLS against a
  configured CA, bounded per-peer failed-auth rate limiting/lockout (in-memory, per process,
  not shared across nodes, resets on restart; can lock a shared peer IP), TLS hot reload for
  new connections (existing connections keep old TLS), and encrypted at-rest store/search
  snapshots; it remains unauthenticated/plaintext when those options are not configured
  (loopback default, non-loopback fails closed without token/TLS, `--allow-insecure` is the
  explicit escape hatch), has no multi-user roles/tenant isolation, and has no OCSP/CRL or
  client-certificate identity-to-role mapping. The sync SQL mirror covers full durable
  authority state (rows+seq, history, accepted commit dedupe, query/subscription metadata,
  policies, schemas/lenses/strategies, views, parked/prepared commits) plus search snapshots
  with CRC32C/versioning and fail-closed partial/tamper detection; apply failures leave a
  durable pending marker and auto-reconcile on the next request/startup; HA standby mirrors
  are read-only; it does not replay client mutators or SQL. `axion rekey` migrates the
  encrypted sync subtree with key/marker preflight and verification.
- **LDAP/OIDC limitations:** LDAP supports simple bind and SASL PLAIN only over
  StartTLS/LDAPS; SASL EXTERNAL (client-certificate identity mapping), other SASL
  mechanisms and password change are not implemented; referrals follow recursively only
  when opted in, with anonymous binds, loop detection, and bounded hops/entries. OIDC
  supports `http://` and `https://` proxies (`CONNECT` for HTTPS) with optional basic proxy
  authentication, but no HTTP/2 or certificate revocation checking; discovery/JWKS cache is
  in-process only. LDAP shadows SCRAM password login when both are configured.
- **Authorization model:** static `read_only`/`read_write`/`admin` roles plus lexical
  table/index scopes, equality RLS policies/tenant policies; no arbitrary SQL RLS,
  per-operation grants, column-level security, or row-filter proof for every future SQL
  extension (existing CTE/view/materialized-view/search/COPY/SHOW CHANGES regressions pass).
- **Backup/DR:** backup/restore and DR paths are prefix-validated, and manifests/blobs
  validate suffix/blob names/checksums; this is not a sandbox against a compromised local
  operator or malicious repository supplied with an attacker-chosen prefix. DR agent is
  asynchronous replication with advisory `flock` fencing, not consensus HA; failover
  needs external fencing. Backup repository rewrap is manual/resumable.
- **OS/process sandboxing:** no seccomp, AppArmor/SELinux profile, namespace/container
  sandbox, privilege drop, or memory-zeroization guarantees for secrets held in Rust
  `String`/`Vec` buffers. Secret file checks are Unix-only (non-Unix checks regular file
  only). Config files containing inline secrets (`--config`, inline tokens) are not
  permission-checked themselves; prefer env/file secret sources and `chmod 600` them.
- **Known non-security product limits** remain documented in `docs/enterprise.md` and
  `docs/operations.md` (e.g., no `jti` replay cache, API-key revocation/expiry checked
  per query but does not actively close the client connection
  revocation, synchronous SQL HTTP/auth threads, QoS timeout observed after execution).
