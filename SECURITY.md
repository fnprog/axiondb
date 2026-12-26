# Security Policy

AxionDB is **alpha / developer-preview software**. It has not yet been independently
security-audited, penetration-tested, or certified (see
[`docs/security-audit.md`](docs/security-audit.md), an internal engineering audit, and
[`docs/fips-kms.md`](docs/fips-kms.md) for crypto/FIPS limitations).

We still take security reports seriously and welcome responsible disclosure.

## Supported versions

| Version | Status | Security fixes |
| --- | --- | --- |
| `main` (pre-1.0) | Alpha / developer preview | Best effort |
| Tagged `0.1.0-alpha.*` releases | Alpha / developer preview | Best effort; fix on `main`, new prerelease as needed |
| Anything older | Unsupported | No |

There is no supported production/LTS line yet.

## Reporting a vulnerability

**Do not open a public GitHub issue, discussion, or pull request for a suspected vulnerability.**

Use GitHub's private vulnerability reporting:

1. Open the repository's **Security** tab.
2. Click **Report a vulnerability** (GitHub Security Advisories).
3. Include the affected commit/tag, deployment shape (embedded, `axion serve`, sync,
   HA/cluster, etc.), a minimal reproduction or proof of concept, impact, and any
   suggested fix.

If private reporting is unavailable, contact the maintainer privately through GitHub.
Please allow time for a fix and coordinated disclosure before publishing details.

## In scope (examples)

- Authentication/authorization bypasses: SCRAM, JWT/OIDC, LDAP, API keys/tenant tokens,
  RBAC/RLS, admin HTTP scopes, sync auth.
- TLS/mTLS verification or downgrade failures, HA/sync/DR protocol auth/fencing bugs.
- Storage, backup, restore, rekey, encryption-at-rest or tampering bugs that cause
  silent corruption or data disclosure.
- Path traversal, request smuggling/parsing panics or unbounded resource growth on
  edge HTTP/PGWire/admin/sync listeners.
- Secret leakage into logs, audit records, errors, or `Debug` output.

## Known and documented limitations

Some limitations are already documented and are not treated as new vulnerabilities in
this alpha phase, for example:

- FIPS mode is fail-closed operator-attested policy only — AxionDB is **not**
  FIPS 140 certified and has no HSM client library.
- The internal security audit is not an external audit or certification.
- The sync authority is unauthenticated/plaintext when run on loopback without a
  token/TLS; non-loopback binds require a token or TLS (or the explicit
  `--allow-insecure` developer escape hatch).
- SQL HTTP has no TLS; bind it to loopback or put it behind a TLS proxy.
- Some documented protocol/CDC/Kafka subsets and operational limits remain.

See [`docs/deployment.md`](docs/deployment.md#explicit-known-production-limitations),
[`docs/operations.md`](docs/operations.md#known-limitations), and
[`docs/security-audit.md`](docs/security-audit.md) for the complete list.

## What to expect

This is a small pre-1.0 open-source project. We will acknowledge reports as soon as
practical, work on a fix privately, and credit reporters in the advisory unless you
prefer to remain anonymous. No bug bounty or response-time SLA is offered.
