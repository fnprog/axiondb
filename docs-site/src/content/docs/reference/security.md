---
title: Security, community & license
description: Security reporting, license, contributing, code of conduct and project resources.
---

## License

AxionDB is released under the **Apache License, Version 2.0**. The full license text is in
[`LICENSE`](https://github.com/fnprog/axiondb/blob/main/LICENSE). Apache-2.0 provides a
permissive open-source license with an explicit patent grant and attribution/notice
requirements — a good fit for a database engine intended for broad commercial and individual
use.

By contributing, you agree your contributions are licensed under Apache-2.0.

## Security policy

AxionDB is **alpha / developer-preview software**. It has not been independently
security-audited, penetration-tested or FIPS-certified. The repository's
[`docs/security-audit.md`](https://github.com/fnprog/axiondb/blob/main/docs/security-audit.md)
is an internal engineering audit with hardening fixes, not an external certification.

**Do not open public issues for suspected vulnerabilities.** Use GitHub's private
vulnerability reporting:

1. Open the [repository Security tab](https://github.com/fnprog/axiondb/security).
2. Click **Report a vulnerability** and include the affected commit/tag, deployment mode,
   reproduction/proof of concept, impact and any suggested fix.

Supported versions: `main` and `0.1.0-alpha.*` tags receive best-effort fixes; there is no LTS
line yet. See [`SECURITY.md`](https://github.com/fnprog/axiondb/blob/main/SECURITY.md) for the
full policy and known documented limitations.

Some examples of documented non-certified/known limits (see
[Status & limitations](../status/) for the full list):

- `fips_mode` is fail-closed operator-attested policy only; no FIPS 140 certification/HSM client.
- Loopback SQL HTTP/SQL analytics/sync defaults can be plaintext/unauthenticated; bind them
  privately or configure TLS/auth.
- Revoking or expiring an API key rejects subsequent SQL on existing API-key sessions with
  SQLSTATE `42501` (the connection itself stays open); failed-login lockout is
  in-memory per process.
- Admin token scopes are route-level, not per-resource ACLs.

## Contributing

Contributions are welcome: bug reports, SQL compatibility cases, docs improvements, benchmarks
and focused code changes. Start with [`CONTRIBUTING.md`](https://github.com/fnprog/axiondb/blob/main/CONTRIBUTING.md)
and the architecture/determinism rules in [`AGENT.md`](https://github.com/fnprog/axiondb/blob/main/AGENT.md).

Development quick reference:

```sh
git clone https://github.com/fnprog/axiondb.git
cd axiondb
cargo check --workspace --all-targets
cargo test --workspace
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

Website/docs development:

```sh
cd website  && npm ci && npm run build
cd docs-site && npm ci && npm run build
```

All participants must follow the [Code of Conduct](https://github.com/fnprog/axiondb/blob/main/CODE_OF_CONDUCT.md)
(Contributor Covenant 2.1). Use the GitHub issue templates for bugs/features and the pull
request template to describe verification and known limitations.

## Project resources

- **Repository:** <https://github.com/fnprog/axiondb>
- **Website:** <https://fnprog.github.io/axiondb/>
- **Documentation:** <https://fnprog.github.io/axiondb/docs/>
- **Releases:** <https://github.com/fnprog/axiondb/releases>
- **Container images:** `ghcr.io/fnprog/axiondb` (tagged by release)
- **Changelog:** [`CHANGELOG.md`](https://github.com/fnprog/axiondb/blob/main/CHANGELOG.md)
- **Roadmap:** [`docs/adaptive-plan.md`](https://github.com/fnprog/axiondb/blob/main/docs/adaptive-plan.md),
  [`TOGET.md`](https://github.com/fnprog/axiondb/blob/main/TOGET.md)
- **Examples:** [`examples/`](https://github.com/fnprog/axiondb/tree/main/examples) —
  todo app, expense ledger, helpdesk PGWire/RBAC/RLS, offline field-service sync, warehouse
  sharding, and browser sync notes.
