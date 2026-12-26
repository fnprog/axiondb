# Contributing to AxionDB

Thanks for your interest. AxionDB is an alpha, deterministically tested Rust database
workspace. Contributions are welcome — bug reports, docs fixes, SQL compatibility
cases, benchmarks, and focused code changes.

By participating you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md) and to
license your contributions under the project's [Apache License 2.0](LICENSE).

## Project layout

- `crates/` — workspace crates (kernel: `axion-hal`, `axion-wal`, `axion-storage`,
  `axion-json`, `axion-schema`; optional edges: PGWire, sync, search, hybrid, lakehouse,
  graph, HA, CLI, benchmarks, …). Start with [README.md](README.md) and
  [`docs/architecture.md`](docs/architecture.md).
- `docs/` — detailed engineering docs and runbooks. The public docs site lives in
  `docs-site/`, and the marketing/landing site lives in `website/`.
- `examples/` — runnable example apps and demos.
- `deploy/` — Docker, Compose, systemd, Kubernetes, and Helm assets.
- `scripts/` — packaging, soak/benchmark, differential SQL, and smoke-test harnesses.
- [`AGENT.md`](AGENT.md) — repository rules and determinism/architecture boundaries.

## Development setup

Requirements: a stable Rust toolchain (`rustup`), Python 3 for the stdlib QA scripts,
and (for release packaging/containers) Node 22+, Docker, Helm, or other tools you need.

```sh
git clone https://github.com/fnprog/axiondb.git
cd axiondb
cargo check --workspace --all-targets
cargo test --workspace
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

CI uses `cargo nextest run --workspace` and `cargo test --workspace --doc`; running
those locally matches CI most closely. Use `cargo test -p <crate>` while iterating.

## Ground rules for changes

Read [`AGENT.md`](AGENT.md) before touching kernel crates. The key invariants:

- Kernel crates (`axion-hal`, `axion-wal`, `axion-storage`, `axion-json`, `axion-schema`,
  `axion-consensus`, `axion-db`, `axion-sync`, etc.) stay deterministic and dependency-free
  unless an explicit architecture decision says otherwise.
- No wall-clock time, OS entropy, direct OS I/O, nondeterministic map iteration, or async
  runtimes in kernel code. Route time, entropy, I/O, and scheduling through `Environment`.
- Never leak Arrow/Parquet/DataFusion/HTTP types into `StorageEngine` or kernel trait
  boundaries; optional capabilities stay behind separate crates/features.
- New behaviors need deterministic tests; every bug found in simulation or production
  should become a deterministic regression test with an explicit seed where possible.
- Feature/profile requests must fail closed when a capability is not compiled.

## Pull requests

1. Fork the repo and create a topic branch from `main` (`feat/...`, `fix/...`, `docs/...`).
2. Keep changes focused and consistent with surrounding style. Avoid unrelated refactors.
3. Update docs/tests in the same PR when behavior or configuration changes.
4. Run relevant tests plus `cargo check --workspace --all-targets`; for broad changes run
   the full CI command set above.
5. Use clear commit messages (Conventional Commit style like `feat(sql): ...`,
   `fix(ha): ...`, `docs: ...` is preferred).
6. Open a PR using the template and describe what changed, how you verified it, and any
   known limitations or follow-ups.

## Documentation and website

The sites are static Astro apps. To work on them:

```sh
# Landing page (Astro + Tailwind + React)
cd website && npm install && npm run build

# Documentation site (Astro Starlight)
cd docs-site && npm install && npm run build
```

If you change CLI flags, config keys, or public behavior, update both the relevant
`docs/*.md` file and the matching page in `docs-site/src/content/docs/` when applicable.

## Reporting bugs and security issues

- Use the GitHub issue templates for bugs/features. Include the commit/tag, platform,
  exact commands, and expected vs actual behavior.
- **Security issues must not be filed publicly** — follow [SECURITY.md](SECURITY.md).

## Questions

Open a GitHub Discussion/issue for usage questions. Remember that AxionDB is an alpha
project; the README, website, and docs try to state what works and what remains open.
