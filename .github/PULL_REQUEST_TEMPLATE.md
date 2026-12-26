## What changed

<!-- Brief summary of the change and why it is needed. Link issues with "Fixes #123". -->

## How verified

<!-- Commands run and results. Include deterministic seeds for DST/regression tests. -->

- [ ] `cargo check --workspace --all-targets`
- [ ] Relevant unit/integration/DST tests (`cargo test -p ...` or `cargo nextest run ...`)
- [ ] Docs/website updated when behavior, config, CLI flags, or limits changed

## Checklist

- [ ] Focused change; no unrelated refactors
- [ ] Kernel determinism/dependency boundaries respected (see `AGENT.md`)
- [ ] Tests added/updated for behavior changes or bug fixes
- [ ] No secrets, private keys, or customer data in code/logs/fixtures
- [ ] I agree my contribution is licensed under the project's Apache-2.0 license

## Known limitations / follow-ups

<!-- Anything intentionally left out, deferred, or risky. -->
