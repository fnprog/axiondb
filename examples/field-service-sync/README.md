# Field Service Sync Example

Offline-first technician job sync built on `axion-sync` and `axion-sync-e2ee`:
- two offline technician devices merging concurrent counter deltas and base-aware three-way text notes
- RLS claim-bound ownership isolation between technicians
- encrypted customer notes with local decryption and blind-index cells
- maintained materialized aggregate views (`SUM(hours)`) updated atomically with commits
- crash/reopen persistence of schema catalogue, strategies, policies, views, and ciphertext

Run tests: `cargo test -p field-service-sync`
Run demo: `cargo run -p field-service-sync`
