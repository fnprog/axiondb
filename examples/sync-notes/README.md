# Axion Sync Notes (local-first web example)

A small real-world local-first app built on `axion-sync`, the Rust sync authority
server, and `packages/axion-sync-client`.

## Run

From the repository root:

```sh
cargo run -p axion-sync-server
```

Open <http://127.0.0.1:8787/examples/sync-notes/>.

Useful options:

```sh
cargo run -p axion-sync-server -- \
  --addr 127.0.0.1:8787 \
  --data-dir ./axion_sync_data \
  --static-root .
```

The server configures `notes.likes` as a `Counter` merge column (alongside
baseline column LWW and separate deletion) and persists the authority WAL in
`--data-dir`.

## Scenarios to test

1. **Multi-client**: open the app in two browser tabs. Each tab gets its own
   node identity (stored in `sessionStorage`) and local replica
   (`localStorage`), while talking to the same authority.
2. **Offline local-first edits**: click **Simulate offline** in one tab, add /
   edit / like / archive notes. Rows appear instantly with a **pending local**
   tag and remain through reloads. Click **Go online** to upload.
3. **Incremental query sync**: only rows matching the current `archived` filter
   are shipped by the query subscription. Switching Active/Archived
   unsubscribes/resubscribes and resets the subscription.
4. **Counter convergence**: press ♥ in both tabs while offline; after reconnect
   the authority sums the deltas to the exact total.
5. **Access loss eviction**: archive a note while viewing Active; it leaves the
   query, its cached copy is evicted via `AccessLost`, and it appears under
   Archived.
6. **Conflict policy**: concurrent title/body edits resolve by authority
   acceptance order (column LWW); deletes are a separate register.

The right-side **Sync activity** panel shows the latest wire events from the tab.

## Client package

The TypeScript client lives in `packages/axion-sync-client/` with compiled ESM
output in `dist/`. Rebuild after editing `src/`:

```sh
npx tsc -p packages/axion-sync-client/tsconfig.json
```

Run the Node integration smoke test against a server (see
`packages/axion-sync-client/test/smoke.mjs`):

```sh
cargo build -p axion-sync-server
./target/debug/axion-sync-server --addr 127.0.0.1:8799 --data-dir /tmp/axion-smoke &
AXION_SYNC_URL=http://127.0.0.1:8799 node packages/axion-sync-client/test/smoke.mjs
```

## Layout

- `examples/sync-notes/index.html`, `styles.css`, `app.js` — browser app.
- `crates/axion-sync-server/` — std-only HTTP sync authority adapter.
- `packages/axion-sync-client/` — TypeScript client package (`dist/` is built).
