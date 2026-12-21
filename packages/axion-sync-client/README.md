# @axiondb/sync-client

TypeScript local-first client package for AxionDB's `axion-sync` authority.

It implements the same v5 binary wire protocol as
`crates/axion-sync/src/wire.rs` and provides:

- A persisted local replica (`localStorage`-compatible storage adapter, plus
  `MemoryStorage` for Node/tests).
- Pending local commits with immediate local overlay reads (no mutator replay;
  declarative `RowPatch` commits are the source of truth).
- Content-addressed query shapes/bindings (`ShapeId`/`BindingId`), desired/got
  query subscriptions, reset/incremental `QueryRows`, and `AccessLost` eviction.
- Counter-delta patches (`counterDeltas`) and local LWW/deletion overlays.
- Deterministic binary message encode/decode and batch framing.

## Build

```sh
npx tsc -p packages/axion-sync-client/tsconfig.json
```

The compiled ESM output and type declarations live in `dist/` and are consumed
by `examples/sync-notes/`.

## Quick start

```ts
import {
  AxionSyncClient,
  eqParam,
  makeQuerySpec,
  rowKeyFromString,
} from '@axiondb/sync-client';

const client = new AxionSyncClient({
  serverUrl: 'http://127.0.0.1:8787',
  storageKey: 'my-local-replica',
  schemaVersion: 1,
});

const activeNotes = makeQuerySpec(
  'notes',
  1,
  [eqParam('archived', 'archived')],
  { archived: false },
);
client.subscribe(activeNotes);

client.commitLocal([
  {
    key: rowKeyFromString('notes', 'note-1'),
    cells: { title: 'Hello', body: 'Offline edit', archived: false },
  },
]);

const rows = client.queryRows(activeNotes); // includes pending local patch immediately
await client.sync(); // upload Commit + SetDesired/Subscribe, apply QueryRows/AccessLost
```

See `examples/sync-notes/` for a full browser app and `test/smoke.mjs` for a
Node integration test against a running `axion-sync-server`.
