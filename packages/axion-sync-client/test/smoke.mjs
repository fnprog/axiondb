import assert from 'node:assert/strict';
import {
  AxionSyncClient,
  MemoryStorage,
  eqParam,
  makeQuerySpec,
  rowKeyFromString,
} from '../dist/index.js';

const serverUrl = process.env.AXION_SYNC_URL ?? 'http://127.0.0.1:8787';
const a = new AxionSyncClient({
  serverUrl,
  storage: new MemoryStorage(),
  storageKey: 'smoke-a',
  schemaVersion: 1,
});
const b = new AxionSyncClient({
  serverUrl,
  storage: new MemoryStorage(),
  storageKey: 'smoke-b',
  schemaVersion: 1,
});
const events = [];
a.onEvent((e) => events.push(e.type));

const active = makeQuerySpec(
  'notes',
  1,
  [eqParam('archived', 'archived')],
  { archived: false },
);
a.subscribe(active);
b.subscribe(active);
await a.sync();
await b.sync();

const noteId = `note-${Date.now()}-${Math.random().toString(16).slice(2)}`;
const keyRow = rowKeyFromString('notes', noteId);
a.commitLocal([
  {
    key: keyRow,
    cells: { title: 'Hello', body: 'world', archived: false },
  },
]);
assert.equal(a.pendingCount, 1);
const optimistic = a.queryRows(active);
assert.equal(optimistic.length, 1);
assert.equal(optimistic[0].pending, true);

await b.sync();
assert.equal(b.queryRows(active).length, 0);

await a.sync();
assert.equal(a.pendingCount, 0);
await b.sync();
assert.equal(b.queryRows(active).length, 1);
assert.equal(b.queryRows(active)[0].cells.title, 'Hello');
assert.equal(b.queryRows(active)[0].pending, false);

// Counter merge strategy is configured on the server for notes.likes.
a.commitLocal([{ key: keyRow, counterDeltas: { likes: 2 } }]);
b.commitLocal([{ key: keyRow, counterDeltas: { likes: 3 } }]);
assert.equal(a.queryRows(active)[0].cells.likes, 2);
assert.equal(b.queryRows(active)[0].cells.likes, 3);
await a.sync();
await b.sync();
await a.sync();
await b.sync();
assert.equal(a.queryRows(active)[0].cells.likes, 5);
assert.equal(b.queryRows(active)[0].cells.likes, 5);

// Archiving leaves the active query and evicts the cached row.
a.commitLocal([{ key: keyRow, cells: { archived: true } }]);
await a.sync();
assert.equal(a.queryRows(active).length, 0);
assert.equal(a.confirmedRows().length, 0);
await b.sync();
assert.equal(b.queryRows(active).length, 0);

// Switching to the archived query syncs the archived row from the authority.
const archived = makeQuerySpec(
  'notes',
  1,
  [eqParam('archived', 'archived')],
  { archived: true },
);
b.subscribe(archived);
await b.sync();
assert.equal(b.queryRows(archived).length, 1);
assert.equal(b.queryRows(archived)[0].cells.archived, true);
assert.ok(events.includes('synced') || events.includes('fate'));
console.log('sync-client smoke ok', { noteId, events: [...new Set(events)] });
