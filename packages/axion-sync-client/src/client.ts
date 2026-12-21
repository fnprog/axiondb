// Browser/Node local-first replica client using the Axion sync wire protocol.

import {
  QuerySpec,
  queryKey,
  queryMatches,
  sameQuerySpec,
  validateQuerySpec,
} from './query.js';
import {
  bytesEqual,
  bytesToHex,
  Commit,
  compareRowKeys,
  compareTxIds,
  Fate,
  hexToBytes,
  LocalRow,
  QueryKey,
  queryKeyMapKey,
  RowImage,
  RowKey,
  RowPatch,
  rowMapKey,
  sameTxId,
  ScalarValue,
  SyncMessage,
  TxId,
} from './types.js';
import { decodeBatch, decodeMessage, encodeBatch, encodeMessage } from './wire.js';

export interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

export class MemoryStorage implements StorageLike {
  readonly #items = new Map<string, string>();

  getItem(key: string): string | null {
    return this.#items.get(key) ?? null;
  }

  setItem(key: string, value: string): void {
    this.#items.set(key, value);
  }

  removeItem(key: string): void {
    this.#items.delete(key);
  }
}

export interface AxionSyncClientOptions {
  serverUrl?: string;
  storage?: StorageLike;
  storageKey?: string;
  nodeId?: Uint8Array;
  schemaVersion?: number;
  fetchImpl?: typeof fetch;
}

export interface AxionSyncEvent {
  type:
    | 'commit-local'
    | 'fate'
    | 'rows'
    | 'settled'
    | 'query-rows'
    | 'access-lost'
    | 'synced'
    | 'sync-error';
  message: string;
  txId?: string;
  fate?: Fate;
  count?: number;
  through?: number;
  reset?: boolean;
}

interface ClientState {
  version: 1;
  nodeId: Uint8Array;
  schemaVersion: number;
  lastTime: bigint;
  confirmedThrough: number;
  settledThrough: number;
  confirmed: Record<string, RowImage>;
  pending: Commit[];
  desired: QuerySpec[];
  queryCursors: Record<string, number>;
  queryMembers: Record<string, RowKey[]>;
  lastRejection?: string;
}

const PHYSICAL_MASK = (1n << 46n) - 1n;
const LOGICAL_MASK = (1n << 18n) - 1n;
const U8_MARKER = '__axion_u8';
const BIG_MARKER = '__axion_big';

function replacer(_key: string, value: unknown): unknown {
  if (typeof value === 'bigint') return { [BIG_MARKER]: value.toString() };
  if (value instanceof Uint8Array) return { [U8_MARKER]: bytesToHex(value) };
  return value;
}

function reviver(_key: string, value: unknown): unknown {
  if (value && typeof value === 'object') {
    const obj = value as Record<string, unknown>;
    if (typeof obj[BIG_MARKER] === 'string') return BigInt(obj[BIG_MARKER] as string);
    if (typeof obj[U8_MARKER] === 'string') return hexToBytes(obj[U8_MARKER] as string);
  }
  return value;
}

function randomBytes16(): Uint8Array {
  const out = new Uint8Array(16);
  const cryptoObj = globalThis.crypto;
  if (cryptoObj?.getRandomValues) {
    cryptoObj.getRandomValues(out);
  } else {
    for (let i = 0; i < 16; i++) out[i] = Math.floor(Math.random() * 256);
  }
  return out;
}

function txIdString(tx: TxId): string {
  return `${tx.time.toString()}@${bytesToHex(tx.node).slice(0, 8)}`;
}

function nextTime(last: bigint, nowMs: number): bigint {
  const now = BigInt(Math.floor(nowMs)) & PHYSICAL_MASK;
  const lastPhysical = last >> 18n;
  const lastLogical = last & LOGICAL_MASK;
  if (now > lastPhysical) return now << 18n;
  if (lastLogical < LOGICAL_MASK) return (lastPhysical << 18n) | (lastLogical + 1n);
  if (lastPhysical < PHYSICAL_MASK) return (lastPhysical + 1n) << 18n;
  return (1n << 64n) - 1n;
}

export class AxionSyncClient {
  readonly #storage: StorageLike;
  readonly #storageKey: string;
  readonly #serverUrl: string;
  readonly #fetch: typeof fetch;
  #state: ClientState;
  #syncing = false;
  #lastError: string | undefined;
  readonly #listeners = new Set<() => void>();
  readonly #eventListeners = new Set<(event: AxionSyncEvent) => void>();

  constructor(options: AxionSyncClientOptions = {}) {
    this.#storage =
      options.storage ??
      (typeof localStorage !== 'undefined' ? localStorage : new MemoryStorage());
    this.#storageKey = options.storageKey ?? 'axion-sync-client';
    this.#serverUrl = (options.serverUrl ?? '').replace(/\/$/, '');
    const fetchImpl = options.fetchImpl ?? globalThis.fetch?.bind(globalThis);
    if (!fetchImpl) throw new Error('fetch is required for AxionSyncClient');
    this.#fetch = fetchImpl;

    const saved = this.#storage.getItem(this.#storageKey);
    if (saved) {
      const parsed = JSON.parse(saved, reviver) as ClientState;
      if (!parsed || parsed.version !== 1 || !(parsed.nodeId instanceof Uint8Array)) {
        throw new Error('invalid persisted Axion sync state');
      }
      this.#state = parsed;
    } else {
      const nodeId = options.nodeId ?? randomBytes16();
      this.#state = {
        version: 1,
        nodeId,
        schemaVersion: options.schemaVersion ?? 1,
        lastTime: 0n,
        confirmedThrough: 0,
        settledThrough: 0,
        confirmed: {},
        pending: [],
        desired: [],
        queryCursors: {},
        queryMembers: {},
      };
      this.#persist();
    }
    if (options.schemaVersion !== undefined) {
      this.#state.schemaVersion = options.schemaVersion;
    }
  }

  get nodeId(): Uint8Array {
    return this.#state.nodeId;
  }

  get nodeIdHex(): string {
    return bytesToHex(this.#state.nodeId);
  }

  get confirmedSeq(): number {
    return this.#state.confirmedThrough;
  }

  get settledSeq(): number {
    return this.#state.settledThrough;
  }

  get pendingCount(): number {
    return this.#state.pending.length;
  }

  get isSyncing(): boolean {
    return this.#syncing;
  }

  get lastError(): string | undefined {
    return this.#lastError;
  }

  get lastRejection(): string | undefined {
    return this.#state.lastRejection;
  }

  onChange(listener: () => void): () => void {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  }

  onEvent(listener: (event: AxionSyncEvent) => void): () => void {
    this.#eventListeners.add(listener);
    return () => this.#eventListeners.delete(listener);
  }

  desiredQueries(): QuerySpec[] {
    return [...this.#state.desired];
  }

  gotQueries(): QueryKey[] {
    return Object.keys(this.#state.queryCursors).map((id) => ({
      shapeId: id.slice(0, 32),
      bindingId: id.slice(32),
    }));
  }

  queryCursor(key: QueryKey): number | undefined {
    return this.#state.queryCursors[queryKeyMapKey(key)];
  }

  queryMembers(key: QueryKey): RowKey[] {
    return [...(this.#state.queryMembers[queryKeyMapKey(key)] ?? [])];
  }

  confirmedRows(): RowImage[] {
    return Object.values(this.#state.confirmed).sort((a, b) => compareRowKeys(a.key, b.key));
  }

  subscribe(spec: QuerySpec): QueryKey {
    validateQuerySpec(spec);
    const key = queryKey(spec);
    const id = queryKeyMapKey(key);
    const existing = this.#state.desired.find((candidate) => queryKeyMapKey(queryKey(candidate)) === id);
    if (!existing) {
      this.#state.desired.push(spec);
      this.#persist();
      this.#emitChange();
    } else if (!sameQuerySpec(existing, spec)) {
      throw new Error('conflicting query specs share one query key');
    }
    return key;
  }

  unsubscribe(key: QueryKey): void {
    const id = queryKeyMapKey(key);
    this.#state.desired = this.#state.desired.filter(
      (spec) => queryKeyMapKey(queryKey(spec)) !== id,
    );
    delete this.#state.queryCursors[id];
    const members = this.#state.queryMembers[id] ?? [];
    delete this.#state.queryMembers[id];
    for (const row of members) {
      if (!this.#rowReferencedByOtherQuery(row, key)) {
        delete this.#state.confirmed[rowMapKey(row)];
      }
    }
    this.#persist();
    this.#emitChange();
  }

  queryRows(spec: QuerySpec): LocalRow[] {
    validateQuerySpec(spec);
    const rows = new Map<string, LocalRow>();
    for (const image of Object.values(this.#state.confirmed)) {
      rows.set(rowMapKey(image.key), {
        key: image.key,
        cells: { ...image.cells },
        deleted: image.deleted,
        confirmedSeq: image.seq,
        pending: false,
      });
    }
    const pending = [...this.#state.pending].sort((a, b) => compareTxIds(a.txId, b.txId));
    for (const commit of pending) {
      for (const patch of commit.patches) {
        const mapKey = rowMapKey(patch.key);
        let row = rows.get(mapKey);
        if (!row) {
          row = {
            key: patch.key,
            cells: {},
            deleted: false,
            confirmedSeq: 0,
            pending: false,
          };
          rows.set(mapKey, row);
        }
        row.pending = true;
        for (const [column, value] of Object.entries(patch.cells ?? {})) {
          row.cells[column] = value;
        }
        for (const [column, delta] of Object.entries(patch.counterDeltas ?? {})) {
          const current = row.cells[column];
          if (
            current !== undefined &&
            (typeof current !== 'number' || !Number.isInteger(current))
          ) {
            throw new Error(`counter column '${column}' holds a non-integer value`);
          }
          const base = typeof current === 'number' ? current : 0;
          row.cells[column] = base + delta;
        }
        if (patch.deleted !== undefined && patch.deleted !== null) {
          row.deleted = patch.deleted;
        }
      }
    }
    return [...rows.values()]
      .filter((row) => queryMatches(spec, row.key, row.cells, row.deleted))
      .sort((a, b) => compareRowKeys(a.key, b.key));
  }

  commitLocal(patches: RowPatch[]): TxId {
    if (patches.length === 0) throw new Error('commit must contain at least one row patch');
    const seen = new Set<string>();
    for (const patch of patches) {
      if (!patch.key.table) throw new Error('row patch table name must not be empty');
      const cells = patch.cells ?? {};
      const deltas = patch.counterDeltas ?? {};
      if (Object.keys(cells).length === 0 && Object.keys(deltas).length === 0 && (patch.deleted === undefined || patch.deleted === null)) {
        throw new Error('row patch must author cells, counter deltas, or deletion state');
      }
      for (const column of Object.keys(cells)) {
        if (!column) throw new Error('row patch column name must not be empty');
        if (column in deltas) throw new Error(`column '${column}' authored as both set and counter delta`);
      }
      for (const column of Object.keys(deltas)) {
        if (!column) throw new Error('counter column name must not be empty');
      }
      const mapKey = rowMapKey(patch.key);
      if (seen.has(mapKey)) throw new Error('commit contains duplicate row keys');
      seen.add(mapKey);
    }
    const time = nextTime(this.#state.lastTime, Date.now());
    this.#state.lastTime = time;
    const txId: TxId = { time, node: this.#state.nodeId };
    const commit: Commit = {
      txId,
      schemaVersion: this.#state.schemaVersion,
      patches: patches.map((patch) => ({
        key: {
          table: patch.key.table,
          key: patch.key.key.slice(),
        },
        cells: { ...(patch.cells ?? {}) },
        counterDeltas: { ...(patch.counterDeltas ?? {}) },
        deleted: patch.deleted ?? null,
        baseSeq: patch.baseSeq ?? null,
      })),
    };
    this.#state.pending.push(commit);
    this.#persist();
    this.#emitEvent({
      type: 'commit-local',
      txId: txIdString(txId),
      message: `queued ${patches.length} patch(es) locally`,
    });
    this.#emitChange();
    return txId;
  }

  async sync(): Promise<void> {
    if (this.#syncing) return;
    this.#syncing = true;
    let shouldEmit = false;
    try {
      const frames: Uint8Array[] = [];
      const pending = [...this.#state.pending].sort((a, b) => compareTxIds(a.txId, b.txId));
      for (const commit of pending) {
        frames.push(encodeMessage({ type: 'commit', commit }));
      }
      frames.push(
        encodeMessage({
          type: 'setDesired',
          groupId: this.#state.nodeId,
          queries: this.#state.desired,
        }),
      );
      for (const spec of this.#state.desired) {
        const key = queryKey(spec);
        const cursor = this.#state.queryCursors[queryKeyMapKey(key)];
        frames.push(
          encodeMessage({
            type: 'subscribe',
            groupId: this.#state.nodeId,
            query: spec,
            since: cursor ?? null,
          }),
        );
      }
      const response = await this.#fetch(`${this.#serverUrl}/sync`, {
        method: 'POST',
        headers: { 'content-type': 'application/octet-stream' },
        body: encodeBatch(frames) as unknown as BodyInit,
      });
      if (!response.ok) {
        const text = await response.text();
        throw new Error(`sync HTTP ${response.status}: ${text}`);
      }
      const body = new Uint8Array(await response.arrayBuffer());
      const replyFrames = decodeBatch(body);
      const replies = replyFrames.map((frame) => decodeMessage(frame));
      let changed = false;
      if (replies.length > 0) {
        changed = this.#applyMessages(replies);
      }
      const hadError = this.#lastError !== undefined;
      this.#lastError = undefined;
      if (replies.some((reply) => reply.type !== 'queryRows' && reply.type !== 'accessLost')) {
        this.#emitEvent({
          type: 'synced',
          message: `received ${replies.length} sync message(s)`,
          count: replies.length,
        });
      }
      if (changed || hadError) shouldEmit = true;
    } catch (error) {
      this.#lastError = error instanceof Error ? error.message : String(error);
      this.#emitEvent({
        type: 'sync-error',
        message: this.#lastError,
      });
      shouldEmit = true;
    } finally {
      this.#syncing = false;
      if (shouldEmit) this.#emitChange();
    }
  }

  #applyMessages(messages: SyncMessage[]): boolean {
    let changed = false;
    for (const msg of messages) {
      switch (msg.type) {
        case 'fate': {
          const matched = this.#state.pending.find((commit) => sameTxId(commit.txId, msg.txId));
          if (matched) {
            this.#state.pending = this.#state.pending.filter(
              (commit) => !sameTxId(commit.txId, msg.txId),
            );
            changed = true;
          }
          if (msg.fate.type === 'accepted') {
            if (matched) {
              this.#state.lastRejection = undefined;
              this.#emitEvent({
                type: 'fate',
                txId: txIdString(msg.txId),
                fate: msg.fate,
                message: `accepted at seq ${msg.fate.seq}`,
              });
            }
          } else if (msg.fate.type === 'rejected' && matched) {
            const reason = msg.fate.reason;
            const detail =
              reason.type === 'malformed'
                ? `malformed: ${reason.message}`
                : reason.type;
            this.#state.lastRejection = detail;
            this.#emitEvent({
              type: 'fate',
              txId: txIdString(msg.txId),
              fate: msg.fate,
              message: `rejected (${detail})`,
            });
          }
          break;
        }
        case 'rows': {
          let rowsChanged = false;
          for (const row of msg.rows) {
            const key = rowMapKey(row.key);
            const existing = this.#state.confirmed[key];
            if (!existing || existing.seq < row.seq) {
              this.#state.confirmed[key] = row;
              rowsChanged = true;
            }
            if (row.txId.time > this.#state.lastTime) this.#state.lastTime = row.txId.time;
          }
          if (msg.through !== null) {
            const next = Math.max(this.#state.confirmedThrough, msg.through);
            if (next !== this.#state.confirmedThrough) {
              this.#state.confirmedThrough = next;
              rowsChanged = true;
            }
          }
          if (rowsChanged) changed = true;
          if (msg.rows.length > 0) {
            this.#emitEvent({
              type: 'rows',
              count: msg.rows.length,
              through: msg.through ?? undefined,
              message: `applied ${msg.rows.length} row image(s)`,
            });
          }
          break;
        }
        case 'settled': {
          const next = Math.max(this.#state.settledThrough, msg.through);
          if (next !== this.#state.settledThrough) {
            this.#state.settledThrough = next;
            changed = true;
            this.#emitEvent({
              type: 'settled',
              through: msg.through,
              message: `settled through seq ${msg.through}`,
            });
          }
          break;
        }
        case 'queryRows':
          changed = this.#applyQueryRows(msg) || changed;
          break;
        case 'accessLost':
          changed = this.#applyAccessLost(msg) || changed;
          break;
        case 'commit':
        case 'read':
        case 'setDesired':
        case 'subscribe':
          break;
      }
    }
    if (changed) this.#persist();
    return changed;
  }

  #applyQueryRows(msg: Extract<SyncMessage, { type: 'queryRows' }>): boolean {
    if (!bytesEqual(msg.groupId, this.#state.nodeId)) return false;
    const queryId = queryKeyMapKey(msg.query);
    const desired = this.#state.desired.some(
      (spec) => queryKeyMapKey(queryKey(spec)) === queryId,
    );
    if (!desired) return false;
    const existingCursor = this.#state.queryCursors[queryId];
    if (existingCursor !== undefined && msg.through < existingCursor) return false;
    for (const row of msg.rows) {
      if (row.seq > msg.through) throw new Error('query row seq exceeds QueryRows.through');
    }
    const newRows = new Map<string, RowImage>();
    for (const row of msg.rows) {
      const key = rowMapKey(row.key);
      if (newRows.has(key)) throw new Error('QueryRows contains duplicate row keys');
      newRows.set(key, row);
    }
    const oldMembers = this.#state.queryMembers[queryId] ?? [];
    let changed = msg.reset || msg.rows.length > 0 || existingCursor !== msg.through;
    if (msg.reset) {
      for (const old of oldMembers) {
        if (!newRows.has(rowMapKey(old))) {
          changed = true;
          if (!this.#rowReferencedByOtherQuery(old, msg.query)) {
            delete this.#state.confirmed[rowMapKey(old)];
          }
        }
      }
    }
    const memberMap = new Map<string, RowKey>();
    for (const old of oldMembers) {
      if (!msg.reset || newRows.has(rowMapKey(old))) {
        memberMap.set(rowMapKey(old), old);
      }
    }
    for (const [key, row] of newRows) {
      if (!memberMap.has(key)) changed = true;
      memberMap.set(key, row.key);
      const existing = this.#state.confirmed[key];
      if (!existing || existing.seq < row.seq) {
        this.#state.confirmed[key] = row;
        changed = true;
      }
      if (row.txId.time > this.#state.lastTime) this.#state.lastTime = row.txId.time;
    }
    const nextMembers = [...memberMap.values()];
    if (
      nextMembers.length !== oldMembers.length ||
      nextMembers.some((row, index) => rowMapKey(row) !== rowMapKey(oldMembers[index]))
    ) {
      changed = true;
    }
    this.#state.queryMembers[queryId] = nextMembers;
    this.#state.queryCursors[queryId] = msg.through;
    if (msg.rows.length > 0 || msg.reset) {
      this.#emitEvent({
        type: 'query-rows',
        count: msg.rows.length,
        through: msg.through,
        reset: msg.reset,
        message: `${msg.reset ? 'reset' : 'delta'} ${msg.rows.length} row(s) through seq ${msg.through}`,
      });
    }
    return changed;
  }

  #applyAccessLost(msg: Extract<SyncMessage, { type: 'accessLost' }>): boolean {
    if (!bytesEqual(msg.groupId, this.#state.nodeId)) return false;
    const queryId = queryKeyMapKey(msg.query);
    const desired = this.#state.desired.some(
      (spec) => queryKeyMapKey(queryKey(spec)) === queryId,
    );
    if (!desired) return false;
    const existingCursor = this.#state.queryCursors[queryId];
    if (existingCursor !== undefined && msg.through < existingCursor) return false;
    if (msg.rows.length === 0) return false;
    const dropped = new Set(msg.rows.map((row) => rowMapKey(row)));
    const hadAny = (this.#state.queryMembers[queryId] ?? []).some((row) =>
      dropped.has(rowMapKey(row)),
    );
    this.#state.queryMembers[queryId] = (this.#state.queryMembers[queryId] ?? []).filter(
      (row) => !dropped.has(rowMapKey(row)),
    );
    for (const row of msg.rows) {
      if (!this.#rowReferencedByOtherQuery(row, msg.query)) {
        delete this.#state.confirmed[rowMapKey(row)];
      }
    }
    this.#emitEvent({
      type: 'access-lost',
      count: msg.rows.length,
      through: msg.through,
      message: `evicted ${msg.rows.length} row(s)`,
    });
    return hadAny || msg.rows.length > 0;
  }

  #rowReferencedByOtherQuery(row: RowKey, exclude: QueryKey): boolean {
    const excludeId = queryKeyMapKey(exclude);
    const target = rowMapKey(row);
    for (const [queryId, members] of Object.entries(this.#state.queryMembers)) {
      if (queryId === excludeId) continue;
      if (members.some((member) => rowMapKey(member) === target)) return true;
    }
    return false;
  }

  #persist(): void {
    this.#storage.setItem(this.#storageKey, JSON.stringify(this.#state, replacer));
  }

  #emitChange(): void {
    for (const listener of this.#listeners) {
      try {
        listener();
      } catch (error) {
        console.error('axion sync listener error', error);
      }
    }
  }

  #emitEvent(event: AxionSyncEvent): void {
    for (const listener of this.#eventListeners) {
      try {
        listener(event);
      } catch (error) {
        console.error('axion sync event listener error', error);
      }
    }
  }
}

export function createAxionSyncClient(options?: AxionSyncClientOptions): AxionSyncClient {
  return new AxionSyncClient(options);
}
