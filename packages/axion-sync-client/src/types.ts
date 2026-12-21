// Shared value, row, identity, and message types for the Axion sync client.

export type ScalarValue = null | boolean | number | string | Uint8Array;

export interface RowKey {
  table: string;
  key: Uint8Array;
}

export interface TxId {
  time: bigint;
  node: Uint8Array;
}

export interface RowPatch {
  key: RowKey;
  cells?: Record<string, ScalarValue>;
  counterDeltas?: Record<string, number>;
  deleted?: boolean | null;
  baseSeq?: number | null;
}

export interface Commit {
  txId: TxId;
  schemaVersion: number;
  patches: RowPatch[];
}

export interface RowImage {
  key: RowKey;
  seq: number;
  txId: TxId;
  schemaVersion: number;
  deleted: boolean;
  cells: Record<string, ScalarValue>;
}

export interface LocalRow {
  key: RowKey;
  cells: Record<string, ScalarValue>;
  deleted: boolean;
  confirmedSeq: number;
  pending: boolean;
}

export type Fate =
  | { type: 'pending' }
  | { type: 'accepted'; seq: number }
  | {
      type: 'rejected';
      reason:
        | { type: 'conflictingCommit' }
        | { type: 'malformed'; message: string }
        | { type: 'unknownSchema'; schema: number }
        | { type: 'policyDenied' }
        | { type: 'serializationConflict' };
    };

export interface QueryKey {
  shapeId: string;
  bindingId: string;
}

export type SyncMessage =
  | { type: 'commit'; commit: Commit }
  | { type: 'fate'; txId: TxId; fate: Fate }
  | { type: 'read'; since: number | null }
  | { type: 'rows'; rows: RowImage[]; through: number | null }
  | { type: 'settled'; through: number }
  | { type: 'setDesired'; groupId: Uint8Array; queries: import('./query.js').QuerySpec[] }
  | {
      type: 'subscribe';
      groupId: Uint8Array;
      query: import('./query.js').QuerySpec;
      since: number | null;
    }
  | {
      type: 'queryRows';
      groupId: Uint8Array;
      query: QueryKey;
      rows: RowImage[];
      through: number;
      reset: boolean;
    }
  | {
      type: 'accessLost';
      groupId: Uint8Array;
      query: QueryKey;
      rows: RowKey[];
      through: number;
    };

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export function utf8Bytes(value: string): Uint8Array {
  return encoder.encode(value);
}

export function utf8String(bytes: Uint8Array): string {
  return decoder.decode(bytes);
}

export function bytesToHex(bytes: Uint8Array): string {
  let out = '';
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, '0');
  }
  return out;
}

export function hexToBytes(hex: string): Uint8Array {
  if (hex.length % 2 !== 0) throw new Error('invalid hex string');
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    const byte = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    if (Number.isNaN(byte)) throw new Error('invalid hex string');
    out[i] = byte;
  }
  return out;
}

export function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

export function compareBytes(a: Uint8Array, b: Uint8Array): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

export function compareUtf8(a: string, b: string): number {
  return compareBytes(utf8Bytes(a), utf8Bytes(b));
}

export function compareRowKeys(a: RowKey, b: RowKey): number {
  return compareUtf8(a.table, b.table) || compareBytes(a.key, b.key);
}

export function rowKeyFromString(table: string, id: string): RowKey {
  return { table, key: utf8Bytes(id) };
}

export function rowKeyId(rowKey: RowKey): string {
  return utf8String(rowKey.key);
}

export function rowMapKey(rowKey: RowKey): string {
  return `${rowKey.table}\u0000${bytesToHex(rowKey.key)}`;
}

export function queryKeyMapKey(key: QueryKey): string {
  return `${key.shapeId}${key.bindingId}`;
}

export function queryKeyFromHex(shapeId: string, bindingId: string): QueryKey {
  return { shapeId, bindingId };
}

export function compareTxIds(a: TxId, b: TxId): number {
  if (a.time < b.time) return -1;
  if (a.time > b.time) return 1;
  return compareBytes(a.node, b.node);
}

export function sameTxId(a: TxId, b: TxId): boolean {
  return a.time === b.time && bytesEqual(a.node, b.node);
}

export function valuesEqual(a: ScalarValue, b: ScalarValue): boolean {
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    return bytesEqual(a, b);
  }
  return a === b;
}
