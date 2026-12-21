// Content-addressed query shapes and local filter evaluation. Must match
// crates/axion-sync/src/query.rs canonical bytes and FNV hash exactly.

import {
  bytesEqual,
  bytesToHex,
  compareBytes,
  compareUtf8,
  QueryKey,
  RowKey,
  ScalarValue,
  utf8Bytes,
  valuesEqual,
} from './types.js';

export type QueryFilter =
  | { column: string; literal: ScalarValue }
  | { column: string; param: string };

export interface QueryInclude {
  table: string;
  localColumn: string;
  remoteColumn: string;
}

export type AggregateSpec =
  | { kind: 'count' }
  | { kind: 'sum' | 'min' | 'max' | 'avg'; column: string };

export interface QuerySpec {
  table: string;
  schemaVersion: number;
  filters: QueryFilter[];
  includes?: QueryInclude[];
  aggregate?: AggregateSpec | null;
  binding: Record<string, ScalarValue>;
}

export function includeRows(
  table: string,
  localColumn: string,
  remoteColumn: string,
): QueryInclude {
  return { table, localColumn, remoteColumn };
}

export function aggregateCount(): AggregateSpec {
  return { kind: 'count' };
}

export function aggregateColumn(
  kind: 'sum' | 'min' | 'max' | 'avg',
  column: string,
): AggregateSpec {
  return { kind, column };
}

export function eqParam(column: string, param: string): QueryFilter {
  return { column, param };
}

export function eqLiteral(column: string, value: ScalarValue): QueryFilter {
  return { column, literal: value };
}

export function makeQuerySpec(
  table: string,
  schemaVersion: number,
  filters: QueryFilter[] = [],
  binding: Record<string, ScalarValue> = {},
  extras: { includes?: QueryInclude[]; aggregate?: AggregateSpec | null } = {},
): QuerySpec {
  return {
    table,
    schemaVersion,
    filters,
    includes: extras.includes ?? [],
    aggregate: extras.aggregate ?? null,
    binding,
  };
}

export function validateQuerySpec(spec: QuerySpec): void {
  if (!spec.table) throw new Error('query shape table must not be empty');
  const seen = new Set<string>();
  for (const filter of spec.filters) {
    if (!filter.column) throw new Error('query filter column must not be empty');
    if (seen.has(filter.column)) {
      throw new Error(`duplicate query filter column '${filter.column}'`);
    }
    seen.add(filter.column);
    if ('param' in filter) {
      if (!filter.param) throw new Error('query binding parameter name must not be empty');
      if (!(filter.param in spec.binding)) {
        throw new Error(`query binding missing parameter '${filter.param}'`);
      }
    }
  }
  for (const include of spec.includes ?? []) {
    if (!include.table || !include.localColumn || !include.remoteColumn) {
      throw new Error('query include table/columns must not be empty');
    }
  }
  if (
    spec.aggregate &&
    spec.aggregate.kind !== 'count' &&
    !spec.aggregate.column
  ) {
    throw new Error('query aggregate column must not be empty');
  }
  for (const name of Object.keys(spec.binding)) {
    const filter = spec.filters.find((f) => 'param' in f && f.param === name);
    if (!filter) throw new Error(`query binding has unknown parameter '${name}'`);
  }
}

function u32(bytes: number[], value: number): void {
  const view = new DataView(new ArrayBuffer(4));
  view.setUint32(0, value >>> 0, true);
  for (let i = 0; i < 4; i++) bytes.push(view.getUint8(i));
}

function u64(bytes: number[], value: bigint): void {
  const view = new DataView(new ArrayBuffer(8));
  view.setBigUint64(0, BigInt.asUintN(64, value), true);
  for (let i = 0; i < 8; i++) bytes.push(view.getUint8(i));
}

function putStr(bytes: number[], value: string): void {
  const encoded = utf8Bytes(value);
  u32(bytes, encoded.length);
  for (const byte of encoded) bytes.push(byte);
}

function putValue(bytes: number[], value: ScalarValue): void {
  if (value === null) {
    bytes.push(0);
  } else if (typeof value === 'boolean') {
    bytes.push(1);
    bytes.push(value ? 1 : 0);
  } else if (typeof value === 'number') {
    if (Number.isInteger(value)) {
      bytes.push(2);
      u64(bytes, BigInt(value));
    } else {
      bytes.push(3);
      const view = new DataView(new ArrayBuffer(8));
      view.setFloat64(0, value, true);
      bytes.push(...new Uint8Array(view.buffer));
    }
  } else if (typeof value === 'string') {
    bytes.push(4);
    putStr(bytes, value);
  } else {
    bytes.push(5);
    u32(bytes, value.length);
    for (const byte of value) bytes.push(byte);
  }
}

function operandCanonical(filter: QueryFilter): Uint8Array {
  const bytes: number[] = [];
  if ('literal' in filter) {
    bytes.push(0);
    putValue(bytes, filter.literal);
  } else {
    bytes.push(1);
    putStr(bytes, filter.param);
  }
  return Uint8Array.from(bytes);
}

function fnv1a64(seed: bigint, bytes: Uint8Array): bigint {
  const prime = 0x100000001b3n;
  const mask = 0xffffffffffffffffn;
  let hash = seed;
  for (const byte of bytes) {
    hash ^= BigInt(byte);
    hash = (hash * prime) & mask;
  }
  return hash;
}

function hash128(bytes: Uint8Array): string {
  const lo = fnv1a64(0xcbf29ce484222325n, bytes);
  const hi = fnv1a64(0x84222325cbf29ce4n ^ BigInt(bytes.length), bytes);
  const out = new Uint8Array(16);
  const view = new DataView(out.buffer);
  view.setBigUint64(0, lo, true);
  view.setBigUint64(8, hi, true);
  return bytesToHex(out);
}

function canonicalShapeBytes(spec: QuerySpec): Uint8Array {
  const bytes: number[] = [];
  for (const byte of utf8Bytes('axqshape-v2')) bytes.push(byte);
  putStr(bytes, spec.table);
  u64(bytes, BigInt(spec.schemaVersion));
  const filters = [...spec.filters].sort((a, b) => {
    const byColumn = compareUtf8(a.column, b.column);
    return byColumn !== 0 ? byColumn : compareBytes(operandCanonical(a), operandCanonical(b));
  });
  u32(bytes, filters.length);
  for (const filter of filters) {
    putStr(bytes, filter.column);
    if ('literal' in filter) {
      bytes.push(0);
      putValue(bytes, filter.literal);
    } else {
      bytes.push(1);
      putStr(bytes, filter.param);
    }
  }
  const includes = spec.includes ?? [];
  u32(bytes, includes.length);
  for (const include of includes) {
    putStr(bytes, include.table);
    putStr(bytes, include.localColumn);
    putStr(bytes, include.remoteColumn);
  }
  const aggregate = spec.aggregate ?? null;
  if (!aggregate) {
    bytes.push(0);
  } else if (aggregate.kind === 'count') {
    bytes.push(1);
  } else {
    const tag =
      aggregate.kind === 'sum' ? 2 : aggregate.kind === 'min' ? 3 : aggregate.kind === 'max' ? 4 : 5;
    bytes.push(tag);
    putStr(bytes, aggregate.column);
  }
  return Uint8Array.from(bytes);
}

function canonicalBindingBytes(spec: QuerySpec): Uint8Array {
  const bytes: number[] = [];
  for (const byte of utf8Bytes('axqbind-v1')) bytes.push(byte);
  const names = Object.keys(spec.binding).sort(compareUtf8);
  u32(bytes, names.length);
  for (const name of names) {
    putStr(bytes, name);
    putValue(bytes, spec.binding[name]);
  }
  return Uint8Array.from(bytes);
}

export function shapeId(spec: QuerySpec): string {
  return hash128(canonicalShapeBytes(spec));
}

export function bindingId(spec: QuerySpec): string {
  return hash128(canonicalBindingBytes(spec));
}

export function queryKey(spec: QuerySpec): QueryKey {
  return { shapeId: shapeId(spec), bindingId: bindingId(spec) };
}

export function queryMatches(
  spec: QuerySpec,
  key: RowKey,
  cells: Record<string, ScalarValue>,
  deleted: boolean,
): boolean {
  if (deleted || key.table !== spec.table) return false;
  for (const filter of spec.filters) {
    if (!(filter.column in cells)) return false;
    const expected = 'literal' in filter ? filter.literal : spec.binding[filter.param];
    if (expected === undefined || !valuesEqual(cells[filter.column], expected)) {
      return false;
    }
  }
  return true;
}

export function sameFilter(a: QueryFilter, b: QueryFilter): boolean {
  if (a.column !== b.column) return false;
  if ('literal' in a && 'literal' in b) return valuesEqual(a.literal, b.literal);
  if ('param' in a && 'param' in b) return a.param === b.param;
  return false;
}

export function sameQuerySpec(a: QuerySpec, b: QuerySpec): boolean {
  if (a.table !== b.table || a.schemaVersion !== b.schemaVersion) return false;
  if (a.filters.length !== b.filters.length) return false;
  for (let i = 0; i < a.filters.length; i++) {
    if (!sameFilter(a.filters[i], b.filters[i])) return false;
  }
  const includesA = a.includes ?? [];
  const includesB = b.includes ?? [];
  if (includesA.length !== includesB.length) return false;
  for (let i = 0; i < includesA.length; i++) {
    if (
      includesA[i].table !== includesB[i].table ||
      includesA[i].localColumn !== includesB[i].localColumn ||
      includesA[i].remoteColumn !== includesB[i].remoteColumn
    ) {
      return false;
    }
  }
  const aggA = a.aggregate ?? null;
  const aggB = b.aggregate ?? null;
  if ((aggA === null) !== (aggB === null)) return false;
  if (aggA && aggB) {
    if (aggA.kind !== aggB.kind) return false;
    if (aggA.kind !== 'count' && aggB.kind !== 'count' && aggA.column !== aggB.column) {
      return false;
    }
  }
  const namesA = Object.keys(a.binding).sort(compareUtf8);
  const namesB = Object.keys(b.binding).sort(compareUtf8);
  if (namesA.length !== namesB.length) return false;
  for (let i = 0; i < namesA.length; i++) {
    if (namesA[i] !== namesB[i]) return false;
    if (!valuesEqual(a.binding[namesA[i]], b.binding[namesA[i]])) return false;
  }
  return true;
}
