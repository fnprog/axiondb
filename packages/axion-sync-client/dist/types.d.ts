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
export type Fate = {
    type: 'pending';
} | {
    type: 'accepted';
    seq: number;
} | {
    type: 'rejected';
    reason: {
        type: 'conflictingCommit';
    } | {
        type: 'malformed';
        message: string;
    } | {
        type: 'unknownSchema';
        schema: number;
    } | {
        type: 'policyDenied';
    } | {
        type: 'serializationConflict';
    };
};
export interface QueryKey {
    shapeId: string;
    bindingId: string;
}
export type SyncMessage = {
    type: 'commit';
    commit: Commit;
} | {
    type: 'fate';
    txId: TxId;
    fate: Fate;
} | {
    type: 'read';
    since: number | null;
} | {
    type: 'rows';
    rows: RowImage[];
    through: number | null;
} | {
    type: 'settled';
    through: number;
} | {
    type: 'setDesired';
    groupId: Uint8Array;
    queries: import('./query.js').QuerySpec[];
} | {
    type: 'subscribe';
    groupId: Uint8Array;
    query: import('./query.js').QuerySpec;
    since: number | null;
} | {
    type: 'queryRows';
    groupId: Uint8Array;
    query: QueryKey;
    rows: RowImage[];
    through: number;
    reset: boolean;
} | {
    type: 'accessLost';
    groupId: Uint8Array;
    query: QueryKey;
    rows: RowKey[];
    through: number;
};
export declare function utf8Bytes(value: string): Uint8Array;
export declare function utf8String(bytes: Uint8Array): string;
export declare function bytesToHex(bytes: Uint8Array): string;
export declare function hexToBytes(hex: string): Uint8Array;
export declare function bytesEqual(a: Uint8Array, b: Uint8Array): boolean;
export declare function compareBytes(a: Uint8Array, b: Uint8Array): number;
export declare function compareUtf8(a: string, b: string): number;
export declare function compareRowKeys(a: RowKey, b: RowKey): number;
export declare function rowKeyFromString(table: string, id: string): RowKey;
export declare function rowKeyId(rowKey: RowKey): string;
export declare function rowMapKey(rowKey: RowKey): string;
export declare function queryKeyMapKey(key: QueryKey): string;
export declare function queryKeyFromHex(shapeId: string, bindingId: string): QueryKey;
export declare function compareTxIds(a: TxId, b: TxId): number;
export declare function sameTxId(a: TxId, b: TxId): boolean;
export declare function valuesEqual(a: ScalarValue, b: ScalarValue): boolean;
