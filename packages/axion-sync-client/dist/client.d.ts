import { QuerySpec } from './query.js';
import { Fate, LocalRow, QueryKey, RowImage, RowKey, RowPatch, TxId } from './types.js';
export interface StorageLike {
    getItem(key: string): string | null;
    setItem(key: string, value: string): void;
    removeItem(key: string): void;
}
export declare class MemoryStorage implements StorageLike {
    #private;
    getItem(key: string): string | null;
    setItem(key: string, value: string): void;
    removeItem(key: string): void;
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
    type: 'commit-local' | 'fate' | 'rows' | 'settled' | 'query-rows' | 'access-lost' | 'synced' | 'sync-error';
    message: string;
    txId?: string;
    fate?: Fate;
    count?: number;
    through?: number;
    reset?: boolean;
}
export declare class AxionSyncClient {
    #private;
    constructor(options?: AxionSyncClientOptions);
    get nodeId(): Uint8Array;
    get nodeIdHex(): string;
    get confirmedSeq(): number;
    get settledSeq(): number;
    get pendingCount(): number;
    get isSyncing(): boolean;
    get lastError(): string | undefined;
    get lastRejection(): string | undefined;
    onChange(listener: () => void): () => void;
    onEvent(listener: (event: AxionSyncEvent) => void): () => void;
    desiredQueries(): QuerySpec[];
    gotQueries(): QueryKey[];
    queryCursor(key: QueryKey): number | undefined;
    queryMembers(key: QueryKey): RowKey[];
    confirmedRows(): RowImage[];
    subscribe(spec: QuerySpec): QueryKey;
    unsubscribe(key: QueryKey): void;
    queryRows(spec: QuerySpec): LocalRow[];
    commitLocal(patches: RowPatch[]): TxId;
    sync(): Promise<void>;
}
export declare function createAxionSyncClient(options?: AxionSyncClientOptions): AxionSyncClient;
