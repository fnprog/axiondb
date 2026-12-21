import { SyncMessage } from './types.js';
export declare const SYNC_WIRE_MAGIC = 1096307545;
export declare const SYNC_WIRE_VERSION = 5;
export declare function encodeMessage(msg: SyncMessage): Uint8Array;
export declare function decodeMessage(bytes: Uint8Array): SyncMessage;
export declare function encodeBatch(frames: Uint8Array[]): Uint8Array;
export declare function decodeBatch(body: Uint8Array): Uint8Array[];
