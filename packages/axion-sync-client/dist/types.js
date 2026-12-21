// Shared value, row, identity, and message types for the Axion sync client.
const encoder = new TextEncoder();
const decoder = new TextDecoder();
export function utf8Bytes(value) {
    return encoder.encode(value);
}
export function utf8String(bytes) {
    return decoder.decode(bytes);
}
export function bytesToHex(bytes) {
    let out = '';
    for (const byte of bytes) {
        out += byte.toString(16).padStart(2, '0');
    }
    return out;
}
export function hexToBytes(hex) {
    if (hex.length % 2 !== 0)
        throw new Error('invalid hex string');
    const out = new Uint8Array(hex.length / 2);
    for (let i = 0; i < out.length; i++) {
        const byte = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
        if (Number.isNaN(byte))
            throw new Error('invalid hex string');
        out[i] = byte;
    }
    return out;
}
export function bytesEqual(a, b) {
    if (a.length !== b.length)
        return false;
    for (let i = 0; i < a.length; i++) {
        if (a[i] !== b[i])
            return false;
    }
    return true;
}
export function compareBytes(a, b) {
    const len = Math.min(a.length, b.length);
    for (let i = 0; i < len; i++) {
        if (a[i] !== b[i])
            return a[i] - b[i];
    }
    return a.length - b.length;
}
export function compareUtf8(a, b) {
    return compareBytes(utf8Bytes(a), utf8Bytes(b));
}
export function compareRowKeys(a, b) {
    return compareUtf8(a.table, b.table) || compareBytes(a.key, b.key);
}
export function rowKeyFromString(table, id) {
    return { table, key: utf8Bytes(id) };
}
export function rowKeyId(rowKey) {
    return utf8String(rowKey.key);
}
export function rowMapKey(rowKey) {
    return `${rowKey.table}\u0000${bytesToHex(rowKey.key)}`;
}
export function queryKeyMapKey(key) {
    return `${key.shapeId}${key.bindingId}`;
}
export function queryKeyFromHex(shapeId, bindingId) {
    return { shapeId, bindingId };
}
export function compareTxIds(a, b) {
    if (a.time < b.time)
        return -1;
    if (a.time > b.time)
        return 1;
    return compareBytes(a.node, b.node);
}
export function sameTxId(a, b) {
    return a.time === b.time && bytesEqual(a.node, b.node);
}
export function valuesEqual(a, b) {
    if (a instanceof Uint8Array && b instanceof Uint8Array) {
        return bytesEqual(a, b);
    }
    return a === b;
}
//# sourceMappingURL=types.js.map