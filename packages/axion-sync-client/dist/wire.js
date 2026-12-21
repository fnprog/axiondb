// Version 5 canonical sync wire codec matching crates/axion-sync/src/wire.rs.
import { eqLiteral, eqParam, } from './query.js';
import { compareUtf8, hexToBytes, bytesToHex, } from './types.js';
export const SYNC_WIRE_MAGIC = 0x41585359; // "AXSY"
export const SYNC_WIRE_VERSION = 5;
const TAG_COMMIT = 1;
const TAG_FATE = 2;
const TAG_READ = 3;
const TAG_ROWS = 4;
const TAG_SETTLED = 5;
const TAG_SET_DESIRED = 6;
const TAG_SUBSCRIBE = 7;
const TAG_QUERY_ROWS = 8;
const TAG_ACCESS_LOST = 9;
class Writer {
    bytes = [];
    u8(v) {
        this.bytes.push(v & 0xff);
    }
    u16(v) {
        this.bytes.push(v & 0xff, (v >>> 8) & 0xff);
    }
    u32(v) {
        const view = new DataView(new ArrayBuffer(4));
        view.setUint32(0, v >>> 0, true);
        for (let i = 0; i < 4; i++)
            this.bytes.push(view.getUint8(i));
    }
    u64(v) {
        const view = new DataView(new ArrayBuffer(8));
        view.setBigUint64(0, BigInt.asUintN(64, v), true);
        for (let i = 0; i < 8; i++)
            this.bytes.push(view.getUint8(i));
    }
    i64(v) {
        this.u64(BigInt.asUintN(64, BigInt(v)));
    }
    raw(bytes) {
        for (const byte of bytes)
            this.bytes.push(byte);
    }
    str(value) {
        const encoded = new TextEncoder().encode(value);
        this.u32(encoded.length);
        this.raw(encoded);
    }
    value(value) {
        if (value === null) {
            this.u8(0);
        }
        else if (typeof value === 'boolean') {
            this.u8(1);
            this.u8(value ? 1 : 0);
        }
        else if (typeof value === 'number') {
            if (Number.isInteger(value)) {
                this.u8(2);
                this.i64(BigInt(value));
            }
            else {
                this.u8(3);
                const view = new DataView(new ArrayBuffer(8));
                view.setFloat64(0, value, true);
                this.raw(new Uint8Array(view.buffer));
            }
        }
        else if (typeof value === 'string') {
            this.u8(4);
            this.str(value);
        }
        else {
            this.u8(5);
            this.u32(value.length);
            this.raw(value);
        }
    }
    cells(cells) {
        const names = Object.keys(cells).sort(compareUtf8);
        this.u32(names.length);
        for (const name of names) {
            this.str(name);
            this.value(cells[name]);
        }
    }
    rowKey(key) {
        this.str(key.table);
        this.u32(key.key.length);
        this.raw(key.key);
    }
    txId(tx) {
        this.u64(tx.time);
        this.raw(tx.node);
    }
    querySpec(spec) {
        this.str(spec.table);
        this.u64(BigInt(spec.schemaVersion));
        this.u32(spec.filters.length);
        for (const filter of spec.filters) {
            this.str(filter.column);
            if ('literal' in filter) {
                this.u8(0);
                this.value(filter.literal);
            }
            else {
                this.u8(1);
                this.str(filter.param);
            }
        }
        const includes = spec.includes ?? [];
        this.u32(includes.length);
        for (const include of includes) {
            this.str(include.table);
            this.str(include.localColumn);
            this.str(include.remoteColumn);
        }
        const aggregate = spec.aggregate ?? null;
        if (!aggregate) {
            this.u8(0);
        }
        else if (aggregate.kind === 'count') {
            this.u8(1);
        }
        else {
            const tag = aggregate.kind === 'sum' ? 2 : aggregate.kind === 'min' ? 3 : aggregate.kind === 'max' ? 4 : 5;
            this.u8(tag);
            this.str(aggregate.column);
        }
        const names = Object.keys(spec.binding).sort(compareUtf8);
        this.u32(names.length);
        for (const name of names) {
            this.str(name);
            this.value(spec.binding[name]);
        }
    }
    queryKey(key) {
        this.raw(hexToBytes(key.shapeId));
        this.raw(hexToBytes(key.bindingId));
    }
    rowPatch(patch) {
        this.rowKey(patch.key);
        if (patch.deleted === undefined || patch.deleted === null) {
            this.u8(0);
        }
        else {
            this.u8(1);
            this.u8(patch.deleted ? 1 : 0);
        }
        if (patch.baseSeq === undefined || patch.baseSeq === null) {
            this.u8(0);
        }
        else {
            this.u8(1);
            this.u64(BigInt(patch.baseSeq));
        }
        this.cells(patch.cells ?? {});
        const counterNames = Object.keys(patch.counterDeltas ?? {}).sort(compareUtf8);
        this.u32(counterNames.length);
        for (const name of counterNames) {
            this.str(name);
            this.i64((patch.counterDeltas ?? {})[name]);
        }
    }
    rowImage(image) {
        this.rowKey(image.key);
        this.u64(BigInt(image.seq));
        this.txId(image.txId);
        this.u64(BigInt(image.schemaVersion));
        this.u8(image.deleted ? 1 : 0);
        this.cells(image.cells);
    }
    fate(fate) {
        if (fate.type === 'pending') {
            this.u8(0);
        }
        else if (fate.type === 'accepted') {
            this.u8(1);
            this.u64(BigInt(fate.seq));
        }
        else {
            this.u8(2);
            const reason = fate.reason;
            switch (reason.type) {
                case 'conflictingCommit':
                    this.u8(0);
                    break;
                case 'malformed':
                    this.u8(1);
                    this.str(reason.message);
                    break;
                case 'unknownSchema':
                    this.u8(2);
                    this.u64(BigInt(reason.schema));
                    break;
                case 'policyDenied':
                    this.u8(3);
                    break;
                case 'serializationConflict':
                    this.u8(4);
                    break;
            }
        }
    }
}
class Reader {
    bytes;
    view;
    pos = 0;
    constructor(bytes) {
        this.bytes = bytes;
        this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    }
    take(len) {
        const end = this.pos + len;
        if (end > this.bytes.length)
            throw new Error('truncated sync wire message');
        const out = this.bytes.slice(this.pos, end);
        this.pos = end;
        return out;
    }
    u8() {
        const v = this.view.getUint8(this.pos);
        this.pos += 1;
        return v;
    }
    u16() {
        const v = this.view.getUint16(this.pos, true);
        this.pos += 2;
        return v;
    }
    u32() {
        const v = this.view.getUint32(this.pos, true);
        this.pos += 4;
        return v;
    }
    u64() {
        const v = this.view.getBigUint64(this.pos, true);
        this.pos += 8;
        return v;
    }
    safeU64(label) {
        const v = this.u64();
        if (v > BigInt(Number.MAX_SAFE_INTEGER)) {
            throw new Error(`sync wire ${label} exceeds safe integer range`);
        }
        return Number(v);
    }
    i64() {
        const v = this.view.getBigInt64(this.pos, true);
        this.pos += 8;
        if (v < BigInt(Number.MIN_SAFE_INTEGER) || v > BigInt(Number.MAX_SAFE_INTEGER)) {
            throw new Error('sync wire counter delta exceeds safe integer range');
        }
        return Number(v);
    }
    raw(len) {
        return this.take(len);
    }
    str() {
        const len = this.u32();
        return new TextDecoder().decode(this.take(len));
    }
    value() {
        const tag = this.u8();
        switch (tag) {
            case 0:
                return null;
            case 1: {
                const b = this.u8();
                if (b > 1)
                    throw new Error(`invalid bool payload ${b}`);
                return b === 1;
            }
            case 2:
                return this.i64();
            case 3: {
                const value = this.view.getFloat64(this.pos, true);
                this.pos += 8;
                return value;
            }
            case 4:
                return this.str();
            case 5: {
                const len = this.u32();
                return this.take(len);
            }
            default:
                throw new Error(`unknown sync value tag ${tag}`);
        }
    }
    cells() {
        const count = this.u32();
        const cells = {};
        for (let i = 0; i < count; i++) {
            const name = this.str();
            if (name in cells)
                throw new Error('duplicate cell name in sync row');
            cells[name] = this.value();
        }
        return cells;
    }
    rowKey() {
        const table = this.str();
        const len = this.u32();
        return { table, key: this.take(len) };
    }
    txId() {
        const time = this.u64();
        const node = this.take(16);
        return { time, node };
    }
    queryKey() {
        const raw = this.take(32);
        return {
            shapeId: bytesToHex(raw.slice(0, 16)),
            bindingId: bytesToHex(raw.slice(16)),
        };
    }
    querySpec() {
        const table = this.str();
        const schemaVersion = this.safeU64('schema version');
        const filterCount = this.u32();
        const filters = [];
        for (let i = 0; i < filterCount; i++) {
            const column = this.str();
            const tag = this.u8();
            if (tag === 0) {
                filters.push(eqLiteral(column, this.value()));
            }
            else if (tag === 1) {
                filters.push(eqParam(column, this.str()));
            }
            else {
                throw new Error(`invalid query operand tag ${tag}`);
            }
        }
        const includeCount = this.u32();
        const includes = [];
        for (let i = 0; i < includeCount; i++) {
            includes.push({
                table: this.str(),
                localColumn: this.str(),
                remoteColumn: this.str(),
            });
        }
        const aggregateTag = this.u8();
        let aggregate = null;
        if (aggregateTag === 1) {
            aggregate = { kind: 'count' };
        }
        else if (aggregateTag >= 2 && aggregateTag <= 5) {
            const kind = aggregateTag === 2 ? 'sum' : aggregateTag === 3 ? 'min' : aggregateTag === 4 ? 'max' : 'avg';
            aggregate = { kind, column: this.str() };
        }
        else if (aggregateTag !== 0) {
            throw new Error(`invalid query aggregate tag ${aggregateTag}`);
        }
        const bindingCount = this.u32();
        const binding = {};
        for (let i = 0; i < bindingCount; i++) {
            const name = this.str();
            if (name in binding)
                throw new Error('duplicate binding parameter in query');
            binding[name] = this.value();
        }
        return { table, schemaVersion, filters, includes, aggregate, binding };
    }
    rowPatch() {
        const key = this.rowKey();
        const deletedTag = this.u8();
        let deleted = null;
        if (deletedTag === 1) {
            const b = this.u8();
            if (b > 1)
                throw new Error(`invalid deleted flag ${b}`);
            deleted = b === 1;
        }
        else if (deletedTag !== 0) {
            throw new Error(`invalid deleted option tag ${deletedTag}`);
        }
        const baseTag = this.u8();
        let baseSeq = null;
        if (baseTag === 1) {
            baseSeq = this.safeU64('base seq');
        }
        else if (baseTag !== 0) {
            throw new Error(`invalid base_seq option tag ${baseTag}`);
        }
        const cells = this.cells();
        const counterCount = this.u32();
        const counterDeltas = {};
        for (let i = 0; i < counterCount; i++) {
            const column = this.str();
            if (column in counterDeltas)
                throw new Error('duplicate counter column');
            counterDeltas[column] = this.i64();
        }
        return { key, cells, counterDeltas, deleted, baseSeq };
    }
    rowImage() {
        const key = this.rowKey();
        const seq = this.safeU64('row seq');
        const txId = this.txId();
        const schemaVersion = this.safeU64('schema version');
        const deletedByte = this.u8();
        if (deletedByte > 1)
            throw new Error(`invalid row deleted flag ${deletedByte}`);
        return {
            key,
            seq,
            txId,
            schemaVersion,
            deleted: deletedByte === 1,
            cells: this.cells(),
        };
    }
    commit() {
        const txId = this.txId();
        const schemaVersion = this.safeU64('schema version');
        const count = this.u32();
        const patches = [];
        for (let i = 0; i < count; i++)
            patches.push(this.rowPatch());
        const proofCount = this.u32();
        for (let i = 0; i < proofCount; i++) {
            const tag = this.u8();
            if (tag === 0) {
                this.rowKey();
                const observed = this.u8();
                if (observed === 1)
                    this.u64();
                else if (observed !== 0)
                    throw new Error('invalid proof seq option');
            }
            else if (tag === 1) {
                this.str();
                this.cells();
                this.u64();
            }
            else {
                throw new Error('unknown read proof tag');
            }
        }
        return { txId, schemaVersion, patches };
    }
    fate() {
        const tag = this.u8();
        if (tag === 0)
            return { type: 'pending' };
        if (tag === 1)
            return { type: 'accepted', seq: this.safeU64('fate seq') };
        if (tag !== 2)
            throw new Error(`unknown fate tag ${tag}`);
        const reasonTag = this.u8();
        switch (reasonTag) {
            case 0:
                return { type: 'rejected', reason: { type: 'conflictingCommit' } };
            case 1:
                return {
                    type: 'rejected',
                    reason: { type: 'malformed', message: this.str() },
                };
            case 2:
                return {
                    type: 'rejected',
                    reason: { type: 'unknownSchema', schema: this.safeU64('schema version') },
                };
            case 3:
                return { type: 'rejected', reason: { type: 'policyDenied' } };
            case 4:
                return { type: 'rejected', reason: { type: 'serializationConflict' } };
            default:
                throw new Error(`unknown rejection reason tag ${reasonTag}`);
        }
    }
}
function encodeMessageBody(msg) {
    const w = new Writer();
    switch (msg.type) {
        case 'commit': {
            const c = msg.commit;
            w.txId(c.txId);
            w.u64(BigInt(c.schemaVersion));
            w.u32(c.patches.length);
            for (const patch of c.patches)
                w.rowPatch(patch);
            w.u32(0); // read_proofs count
            return { tag: TAG_COMMIT, body: w };
        }
        case 'fate':
            w.txId(msg.txId);
            w.fate(msg.fate);
            return { tag: TAG_FATE, body: w };
        case 'read':
            if (msg.since === null) {
                w.u8(0);
            }
            else {
                w.u8(1);
                w.u64(BigInt(msg.since));
            }
            return { tag: TAG_READ, body: w };
        case 'rows':
            if (msg.through === null) {
                w.u8(0);
            }
            else {
                w.u8(1);
                w.u64(BigInt(msg.through));
            }
            w.u32(msg.rows.length);
            for (const row of msg.rows)
                w.rowImage(row);
            return { tag: TAG_ROWS, body: w };
        case 'settled':
            w.u64(BigInt(msg.through));
            return { tag: TAG_SETTLED, body: w };
        case 'setDesired':
            w.raw(msg.groupId);
            w.u32(msg.queries.length);
            for (const query of msg.queries)
                w.querySpec(query);
            return { tag: TAG_SET_DESIRED, body: w };
        case 'subscribe':
            w.raw(msg.groupId);
            w.querySpec(msg.query);
            if (msg.since === null) {
                w.u8(0);
            }
            else {
                w.u8(1);
                w.u64(BigInt(msg.since));
            }
            return { tag: TAG_SUBSCRIBE, body: w };
        case 'queryRows':
            w.raw(msg.groupId);
            w.queryKey(msg.query);
            w.u64(BigInt(msg.through));
            w.u8(msg.reset ? 1 : 0);
            w.u32(msg.rows.length);
            for (const row of msg.rows)
                w.rowImage(row);
            return { tag: TAG_QUERY_ROWS, body: w };
        case 'accessLost':
            w.raw(msg.groupId);
            w.queryKey(msg.query);
            w.u64(BigInt(msg.through));
            w.u32(msg.rows.length);
            for (const row of msg.rows)
                w.rowKey(row);
            return { tag: TAG_ACCESS_LOST, body: w };
    }
}
export function encodeMessage(msg) {
    const { tag, body } = encodeMessageBody(msg);
    const out = new Writer();
    out.u32(SYNC_WIRE_MAGIC);
    out.u16(SYNC_WIRE_VERSION);
    out.u8(tag);
    out.raw(Uint8Array.from(body.bytes));
    return Uint8Array.from(out.bytes);
}
export function decodeMessage(bytes) {
    const r = new Reader(bytes);
    if (r.u32() !== SYNC_WIRE_MAGIC)
        throw new Error('invalid sync wire magic');
    const version = r.u16();
    if (version !== SYNC_WIRE_VERSION) {
        throw new Error(`unsupported sync wire version ${version}`);
    }
    const tag = r.u8();
    let msg;
    switch (tag) {
        case TAG_COMMIT:
            msg = { type: 'commit', commit: r.commit() };
            break;
        case TAG_FATE:
            msg = { type: 'fate', txId: r.txId(), fate: r.fate() };
            break;
        case TAG_READ: {
            const flag = r.u8();
            if (flag !== 0 && flag !== 1)
                throw new Error('invalid Read since option');
            msg = { type: 'read', since: flag === 1 ? r.safeU64('since') : null };
            break;
        }
        case TAG_ROWS: {
            const flag = r.u8();
            if (flag !== 0 && flag !== 1)
                throw new Error('invalid Rows through option');
            const through = flag === 1 ? r.safeU64('through') : null;
            const count = r.u32();
            const rows = [];
            for (let i = 0; i < count; i++)
                rows.push(r.rowImage());
            msg = { type: 'rows', rows, through };
            break;
        }
        case TAG_SETTLED:
            msg = { type: 'settled', through: r.safeU64('settled') };
            break;
        case TAG_SET_DESIRED: {
            const groupId = r.raw(16);
            const count = r.u32();
            const queries = [];
            for (let i = 0; i < count; i++)
                queries.push(r.querySpec());
            msg = { type: 'setDesired', groupId, queries };
            break;
        }
        case TAG_SUBSCRIBE: {
            const groupId = r.raw(16);
            const query = r.querySpec();
            const flag = r.u8();
            if (flag !== 0 && flag !== 1)
                throw new Error('invalid Subscribe since option');
            msg = { type: 'subscribe', groupId, query, since: flag === 1 ? r.safeU64('since') : null };
            break;
        }
        case TAG_QUERY_ROWS: {
            const groupId = r.raw(16);
            const query = r.queryKey();
            const through = r.safeU64('through');
            const resetByte = r.u8();
            if (resetByte > 1)
                throw new Error('invalid QueryRows reset flag');
            const count = r.u32();
            const rows = [];
            for (let i = 0; i < count; i++)
                rows.push(r.rowImage());
            msg = { type: 'queryRows', groupId, query, rows, through, reset: resetByte === 1 };
            break;
        }
        case TAG_ACCESS_LOST: {
            const groupId = r.raw(16);
            const query = r.queryKey();
            const through = r.safeU64('through');
            const count = r.u32();
            const rows = [];
            for (let i = 0; i < count; i++)
                rows.push(r.rowKey());
            msg = { type: 'accessLost', groupId, query, rows, through };
            break;
        }
        default:
            throw new Error(`unknown sync message tag ${tag}`);
    }
    if (r.pos !== bytes.length)
        throw new Error('trailing bytes in sync wire message');
    return msg;
}
export function encodeBatch(frames) {
    let len = 0;
    for (const frame of frames)
        len += 4 + frame.length;
    const out = new Uint8Array(len);
    const view = new DataView(out.buffer);
    let pos = 0;
    for (const frame of frames) {
        view.setUint32(pos, frame.length, true);
        pos += 4;
        out.set(frame, pos);
        pos += frame.length;
    }
    return out;
}
export function decodeBatch(body) {
    const frames = [];
    const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
    let pos = 0;
    while (pos < body.length) {
        if (pos + 4 > body.length)
            throw new Error('truncated frame length');
        const len = view.getUint32(pos, true);
        pos += 4;
        if (pos + len > body.length)
            throw new Error('truncated frame body');
        frames.push(body.slice(pos, pos + len));
        pos += len;
    }
    return frames;
}
//# sourceMappingURL=wire.js.map