import { QueryKey, RowKey, ScalarValue } from './types.js';
export type QueryFilter = {
    column: string;
    literal: ScalarValue;
} | {
    column: string;
    param: string;
};
export interface QueryInclude {
    table: string;
    localColumn: string;
    remoteColumn: string;
}
export type AggregateSpec = {
    kind: 'count';
} | {
    kind: 'sum' | 'min' | 'max' | 'avg';
    column: string;
};
export interface QuerySpec {
    table: string;
    schemaVersion: number;
    filters: QueryFilter[];
    includes?: QueryInclude[];
    aggregate?: AggregateSpec | null;
    binding: Record<string, ScalarValue>;
}
export declare function includeRows(table: string, localColumn: string, remoteColumn: string): QueryInclude;
export declare function aggregateCount(): AggregateSpec;
export declare function aggregateColumn(kind: 'sum' | 'min' | 'max' | 'avg', column: string): AggregateSpec;
export declare function eqParam(column: string, param: string): QueryFilter;
export declare function eqLiteral(column: string, value: ScalarValue): QueryFilter;
export declare function makeQuerySpec(table: string, schemaVersion: number, filters?: QueryFilter[], binding?: Record<string, ScalarValue>, extras?: {
    includes?: QueryInclude[];
    aggregate?: AggregateSpec | null;
}): QuerySpec;
export declare function validateQuerySpec(spec: QuerySpec): void;
export declare function shapeId(spec: QuerySpec): string;
export declare function bindingId(spec: QuerySpec): string;
export declare function queryKey(spec: QuerySpec): QueryKey;
export declare function queryMatches(spec: QuerySpec, key: RowKey, cells: Record<string, ScalarValue>, deleted: boolean): boolean;
export declare function sameFilter(a: QueryFilter, b: QueryFilter): boolean;
export declare function sameQuerySpec(a: QuerySpec, b: QuerySpec): boolean;
