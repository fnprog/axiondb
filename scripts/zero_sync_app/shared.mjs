import {
  createSchema, createBuilder, table, string, number,
  defineQuery, defineQueries, defineMutator, defineMutators,
} from '@rocicorp/zero';
import { z } from 'zod';

export const events = table('events')
  .columns({
    id: number(),
    grp: number(),
    val: number(),
    name: string(),
  })
  .primaryKey('id');

export const schema = createSchema({
  tables: [events],
  relationships: [],
});

export const zql = createBuilder(schema);

export const queries = defineQueries({
  eventsByGrp: defineQuery(
    z.object({ grp: z.number() }),
    ({ args }) => zql.events.where('grp', args.grp).orderBy('id', 'asc'),
  ),
  eventsAll: defineQuery(
    z.object({}),
    () => zql.events.orderBy('id', 'asc'),
  ),
});

export const mutators = defineMutators({
  setVal: defineMutator(
    z.object({ id: z.number(), val: z.number() }),
    async ({ args, tx }) => {
      await tx.mutate.events.update({ id: args.id, val: args.val });
    },
  ),
  insertEvent: defineMutator(
    z.object({ id: z.number(), grp: z.number(), val: z.number(), name: z.string() }),
    async ({ args, tx }) => {
      await tx.mutate.events.insert(args);
    },
  ),
});
