import http from 'node:http';
import { Pool } from 'pg';
import { mustGetQuery, mustGetMutator } from '@rocicorp/zero';
import { handleQueryRequest, handleMutateRequest } from '@rocicorp/zero/server';
import { zeroNodePg } from '@rocicorp/zero/server/adapters/pg';
import { schema, queries, mutators } from './shared.mjs';

const upstream = process.env.ZERO_UPSTREAM_DB || 'postgres://postgres@127.0.0.1:55433/zero';
const pool = new Pool({ connectionString: upstream });
const dbProvider = zeroNodePg(schema, pool);
const port = Number(process.env.API_PORT || 4100);

async function readBody(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  return Buffer.concat(chunks);
}

const server = http.createServer(async (req, res) => {
  try {
    const body = await readBody(req);
    const url = `http://127.0.0.1:${port}${req.url}`;
    const pathname = new URL(req.url, 'http://127.0.0.1').pathname;
    const request = new Request(url, {
      method: req.method,
      headers: req.headers,
      body: req.method === 'GET' || req.method === 'HEAD' ? undefined : body,
    });
    if (pathname === '/api/query') {
      const result = await handleQueryRequest({
        handler: (name, args) => {
          const query = mustGetQuery(queries, name);
          return query.fn({ args });
        },
        schema,
        request,
        userID: null,
      });
      const out = JSON.stringify(result);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(out);
      return;
    }
    if (pathname === '/api/mutate') {
      const result = await handleMutateRequest({
        dbProvider,
        handler: transact => transact((tx, name, args) => {
          const mutator = mustGetMutator(mutators, name);
          return mutator.fn({ args, tx });
        }),
        request,
        userID: null,
      });
      const out = JSON.stringify(result);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(out);
      return;
    }
    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('not found');
  } catch (err) {
    console.error('app error', err);
    res.writeHead(500, { 'content-type': 'text/plain' });
    res.end(String(err?.stack || err));
  }
});

server.listen(port, '127.0.0.1', () => {
  console.log(`zero app listening on ${port}`);
});
