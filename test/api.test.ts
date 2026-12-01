import assert from 'node:assert/strict';
import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { after, before, test } from 'node:test';
import { createApi } from '../src/api/server.js';
import { silentLogger } from '../src/logger.js';
import { Queue } from '../src/queue.js';
import { useDatabase } from './helpers.js';

const db = useDatabase();
let server: Server;
let secured: Server;
let base: string;
let securedBase: string;

const listen = (s: Server) => new Promise<string>((r) => s.listen(0, () => r(`http://127.0.0.1:${(s.address() as AddressInfo).port}`)));

before(async () => {
  server = createApi({ pool: db.pool(), logger: silentLogger });
  secured = createApi({ pool: db.pool(), logger: silentLogger, apiKey: 's3cret' });
  base = await listen(server);
  securedBase = await listen(secured);
});
after(() => { server.close(); secured.close(); });

async function call(method: string, path: string, body?: unknown, headers: Record<string, string> = {}, root = base) {
  const res = await fetch(root + path, {
    method,
    headers: { 'content-type': 'application/json', ...headers },
    body: body === undefined ? undefined : typeof body === 'string' ? body : JSON.stringify(body),
  });
  const text = await res.text();
  let json: any = null;
  try { json = text ? JSON.parse(text) : null; } catch { json = text; }
  return { status: res.status, body: json, headers: res.headers };
}

test('POST /jobs creates a job; repeating with the same idempotency key replays it', async () => {
  const req = { name: 'send-email', payload: { to: 'x@y.z' }, queue: 'emails', idempotencyKey: 'welcome-42' };
  const first = await call('POST', '/jobs', req);
  assert.equal(first.status, 201);
  assert.equal(first.body.status, 'queued');
  const second = await call('POST', '/jobs', req);
  assert.equal(second.status, 200);
  assert.equal(second.headers.get('idempotent-replayed'), 'true');
  assert.equal(second.body.id, first.body.id);
});

test('POST /jobs validates input', async () => {
  assert.equal((await call('POST', '/jobs', { name: 'x', surprise: 1 })).body.error.code, 'validation_error');
  assert.equal((await call('POST', '/jobs', { payload: {} })).status, 400);
  assert.equal((await call('POST', '/jobs', { name: 'x', runAt: 'tomorrow-ish' })).status, 400);
  assert.equal((await call('POST', '/jobs', '{not json')).body.error.code, 'invalid_json');
});

test('scheduling with runAt', async () => {
  const runAt = new Date(Date.now() + 3_600_000).toISOString();
  const res = await call('POST', '/jobs', { name: 'later', runAt });
  assert.equal(res.body.runAt, runAt);
  const stats = (await call('GET', '/queues')).body.queues[0];
  assert.equal(stats.scheduled, 1);
  assert.equal(stats.ready, 0);
});

test('GET /jobs/:id, 404 and 400', async () => {
  const { body } = await call('POST', '/jobs', { name: 'a' });
  assert.equal((await call('GET', `/jobs/${body.id}`)).body.name, 'a');
  assert.equal((await call('GET', '/jobs/999999')).status, 404);
  assert.equal((await call('GET', '/jobs/abc')).status, 400);
  assert.equal((await call('GET', '/nope')).status, 404);
  assert.equal((await call('DELETE', '/jobs')).status, 405);
});

test('cancel and retry return 409 for jobs in the wrong state', async () => {
  const { body } = await call('POST', '/jobs', { name: 'a' });
  assert.equal((await call('POST', `/jobs/${body.id}/retry`)).status, 409);
  assert.equal((await call('POST', `/jobs/${body.id}/cancel`)).body.status, 'cancelled');
  assert.equal((await call('POST', `/jobs/${body.id}/cancel`)).status, 409);
  assert.equal((await call('POST', `/jobs/${body.id}/retry`)).body.status, 'queued');
});

test('dead-letter retry endpoint', async () => {
  const queue = new Queue(db.pool());
  await queue.enqueue('a', {}, { queue: 'emails', maxAttempts: 1 });
  const [j] = await queue.claim(['emails'], 'w', 1, 30_000);
  await queue.fail(j!, 'x', { retryable: true, retryDelayMs: 0 });
  assert.deepEqual((await call('POST', '/queues/emails/dead/retry')).body, { requeued: 1 });
});

test('batch enqueue and cursor pagination', async () => {
  const res = await call('POST', '/jobs/batch', { jobs: Array.from({ length: 5 }, (_, i) => ({ name: 'n', payload: { i } })) });
  assert.equal(res.status, 201);
  assert.equal(res.body.ids.length, 5);
  const p1 = await call('GET', '/jobs?limit=2');
  const p2 = await call('GET', `/jobs?limit=2&before=${p1.body.nextCursor}`);
  assert.deepEqual(p1.body.jobs.map((j: any) => j.id), ['5', '4']);
  assert.deepEqual(p2.body.jobs.map((j: any) => j.id), ['3', '2']);
  assert.equal((await call('GET', '/jobs?status=bogus')).status, 400);
});

test('schedules CRUD', async () => {
  const put = await call('PUT', '/schedules/daily-digest', { expression: '0 8 * * *', jobName: 'digest', queue: 'emails' });
  assert.equal(put.status, 200);
  assert.equal(put.body.name, 'daily-digest');
  assert.equal((await call('GET', '/schedules')).body.schedules.length, 1);
  assert.equal((await call('PUT', '/schedules/bad', { expression: '99 * * * *', jobName: 'x' })).status, 400);
  assert.equal((await call('DELETE', '/schedules/daily-digest')).status, 204);
  assert.equal((await call('DELETE', '/schedules/daily-digest')).status, 404);
});

test('metrics expose queue depth and request counters', async () => {
  await call('POST', '/jobs', { name: 'a', queue: 'metrics-q' });
  const res = await fetch(base + '/metrics');
  const text = await res.text();
  assert.match(res.headers.get('content-type')!, /text\/plain/);
  assert.match(text, /hopper_queue_jobs\{queue="metrics-q",state="ready"\} 1/);
  assert.match(text, /hopper_jobs_enqueued_total\{queue="metrics-q"\} 1/);
  assert.match(text, /hopper_http_requests_total\{method="POST",route="\/jobs",status="201"\}/);
});

test('API key auth protects everything except health and metrics', async () => {
  assert.equal((await call('GET', '/queues', undefined, {}, securedBase)).status, 401);
  assert.equal((await call('GET', '/queues', undefined, { authorization: 'Bearer wrong' }, securedBase)).status, 401);
  assert.equal((await call('GET', '/queues', undefined, { authorization: 'Bearer s3cret' }, securedBase)).status, 200);
  assert.equal((await call('GET', '/healthz', undefined, {}, securedBase)).status, 200);
});
