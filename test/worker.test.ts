import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { PermanentError } from '../src/errors.js';
import { silentLogger } from '../src/logger.js';
import { Queue } from '../src/queue.js';
import { Worker, type Handler, type WorkerOptions } from '../src/worker.js';
import { TEST_DB_URL, jobRow, useDatabase, waitFor } from './helpers.js';

const db = useDatabase();
const q = () => new Queue(db.pool());
const workers: Worker[] = [];

function startWorker(handlers: Record<string, Handler>, opts: Partial<WorkerOptions> = {}): Promise<Worker> {
  const w = new Worker({
    pool: db.pool(),
    queues: ['default'],
    handlers,
    concurrency: 5,
    leaseMs: 2_000,
    pollIntervalMs: 50,
    reapIntervalMs: 100,
    schedulerIntervalMs: false,
    retentionMs: false,
    shutdownGraceMs: 1_000,
    backoff: { baseMs: 10, maxMs: 50, jitter: 'none' },
    logger: silentLogger,
    ...opts,
  });
  workers.push(w);
  return w.start().then(() => w);
}

afterEach(async () => {
  await Promise.all(workers.splice(0).map((w) => w.stop()));
});

const statusOf = async (id: string) => (await jobRow(db.pool(), id)).status;
const until = (id: string, status: string, ms = 5_000) => waitFor(async () => (await statusOf(id)) === status, ms, `job ${id} -> ${status}`);

test('runs a job and stores its result', async () => {
  await startWorker({ add: async (p: { a: number; b: number }) => ({ sum: p.a + p.b }) });
  const { job } = await q().enqueue('add', { a: 2, b: 3 });
  await until(job.id, 'succeeded');
  const row = await jobRow(db.pool(), job.id);
  assert.deepEqual(row.result, { sum: 5 });
  assert.equal(row.attempts, 1);
  assert.equal(row.locked_by, null);
});

test('retries transient failures with backoff until success', async () => {
  const calls: number[] = [];
  await startWorker({
    flaky: async (_p, ctx) => {
      calls.push(ctx.attempt);
      if (ctx.attempt < 3) throw new Error(`transient #${ctx.attempt}`);
      return 'ok';
    },
  });
  const { job } = await q().enqueue('flaky', {}, { maxAttempts: 5 });
  await until(job.id, 'succeeded');
  assert.deepEqual(calls, [1, 2, 3]);
});

test('dead-letters after maxAttempts and keeps the last error', async () => {
  await startWorker({ broken: async () => { throw new Error('downstream is down'); } });
  const { job } = await q().enqueue('broken', {}, { maxAttempts: 3 });
  await until(job.id, 'dead');
  const row = await jobRow(db.pool(), job.id);
  assert.equal(row.attempts, 3);
  assert.match(row.last_error, /downstream is down/);
});

test('PermanentError skips the remaining retries', async () => {
  let calls = 0;
  await startWorker({ validate: async () => { calls++; throw new PermanentError('invalid payload'); } });
  const { job } = await q().enqueue('validate', {}, { maxAttempts: 10 });
  await until(job.id, 'dead');
  assert.equal(calls, 1);
});

test('unknown job names are dead-lettered instead of looping', async () => {
  await startWorker({});
  const { job } = await q().enqueue('nobody-handles-this', {});
  await until(job.id, 'dead');
  assert.match((await jobRow(db.pool(), job.id)).last_error, /no handler registered/);
});

test('enforces per-job timeouts and aborts the handler signal', async () => {
  let aborted = false;
  await startWorker({
    slow: async (_p, ctx) => {
      ctx.signal.addEventListener('abort', () => { aborted = true; });
      await sleep(10_000, undefined, { signal: ctx.signal }).catch(() => {});
    },
  });
  const { job } = await q().enqueue('slow', {}, { timeoutMs: 100, maxAttempts: 1 });
  await until(job.id, 'dead');
  assert.equal(aborted, true);
  assert.match((await jobRow(db.pool(), job.id)).last_error, /timed out after 100ms/);
});

test('respects the concurrency limit', async () => {
  let active = 0;
  let peak = 0;
  await startWorker({
    work: async () => {
      peak = Math.max(peak, ++active);
      await sleep(100);
      active--;
    },
  }, { concurrency: 3 });
  const { ids } = await q().enqueueMany(Array.from({ length: 12 }, () => ({ name: 'work' })));
  await waitFor(async () => (await q().stats())[0]?.succeeded === ids.length, 5_000, 'all done');
  assert.equal(peak, 3);
});

test('recovers jobs from a worker that crashed mid-job', async () => {
  const { job } = await q().enqueue('important', {});
  // A "ghost" worker claims the job with a short lease and then dies without ever heartbeating.
  await q().claim(['default'], 'ghost-worker', 1, 200);
  await startWorker({ important: async (_p, ctx) => ({ handledOnAttempt: ctx.attempt }) });
  await until(job.id, 'succeeded');
  const row = await jobRow(db.pool(), job.id);
  assert.equal(row.attempts, 2);
  assert.deepEqual(row.result, { handledOnAttempt: 2 });
});

test('heartbeats keep a long job alive past its initial lease', async () => {
  let runs = 0;
  const long: Handler = async () => { runs++; await sleep(1_200); return 'done'; };
  await startWorker({ long }, { leaseMs: 300 });
  await startWorker({ long }, { leaseMs: 300 }); // a competitor that would steal it if the lease lapsed
  const { job } = await q().enqueue('long', {});
  await until(job.id, 'succeeded');
  assert.equal(runs, 1);
  assert.equal((await jobRow(db.pool(), job.id)).attempts, 1);
});

test('a worker that loses its lease aborts the job and does not record a result', async () => {
  let signalReason: unknown;
  let started = false;
  const outcomes: string[] = [];
  const w = await startWorker({
    hijacked: async (_p, ctx) => {
      started = true;
      await sleep(5_000, undefined, { signal: ctx.signal }).catch(() => { signalReason = ctx.signal.reason; });
      return 'should be discarded';
    },
  }, { leaseMs: 300 });
  w.on('job', (e) => outcomes.push(e.outcome));
  const { job } = await q().enqueue('hijacked', {});
  await waitFor(async () => started, 3_000, 'job start');
  // Simulate the job being reclaimed elsewhere: bump the fencing token.
  await db.pool().query("UPDATE jobs SET attempts = attempts + 1, locked_by = 'other' WHERE id = $1", [job.id]);
  await waitFor(async () => outcomes.length > 0, 3_000, 'outcome');
  assert.deepEqual(outcomes, ['lost']);
  assert.equal((signalReason as Error).name, 'LeaseLostError');
  assert.equal((await jobRow(db.pool(), job.id)).result, null);
});

test('graceful shutdown waits for in-flight jobs to finish', async () => {
  const w = await startWorker({ quick: async () => { await sleep(300); return 'finished'; } });
  const { job } = await q().enqueue('quick', {});
  await until(job.id, 'running');
  await w.stop();
  assert.equal(await statusOf(job.id), 'succeeded');
});

test('shutdown past the grace period releases the job without burning an attempt', async () => {
  const w = await startWorker({ stuck: async (_p, ctx) => { await sleep(30_000, undefined, { signal: ctx.signal }); } }, { shutdownGraceMs: 150 });
  const { job } = await q().enqueue('stuck', {});
  await until(job.id, 'running');
  await w.stop();
  const row = await jobRow(db.pool(), job.id);
  assert.equal(row.status, 'queued');
  assert.equal(row.attempts, 0);
});

test('LISTEN/NOTIFY wakes an idle worker without waiting for the poll interval', async () => {
  await startWorker({ ping: async () => 'pong' }, { pollIntervalMs: 60_000, connectionString: TEST_DB_URL });
  await sleep(200); // let the worker go idle on its 60s poll
  const t0 = Date.now();
  const { job } = await q().enqueue('ping', {});
  await until(job.id, 'succeeded', 3_000);
  assert.ok(Date.now() - t0 < 1_000, `picked up in ${Date.now() - t0}ms`);
});

test('three workers process 300 jobs with no job executed twice', async () => {
  const executions = new Map<string, number>();
  const handler: Handler = async (_p, ctx) => {
    executions.set(ctx.job.id, (executions.get(ctx.job.id) ?? 0) + 1);
    await sleep(Math.random() * 5);
  };
  await Promise.all([1, 2, 3].map(() => startWorker({ h: handler }, { concurrency: 8 })));
  const { ids } = await q().enqueueMany(Array.from({ length: 300 }, () => ({ name: 'h' })));
  await waitFor(async () => (await q().stats())[0]?.succeeded === ids.length, 15_000, 'all succeeded');
  assert.equal(executions.size, 300);
  assert.ok([...executions.values()].every((n) => n === 1));
});
