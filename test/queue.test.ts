import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createPool } from '../src/db.js';
import { ValidationError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import { TEST_DB_URL, jobRow, useDatabase } from './helpers.js';

const db = useDatabase();
const q = () => new Queue(db.pool());

test('enqueue applies defaults and stores the payload', async () => {
  const { job, created } = await q().enqueue('send-email', { to: 'a@b.co' });
  assert.equal(created, true);
  assert.equal(job.queue, 'default');
  assert.equal(job.status, 'queued');
  assert.equal(job.attempts, 0);
  assert.equal(job.maxAttempts, 5);
  assert.deepEqual(job.payload, { to: 'a@b.co' });
});

test('array payloads round-trip as JSON, not as Postgres arrays', async () => {
  const { job } = await q().enqueue('noop', [1, 'two', { three: 3 }]);
  assert.deepEqual((await q().get(job.id))!.payload, [1, 'two', { three: 3 }]);
});

test('idempotency key deduplicates per queue', async () => {
  const a = await q().enqueue('charge', { amount: 10 }, { idempotencyKey: 'order-42' });
  const b = await q().enqueue('charge', { amount: 999 }, { idempotencyKey: 'order-42' });
  const c = await q().enqueue('charge', { amount: 10 }, { idempotencyKey: 'order-42', queue: 'other' });
  assert.equal(b.created, false);
  assert.equal(b.job.id, a.job.id);
  assert.deepEqual(b.job.payload, { amount: 10 }, 'original job is returned untouched');
  assert.equal(c.created, true, 'same key in a different queue is a different job');
});

test('concurrent enqueues with the same key create exactly one job', async () => {
  const results = await Promise.all(Array.from({ length: 20 }, () => q().enqueue('charge', {}, { idempotencyKey: 'race' })));
  assert.equal(results.filter((r) => r.created).length, 1);
  assert.equal(new Set(results.map((r) => r.job.id)).size, 1);
});

test('validation rejects bad input', async () => {
  await assert.rejects(q().enqueue('bad name!', {}), ValidationError);
  await assert.rejects(q().enqueue('x', {}, { maxAttempts: 0 }), ValidationError);
  await assert.rejects(q().enqueue('x', {}, { priority: 1.5 }), ValidationError);
  await assert.rejects(q().enqueue('x', {}, { delayMs: 10, runAt: new Date() }), ValidationError);
});

test('claim returns higher priority first, then oldest', async () => {
  const low = await q().enqueue('a', {}, { priority: 0 });
  const high = await q().enqueue('b', {}, { priority: 10 });
  const low2 = await q().enqueue('c', {}, { priority: 0 });
  const claimed = await q().claim(['default'], 'w1', 3, 30_000);
  assert.deepEqual(claimed.map((j) => j.id), [high.job.id, low.job.id, low2.job.id]);
  assert.ok(claimed.every((j) => j.status === 'running' && j.attempts === 1 && j.lockedBy === 'w1'));
});

test('claim only takes jobs from the requested queues', async () => {
  await q().enqueue('a', {}, { queue: 'emails' });
  await q().enqueue('b', {}, { queue: 'reports' });
  const claimed = await q().claim(['emails'], 'w1', 10, 30_000);
  assert.deepEqual(claimed.map((j) => j.queue), ['emails']);
});

test('delayed jobs are not claimable until due', async () => {
  await q().enqueue('later', {}, { delayMs: 60_000 });
  await q().enqueue('past', {}, { runAt: new Date(Date.now() - 1000) });
  const claimed = await q().claim(['default'], 'w1', 10, 30_000);
  assert.deepEqual(claimed.map((j) => j.name), ['past']);
});

test('SKIP LOCKED: 20 concurrent claimers never receive the same job', async () => {
  const total = 500;
  await q().enqueueMany(Array.from({ length: total }, (_, i) => ({ name: 'n', payload: { i } })));
  // Separate pools so claims genuinely run on different connections at the same time.
  const pools = Array.from({ length: 20 }, () => createPool(TEST_DB_URL, 1));
  try {
    const seen: string[] = [];
    await Promise.all(pools.map(async (p, w) => {
      const queue = new Queue(p);
      for (;;) {
        const jobs = await queue.claim(['default'], `w${w}`, 7, 30_000);
        if (jobs.length === 0) return;
        seen.push(...jobs.map((j) => j.id));
      }
    }));
    assert.equal(seen.length, total, 'every job claimed');
    assert.equal(new Set(seen).size, total, 'no job claimed twice');
  } finally {
    await Promise.all(pools.map((p) => p.end()));
  }
});

test('retryable failure re-queues with backoff; exhausting attempts dead-letters', async () => {
  const { job } = await q().enqueue('flaky', {}, { maxAttempts: 2 });
  const [first] = await q().claim(['default'], 'w1', 1, 30_000);
  assert.equal(await q().fail(first!, 'boom', { retryable: true, retryDelayMs: 60_000 }), 'queued');
  let row = await jobRow(db.pool(), job.id);
  assert.ok(row.run_at.getTime() > Date.now() + 50_000, 'run_at pushed out by the backoff');
  assert.equal(row.last_error, 'boom');

  await db.pool().query('UPDATE jobs SET run_at = now() WHERE id = $1', [job.id]);
  const [second] = await q().claim(['default'], 'w1', 1, 30_000);
  assert.equal(second!.attempts, 2);
  assert.equal(await q().fail(second!, 'boom again', { retryable: true, retryDelayMs: 0 }), 'dead');
  row = await jobRow(db.pool(), job.id);
  assert.equal(row.status, 'dead');
  assert.ok(row.finished_at);
});

test('permanent failure dead-letters immediately', async () => {
  await q().enqueue('x', {}, { maxAttempts: 10 });
  const [c] = await q().claim(['default'], 'w1', 1, 30_000);
  assert.equal(await q().fail(c!, 'bad input', { retryable: false, retryDelayMs: 0 }), 'dead');
});

test('fencing: a worker whose lease expired cannot overwrite the new owner', async () => {
  const { job } = await q().enqueue('x', {});
  const [a] = await q().claim(['default'], 'worker-a', 1, 30_000);
  // worker-a stalls (GC pause, network partition...) and its lease lapses
  await db.pool().query("UPDATE jobs SET locked_until = now() - interval '1 second' WHERE id = $1", [job.id]);
  assert.deepEqual(await q().reapExpiredLeases(), { requeued: 1, dead: 0 });
  const [b] = await q().claim(['default'], 'worker-b', 1, 30_000);
  assert.equal(b!.attempts, 2);

  assert.equal(await q().complete(a!, { from: 'a' }), false, 'stale worker is fenced off');
  assert.equal(await q().fail(a!, 'late failure', { retryable: true, retryDelayMs: 0 }), null);
  assert.equal((await q().heartbeat('worker-a', [a!], 30_000)).size, 0);
  assert.equal(await q().complete(b!, { from: 'b' }), true);
  assert.deepEqual((await q().get(job.id))!.result, { from: 'b' });
});

test('reaper dead-letters a job whose final attempt crashed', async () => {
  const { job } = await q().enqueue('poison', {}, { maxAttempts: 1 });
  await q().claim(['default'], 'w1', 1, 30_000);
  await db.pool().query("UPDATE jobs SET locked_until = now() - interval '1 second' WHERE id = $1", [job.id]);
  assert.deepEqual(await q().reapExpiredLeases(), { requeued: 0, dead: 1 });
  assert.match((await q().get(job.id))!.lastError!, /lease expired/);
});

test('heartbeat extends only leases the worker still owns', async () => {
  await q().enqueueMany([{ name: 'a' }, { name: 'b' }]);
  const jobs = await q().claim(['default'], 'w1', 2, 1_000);
  const before = (await jobRow(db.pool(), jobs[0]!.id)).locked_until.getTime();
  const owned = await q().heartbeat('w1', jobs, 60_000);
  assert.equal(owned.size, 2);
  assert.ok((await jobRow(db.pool(), jobs[0]!.id)).locked_until.getTime() > before + 50_000);
  assert.equal((await q().heartbeat('someone-else', jobs, 60_000)).size, 0);
});

test('release hands a job back without consuming an attempt', async () => {
  const { job } = await q().enqueue('x', {});
  const [c] = await q().claim(['default'], 'w1', 1, 30_000);
  assert.equal(await q().release(c!), true);
  const row = await jobRow(db.pool(), job.id);
  assert.equal(row.status, 'queued');
  assert.equal(row.attempts, 0);
});

test('cancel only affects queued jobs; retry revives dead ones', async () => {
  const a = (await q().enqueue('a', {})).job;
  const b = (await q().enqueue('b', {})).job;
  assert.equal((await q().cancel(a.id))!.status, 'cancelled');
  const [running] = await q().claim(['default'], 'w1', 1, 30_000);
  assert.equal(running!.id, b.id);
  assert.equal(await q().cancel(b.id), null, 'running jobs cannot be cancelled');

  await q().fail(running!, 'x', { retryable: false, retryDelayMs: 0 });
  const revived = await q().retry(b.id);
  assert.equal(revived!.status, 'queued');
  assert.equal(revived!.attempts, 0);
  assert.equal(await q().retry(b.id), null, 'queued jobs are not retryable');
});

test('retryAllDead drains a queue\'s dead-letter set', async () => {
  await q().enqueueMany([{ name: 'a', maxAttempts: 1 }, { name: 'b', maxAttempts: 1 }, { name: 'c', queue: 'other', maxAttempts: 1 }]);
  for (const j of await q().claim(['default', 'other'], 'w', 10, 30_000)) await q().fail(j, 'x', { retryable: true, retryDelayMs: 0 });
  assert.equal(await q().retryAllDead('default'), 2);
  const stats = Object.fromEntries((await q().stats()).map((s) => [s.queue, s]));
  assert.equal(stats.default!.ready, 2);
  assert.equal(stats.other!.dead, 1);
});

test('enqueueMany skips duplicate idempotency keys', async () => {
  await q().enqueue('a', {}, { idempotencyKey: 'k1' });
  const res = await q().enqueueMany([
    { name: 'a', idempotencyKey: 'k1' },
    { name: 'a', idempotencyKey: 'k2' },
    { name: 'a', idempotencyKey: 'k2' },
    { name: 'a' },
  ]);
  assert.equal(res.ids.length, 2);
  assert.equal(res.skipped, 2);
});

test('list paginates newest-first with a cursor', async () => {
  await q().enqueueMany(Array.from({ length: 7 }, (_, i) => ({ name: 'n', payload: { i } })));
  const page1 = await q().list({ limit: 3 });
  const page2 = await q().list({ limit: 3, before: page1[2]!.id });
  assert.deepEqual(page1.map((j) => j.id), ['7', '6', '5']);
  assert.deepEqual(page2.map((j) => j.id), ['4', '3', '2']);
});

test('purgeFinished deletes only old finished jobs', async () => {
  const done = (await q().enqueue('a', {})).job;
  const [c] = await q().claim(['default'], 'w', 1, 30_000);
  await q().complete(c!, null);
  await q().enqueue('b', {});
  await db.pool().query("UPDATE jobs SET finished_at = now() - interval '8 days' WHERE id = $1", [done.id]);
  assert.equal(await q().purgeFinished(7 * 86_400_000), 1);
  assert.equal(await q().get(done.id), null);
  assert.equal((await q().list()).length, 1);
});
