import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ValidationError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import { deleteSchedule, listSchedules, runDueSchedules, upsertSchedule } from '../src/scheduler.js';
import { useDatabase } from './helpers.js';

const db = useDatabase();

test('upsert computes the next run and validates the expression', async () => {
  const s = await upsertSchedule(db.pool(), { name: 'nightly-report', expression: '0 2 * * *', jobName: 'report' });
  assert.equal(s.nextRunAt.getUTCHours(), 2);
  assert.equal(s.nextRunAt.getUTCMinutes(), 0);
  assert.ok(s.nextRunAt > new Date());
  await assert.rejects(upsertSchedule(db.pool(), { name: 'bad', expression: 'nope', jobName: 'x' }), ValidationError);
});

test('a due schedule enqueues exactly one job even with concurrent schedulers', async () => {
  await upsertSchedule(db.pool(), { name: 'tick', expression: '* * * * *', jobName: 'tick', queue: 'cron', payload: { hello: 1 } });
  await db.pool().query("UPDATE cron_schedules SET next_run_at = now() - interval '1 second'");

  const fired = await Promise.all(Array.from({ length: 5 }, () => runDueSchedules(db.pool())));
  assert.equal(fired.reduce((a, b) => a + b, 0), 1);

  const jobs = await new Queue(db.pool()).list({ queue: 'cron' });
  assert.equal(jobs.length, 1);
  assert.deepEqual(jobs[0]!.payload, { hello: 1 });
  assert.match(jobs[0]!.idempotencyKey!, /^cron:tick:/);

  const [s] = await listSchedules(db.pool());
  assert.ok(s!.nextRunAt > new Date(), 'advanced to the next minute');
  assert.ok(s!.lastRunAt);
});

test('missed occurrences collapse into a single catch-up run', async () => {
  await upsertSchedule(db.pool(), { name: 'every-minute', expression: '* * * * *', jobName: 'x' });
  await db.pool().query("UPDATE cron_schedules SET next_run_at = now() - interval '3 hours'");
  assert.equal(await runDueSchedules(db.pool()), 1);
  assert.equal(await runDueSchedules(db.pool()), 0, 'no backlog of 180 runs');
});

test('re-firing the same occurrence is deduplicated by its idempotency key', async () => {
  await upsertSchedule(db.pool(), { name: 'dup', expression: '0 0 * * *', jobName: 'x' });
  const due = new Date(Date.now() - 1000);
  await db.pool().query('UPDATE cron_schedules SET next_run_at = $1', [due]);
  await runDueSchedules(db.pool());
  await db.pool().query('UPDATE cron_schedules SET next_run_at = $1', [due]); // simulate a crash before the update committed
  await runDueSchedules(db.pool());
  assert.equal((await new Queue(db.pool()).list()).length, 1);
});

test('disabled schedules never fire; delete removes them', async () => {
  await upsertSchedule(db.pool(), { name: 'off', expression: '* * * * *', jobName: 'x', enabled: false });
  await db.pool().query("UPDATE cron_schedules SET next_run_at = now() - interval '1 minute'");
  assert.equal(await runDueSchedules(db.pool()), 0);
  assert.equal(await deleteSchedule(db.pool(), 'off'), true);
  assert.equal(await deleteSchedule(db.pool(), 'off'), false);
});
