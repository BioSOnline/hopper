// A worker process used by the benchmark and chaos scripts. Configured through env vars.
import { setTimeout as sleep } from 'node:timers/promises';
import { createPool } from '../src/db.js';
import { silentLogger } from '../src/logger.js';
import { Worker } from '../src/worker.js';

const url = process.env.DATABASE_URL!;
const concurrency = Number(process.env.CONCURRENCY ?? 10);
const leaseMs = Number(process.env.LEASE_MS ?? 30_000);
const pool = createPool(url, concurrency + 4);

const worker = new Worker({
  pool,
  connectionString: url,
  queues: ['bench'],
  concurrency,
  leaseMs,
  pollIntervalMs: 200,
  reapIntervalMs: Number(process.env.REAP_MS ?? 1_000),
  schedulerIntervalMs: false,
  retentionMs: false,
  logger: silentLogger,
  handlers: {
    noop: async () => null,
    sleep: async (p: { ms: number }) => { await sleep(p.ms); },
    // Chaos handler: logs every execution, then performs an idempotent side effect.
    // executions - effects = re-executions caused by crashes that the idempotent write absorbed.
    effect: async (_p, ctx) => {
      await pool.query('INSERT INTO bench_executions (job_id, worker_pid) VALUES ($1, $2)', [ctx.job.id, process.pid]);
      await sleep(5 + Math.random() * 40);
      await pool.query('INSERT INTO bench_effects (job_id) VALUES ($1) ON CONFLICT (job_id) DO NOTHING', [ctx.job.id]);
    },
  },
});

await worker.start();
process.send?.('ready');
process.on('SIGTERM', async () => {
  await worker.stop();
  await pool.end();
  process.exit(0);
});
