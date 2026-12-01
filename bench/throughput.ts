// Throughput & latency benchmark.
//
//   npm run bench -- [--jobs 20000] [--workers 1,2,4] [--concurrency 20] [--handler-ms 0]
//
// Part 1 (drain): pre-load N jobs, start W worker processes, time how long they take to finish
// them all. Repeated for each W to show horizontal scaling.
// Part 2 (latency): with workers running, enqueue jobs one at a time at a steady rate and measure
// how long each waits between being enqueued and being started (pickup latency).
import { parseArgs } from 'node:util';
import { createPool, migrate } from '../src/db.js';
import { Queue } from '../src/queue.js';
import { DB_URL, counts, percentile, sleep, spawnWorker, stopWorkers } from './common.js';

const { values: args } = parseArgs({
  options: {
    jobs: { type: 'string', default: '20000' },
    workers: { type: 'string', default: '1,2,4' },
    concurrency: { type: 'string', default: '20' },
    'handler-ms': { type: 'string', default: '0' },
    'latency-rate': { type: 'string', default: '200' },
    'latency-seconds': { type: 'string', default: '10' },
  },
});
const JOBS = Number(args.jobs);
const WORKER_COUNTS = args.workers!.split(',').map(Number);
const CONCURRENCY = String(args.concurrency);
const HANDLER_MS = Number(args['handler-ms']);
const job = HANDLER_MS > 0 ? { name: 'sleep', payload: { ms: HANDLER_MS } } : { name: 'noop', payload: {} };

const pool = createPool(DB_URL, 10);
await migrate(pool);
const queue = new Queue(pool);

async function reset() {
  await pool.query(`DELETE FROM jobs WHERE queue = 'bench'`);
}

async function preload(n: number) {
  for (let i = 0; i < n; i += 1000) {
    await queue.enqueueMany(Array.from({ length: Math.min(1000, n - i) }, () => ({ ...job, queue: 'bench' })));
  }
}

console.log(`\nhopper benchmark — ${JOBS} jobs, handler=${job.name}${HANDLER_MS ? ` ${HANDLER_MS}ms` : ''}, concurrency ${CONCURRENCY}/worker\n`);
console.log('── Drain throughput ──');
const results: Array<{ workers: number; seconds: number; rate: number }> = [];
for (const w of WORKER_COUNTS) {
  await reset();
  await preload(JOBS);
  const t0 = performance.now();
  const children = await Promise.all(Array.from({ length: w }, () => spawnWorker({ CONCURRENCY })));
  for (;;) {
    const c = await counts(pool);
    if ((c.succeeded ?? 0) >= JOBS) break;
    await sleep(100);
  }
  const seconds = (performance.now() - t0) / 1000;
  await stopWorkers(children);
  const rate = JOBS / seconds;
  results.push({ workers: w, seconds, rate });
  console.log(`  ${w} worker${w > 1 ? 's' : ' '}  ${seconds.toFixed(2).padStart(7)}s  ${Math.round(rate).toLocaleString().padStart(7)} jobs/sec`);
}
const base = results[0]!.rate;
console.log('  scaling vs 1 worker: ' + results.map((r) => `${r.workers}w=${(r.rate / base).toFixed(2)}x`).join('  '));

console.log('\n── Pickup latency (steady load) ──');
await reset();
const RATE = Number(args['latency-rate']);
const SECONDS = Number(args['latency-seconds']);
const latencyWorkers = WORKER_COUNTS[WORKER_COUNTS.length - 1]!;
const children = await Promise.all(Array.from({ length: latencyWorkers }, () => spawnWorker({ CONCURRENCY })));
await sleep(500);
const total = RATE * SECONDS;
const t0 = performance.now();
for (let i = 0; i < total; i++) {
  await queue.enqueue(job.name, job.payload, { queue: 'bench' });
  const wait = t0 + ((i + 1) * 1000) / RATE - performance.now();
  if (wait > 0) await sleep(wait);
}
for (;;) {
  if (((await counts(pool)).succeeded ?? 0) >= total) break;
  await sleep(100);
}
await stopWorkers(children);
const lat = (await pool.query(
  `SELECT EXTRACT(EPOCH FROM (started_at - created_at)) * 1000 AS ms FROM jobs WHERE queue = 'bench' AND status = 'succeeded'`,
)).rows.map((r) => Number(r.ms)).sort((a, b) => a - b);
console.log(`  ${total} jobs at ${RATE}/sec across ${latencyWorkers} workers`);
console.log(`  p50 ${percentile(lat, 50).toFixed(1)}ms   p95 ${percentile(lat, 95).toFixed(1)}ms   p99 ${percentile(lat, 99).toFixed(1)}ms   max ${lat[lat.length - 1]!.toFixed(1)}ms`);

await reset();
await pool.end();
