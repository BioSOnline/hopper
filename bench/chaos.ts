// Chaos test: process jobs while repeatedly SIGKILL-ing random worker processes
// (no graceful shutdown, no chance to release leases), then verify nothing was lost.
//
//   npm run chaos -- [--jobs 5000] [--workers 4] [--kill-every-ms 1500]
//
// Every execution is logged to bench_executions; the handler's side effect is an idempotent
// insert into bench_effects. At the end we check:
//   lost jobs            = jobs that never succeeded            → must be 0
//   duplicate effects    = effects beyond one per job           → must be 0
//   re-executions        = executions − jobs                    → expected > 0: at-least-once delivery
//                          re-runs jobs whose worker died mid-flight; idempotency absorbs them.
import { parseArgs } from 'node:util';
import type { ChildProcess } from 'node:child_process';
import { createPool, migrate } from '../src/db.js';
import { Queue } from '../src/queue.js';
import { DB_URL, counts, sleep, spawnWorker, stopWorkers } from './common.js';

const { values: args } = parseArgs({
  options: {
    jobs: { type: 'string', default: '5000' },
    workers: { type: 'string', default: '4' },
    'kill-every-ms': { type: 'string', default: '1500' },
    'lease-ms': { type: 'string', default: '2000' },
  },
});
const JOBS = Number(args.jobs);
const WORKERS = Number(args.workers);
const KILL_EVERY = Number(args['kill-every-ms']);
const env = { CONCURRENCY: '10', LEASE_MS: String(args['lease-ms']), REAP_MS: '500' };

const pool = createPool(DB_URL, 10);
await migrate(pool);
await pool.query(`CREATE TABLE IF NOT EXISTS bench_executions (id bigserial PRIMARY KEY, job_id bigint NOT NULL, worker_pid int NOT NULL, at timestamptz NOT NULL DEFAULT now())`);
await pool.query(`CREATE TABLE IF NOT EXISTS bench_effects (job_id bigint PRIMARY KEY, at timestamptz NOT NULL DEFAULT now())`);
await pool.query(`TRUNCATE bench_executions, bench_effects`);
await pool.query(`DELETE FROM jobs WHERE queue = 'bench'`);

const queue = new Queue(pool);
for (let i = 0; i < JOBS; i += 1000) {
  await queue.enqueueMany(Array.from({ length: Math.min(1000, JOBS - i) }, () => ({ name: 'effect', queue: 'bench', maxAttempts: 25 })));
}

console.log(`\nchaos: ${JOBS} jobs, ${WORKERS} workers, SIGKILL one every ${KILL_EVERY}ms, lease ${env.LEASE_MS}ms\n`);
let workers: ChildProcess[] = await Promise.all(Array.from({ length: WORKERS }, () => spawnWorker(env)));
let kills = 0;
const t0 = performance.now();
let lastKill = performance.now();

for (;;) {
  const c = await counts(pool);
  const finished = (c.succeeded ?? 0) + (c.dead ?? 0);
  process.stdout.write(`\r  succeeded ${String(c.succeeded ?? 0).padStart(6)}  running ${String(c.running ?? 0).padStart(4)}  queued ${String(c.queued ?? 0).padStart(6)}  kills ${kills}   `);
  if (finished >= JOBS) break;
  if (performance.now() - lastKill > KILL_EVERY && (c.queued ?? 0) > 0) {
    const victim = workers[Math.floor(Math.random() * workers.length)]!;
    victim.removeAllListeners('exit');
    victim.kill('SIGKILL');
    kills++;
    workers = workers.filter((w) => w !== victim);
    workers.push(await spawnWorker(env));
    lastKill = performance.now();
  }
  await sleep(100);
}
const seconds = (performance.now() - t0) / 1000;
await stopWorkers(workers);

const c = await counts(pool);
const { rows: [r] } = await pool.query(`SELECT
  (SELECT count(*)::int FROM bench_executions) AS executions,
  (SELECT count(DISTINCT job_id)::int FROM bench_executions) AS executed_jobs,
  (SELECT count(*)::int FROM bench_effects) AS effects`);
const lost = JOBS - (c.succeeded ?? 0);
const duplicateEffects = r.effects - (c.succeeded ?? 0);

console.log(`\n\n  duration          ${seconds.toFixed(1)}s`);
console.log(`  workers killed    ${kills} (SIGKILL, mid-flight)`);
console.log(`  jobs succeeded    ${c.succeeded ?? 0}/${JOBS}`);
console.log(`  lost jobs         ${lost}`);
console.log(`  dead-lettered     ${c.dead ?? 0}`);
console.log(`  executions        ${r.executions} (${r.executions - JOBS} re-executions after crashes)`);
console.log(`  side effects      ${r.effects} (duplicates: ${Math.max(0, duplicateEffects)})`);
const ok = lost === 0 && duplicateEffects === 0 && r.executed_jobs === JOBS;
console.log(`\n  ${ok ? 'PASS' : 'FAIL'}: ${ok ? 'no job lost, no duplicate side effects' : 'invariant violated'}\n`);

await pool.end();
process.exitCode = ok ? 0 : 1;
