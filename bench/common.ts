import { fork, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import type pg from 'pg';

export const DB_URL = process.env.DATABASE_URL ?? 'postgres://hopper:hopper@localhost:5432/hopper';
const WORKER_SCRIPT = fileURLToPath(new URL('./worker-process.ts', import.meta.url));

export function spawnWorker(env: Record<string, string>): Promise<ChildProcess> {
  return new Promise((resolve, reject) => {
    const child = fork(WORKER_SCRIPT, [], {
      env: { ...process.env, DATABASE_URL: DB_URL, ...env },
      execArgv: ['--import', 'tsx'],
      stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    });
    child.once('message', () => resolve(child));
    child.once('error', reject);
    child.once('exit', (code) => reject(new Error(`worker exited early with code ${code}`)));
  });
}

export async function stopWorkers(children: ChildProcess[]): Promise<void> {
  await Promise.all(children.map((c) => new Promise<void>((r) => {
    if (c.exitCode !== null || c.signalCode !== null) return r();
    c.removeAllListeners('exit');
    c.once('exit', () => r());
    c.kill('SIGTERM');
  })));
}

export async function counts(pool: pg.Pool): Promise<Record<string, number>> {
  const res = await pool.query(`SELECT status, count(*)::int AS n FROM jobs WHERE queue = 'bench' GROUP BY status`);
  return Object.fromEntries(res.rows.map((r) => [r.status, r.n]));
}

export function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)]!;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
