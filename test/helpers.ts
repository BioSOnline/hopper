import { after, before, beforeEach } from 'node:test';
import pg from 'pg';
import { createPool, migrate } from '../src/db.js';

export const TEST_DB_URL = process.env.TEST_DATABASE_URL ?? 'postgres://hopper:hopper@localhost:5432/hopper_test';

/** Registers hooks that give each test file a migrated database and wipe it before every test. */
export function useDatabase(): { pool: () => pg.Pool } {
  let pool: pg.Pool;
  before(async () => {
    pool = createPool(TEST_DB_URL, 30);
    await migrate(pool);
  });
  beforeEach(async () => {
    await pool.query('TRUNCATE jobs, cron_schedules RESTART IDENTITY');
  });
  after(async () => {
    await pool.end();
  });
  return { pool: () => pool };
}

export async function waitFor<T>(fn: () => Promise<T | undefined | null | false>, timeoutMs = 5_000, label = 'condition'): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error(`timed out after ${timeoutMs}ms waiting for ${label}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

export async function jobRow(pool: pg.Pool, id: string) {
  return (await pool.query('SELECT * FROM jobs WHERE id = $1', [id])).rows[0];
}
