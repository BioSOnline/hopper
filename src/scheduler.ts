import type pg from 'pg';
import { nextRun, parseCron } from './cron.js';
import { withTransaction, type Queryable } from './db.js';
import { ValidationError } from './errors.js';
import { insertJob } from './queue.js';

export interface Schedule {
  name: string;
  expression: string;
  queue: string;
  jobName: string;
  payload: unknown;
  enabled: boolean;
  nextRunAt: Date;
  lastRunAt: Date | null;
}

export interface ScheduleInput {
  name: string;
  expression: string;
  jobName: string;
  queue?: string;
  payload?: unknown;
  enabled?: boolean;
}

function rowToSchedule(r: Record<string, any>): Schedule {
  return {
    name: r.name, expression: r.expression, queue: r.queue, jobName: r.job_name, payload: r.payload,
    enabled: r.enabled, nextRunAt: r.next_run_at, lastRunAt: r.last_run_at,
  };
}

/** Creates or updates a schedule. next_run_at is only recomputed when the expression changes or it's re-enabled. */
export async function upsertSchedule(db: Queryable, input: ScheduleInput): Promise<Schedule> {
  if (!/^[A-Za-z0-9_.:-]{1,128}$/.test(input.name ?? '')) throw new ValidationError('schedule name must match [A-Za-z0-9_.:-]{1,128}');
  if (typeof input.jobName !== 'string' || !input.jobName) throw new ValidationError('jobName is required');
  const parsed = parseCron(input.expression ?? '');
  const res = await db.query(
    `INSERT INTO cron_schedules (name, expression, queue, job_name, payload, enabled, next_run_at)
     VALUES ($1, $2, $3, $4, $5, $6, $7)
     ON CONFLICT (name) DO UPDATE SET
       queue = EXCLUDED.queue, job_name = EXCLUDED.job_name, payload = EXCLUDED.payload,
       next_run_at = CASE WHEN cron_schedules.expression <> EXCLUDED.expression
                           OR (EXCLUDED.enabled AND NOT cron_schedules.enabled)
                          THEN EXCLUDED.next_run_at ELSE cron_schedules.next_run_at END,
       expression = EXCLUDED.expression, enabled = EXCLUDED.enabled, updated_at = now()
     RETURNING *`,
    [input.name, input.expression.trim(), input.queue ?? 'default', input.jobName, JSON.stringify(input.payload ?? {}),
      input.enabled ?? true, nextRun(parsed)],
  );
  return rowToSchedule(res.rows[0]!);
}

export async function listSchedules(db: Queryable): Promise<Schedule[]> {
  return (await db.query('SELECT * FROM cron_schedules ORDER BY name')).rows.map(rowToSchedule);
}

export async function deleteSchedule(db: Queryable, name: string): Promise<boolean> {
  return ((await db.query('DELETE FROM cron_schedules WHERE name = $1', [name])).rowCount ?? 0) > 0;
}

/**
 * Enqueues a job for every schedule that is due. Every worker runs this; it is safe because:
 *  - FOR UPDATE SKIP LOCKED means two schedulers never process the same schedule at once, and
 *  - the job's idempotency key is derived from (schedule, fire time), so even a retried tick
 *    can't enqueue the same occurrence twice.
 * Missed occurrences (e.g. all workers were down) are collapsed into a single run, then the
 * schedule resumes from the current time.
 */
export async function runDueSchedules(pool: pg.Pool, now: () => Date = () => new Date()): Promise<number> {
  return withTransaction(pool, async (tx) => {
    const due = await tx.query(
      `SELECT * FROM cron_schedules WHERE enabled AND next_run_at <= now()
       ORDER BY next_run_at LIMIT 100 FOR UPDATE SKIP LOCKED`,
    );
    for (const row of due.rows) {
      const s = rowToSchedule(row);
      await insertJob(tx, {
        name: s.jobName,
        queue: s.queue,
        payload: s.payload,
        idempotencyKey: `cron:${s.name}:${s.nextRunAt.toISOString()}`,
      });
      const current = now();
      const base = s.nextRunAt > current ? s.nextRunAt : current;
      await tx.query('UPDATE cron_schedules SET last_run_at = now(), next_run_at = $2, updated_at = now() WHERE name = $1', [s.name, nextRun(s.expression, base)]);
    }
    return due.rows.length;
  });
}
