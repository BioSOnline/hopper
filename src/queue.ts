import type { Queryable } from './db.js';
import { ValidationError } from './errors.js';

export type JobStatus = 'queued' | 'running' | 'succeeded' | 'dead' | 'cancelled';

export interface Job<P = unknown> {
  id: string; // bigint, kept as a string to avoid precision loss in JS
  queue: string;
  name: string;
  payload: P;
  status: JobStatus;
  priority: number;
  attempts: number;
  maxAttempts: number;
  timeoutMs: number;
  runAt: Date;
  idempotencyKey: string | null;
  lockedBy: string | null;
  lockedUntil: Date | null;
  lastError: string | null;
  result: unknown;
  createdAt: Date;
  updatedAt: Date;
  startedAt: Date | null;
  finishedAt: Date | null;
}

export interface EnqueueOptions {
  queue?: string;
  /** Higher runs first. Default 0. */
  priority?: number;
  maxAttempts?: number;
  /** Per-attempt execution timeout. */
  timeoutMs?: number;
  /** Absolute time to run at. Mutually exclusive with delayMs. */
  runAt?: Date;
  /** Run after this many ms. Mutually exclusive with runAt. */
  delayMs?: number;
  /** Enqueueing twice with the same key (per queue) returns the original job instead of creating a duplicate. */
  idempotencyKey?: string;
}

export interface EnqueueInput extends EnqueueOptions {
  name: string;
  payload?: unknown;
}

export interface QueueStats {
  queue: string;
  ready: number;
  scheduled: number;
  running: number;
  succeeded: number;
  dead: number;
  cancelled: number;
  oldestReadyAgeSeconds: number;
}

export interface ClaimedJob extends Job {
  /** Fencing token: the attempt number this worker owns. */
  attempts: number;
}

const NAME_RE = /^[A-Za-z0-9_.:-]{1,128}$/;
const QUEUE_RE = /^[A-Za-z0-9_.:-]{1,64}$/;

export function validateEnqueue(input: EnqueueInput): void {
  const { name, queue, priority, maxAttempts, timeoutMs, runAt, delayMs, idempotencyKey } = input;
  if (typeof name !== 'string' || !NAME_RE.test(name)) throw new ValidationError('name must match [A-Za-z0-9_.:-]{1,128}');
  if (queue !== undefined && (typeof queue !== 'string' || !QUEUE_RE.test(queue))) throw new ValidationError('queue must match [A-Za-z0-9_.:-]{1,64}');
  if (priority !== undefined && (!Number.isInteger(priority) || Math.abs(priority) > 1000)) throw new ValidationError('priority must be an integer between -1000 and 1000');
  if (maxAttempts !== undefined && (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 100)) throw new ValidationError('maxAttempts must be an integer between 1 and 100');
  if (timeoutMs !== undefined && (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 86_400_000)) throw new ValidationError('timeoutMs must be an integer between 1 and 86400000');
  if (runAt !== undefined && delayMs !== undefined) throw new ValidationError('use either runAt or delayMs, not both');
  if (runAt !== undefined && (!(runAt instanceof Date) || Number.isNaN(runAt.getTime()))) throw new ValidationError('runAt must be a valid date');
  if (delayMs !== undefined && (!Number.isInteger(delayMs) || delayMs < 0 || delayMs > 365 * 86_400_000)) throw new ValidationError('delayMs must be a non-negative integer (max one year)');
  if (idempotencyKey !== undefined && (typeof idempotencyKey !== 'string' || idempotencyKey.length < 1 || idempotencyKey.length > 255)) throw new ValidationError('idempotencyKey must be a string of 1-255 characters');
}

export function rowToJob(r: Record<string, any>): Job {
  return {
    id: String(r.id),
    queue: r.queue,
    name: r.name,
    payload: r.payload,
    status: r.status,
    priority: r.priority,
    attempts: r.attempts,
    maxAttempts: r.max_attempts,
    timeoutMs: r.timeout_ms,
    runAt: r.run_at,
    idempotencyKey: r.idempotency_key,
    lockedBy: r.locked_by,
    lockedUntil: r.locked_until,
    lastError: r.last_error,
    result: r.result,
    createdAt: r.created_at,
    updatedAt: r.updated_at,
    startedAt: r.started_at,
    finishedAt: r.finished_at,
  };
}

/**
 * Inserts a job. Exported separately so the cron scheduler can enqueue inside its own transaction.
 * Returns created=false when an existing job with the same idempotency key was returned instead.
 */
export async function insertJob(db: Queryable, input: EnqueueInput): Promise<{ job: Job; created: boolean }> {
  validateEnqueue(input);
  const queue = input.queue ?? 'default';
  const inserted = await db.query(
    `INSERT INTO jobs (queue, name, payload, priority, max_attempts, timeout_ms, run_at, idempotency_key)
     VALUES ($1, $2, $3, $4, $5, $6,
             COALESCE($7::timestamptz, now() + ($8::double precision * interval '1 millisecond')), $9)
     ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
     RETURNING *`,
    [
      queue, input.name, JSON.stringify(input.payload ?? {}), input.priority ?? 0, input.maxAttempts ?? 5,
      input.timeoutMs ?? 30_000, input.runAt ?? null, input.delayMs ?? 0, input.idempotencyKey ?? null,
    ],
  );
  if (inserted.rows[0]) return { job: rowToJob(inserted.rows[0]), created: true };
  const existing = await db.query('SELECT * FROM jobs WHERE queue = $1 AND idempotency_key = $2', [queue, input.idempotencyKey]);
  return { job: rowToJob(existing.rows[0]!), created: false };
}

export class Queue {
  constructor(private readonly db: Queryable) {}

  // ───────────────────────────── producer side ─────────────────────────────

  enqueue(name: string, payload: unknown = {}, opts: EnqueueOptions = {}) {
    return insertJob(this.db, { ...opts, name, payload });
  }

  /** Inserts many jobs in one round trip. Items whose idempotency key already exists are skipped. */
  async enqueueMany(items: EnqueueInput[]): Promise<{ ids: string[]; skipped: number; perQueue: Record<string, number> }> {
    if (items.length === 0) return { ids: [], skipped: 0, perQueue: {} };
    items.forEach(validateEnqueue);
    const rows = items.map((i) => ({
      queue: i.queue ?? 'default',
      name: i.name,
      payload: i.payload ?? {},
      priority: i.priority ?? 0,
      max_attempts: i.maxAttempts ?? 5,
      timeout_ms: i.timeoutMs ?? 30_000,
      run_at: i.runAt?.toISOString() ?? null,
      delay_ms: i.delayMs ?? 0,
      idempotency_key: i.idempotencyKey ?? null,
    }));
    const res = await this.db.query<{ id: string; queue: string }>(
      `INSERT INTO jobs (queue, name, payload, priority, max_attempts, timeout_ms, run_at, idempotency_key)
       SELECT x.queue, x.name, x.payload, x.priority, x.max_attempts, x.timeout_ms,
              COALESCE(x.run_at, now() + (x.delay_ms * interval '1 millisecond')), x.idempotency_key
       FROM jsonb_to_recordset($1::jsonb) AS x(
         queue text, name text, payload jsonb, priority int, max_attempts int,
         timeout_ms int, run_at timestamptz, delay_ms double precision, idempotency_key text)
       ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
       RETURNING id, queue`,
      [JSON.stringify(rows)],
    );
    const perQueue: Record<string, number> = {};
    for (const r of res.rows) perQueue[r.queue] = (perQueue[r.queue] ?? 0) + 1;
    return { ids: res.rows.map((r) => String(r.id)), skipped: items.length - res.rows.length, perQueue };
  }

  async get(id: string): Promise<Job | null> {
    const res = await this.db.query('SELECT * FROM jobs WHERE id = $1', [id]);
    return res.rows[0] ? rowToJob(res.rows[0]) : null;
  }

  /** Newest first, keyset-paginated: pass the last id you saw as `before` to get the next page. */
  async list(filter: { status?: JobStatus; queue?: string; name?: string; before?: string; limit?: number } = {}): Promise<Job[]> {
    const where: string[] = [];
    const params: unknown[] = [];
    const add = (clause: string, value: unknown) => {
      params.push(value);
      where.push(clause.replace('?', `$${params.length}`));
    };
    if (filter.status) add('status = ?', filter.status);
    if (filter.queue) add('queue = ?', filter.queue);
    if (filter.name) add('name = ?', filter.name);
    if (filter.before) add('id < ?', filter.before);
    params.push(Math.min(Math.max(filter.limit ?? 50, 1), 500));
    const res = await this.db.query(
      `SELECT * FROM jobs ${where.length ? 'WHERE ' + where.join(' AND ') : ''} ORDER BY id DESC LIMIT $${params.length}`,
      params,
    );
    return res.rows.map(rowToJob);
  }

  /** Only jobs that haven't started can be cancelled. Returns null if the job isn't cancellable. */
  async cancel(id: string): Promise<Job | null> {
    const res = await this.db.query(
      `UPDATE jobs SET status = 'cancelled', finished_at = now(), updated_at = now()
       WHERE id = $1 AND status = 'queued' RETURNING *`,
      [id],
    );
    return res.rows[0] ? rowToJob(res.rows[0]) : null;
  }

  /** Re-queues a dead or cancelled job with a fresh attempt budget. */
  async retry(id: string): Promise<Job | null> {
    const res = await this.db.query(
      `UPDATE jobs SET status = 'queued', attempts = 0, run_at = now(), finished_at = NULL, updated_at = now()
       WHERE id = $1 AND status IN ('dead', 'cancelled') RETURNING *`,
      [id],
    );
    return res.rows[0] ? rowToJob(res.rows[0]) : null;
  }

  /** Drains a queue's dead-letter set back into the queue (e.g. after fixing a downstream outage). */
  async retryAllDead(queue: string): Promise<number> {
    const res = await this.db.query(
      `UPDATE jobs SET status = 'queued', attempts = 0, run_at = now(), finished_at = NULL, updated_at = now()
       WHERE queue = $1 AND status = 'dead'`,
      [queue],
    );
    return res.rowCount ?? 0;
  }

  async stats(): Promise<QueueStats[]> {
    const res = await this.db.query(
      `SELECT queue,
         count(*) FILTER (WHERE status = 'queued' AND run_at <= now())::int AS ready,
         count(*) FILTER (WHERE status = 'queued' AND run_at >  now())::int AS scheduled,
         count(*) FILTER (WHERE status = 'running')::int   AS running,
         count(*) FILTER (WHERE status = 'succeeded')::int AS succeeded,
         count(*) FILTER (WHERE status = 'dead')::int      AS dead,
         count(*) FILTER (WHERE status = 'cancelled')::int AS cancelled,
         COALESCE(EXTRACT(EPOCH FROM now() - min(run_at) FILTER (WHERE status = 'queued' AND run_at <= now())), 0)::float8
           AS oldest_ready_age_seconds
       FROM jobs GROUP BY queue ORDER BY queue`,
    );
    return res.rows.map((r) => ({
      queue: r.queue, ready: r.ready, scheduled: r.scheduled, running: r.running, succeeded: r.succeeded,
      dead: r.dead, cancelled: r.cancelled, oldestReadyAgeSeconds: r.oldest_ready_age_seconds,
    }));
  }

  // ───────────────────────────── worker side ─────────────────────────────

  /**
   * Atomically claims up to `limit` runnable jobs.
   *
   * FOR UPDATE SKIP LOCKED is what makes many workers safe: each worker locks the rows it
   * selected, and other workers skip those rows instead of blocking on them, so no two
   * workers ever receive the same job and nobody waits on anybody else.
   */
  async claim(queues: string[], workerId: string, limit: number, leaseMs: number): Promise<ClaimedJob[]> {
    if (limit <= 0 || queues.length === 0) return [];
    const res = await this.db.query(
      `WITH next AS (
         SELECT id FROM jobs
         WHERE status = 'queued' AND queue = ANY($1::text[]) AND run_at <= now()
         ORDER BY priority DESC, run_at, id
         LIMIT $2
         FOR UPDATE SKIP LOCKED
       )
       UPDATE jobs j
       SET status = 'running', attempts = j.attempts + 1, locked_by = $3,
           locked_until = now() + ($4::int * interval '1 millisecond'),
           started_at = now(), updated_at = now()
       FROM next WHERE j.id = next.id
       RETURNING j.*`,
      [queues, limit, workerId, leaseMs],
    );
    return res.rows.map(rowToJob).sort((a, b) => b.priority - a.priority);
  }

  /**
   * Extends leases for jobs this worker still owns. Returns the ids whose lease was extended;
   * any job missing from the result has been reclaimed and the worker must stop working on it.
   */
  async heartbeat(workerId: string, jobs: Array<{ id: string; attempts: number }>, leaseMs: number): Promise<Set<string>> {
    if (jobs.length === 0) return new Set();
    const res = await this.db.query<{ id: string }>(
      `UPDATE jobs j SET locked_until = now() + ($4::int * interval '1 millisecond'), updated_at = now()
       FROM unnest($2::bigint[], $3::int[]) AS l(id, attempts)
       WHERE j.id = l.id AND j.attempts = l.attempts AND j.status = 'running' AND j.locked_by = $1
       RETURNING j.id`,
      [workerId, jobs.map((j) => j.id), jobs.map((j) => j.attempts), leaseMs],
    );
    return new Set(res.rows.map((r) => String(r.id)));
  }

  /**
   * Marks a job succeeded — but only if this worker still holds the lease for this exact attempt.
   * Returns false if the lease was lost (the job was reclaimed); the result is then discarded.
   */
  async complete(job: { id: string; attempts: number }, result: unknown = null): Promise<boolean> {
    const res = await this.db.query(
      `UPDATE jobs SET status = 'succeeded', result = $3, finished_at = now(), updated_at = now(),
         locked_by = NULL, locked_until = NULL, last_error = NULL
       WHERE id = $1 AND attempts = $2 AND status = 'running'`,
      [job.id, job.attempts, result === undefined ? null : JSON.stringify(result)],
    );
    return res.rowCount === 1;
  }

  /**
   * Records a failed attempt. Retryable failures go back to 'queued' with run_at pushed out by
   * `retryDelayMs`; permanent failures or exhausted attempts go to 'dead'.
   * Returns the new status, or null if the lease had already been lost.
   */
  async fail(job: { id: string; attempts: number }, error: string, opts: { retryable: boolean; retryDelayMs: number }): Promise<JobStatus | null> {
    const res = await this.db.query<{ status: JobStatus }>(
      `UPDATE jobs SET
         status = CASE WHEN $3 AND attempts < max_attempts THEN 'queued' ELSE 'dead' END::job_status,
         run_at = CASE WHEN $3 AND attempts < max_attempts
                       THEN now() + ($4::double precision * interval '1 millisecond') ELSE run_at END,
         finished_at = CASE WHEN $3 AND attempts < max_attempts THEN NULL ELSE now() END,
         last_error = $5, locked_by = NULL, locked_until = NULL, updated_at = now()
       WHERE id = $1 AND attempts = $2 AND status = 'running'
       RETURNING status`,
      [job.id, job.attempts, opts.retryable, opts.retryDelayMs, error.slice(0, 4000)],
    );
    return res.rows[0]?.status ?? null;
  }

  /** Hands a job back without counting the attempt (used on graceful shutdown). */
  async release(job: { id: string; attempts: number }): Promise<boolean> {
    const res = await this.db.query(
      `UPDATE jobs SET status = 'queued', attempts = attempts - 1, run_at = now(),
         locked_by = NULL, locked_until = NULL, started_at = NULL, updated_at = now()
       WHERE id = $1 AND attempts = $2 AND status = 'running'`,
      [job.id, job.attempts],
    );
    return res.rowCount === 1;
  }

  /**
   * Recovers jobs whose worker died (lease expired without a heartbeat). They are re-queued
   * immediately, or dead-lettered if that crash used up their last attempt — which also stops
   * a "poison pill" job that crashes every worker from looping forever.
   * Safe to run from every worker concurrently thanks to SKIP LOCKED.
   */
  async reapExpiredLeases(limit = 500): Promise<{ requeued: number; dead: number }> {
    const res = await this.db.query<{ status: JobStatus }>(
      `WITH expired AS (
         SELECT id FROM jobs
         WHERE status = 'running' AND locked_until < now()
         ORDER BY locked_until
         LIMIT $1
         FOR UPDATE SKIP LOCKED
       )
       UPDATE jobs j SET
         status = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'queued' END::job_status,
         finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() ELSE NULL END,
         run_at = now(),
         last_error = 'lease expired: worker ' || COALESCE(j.locked_by, '?') || ' stopped heartbeating',
         locked_by = NULL, locked_until = NULL, updated_at = now()
       FROM expired WHERE j.id = expired.id
       RETURNING j.status`,
      [limit],
    );
    const dead = res.rows.filter((r) => r.status === 'dead').length;
    return { requeued: res.rows.length - dead, dead };
  }

  /** Retention: deletes succeeded/cancelled jobs older than `olderThanMs`, in bounded batches. */
  async purgeFinished(olderThanMs: number, batchSize = 1000): Promise<number> {
    const res = await this.db.query(
      `DELETE FROM jobs WHERE id IN (
         SELECT id FROM jobs
         WHERE status IN ('succeeded', 'cancelled') AND finished_at < now() - ($1::double precision * interval '1 millisecond')
         LIMIT $2
       )`,
      [olderThanMs, batchSize],
    );
    return res.rowCount ?? 0;
  }
}
