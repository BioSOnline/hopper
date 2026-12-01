import { EventEmitter } from 'node:events';
import { randomBytes } from 'node:crypto';
import { hostname } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import { computeBackoff, defaultBackoff, type BackoffOptions } from './backoff.js';
import { JobTimeoutError, LeaseLostError, PermanentError } from './errors.js';
import { createLogger, type Logger } from './logger.js';
import { Counter, Gauge, Histogram, Registry } from './metrics.js';
import { Queue, type ClaimedJob, type Job } from './queue.js';
import { runDueSchedules } from './scheduler.js';

export interface JobContext<P = any> {
  job: Job<P>;
  attempt: number;
  /** Aborted on timeout, lease loss or forced shutdown. Long-running handlers should honor it. */
  signal: AbortSignal;
  log: Logger;
}

export type Handler<P = any> = (payload: P, ctx: JobContext<P>) => unknown | Promise<unknown>;

export type JobOutcome = 'succeeded' | 'retried' | 'dead' | 'lost' | 'released';

export interface WorkerOptions {
  pool: pg.Pool;
  queues: string[];
  handlers: Record<string, Handler>;
  /** Enables LISTEN/NOTIFY wake-ups on a dedicated connection. Without it the worker only polls. */
  connectionString?: string;
  concurrency?: number;
  leaseMs?: number;
  pollIntervalMs?: number;
  reapIntervalMs?: number;
  /** How often to fire due cron schedules; false disables the scheduler in this worker. */
  schedulerIntervalMs?: number | false;
  /** Delete succeeded/cancelled jobs older than this; false disables retention. */
  retentionMs?: number | false;
  shutdownGraceMs?: number;
  backoff?: BackoffOptions;
  workerId?: string;
  logger?: Logger;
  metrics?: WorkerMetrics;
}

export interface WorkerMetrics {
  processed: Counter;
  duration: Histogram;
  pickupLatency: Histogram;
  inFlight: Gauge;
  reaped: Counter;
}

export function createWorkerMetrics(registry: Registry): WorkerMetrics {
  return {
    processed: registry.register(new Counter('hopper_jobs_processed_total', 'Job attempts finished by this worker, by outcome')),
    duration: registry.register(new Histogram('hopper_job_duration_seconds', 'Handler execution time')),
    pickupLatency: registry.register(new Histogram('hopper_job_pickup_latency_seconds', 'Time from a job becoming runnable to a worker starting it')),
    inFlight: registry.register(new Gauge('hopper_worker_in_flight_jobs', 'Jobs currently executing in this worker')),
    reaped: registry.register(new Counter('hopper_leases_reaped_total', 'Jobs recovered from workers that stopped heartbeating')),
  };
}

class ShutdownAbort extends Error {
  constructor() {
    super('worker shutting down');
    this.name = 'ShutdownAbort';
  }
}

/** Wake-up signal that never loses a notify() that arrives while nobody is waiting. */
class Wakeup {
  private resolver: (() => void) | undefined;
  private pending = false;
  notify(): void {
    if (this.resolver) {
      const r = this.resolver;
      this.resolver = undefined;
      r();
    } else {
      this.pending = true;
    }
  }
  wait(ms: number): Promise<void> {
    if (this.pending) {
      this.pending = false;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      const timer = setTimeout(() => { this.resolver = undefined; resolve(); }, ms);
      this.resolver = () => { clearTimeout(timer); resolve(); };
    });
  }
}

interface InFlight {
  job: ClaimedJob;
  controller: AbortController;
  lost: boolean;
  shutdown: boolean;
  promise?: Promise<void>;
}

export class Worker extends EventEmitter {
  readonly id: string;
  private readonly queue: Queue;
  private readonly log: Logger;
  private readonly opts: Required<Omit<WorkerOptions, 'connectionString' | 'metrics' | 'workerId' | 'logger'>> & Pick<WorkerOptions, 'connectionString' | 'metrics'>;
  private readonly inFlight = new Map<string, InFlight>();
  private readonly wake = new Wakeup();
  private running = false;
  private loopDone: Promise<void> = Promise.resolve();
  private timers: NodeJS.Timeout[] = [];
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private listenClient: pg.Client | undefined;

  constructor(options: WorkerOptions) {
    super();
    this.opts = {
      concurrency: 10,
      leaseMs: 30_000,
      pollIntervalMs: 1_000,
      reapIntervalMs: 5_000,
      schedulerIntervalMs: 1_000,
      retentionMs: 7 * 86_400_000,
      shutdownGraceMs: 25_000,
      backoff: defaultBackoff,
      ...options,
    };
    if (this.opts.queues.length === 0) throw new Error('worker needs at least one queue');
    if (this.opts.concurrency < 1) throw new Error('concurrency must be >= 1');
    this.id = options.workerId ?? `${hostname()}:${process.pid}:${randomBytes(3).toString('hex')}`;
    this.queue = new Queue(options.pool);
    this.log = (options.logger ?? createLogger()).child({ component: 'worker', workerId: this.id });
  }

  get activeJobs(): number {
    return this.inFlight.size;
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;
    if (this.opts.connectionString) await this.listen();

    this.heartbeatTimer = setInterval(() => void this.heartbeat(), Math.max(50, Math.floor(this.opts.leaseMs / 3)));
    this.every(this.opts.reapIntervalMs, async () => {
      const { requeued, dead } = await this.queue.reapExpiredLeases();
      if (requeued + dead > 0) {
        this.opts.metrics?.reaped.inc({}, requeued + dead);
        this.log.warn('recovered jobs with expired leases', { requeued, dead });
        if (requeued > 0) this.wake.notify();
      }
    });
    if (this.opts.schedulerIntervalMs !== false) {
      this.every(this.opts.schedulerIntervalMs, async () => {
        const fired = await runDueSchedules(this.opts.pool);
        if (fired > 0) this.log.info('fired cron schedules', { fired });
      });
    }
    if (this.opts.retentionMs !== false) {
      const retention = this.opts.retentionMs;
      this.every(60_000, async () => {
        const purged = await this.queue.purgeFinished(retention);
        if (purged > 0) this.log.info('purged finished jobs', { purged });
      });
    }

    this.loopDone = this.loop();
    this.log.info('worker started', { queues: this.opts.queues, concurrency: this.opts.concurrency, leaseMs: this.opts.leaseMs });
  }

  /**
   * Graceful shutdown: stop claiming, give in-flight jobs `shutdownGraceMs` to finish (still
   * heartbeating so nobody steals them), then abort the stragglers and hand them back to the
   * queue without burning an attempt.
   */
  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.wake.notify();
    for (const t of this.timers) clearInterval(t);
    this.timers = [];
    await this.loopDone;

    const pending = () => [...this.inFlight.values()].map((e) => e.promise);
    if (this.inFlight.size > 0) {
      this.log.info('waiting for in-flight jobs', { count: this.inFlight.size, graceMs: this.opts.shutdownGraceMs });
      const finished = await Promise.race([
        Promise.allSettled(pending()).then(() => true),
        sleep(this.opts.shutdownGraceMs).then(() => false),
      ]);
      if (!finished) {
        for (const e of this.inFlight.values()) {
          e.shutdown = true;
          e.controller.abort(new ShutdownAbort());
        }
        await Promise.allSettled(pending());
      }
    }
    clearInterval(this.heartbeatTimer);
    const client = this.listenClient;
    this.listenClient = undefined;
    await client?.end().catch(() => {});
    this.log.info('worker stopped');
  }

  // ─────────────────────────── claim loop ───────────────────────────

  private async loop(): Promise<void> {
    let dbFailures = 0;
    while (this.running) {
      const free = this.opts.concurrency - this.inFlight.size;
      let claimed = 0;
      if (free > 0) {
        try {
          const jobs = await this.queue.claim(this.opts.queues, this.id, free, this.opts.leaseMs);
          dbFailures = 0;
          claimed = jobs.length;
          for (const job of jobs) this.launch(job);
        } catch (err) {
          dbFailures++;
          const delay = computeBackoff(dbFailures, { baseMs: 250, maxMs: 10_000, jitter: 'equal' });
          this.log.error('claim failed, backing off', { err, delayMs: delay });
          await sleep(delay);
          continue;
        }
      }
      if (!this.running) break;
      // A full batch means there is probably more work waiting: go straight back for it.
      if (free > 0 && claimed === free) continue;
      // Otherwise sleep until a job finishes, a NOTIFY arrives, or the poll interval passes.
      await this.wake.wait(this.opts.pollIntervalMs);
    }
  }

  private launch(job: ClaimedJob): void {
    const entry: InFlight = { job, controller: new AbortController(), lost: false, shutdown: false };
    this.inFlight.set(job.id, entry);
    this.opts.metrics?.inFlight.set({}, this.inFlight.size);
    if (job.startedAt) {
      this.opts.metrics?.pickupLatency.observe({ queue: job.queue }, Math.max(0, job.startedAt.getTime() - job.runAt.getTime()) / 1000);
    }
    entry.promise = this.execute(entry).finally(() => {
      this.inFlight.delete(job.id);
      this.opts.metrics?.inFlight.set({}, this.inFlight.size);
      this.wake.notify();
    });
  }

  private async execute(entry: InFlight): Promise<void> {
    const { job, controller } = entry;
    const log = this.log.child({ jobId: job.id, job: job.name, queue: job.queue, attempt: job.attempts });
    const startedAt = performance.now();
    let outcome: JobOutcome;
    let error: unknown;
    try {
      try {
        const handler = this.opts.handlers[job.name];
        if (!handler) throw new PermanentError(`no handler registered for job "${job.name}"`);
        const result = await this.runHandler(handler, job, controller, log);
        outcome = (await this.queue.complete(job, result)) ? 'succeeded' : 'lost';
      } catch (err) {
        error = err;
        if (entry.shutdown) {
          await this.queue.release(job);
          outcome = 'released';
        } else if (entry.lost || err instanceof LeaseLostError) {
          outcome = 'lost';
        } else {
          const retryable = !(err instanceof PermanentError);
          const message = err instanceof Error ? `${err.name}: ${err.message}` : String(err);
          const status = await this.queue.fail(job, message, { retryable, retryDelayMs: computeBackoff(job.attempts, this.opts.backoff) });
          outcome = status === null ? 'lost' : status === 'dead' ? 'dead' : 'retried';
        }
      }
    } catch (dbErr) {
      // We couldn't record the outcome. The lease will expire and the reaper re-queues the job,
      // so it runs again: this is exactly why delivery is at-least-once and handlers must be idempotent.
      log.error('failed to record job outcome; lease expiry will recover it', { err: dbErr });
      outcome = 'lost';
    }

    const durationMs = performance.now() - startedAt;
    this.opts.metrics?.processed.inc({ queue: job.queue, name: job.name, outcome });
    this.opts.metrics?.duration.observe({ queue: job.queue, name: job.name }, durationMs / 1000);
    const fields = { outcome, durationMs: Math.round(durationMs), ...(error ? { err: error } : {}) };
    if (outcome === 'succeeded') log.debug('job finished', fields);
    else if (outcome === 'dead') log.error('job dead-lettered', fields);
    else log.warn('job not completed', fields);
    this.emit('job', { job, outcome, error, durationMs });
  }

  private runHandler(handler: Handler, job: ClaimedJob, controller: AbortController, log: Logger): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => controller.abort(new JobTimeoutError(job.timeoutMs)), job.timeoutMs);
      controller.signal.addEventListener('abort', () => {
        clearTimeout(timer);
        reject(controller.signal.reason);
      }, { once: true });
      const ctx: JobContext = { job, attempt: job.attempts, signal: controller.signal, log };
      Promise.resolve()
        .then(() => handler(job.payload, ctx))
        .then(
          (value) => { clearTimeout(timer); resolve(value); },
          (err) => { clearTimeout(timer); reject(err); },
        );
    });
  }

  // ─────────────────────────── background tasks ───────────────────────────

  private async heartbeat(): Promise<void> {
    const entries = [...this.inFlight.values()];
    if (entries.length === 0) return;
    try {
      const owned = await this.queue.heartbeat(this.id, entries.map((e) => e.job), this.opts.leaseMs);
      for (const e of entries) {
        if (!owned.has(e.job.id) && this.inFlight.get(e.job.id) === e && !e.lost) {
          e.lost = true;
          e.controller.abort(new LeaseLostError());
          this.log.warn('lost lease; aborting job', { jobId: e.job.id });
        }
      }
    } catch (err) {
      this.log.warn('heartbeat failed', { err });
    }
  }

  /** setInterval for async work, without overlapping runs if one tick is slow. */
  private every(ms: number, fn: () => Promise<void>): void {
    let busy = false;
    this.timers.push(setInterval(async () => {
      if (busy || !this.running) return;
      busy = true;
      try {
        await fn();
      } catch (err) {
        this.log.warn('background task failed', { err });
      } finally {
        busy = false;
      }
    }, ms));
  }

  private async listen(): Promise<void> {
    if (!this.running || !this.opts.connectionString) return;
    const client = new pg.Client({ connectionString: this.opts.connectionString, application_name: 'hopper-listener' });
    let reconnecting = false;
    const reconnect = () => {
      if (reconnecting || !this.running) return;
      reconnecting = true;
      this.listenClient = undefined;
      this.log.warn('LISTEN connection lost; falling back to polling and reconnecting');
      setTimeout(() => void this.listen(), 2_000);
    };
    client.on('error', reconnect);
    client.on('end', reconnect);
    client.on('notification', (n) => {
      if (n.channel === 'hopper_jobs' && (!n.payload || this.opts.queues.includes(n.payload))) this.wake.notify();
    });
    try {
      await client.connect();
      await client.query('LISTEN hopper_jobs');
      this.listenClient = client;
    } catch (err) {
      this.log.warn('could not LISTEN; will poll', { err: err as Error });
      client.end().catch(() => {});
      reconnect();
    }
  }
}
