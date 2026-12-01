import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { timingSafeEqual } from 'node:crypto';
import type pg from 'pg';
import { ValidationError } from '../errors.js';
import { createLogger, type Logger } from '../logger.js';
import { Counter, Gauge, Histogram, PROMETHEUS_CONTENT_TYPE, Registry } from '../metrics.js';
import { Queue, type EnqueueInput, type JobStatus } from '../queue.js';
import { deleteSchedule, listSchedules, upsertSchedule } from '../scheduler.js';

class HttpError extends Error {
  constructor(readonly status: number, readonly code: string, message: string) {
    super(message);
  }
}

interface Ctx {
  req: IncomingMessage;
  res: ServerResponse;
  params: Record<string, string>;
  query: URLSearchParams;
  body: () => Promise<any>;
}

type RouteHandler = (ctx: Ctx) => Promise<{ status?: number; body: unknown; headers?: Record<string, string> | undefined }>;

interface Route {
  method: string;
  pattern: string;
  regex: RegExp;
  keys: string[];
  handler: RouteHandler;
  public?: boolean;
}

const MAX_BODY_BYTES = 1_000_000;
const STATUSES: JobStatus[] = ['queued', 'running', 'succeeded', 'dead', 'cancelled'];

function readJson(req: IncomingMessage): Promise<any> {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => {
      size += c.length;
      if (size > MAX_BODY_BYTES) {
        reject(new HttpError(413, 'payload_too_large', `body exceeds ${MAX_BODY_BYTES} bytes`));
        req.destroy();
      } else chunks.push(c);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch {
        reject(new HttpError(400, 'invalid_json', 'request body is not valid JSON'));
      }
    });
    req.on('error', reject);
  });
}

/** Converts the public JSON shape of an enqueue request into EnqueueInput, rejecting unknown fields. */
export function parseEnqueueBody(b: any): EnqueueInput {
  if (!b || typeof b !== 'object' || Array.isArray(b)) throw new ValidationError('body must be a JSON object');
  const allowed = new Set(['name', 'payload', 'queue', 'priority', 'maxAttempts', 'timeoutMs', 'runAt', 'delayMs', 'idempotencyKey']);
  for (const k of Object.keys(b)) if (!allowed.has(k)) throw new ValidationError(`unknown field "${k}"`);
  let runAt: Date | undefined;
  if (b.runAt !== undefined) {
    runAt = new Date(b.runAt);
    if (typeof b.runAt !== 'string' || Number.isNaN(runAt.getTime())) throw new ValidationError('runAt must be an ISO-8601 timestamp');
  }
  return { ...b, runAt };
}

function sameSecret(a: string, b: string): boolean {
  const x = Buffer.from(a);
  const y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}

export interface ApiOptions {
  pool: pg.Pool;
  apiKey?: string;
  logger?: Logger;
  registry?: Registry;
}

export function createApi({ pool, apiKey, logger = createLogger(), registry = new Registry() }: ApiOptions): Server {
  const log = logger.child({ component: 'api' });
  const queue = new Queue(pool);

  const enqueued = registry.register(new Counter('hopper_jobs_enqueued_total', 'Jobs accepted by the API'));
  const httpRequests = registry.register(new Counter('hopper_http_requests_total', 'HTTP requests'));
  const httpDuration = registry.register(new Histogram('hopper_http_request_duration_seconds', 'HTTP request latency'));
  // Queue depth is read from the database at scrape time, so it is correct no matter which API replica is scraped.
  registry.register(new Gauge('hopper_queue_jobs', 'Jobs per queue and state', async (g) => {
    g.reset();
    for (const s of await queue.stats()) {
      for (const state of ['ready', 'scheduled', 'running', 'succeeded', 'dead', 'cancelled'] as const) {
        g.set({ queue: s.queue, state }, s[state]);
      }
    }
  }));
  registry.register(new Gauge('hopper_queue_oldest_ready_age_seconds', 'Age of the oldest runnable job (queue lag)', async (g) => {
    g.reset();
    for (const s of await queue.stats()) g.set({ queue: s.queue }, s.oldestReadyAgeSeconds);
  }));

  const routes: Route[] = [];
  const route = (method: string, pattern: string, handler: RouteHandler, opts: { public?: boolean } = {}) => {
    const keys: string[] = [];
    const regex = new RegExp('^' + pattern.replace(/:(\w+)/g, (_, k) => { keys.push(k); return '([^/]+)'; }) + '/?$');
    routes.push({ method, pattern, regex, keys, handler, ...opts });
  };
  const jobId = (ctx: Ctx) => {
    const id = ctx.params.id!;
    if (!/^\d{1,19}$/.test(id)) throw new HttpError(400, 'invalid_id', 'job id must be a positive integer');
    return id;
  };

  route('GET', '/healthz', async () => {
    await pool.query('SELECT 1');
    return { body: { ok: true } };
  }, { public: true });

  route('GET', '/metrics', async () => ({ body: await registry.render(), headers: { 'content-type': PROMETHEUS_CONTENT_TYPE } }), { public: true });

  route('POST', '/jobs', async (ctx) => {
    const input = parseEnqueueBody(await ctx.body());
    const { job, created } = await queue.enqueue(input.name, input.payload, input);
    if (created) enqueued.inc({ queue: job.queue });
    return { status: created ? 201 : 200, body: job, headers: created ? undefined : { 'idempotent-replayed': 'true' } };
  });

  route('POST', '/jobs/batch', async (ctx) => {
    const b = await ctx.body();
    if (!Array.isArray(b?.jobs) || b.jobs.length === 0 || b.jobs.length > 1000) throw new ValidationError('jobs must be an array of 1-1000 items');
    const items = (b.jobs as unknown[]).map(parseEnqueueBody);
    const { ids, skipped, perQueue } = await queue.enqueueMany(items);
    for (const [q, n] of Object.entries(perQueue)) enqueued.inc({ queue: q }, n);
    return { status: 201, body: { ids, skipped } };
  });

  route('GET', '/jobs', async (ctx) => {
    const status = ctx.query.get('status') ?? undefined;
    if (status && !STATUSES.includes(status as JobStatus)) throw new ValidationError(`status must be one of ${STATUSES.join(', ')}`);
    const before = ctx.query.get('before') ?? undefined;
    if (before && !/^\d{1,19}$/.test(before)) throw new ValidationError('before must be a job id');
    const limit = Number(ctx.query.get('limit') ?? 50);
    const jobs = await queue.list({
      status: status as JobStatus | undefined, queue: ctx.query.get('queue') ?? undefined,
      name: ctx.query.get('name') ?? undefined, before, limit: Number.isFinite(limit) ? limit : 50,
    });
    return { body: { jobs: jobs, nextCursor: jobs.length ? jobs[jobs.length - 1]!.id : null } };
  });

  route('GET', '/jobs/:id', async (ctx) => {
    const job = await queue.get(jobId(ctx));
    if (!job) throw new HttpError(404, 'not_found', 'job not found');
    return { body: job };
  });

  route('POST', '/jobs/:id/cancel', async (ctx) => {
    const id = jobId(ctx);
    const job = await queue.cancel(id);
    if (job) return { body: job };
    if (!(await queue.get(id))) throw new HttpError(404, 'not_found', 'job not found');
    throw new HttpError(409, 'not_cancellable', 'only queued jobs can be cancelled');
  });

  route('POST', '/jobs/:id/retry', async (ctx) => {
    const id = jobId(ctx);
    const job = await queue.retry(id);
    if (job) return { body: job };
    if (!(await queue.get(id))) throw new HttpError(404, 'not_found', 'job not found');
    throw new HttpError(409, 'not_retryable', 'only dead or cancelled jobs can be retried');
  });

  route('GET', '/queues', async () => ({ body: { queues: await queue.stats() } }));

  route('POST', '/queues/:queue/dead/retry', async (ctx) => ({ body: { requeued: await queue.retryAllDead(decodeURIComponent(ctx.params.queue!)) } }));

  route('GET', '/schedules', async () => ({ body: { schedules: await listSchedules(pool) } }));

  route('PUT', '/schedules/:name', async (ctx) => {
    const b = await ctx.body();
    return { body: await upsertSchedule(pool, { ...b, name: decodeURIComponent(ctx.params.name!) }) };
  });

  route('DELETE', '/schedules/:name', async (ctx) => {
    if (!(await deleteSchedule(pool, decodeURIComponent(ctx.params.name!)))) throw new HttpError(404, 'not_found', 'schedule not found');
    return { status: 204, body: null };
  });

  return createServer(async (req, res) => {
    const started = performance.now();
    const url = new URL(req.url ?? '/', 'http://localhost');
    let routeLabel = 'unmatched';
    let status = 500;
    try {
      const candidates = routes.filter((r) => r.regex.test(url.pathname));
      const r = candidates.find((c) => c.method === req.method);
      if (!r) {
        if (candidates.length) throw new HttpError(405, 'method_not_allowed', `use ${candidates.map((c) => c.method).join(', ')}`);
        throw new HttpError(404, 'not_found', 'no such route');
      }
      routeLabel = r.pattern;
      if (apiKey && !r.public) {
        const header = req.headers.authorization ?? '';
        if (!header.startsWith('Bearer ') || !sameSecret(header.slice(7), apiKey)) {
          throw new HttpError(401, 'unauthorized', 'missing or invalid API key');
        }
      }
      const match = r.regex.exec(url.pathname)!;
      const params = Object.fromEntries(r.keys.map((k, i) => [k, match[i + 1]!]));
      const out = await r.handler({ req, res, params, query: url.searchParams, body: () => readJson(req) });
      status = out.status ?? 200;
      const isText = typeof out.body === 'string';
      res.writeHead(status, { 'content-type': isText ? 'text/plain' : 'application/json', ...out.headers });
      res.end(out.body === null ? undefined : isText ? out.body : JSON.stringify(out.body));
    } catch (err) {
      let body: { error: { code: string; message: string } };
      if (err instanceof HttpError) {
        status = err.status;
        body = { error: { code: err.code, message: err.message } };
      } else if (err instanceof ValidationError) {
        status = 400;
        body = { error: { code: 'validation_error', message: err.message } };
      } else {
        status = 500;
        body = { error: { code: 'internal', message: 'internal server error' } };
        log.error('request failed', { err, method: req.method, path: url.pathname });
      }
      if (!res.headersSent) res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify(body));
    } finally {
      httpRequests.inc({ method: req.method ?? 'GET', route: routeLabel, status: String(status) });
      httpDuration.observe({ method: req.method ?? 'GET', route: routeLabel }, (performance.now() - started) / 1000);
    }
  });
}
