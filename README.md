# hopper

**A distributed job queue built on PostgreSQL.** Producers enqueue jobs over HTTP (or as a library); any number of worker processes pull and execute them with leases, heartbeats, retries with exponential backoff, dead-lettering, idempotency keys, priorities, delayed jobs and cron schedules. Workers can be killed at any moment — including `kill -9` mid-job — without losing work.

![CI](https://github.com/BioSOnline/hopper/actions/workflows/ci.yml/badge.svg)

```
TypeScript · Node.js 22 · PostgreSQL 16 · Docker · Prometheus · Grafana · GitHub Actions
Runtime dependencies: 1 (pg)
```

## Results

Measured on a 2-vCPU VM with Postgres, workers and the load generator all sharing those 2 cores (so these are conservative). Reproduce with `npm run bench` and `npm run chaos`.

**Chaos test** — 4 workers processing 20,000 jobs while a random worker is `SIGKILL`ed every 800 ms:

| workers killed mid-job | jobs completed | lost | duplicate side effects | re-executions absorbed by idempotency |
|---|---|---|---|---|
| 36 | 20,000 / 20,000 | **0** | **0** | 175 |

**Horizontal scaling** — 4,000 I/O-bound jobs (50 ms each, like an HTTP call), 10 concurrent jobs per worker:

| workers | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| jobs/sec | 175 | 355 | 575 | 786 |
| speed-up | 1.00× | 2.03× | 3.28× | 4.48× |

**Raw queue overhead** — no-op jobs, single worker: ~1,500–1,900 jobs/sec (bound by Postgres on 2 cores).

**Pickup latency** — 200 jobs/sec steady load, time from enqueue to a worker starting it: **p50 3.7 ms · p95 7.7 ms · p99 11 ms** (LISTEN/NOTIFY wake-ups; the 1 s poll is only a fallback).

## Features

- **Safe concurrent claiming** with `SELECT … FOR UPDATE SKIP LOCKED` — no job is ever handed to two workers, and workers never block each other.
- **Leases + heartbeats** — a claimed job is leased for `LEASE_MS`; workers extend leases every `LEASE_MS/3`. If a worker dies, its lease lapses and a reaper (run by every worker) re-queues the job.
- **Fencing tokens** — the attempt counter doubles as a fencing token, so a worker that stalled past its lease (GC pause, network partition) can't overwrite the result of the worker that took over.
- **Retries with exponential backoff + full jitter**, per-job `maxAttempts`, and `PermanentError` to skip retries for errors that will never succeed.
- **Dead-letter state** with per-job and per-queue replay.
- **Idempotency keys** — enqueueing twice with the same key returns the original job (enforced by a unique partial index, safe under concurrent requests).
- **Priorities, delayed jobs (`runAt` / `delayMs`) and multiple named queues.**
- **Cron schedules** — every worker runs the scheduler; row locks plus per-occurrence idempotency keys guarantee each occurrence fires once.
- **Per-job timeouts** delivered to handlers as an `AbortSignal`.
- **Graceful shutdown** — on `SIGTERM` a worker stops claiming, lets in-flight jobs finish within a grace period, then hands stragglers back *without* burning an attempt.
- **Observability** — Prometheus metrics (throughput, queue depth, queue lag, pickup latency, handler duration, reaped leases), a provisioned Grafana dashboard, structured JSON logs.
- **REST API** with optional bearer-token auth, input validation and keyset pagination.
- **Retention** — finished jobs are purged after 7 days in bounded batches.

## Architecture

```mermaid
flowchart LR
    P[Producers] -- "POST /jobs" --> API[API servers]
    API -- "INSERT … ON CONFLICT DO NOTHING" --> DB[(PostgreSQL<br/>jobs table)]
    DB -- "NOTIFY hopper_jobs" --> W1 & W2 & W3
    subgraph Workers
      W1[Worker 1]
      W2[Worker 2]
      W3[Worker N]
    end
    W1 & W2 & W3 -- "claim: FOR UPDATE SKIP LOCKED<br/>heartbeat · complete · fail" --> DB
    W1 & W2 & W3 -. "/metrics" .-> PR[Prometheus] --> G[Grafana]
    API -. "/metrics (queue depth, lag)" .-> PR
```

### Job lifecycle

```
queued ──claim──▶ running ──success──────────────▶ succeeded
  ▲                  │
  │  retry w/ backoff│ error / timeout / lease expired
  └──────────────────┤
                     └─ attempts exhausted or PermanentError ─▶ dead ──replay──▶ queued
queued ──cancel──▶ cancelled
```

Scheduled and backing-off jobs are simply `queued` rows whose `run_at` is in the future.

### The claim query

The heart of the system — one statement, one round trip, safe with any number of workers:

```sql
WITH next AS (
  SELECT id FROM jobs
  WHERE status = 'queued' AND queue = ANY($1) AND run_at <= now()
  ORDER BY priority DESC, run_at, id
  LIMIT $2
  FOR UPDATE SKIP LOCKED          -- lock what I picked; others skip it instead of waiting
)
UPDATE jobs j
SET status = 'running', attempts = j.attempts + 1, locked_by = $3,
    locked_until = now() + $4 * interval '1 millisecond'
FROM next WHERE j.id = next.id
RETURNING j.*;
```

It's served by a partial index on `(queue, priority DESC, run_at, id) WHERE status = 'queued'`, which only contains runnable jobs and so stays small no matter how much history accumulates.

## Delivery guarantees

| Guarantee | How |
|---|---|
| A job is never claimed by two workers at once | `FOR UPDATE SKIP LOCKED` inside one atomic `UPDATE` |
| No job is lost if a worker crashes | Leases expire; the reaper re-queues the job |
| A stale worker can't clobber a newer attempt | Every write checks `attempts = <my attempt>` (fencing token) |
| No duplicate jobs from retried producer requests | Unique index on `(queue, idempotency_key)` + `ON CONFLICT DO NOTHING` |
| Each cron occurrence fires once | Row lock on the schedule + idempotency key `cron:<name>:<fire time>` |
| A poison job can't crash workers forever | Lease-expiry recoveries count as attempts and dead-letter at `maxAttempts` |
| Timing is consistent across machines | All time comparisons use the database's `now()`, never worker clocks |

**Execution is at-least-once, not exactly-once.** If a worker dies after doing the work but before recording success, the job runs again. No queue can avoid this when the side effect lives outside the database, so handlers should be idempotent — e.g. use the job id as an idempotency key with your payment/email provider, or write with `ON CONFLICT DO NOTHING`. The chaos test demonstrates exactly this: 175 re-executions, 0 duplicate effects.

## Quick start

```bash
docker compose up --build            # Postgres, API, 3 workers, Prometheus, Grafana
./ops/load.sh                        # optional: generate a steady stream of jobs
open http://localhost:3001           # Grafana dashboard (no login)
```

```bash
# enqueue
curl -X POST localhost:3000/jobs -H 'content-type: application/json' -d '{
  "name": "send-email", "queue": "emails",
  "payload": { "to": "ada@example.com", "subject": "Welcome" },
  "idempotencyKey": "welcome-user-42", "maxAttempts": 5
}'

# run at a specific time
curl -X POST localhost:3000/jobs -H 'content-type: application/json' \
  -d '{"name":"sleep","payload":{"ms":100},"runAt":"2027-01-01T09:00:00Z"}'

# recurring
curl -X PUT localhost:3000/schedules/nightly-digest -H 'content-type: application/json' \
  -d '{"expression":"0 2 * * *","jobName":"send-email","queue":"emails","payload":{"to":"team@example.com"}}'

curl localhost:3000/queues            # depth per queue and state
curl 'localhost:3000/jobs?status=dead'
```

Scale workers live: `docker compose up -d --scale worker=6`.

### Without Docker

```bash
npm install
cp .env.example .env                 # point DATABASE_URL at a Postgres 13+ database
npm run dev:api                      # migrations run automatically on start
WORKER_QUEUES=default,emails npm run dev:worker
```

## API

All routes except `/healthz` and `/metrics` require `Authorization: Bearer $HOPPER_API_KEY` when that variable is set.

| Method | Route | Description |
|---|---|---|
| `POST` | `/jobs` | Enqueue. `201` if created, `200` + `Idempotent-Replayed: true` if the key already existed |
| `POST` | `/jobs/batch` | Enqueue up to 1,000 jobs in one statement |
| `GET` | `/jobs?status=&queue=&name=&limit=&before=` | List, newest first; pass `nextCursor` as `before` for the next page |
| `GET` | `/jobs/:id` | Fetch one job, including `result` and `lastError` |
| `POST` | `/jobs/:id/cancel` | Cancel a queued job (`409` if already running/finished) |
| `POST` | `/jobs/:id/retry` | Replay a dead or cancelled job with a fresh attempt budget |
| `POST` | `/queues/:queue/dead/retry` | Replay a queue's whole dead-letter set |
| `GET` | `/queues` | Ready / scheduled / running / succeeded / dead / cancelled counts and lag per queue |
| `GET` `PUT` `DELETE` | `/schedules`, `/schedules/:name` | Manage cron schedules |
| `GET` | `/healthz`, `/metrics` | Health check, Prometheus metrics |

Enqueue fields: `name` (required), `payload`, `queue`, `priority` (−1000…1000, higher first), `maxAttempts` (1–100), `timeoutMs`, `runAt` *or* `delayMs`, `idempotencyKey`.

## Using it as a library

```ts
import { createPool, migrate, Queue, Worker, PermanentError } from 'hopper';

const pool = createPool(process.env.DATABASE_URL!);
await migrate(pool);

await new Queue(pool).enqueue('charge-card', { orderId: 42, cents: 1999 }, {
  queue: 'payments', idempotencyKey: 'order-42', maxAttempts: 8,
});

const worker = new Worker({
  pool,
  connectionString: process.env.DATABASE_URL, // enables LISTEN/NOTIFY wake-ups
  queues: ['payments'],
  concurrency: 20,
  handlers: {
    'charge-card': async ({ orderId, cents }, { job, signal }) => {
      if (cents <= 0) throw new PermanentError('invalid amount');        // no retries
      return paymentProvider.charge({ orderId, cents, idempotencyKey: `job-${job.id}` }, { signal });
    },
  },
});
await worker.start();
process.on('SIGTERM', () => worker.stop());
```

## Design decisions

**Why Postgres instead of Redis, RabbitMQ or Kafka?** Most applications already run Postgres, and a queue in the same database means a job can be enqueued *in the same transaction* as the data change that caused it — no dual-write problem, no extra infrastructure to operate. `SKIP LOCKED` (Postgres 9.5+) makes row-level queues fast enough for thousands of jobs per second. The trade-off is that write throughput is bounded by a single primary; for hundreds of thousands of jobs per second you'd reach for Kafka.

**Why leases instead of holding a transaction or advisory lock for the job's duration?** A long-held transaction pins a connection per in-flight job and blocks vacuum. Leases keep transactions short (claim, then complete), let one worker run hundreds of concurrent jobs on a small pool, and make crash detection explicit and tunable.

**Why fencing with the attempt counter?** A lease alone isn't enough: a worker can pause for longer than its lease, then wake up and report success after another worker has re-run the job. Because `attempts` increments on every claim, it's a monotonically increasing token; `complete`/`fail` only apply `WHERE attempts = <mine>`, so the stale write affects zero rows. The stale worker also learns it lost the lease on its next heartbeat and aborts the handler.

**Why LISTEN/NOTIFY *and* polling?** Notifications are not durable — a worker that's reconnecting misses them. So workers poll as a safety net and use NOTIFY only to wake early, which cut pickup latency from the poll interval (1 s) to single-digit milliseconds. The trigger relies on Postgres collapsing identical notifications within a transaction, so a 10k-row batch insert sends one NOTIFY, not 10k.

**Why full jitter?** When a dependency goes down, every job that touches it fails at once. Plain exponential backoff retries them all at the same instants and hammers the dependency as it recovers; randomizing over `[0, base·2ⁿ]` spreads them out.

**Missed cron runs** (e.g. all workers down for an hour) collapse into a single catch-up run instead of a burst of backlogged ones.

## Limitations and next steps

- **Ordering is best-effort.** Jobs are claimed in priority/`run_at` order, but with concurrency and retries they can finish out of order. Strict per-key ordering would need per-key serialization.
- **Priority starvation.** A sustained stream of high-priority jobs starves low-priority ones; aging (boosting priority with wait time) would fix this.
- **Table churn.** Every job is an insert plus a few updates. At very high volume, autovacuum tuning and time-partitioning the `jobs` table (dropping old partitions instead of `DELETE`) would be the next steps.
- **Single database.** Throughput is capped by one Postgres primary.
- Planned: per-queue rate limits, job dependencies (run B after A), OpenTelemetry tracing, a small web UI.

## Testing

```bash
TEST_DATABASE_URL=postgres://hopper:hopper@localhost:5432/hopper_test npm test
npm run bench   -- --jobs 4000 --workers 1,2,4,8 --handler-ms 50
npm run chaos   -- --jobs 20000 --workers 4 --kill-every-ms 800
```

59 integration and unit tests run against a real Postgres, including: 20 concurrent claimers never receiving the same job; fencing of a stale worker; recovery from a worker that crashed mid-job; heartbeats keeping a job alive past its initial lease; lease-loss aborting the handler; timeouts; graceful shutdown with and without the grace period expiring; LISTEN/NOTIFY wake-up latency; concurrent idempotent enqueues creating exactly one job; and concurrent cron schedulers firing an occurrence once. CI runs the test suite, the build and a chaos run on every push.

## Project layout

```
src/
  queue.ts        enqueue, claim, heartbeat, complete/fail, reaper — all the SQL
  worker.ts       claim loop, concurrency, timeouts, heartbeats, graceful shutdown, LISTEN/NOTIFY
  scheduler.ts    cron schedules
  cron.ts         5-field cron parser and next-run calculation
  backoff.ts      exponential backoff with jitter
  metrics.ts      minimal Prometheus client
  api/server.ts   REST API (node:http, no framework)
  bin/            api, worker and migrate entry points
migrations/       SQL schema
test/             node:test suites against real Postgres
bench/            throughput benchmark and chaos test
ops/              Prometheus, Grafana dashboard, load generator
```

## License

MIT
