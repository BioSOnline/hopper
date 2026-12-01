-- Core schema for hopper.
--
-- A job moves through these states:
--
--   queued ──claim──▶ running ──success──▶ succeeded
--     ▲                 │
--     │   retryable     │ failure / lease expired
--     └── failure ◀─────┤
--                       └── attempts exhausted or permanent error ──▶ dead
--   queued ──cancel──▶ cancelled
--
-- "Scheduled" and "retrying" jobs are just queued jobs whose run_at is in the future.

CREATE TYPE job_status AS ENUM ('queued', 'running', 'succeeded', 'dead', 'cancelled');

CREATE TABLE jobs (
  id              bigserial   PRIMARY KEY,
  queue           text        NOT NULL DEFAULT 'default',
  name            text        NOT NULL,
  payload         jsonb       NOT NULL DEFAULT '{}'::jsonb,
  status          job_status  NOT NULL DEFAULT 'queued',
  priority        integer     NOT NULL DEFAULT 0,
  -- Incremented on every claim. Doubles as a fencing token: a worker may only
  -- complete/fail a job if attempts still equals the value it saw when it claimed it.
  attempts        integer     NOT NULL DEFAULT 0,
  max_attempts    integer     NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 100),
  timeout_ms      integer     NOT NULL DEFAULT 30000 CHECK (timeout_ms > 0),
  run_at          timestamptz NOT NULL DEFAULT now(),
  idempotency_key text,
  locked_by       text,
  -- Lease expiry. Workers extend it with heartbeats; if a worker dies the lease
  -- lapses and the reaper hands the job to someone else.
  locked_until    timestamptz,
  last_error      text,
  result          jsonb,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  started_at      timestamptz,
  finished_at     timestamptz,
  CONSTRAINT running_jobs_have_lease CHECK (status <> 'running' OR (locked_by IS NOT NULL AND locked_until IS NOT NULL))
);

-- Hot path for workers: runnable jobs in a queue, highest priority first, then oldest.
-- Partial index keeps it small: finished jobs never appear in it.
CREATE INDEX jobs_claim_idx ON jobs (queue, priority DESC, run_at, id) WHERE status = 'queued';

-- Reaper: running jobs whose lease has expired.
CREATE INDEX jobs_lease_idx ON jobs (locked_until) WHERE status = 'running';

-- Producer-side deduplication: one job per (queue, idempotency_key).
CREATE UNIQUE INDEX jobs_idempotency_idx ON jobs (queue, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Dashboards / API listing.
CREATE INDEX jobs_status_queue_idx ON jobs (status, queue, id DESC);

-- Wake idle workers immediately instead of waiting for their next poll.
-- Postgres collapses identical notifications within one transaction, so a bulk
-- insert of 10k jobs sends one NOTIFY per queue, not 10k.
CREATE FUNCTION hopper_notify_job() RETURNS trigger AS $$
BEGIN
  IF NEW.status = 'queued' AND NEW.run_at <= now() THEN
    PERFORM pg_notify('hopper_jobs', NEW.queue);
  END IF;
  RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER jobs_notify
  AFTER INSERT OR UPDATE OF status ON jobs
  FOR EACH ROW EXECUTE FUNCTION hopper_notify_job();

CREATE TABLE cron_schedules (
  name        text        PRIMARY KEY,
  expression  text        NOT NULL,
  queue       text        NOT NULL DEFAULT 'default',
  job_name    text        NOT NULL,
  payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
  enabled     boolean     NOT NULL DEFAULT true,
  next_run_at timestamptz NOT NULL,
  last_run_at timestamptz,
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX cron_due_idx ON cron_schedules (next_run_at) WHERE enabled;
