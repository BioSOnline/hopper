function str(name: string, fallback?: string): string {
  const v = process.env[name];
  if (v !== undefined && v !== '') return v;
  if (fallback !== undefined) return fallback;
  throw new Error(`Missing required environment variable ${name}`);
}

function int(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 0) throw new Error(`${name} must be a non-negative integer, got "${raw}"`);
  return n;
}

export function loadConfig() {
  return {
    databaseUrl: str('DATABASE_URL', 'postgres://hopper:hopper@localhost:5432/hopper'),
    dbPoolMax: int('DB_POOL_MAX', 20),
    port: int('PORT', 3000),
    apiKey: process.env.HOPPER_API_KEY || undefined,
    workerQueues: str('WORKER_QUEUES', 'default').split(',').map((q) => q.trim()).filter(Boolean),
    workerConcurrency: int('WORKER_CONCURRENCY', 10),
    leaseMs: int('LEASE_MS', 30_000),
    pollIntervalMs: int('POLL_INTERVAL_MS', 1_000),
    metricsPort: int('METRICS_PORT', 9100),
    shutdownGraceMs: int('SHUTDOWN_GRACE_MS', 25_000),
  };
}

export type Config = ReturnType<typeof loadConfig>;
