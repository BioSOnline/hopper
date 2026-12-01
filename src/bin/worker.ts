import { createServer } from 'node:http';
import { loadConfig } from '../config.js';
import { createPool, migrate } from '../db.js';
import { exampleHandlers } from '../handlers/examples.js';
import { createLogger } from '../logger.js';
import { PROMETHEUS_CONTENT_TYPE, Registry } from '../metrics.js';
import { Worker, createWorkerMetrics } from '../worker.js';

const config = loadConfig();
const log = createLogger();
// Pool needs room for: one claim at a time, heartbeats, completions from concurrent jobs, reaper and scheduler.
const pool = createPool(config.databaseUrl, Math.min(config.dbPoolMax, config.workerConcurrency + 4));
await migrate(pool);

const registry = new Registry();
const worker = new Worker({
  pool,
  connectionString: config.databaseUrl,
  queues: config.workerQueues,
  handlers: exampleHandlers,
  concurrency: config.workerConcurrency,
  leaseMs: config.leaseMs,
  pollIntervalMs: config.pollIntervalMs,
  shutdownGraceMs: config.shutdownGraceMs,
  logger: log,
  metrics: createWorkerMetrics(registry),
});

const metricsServer = createServer(async (req, res) => {
  if (req.url === '/metrics') {
    res.writeHead(200, { 'content-type': PROMETHEUS_CONTENT_TYPE });
    res.end(await registry.render());
  } else if (req.url === '/healthz') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, workerId: worker.id, activeJobs: worker.activeJobs }));
  } else {
    res.writeHead(404).end();
  }
});
metricsServer.listen(config.metricsPort);

await worker.start();

let stopping = false;
async function shutdown(signal: string) {
  if (stopping) return;
  stopping = true;
  log.info('received signal, draining', { signal });
  await worker.stop();
  metricsServer.close();
  await pool.end();
  process.exit(0);
}
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));
