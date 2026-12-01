import { createApi } from '../api/server.js';
import { loadConfig } from '../config.js';
import { createPool, migrate } from '../db.js';
import { createLogger } from '../logger.js';

const config = loadConfig();
const log = createLogger({ component: 'api' });
const pool = createPool(config.databaseUrl, config.dbPoolMax);
await migrate(pool);

const server = createApi({ pool, apiKey: config.apiKey, logger: log });
server.listen(config.port, () => log.info('api listening', { port: config.port, auth: Boolean(config.apiKey) }));

let closing = false;
async function shutdown(signal: string) {
  if (closing) return;
  closing = true;
  log.info('shutting down', { signal });
  server.close(async () => {
    await pool.end();
    process.exit(0);
  });
  setTimeout(() => process.exit(1), 10_000).unref();
}
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));
