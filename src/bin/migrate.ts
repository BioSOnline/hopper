import { loadConfig } from '../config.js';
import { createPool, migrate } from '../db.js';
import { createLogger } from '../logger.js';

const log = createLogger({ component: 'migrate' });
const pool = createPool(loadConfig().databaseUrl, 2);
try {
  const applied = await migrate(pool);
  log.info(applied.length ? 'applied migrations' : 'schema up to date', { applied });
} catch (err) {
  log.error('migration failed', { err });
  process.exitCode = 1;
} finally {
  await pool.end();
}
