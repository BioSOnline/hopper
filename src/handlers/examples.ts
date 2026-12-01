// Example handlers wired into the bundled worker binary. In a real deployment you would
// import Worker from this package and register your own handlers instead.
import { setTimeout as sleep } from 'node:timers/promises';
import { PermanentError } from '../errors.js';
import type { Handler } from '../worker.js';

/** Simulates calling an email provider: variable latency and occasional transient failures. */
const sendEmail: Handler<{ to: string; subject: string }> = async (payload, ctx) => {
  if (!payload?.to || !/^[^@\s]+@[^@\s]+$/.test(payload.to)) throw new PermanentError(`invalid recipient: ${payload?.to}`);
  await sleep(50 + Math.random() * 150, undefined, { signal: ctx.signal });
  if (Math.random() < 0.1) throw new Error('email provider returned 503');
  return { messageId: `msg_${ctx.job.id}_${ctx.attempt}`, to: payload.to };
};

/** Sleeps for `ms` (honors cancellation). Handy for load tests and demos. */
const sleepJob: Handler<{ ms?: number }> = async (payload, ctx) => {
  await sleep(payload?.ms ?? 100, undefined, { signal: ctx.signal });
  return { sleptMs: payload?.ms ?? 100 };
};

/** Fails with probability `failRate` to demonstrate retries, backoff and dead-lettering. */
const flaky: Handler<{ failRate?: number }> = async (payload) => {
  if (Math.random() < (payload?.failRate ?? 0.5)) throw new Error('random transient failure');
  return { ok: true };
};

const noop: Handler = async () => null;

export const exampleHandlers: Record<string, Handler> = {
  'send-email': sendEmail,
  sleep: sleepJob,
  flaky,
  noop,
};
