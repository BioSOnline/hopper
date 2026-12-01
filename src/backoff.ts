export interface BackoffOptions {
  /** Delay ceiling for the first retry, in ms. */
  baseMs: number;
  /** Hard cap on any single delay, in ms. */
  maxMs: number;
  /**
   * full:  random in [0, cap]           — spreads retries out the most (AWS recommendation)
   * equal: cap/2 + random in [0, cap/2] — guarantees some minimum wait
   * none:  exactly cap                  — deterministic, mostly useful in tests
   */
  jitter: 'full' | 'equal' | 'none';
}

export const defaultBackoff: BackoffOptions = { baseMs: 1_000, maxMs: 5 * 60_000, jitter: 'full' };

/**
 * Exponential backoff with jitter. `attempt` is the attempt that just failed (1-based),
 * so the first retry waits up to baseMs, the second up to 2×baseMs, then 4×, 8×... capped at maxMs.
 * Jitter prevents a thundering herd when many jobs fail at once (e.g. a downstream outage).
 */
export function computeBackoff(attempt: number, opts: BackoffOptions = defaultBackoff, random: () => number = Math.random): number {
  const exp = Math.min(opts.maxMs, opts.baseMs * 2 ** Math.max(0, attempt - 1));
  switch (opts.jitter) {
    case 'none':
      return Math.round(exp);
    case 'equal':
      return Math.round(exp / 2 + random() * (exp / 2));
    case 'full':
    default:
      return Math.round(random() * exp);
  }
}
