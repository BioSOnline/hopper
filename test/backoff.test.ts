import assert from 'node:assert/strict';
import { test } from 'node:test';
import { computeBackoff } from '../src/backoff.js';

test('grows exponentially and caps at maxMs', () => {
  const o = { baseMs: 100, maxMs: 1_000, jitter: 'none' as const };
  assert.deepEqual([1, 2, 3, 4, 5, 10].map((a) => computeBackoff(a, o)), [100, 200, 400, 800, 1000, 1000]);
});

test('full jitter stays within [0, cap]', () => {
  const o = { baseMs: 100, maxMs: 10_000, jitter: 'full' as const };
  assert.equal(computeBackoff(3, o, () => 0), 0);
  assert.equal(computeBackoff(3, o, () => 0.999999), 400);
  for (let i = 0; i < 1000; i++) {
    const d = computeBackoff(4, o);
    assert.ok(d >= 0 && d <= 800);
  }
});

test('equal jitter waits at least half the cap', () => {
  const o = { baseMs: 100, maxMs: 10_000, jitter: 'equal' as const };
  assert.equal(computeBackoff(2, o, () => 0), 100);
  assert.equal(computeBackoff(2, o, () => 1), 200);
});
