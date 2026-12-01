import assert from 'node:assert/strict';
import { test } from 'node:test';
import { nextRun, parseCron } from '../src/cron.js';

const at = (s: string) => new Date(s);
const iso = (d: Date) => d.toISOString();

test('every five minutes', () => {
  assert.equal(iso(nextRun('*/5 * * * *', at('2026-12-01T10:03:30Z'))), '2026-12-01T10:05:00.000Z');
  assert.equal(iso(nextRun('*/5 * * * *', at('2026-12-01T10:05:00Z'))), '2026-12-01T10:10:00.000Z', 'strictly after `from`');
});

test('weekdays at 09:00 skips the weekend', () => {
  // 2026-12-05 is a Saturday
  assert.equal(iso(nextRun('0 9 * * 1-5', at('2026-12-05T08:00:00Z'))), '2026-12-07T09:00:00.000Z');
});

test('month and year rollover', () => {
  assert.equal(iso(nextRun('0 0 1 * *', at('2026-12-15T00:00:00Z'))), '2027-01-01T00:00:00.000Z');
  assert.equal(iso(nextRun('30 23 31 12 *', at('2026-12-31T23:30:00Z'))), '2027-12-31T23:30:00.000Z');
});

test('February 29th only matches leap years', () => {
  assert.equal(iso(nextRun('0 12 29 2 *', at('2026-03-01T00:00:00Z'))), '2028-02-29T12:00:00.000Z');
});

test('restricted day-of-month and day-of-week are OR-ed like Vixie cron', () => {
  // the 1st of the month OR any Monday; 2026-12-02 is a Wednesday, so the next match is Monday 7th
  assert.equal(iso(nextRun('0 0 1 * 1', at('2026-12-02T00:00:00Z'))), '2026-12-07T00:00:00.000Z');
});

test('lists, ranges with steps, and 7 as Sunday', () => {
  const s = parseCron('0,30 8-18/2 * * 7');
  assert.deepEqual([...s.minutes], [0, 30]);
  assert.deepEqual([...s.hours], [8, 10, 12, 14, 16, 18]);
  assert.deepEqual([...s.daysOfWeek], [0]);
});

test('rejects malformed expressions', () => {
  for (const bad of ['* * * *', '60 * * * *', '* 24 * * *', '* * 0 * *', '*/0 * * * *', '5-1 * * * *', 'a * * * *', '0 0 31 2 *']) {
    assert.throws(() => nextRun(bad, at('2026-01-01T00:00:00Z')), Error, bad);
  }
});
