'use strict';

const BridgeMetrics = require('../metrics');

test('empty state and default now', () => {
  const metrics = new BridgeMetrics();
  const snap = metrics.snapshot();
  expect(snap.ratePerSec).toBe(0);
  expect(snap.lag).toBe(null);
  expect(snap.lastForwardedAt).toBe(null);
  expect(snap.connections).toStrictEqual({
    source: 'disconnected',
    target: 'disconnected',
  });
  expect(snap.partitions).toStrictEqual([]);
  expect(snap.history.intervalMs).toBe(5000);
  expect(snap.history.points.length).toBe(1);
  expect(snap.history.points[0].produced).toBe(0);
  expect(snap.history.points[0].errors).toBe(0);
  expect(snap.history.points[0].lag).toBe(null);
});

test('seedPartitions initializes total and per-partition lag and keeps untouched partitions', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.seedPartitions([
    { partition: 1, nextOffset: '50', highWatermark: '101' },
    { partition: 0, nextOffset: '20', highWatermark: '100' },
  ]);

  const seeded = metrics.snapshot({ running: true });
  expect(seeded.lag).toBe(131);
  expect(seeded.lastForwardedAt).toBe(null);
  expect(seeded.partitions).toStrictEqual([
    {
      partition: 0,
      lastOffset: null,
      highWatermark: '100',
      lag: 80,
      lastForwardedAt: null,
    },
    {
      partition: 1,
      lastOffset: null,
      highWatermark: '101',
      lag: 51,
      lastForwardedAt: null,
    },
  ]);
  expect(seeded.history.points[0].lag).toBe(131);

  t = 1000;
  metrics.recordBatch(0, '105', '25');
  metrics.recordForwarded(0, 1, '25');

  const after = metrics.snapshot({ running: true });
  expect(after.lag).toBe(130);
  expect(after.partitions[0].lag).toBe(79);
  expect(after.partitions[0].lastOffset).toBe('25');
  expect(after.partitions[0].highWatermark).toBe('105');
  expect(after.partitions[1].lag).toBe(51);
  expect(after.partitions[1].lastOffset).toBe(null);
  expect(after.partitions[1].lastForwardedAt).toBe(null);
});

test('seedPartitions ignores empty list', () => {
  const metrics = new BridgeMetrics({ now: () => 0 });
  metrics.seedPartitions([]);
  const snap = metrics.snapshot({ running: true });
  expect(snap.lag).toBe(null);
  expect(snap.partitions).toStrictEqual([]);
  expect(snap.history.points[0].lag).toBe(null);
});

test('lag across multiple partitions, sorting, and clamping', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.recordBatch(2, '20', '15');
  metrics.recordBatch(0, '10', '4');
  metrics.recordForwarded(0, 2, '5');
  t = 1000;
  metrics.recordBatch(2, '20', '25');

  const snap = metrics.snapshot({ running: true });
  expect(snap.lag).toBe(4);
  expect(snap.lastForwardedAt).toBe('1970-01-01T00:00:00.000Z');
  expect(snap.partitions).toStrictEqual([
    {
      partition: 0,
      lastOffset: '5',
      highWatermark: '10',
      lag: 4,
      lastForwardedAt: '1970-01-01T00:00:00.000Z',
    },
    {
      partition: 2,
      lastOffset: null,
      highWatermark: '20',
      lag: 0,
      lastForwardedAt: null,
    },
  ]);
  expect(() => JSON.stringify(snap)).not.toThrow();
});

test('offsets larger than 2^53 use BigInt', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.recordForwarded(1, 1, '9007199254740992');
  metrics.recordBatch(1, '9007199254740996', '9007199254740993');
  metrics.recordForwarded(1, 1, '9007199254740993');

  const snap = metrics.snapshot({ running: true });
  expect(snap.lag).toBe(2);
  expect(snap.partitions[0].lastOffset).toBe('9007199254740993');
  expect(snap.partitions[0].highWatermark).toBe('9007199254740996');
  expect(snap.partitions[0].lag).toBe(2);
  expect(() => JSON.stringify(snap)).not.toThrow();
});

test('missing highWatermark produces null lag and is excluded from sum', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.recordBatch(0, undefined, '10');
  metrics.recordBatch(1, null, '20');

  const onlyNull = metrics.snapshot({ running: true });
  expect(onlyNull.lag).toBe(null);
  expect(onlyNull.partitions[0].highWatermark).toBe(null);
  expect(onlyNull.partitions[0].lag).toBe(null);
  expect(onlyNull.partitions[1].highWatermark).toBe(null);
  expect(onlyNull.partitions[1].lag).toBe(null);

  metrics.recordBatch(2, '35', '30');
  const mixed = metrics.snapshot({ running: true });
  expect(mixed.lag).toBe(5);
  expect(mixed.partitions[0].lag).toBe(null);
  expect(mixed.partitions[1].lag).toBe(null);
  expect(mixed.partitions[2].lag).toBe(5);
});

test('running false zeroes ratePerSec and nulls lag', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.recordBatch(0, '20', '10');
  metrics.recordForwarded(0, 10, '10');
  t = 5000;
  metrics.recordForwarded(0, 5, '15');
  t = 10000;
  // Current in-progress bucket must be excluded from ratePerSec.
  metrics.recordForwarded(0, 100, '16');

  const runningSnap = metrics.snapshot({ running: true });
  expect(runningSnap.ratePerSec).toBe(1.5);
  expect(runningSnap.lag).toBe(3);

  const stoppedSnap = metrics.snapshot({ running: false });
  expect(stoppedSnap.ratePerSec).toBe(0);
  expect(stoppedSnap.lag).toBe(null);
  expect(stoppedSnap.partitions[0].lag).toBe(null);
});

test('ratePerSec handles missing completed buckets and rounding', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  t = 5000;
  metrics.recordForwarded(0, 3, '2');
  t = 10000;
  expect(metrics.snapshot({ running: true }).ratePerSec).toBe(0.3);
  t = 20000;
  expect(metrics.snapshot({ running: true }).ratePerSec).toBe(0);
});

test('history fills empty buckets and carries forward lag', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.recordBatch(0, '10', '2');
  t = 10000;
  metrics.recordError(3);
  t = 15000;

  const snap = metrics.snapshot({ running: true });
  expect(snap.history.points).toStrictEqual([
    { time: '1970-01-01T00:00:00.000Z', produced: 0, errors: 0, lag: 8 },
    { time: '1970-01-01T00:00:05.000Z', produced: 0, errors: 0, lag: 8 },
    { time: '1970-01-01T00:00:10.000Z', produced: 0, errors: 3, lag: 8 },
    { time: '1970-01-01T00:00:15.000Z', produced: 0, errors: 0, lag: 8 },
  ]);
});

test('history caps at 180 points, prunes old buckets, and keeps last lag', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.recordBatch(0, '50', '38');
  t = 5000;
  // Error-only bucket has undefined lag and must not overwrite carried lag when pruned.
  metrics.recordError(1);
  t = 185 * 5000;

  const snap = metrics.snapshot({ running: true });
  expect(snap.history.points.length).toBe(180);
  expect(snap.history.points[0].time).toBe(new Date(30000).toISOString());
  expect(snap.history.points[179].time).toBe(new Date(925000).toISOString());
  expect(snap.history.points[0].lag).toBe(12);
  expect(snap.history.points[179].lag).toBe(12);
  expect(metrics._buckets.size).toBe(0);
});

test('setConnection and reset', () => {
  let t = 10000;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.setConnection('source', 'connected');
  metrics.setConnection('target', 'error');
  metrics.recordBatch(0, '10', '5');
  metrics.recordForwarded(0, 1, '5');
  metrics.recordError(2);

  const before = metrics.snapshot({ running: true });
  expect(before.connections).toStrictEqual({ source: 'connected', target: 'error' });
  before.connections.source = 'disconnected';
  expect(metrics.connections.source).toBe('connected');

  t = 30000;
  metrics.reset();
  const after = metrics.snapshot({ running: true });
  expect(after.connections).toStrictEqual({ source: 'disconnected', target: 'disconnected' });
  expect(after.ratePerSec).toBe(0);
  expect(after.lag).toBe(null);
  expect(after.lastForwardedAt).toBe(null);
  expect(after.partitions).toStrictEqual([]);
  expect(after.history.points.length).toBe(1);
  expect(after.history.points[0].time).toBe(new Date(30000).toISOString());
  expect(after.history.points[0].produced).toBe(0);
  expect(after.history.points[0].errors).toBe(0);
  expect(after.history.points[0].lag).toBe(null);
});

test('markLagUnknown keeps past lag, carries null past window, and recovers on new batch', () => {
  let t = 0;
  const metrics = new BridgeMetrics({ now: () => t });
  metrics.recordBatch(0, '10', '5');

  t = 5000;
  metrics.markLagUnknown();

  t = 10000;
  const afterStop = metrics.snapshot({ running: false });
  expect(afterStop.history.points.map((p) => p.lag)).toStrictEqual([5, null, null]);

  // Advance past 180 buckets so the marked bucket is pruned.
  t = 10000 + 185 * 5000;
  const afterPrune = metrics.snapshot({ running: false });
  expect(afterPrune.history.points.length).toBe(180);
  expect(afterPrune.history.points.every((p) => p.lag === null)).toBe(true);

  metrics.recordBatch(0, '12', '8');
  const afterResume = metrics.snapshot({ running: true });
  expect(afterResume.history.points[afterResume.history.points.length - 1].lag).toBe(4);
});
