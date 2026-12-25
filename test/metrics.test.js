const MetricsCollector = require('../metrics');

function makeBridge(overrides = {}) {
  return {
    status: 'running',
    stats: { consumed: 0, produced: 0, errors: 0, startedAt: null },
    route: { source: 'orders', target: 'orders-mirror', groupId: 'g1' },
    fetchLag: jest.fn().mockResolvedValue([
      { partition: 0, committed: '5', end: '10', lag: 5 },
      { partition: 1, committed: null, end: '3', lag: null },
    ]),
    getStatus() {
      return { status: this.status, stats: this.stats, lastError: null };
    },
    ...overrides,
  };
}

describe('MetricsCollector', () => {
  let bridge;
  let metrics;

  beforeEach(() => {
    jest.useFakeTimers();
    bridge = makeBridge();
    metrics = new MetricsCollector(bridge);
  });

  afterEach(() => {
    metrics.stop();
    jest.useRealTimers();
  });

  test('samples per-second rate and errors per interval from cumulative counters', () => {
    metrics.start();
    bridge.stats.produced = 50;
    jest.advanceTimersByTime(5000);
    bridge.stats.produced = 60;
    bridge.stats.errors = 3;
    jest.advanceTimersByTime(5000);
    expect(metrics.samples.map(({ rate, errors }) => ({ rate, errors }))).toEqual([
      { rate: 10, errors: 0 },
      { rate: 2, errors: 3 },
    ]);
  });

  test('start() twice does not double the timers, and stop() ends sampling', () => {
    metrics.start();
    metrics.start();
    jest.advanceTimersByTime(5000);
    expect(metrics.samples).toHaveLength(1);
    metrics.stop();
    jest.advanceTimersByTime(20000);
    expect(metrics.samples).toHaveLength(1);
  });

  test('counts from zero after a restart, even if the new counters are already higher', () => {
    metrics.start();
    bridge.stats.produced = 10;
    jest.advanceTimersByTime(5000);
    bridge.stats = { consumed: 100, produced: 100, errors: 0, startedAt: null };
    jest.advanceTimersByTime(5000);
    expect(metrics.samples[1].rate).toBe(20);
  });

  test('records gaps while stopped but keeps the final messages of a run', () => {
    metrics.start();
    bridge.stats.produced = 5;
    bridge.status = 'stopped';
    jest.advanceTimersByTime(10000);
    expect(metrics.samples.map((s) => s.rate)).toEqual([1, null]);
    expect(metrics.samples[1]).toMatchObject({ errors: null, lag: null });
  });

  test('ignores a sample when the clock moves backwards', () => {
    jest.setSystemTime(Date.now() - 60000);
    metrics.sample();
    expect(metrics.samples).toEqual([]);
  });

  test('keeps one hour of samples', () => {
    metrics.start();
    jest.advanceTimersByTime(61 * 60 * 1000);
    expect(metrics.samples).toHaveLength(720);
  });

  test('totals lag over partitions with a known offset', async () => {
    await metrics.pollLag();
    metrics.start();
    jest.advanceTimersByTime(5000);
    expect(metrics.samples[0].lag).toBe(5);
    expect(metrics.snapshot().lag.partitions).toHaveLength(2);
  });

  test('reports lag as unknown once the reading is stale', async () => {
    await metrics.pollLag();
    jest.advanceTimersByTime(30001);
    expect(metrics.snapshot().lag).toBeNull();
  });

  test('does not overlap lag requests', async () => {
    let finish;
    bridge.fetchLag.mockReturnValueOnce(new Promise((resolve) => { finish = resolve; }));
    const first = metrics.pollLag();
    await metrics.pollLag();
    expect(bridge.fetchLag).toHaveBeenCalledTimes(1);
    finish([]);
    await first;
    await metrics.pollLag();
    expect(bridge.fetchLag).toHaveBeenCalledTimes(2);
  });

  test('exposes a lag failure and clears it on the next success', async () => {
    bridge.fetchLag.mockRejectedValueOnce(new Error('not authorized'));
    await metrics.pollLag();
    expect(metrics.snapshot()).toMatchObject({ lag: null, lagError: 'not authorized' });
    await metrics.pollLag();
    expect(metrics.snapshot()).toMatchObject({ lag: { total: 5 }, lagError: null });
  });

  test.each([
    ['success', Promise.resolve([{ partition: 0, lag: 99 }])],
    ['failure', Promise.reject(new Error('closed'))],
  ])('drops a lag %s that belongs to a previous run', async (_, result) => {
    bridge.fetchLag.mockReturnValueOnce(result);
    const pending = metrics.pollLag();
    bridge.stats = { consumed: 0, produced: 0, errors: 0, startedAt: null };
    await pending;
    expect(metrics.snapshot()).toMatchObject({ lag: null, lagError: null });
  });

  test('does not query lag, and shows none, while the bridge is not running', async () => {
    await metrics.pollLag();
    bridge.status = 'stopped';
    expect(metrics.snapshot()).toMatchObject({ lag: null, lagError: null });
    await metrics.pollLag();
    expect(bridge.fetchLag).toHaveBeenCalledTimes(1);
    expect(metrics.lag).toBeNull();
  });

  test('snapshot() limits samples to the requested window', () => {
    metrics.start();
    jest.advanceTimersByTime(10 * 60 * 1000);
    expect(metrics.snapshot().samples).toHaveLength(120);
    expect(metrics.snapshot(5).samples).toHaveLength(61);
  });
});
