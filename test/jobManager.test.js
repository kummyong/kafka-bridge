const EventEmitter = require('events');
const KafkaBridge = require('../bridge');
const { JobManager } = require('../jobManager');

function clone(value) {
  return value === undefined ? undefined : JSON.parse(JSON.stringify(value));
}

function makeClusters() {
  return {
    source: {
      brokers: ['Broker-A:9092'],
      clientId: 'src-client',
      ssl: false,
      sasl: { mechanism: 'plain', username: 'u', password: 'p' },
    },
    target: {
      brokers: ['Broker-B:9092'],
      clientId: 'tgt-client',
      ssl: true,
      sasl: { mechanism: 'plain', username: 'u2', password: 'p2' },
    },
  };
}

function createFakeStore({ clusters = makeClusters(), jobs = [] } = {}) {
  let savedClusters = clone(clusters);
  let savedJobs = clone(jobs);
  let nextId = savedJobs.length + 1;

  function findIndex(id) {
    const idx = savedJobs.findIndex((j) => j.id === id);
    if (idx === -1) {
      throw Object.assign(new Error('작업을 찾을 수 없습니다.'), { status: 404 });
    }
    return idx;
  }

  return {
    load: jest.fn(),
    getClusters: jest.fn(() => clone(savedClusters)),
    saveClusters: jest.fn((raw) => {
      savedClusters = clone(raw);
      return clone(savedClusters);
    }),
    listJobs: jest.fn(() => clone(savedJobs)),
    getJob: jest.fn((id) => clone(savedJobs[findIndex(id)])),
    createJob: jest.fn((raw) => {
      const job = {
        id: raw.id || `job-${nextId++}`,
        name: raw.name || 'unnamed',
        sourceTopic: raw.sourceTopic || 'src',
        targetTopic: raw.targetTopic || 'tgt',
        groupId: raw.groupId || 'grp',
        startFrom: raw.startFrom || 'latest',
        catchUpLimit: raw.catchUpLimit ?? 1000,
        preserveTimestamp: Boolean(raw.preserveTimestamp),
        preservePartition: Boolean(raw.preservePartition),
        autoStart: Boolean(raw.autoStart),
      };
      savedJobs.push(job);
      return clone(job);
    }),
    updateJob: jest.fn((id, raw) => {
      const idx = findIndex(id);
      savedJobs[idx] = { ...savedJobs[idx], ...clone(raw), id };
      return clone(savedJobs[idx]);
    }),
    deleteJob: jest.fn((id) => {
      const idx = findIndex(id);
      savedJobs.splice(idx, 1);
    }),
  };
}

class FakeBridge extends EventEmitter {
  constructor() {
    super();
    this.status = 'stopped';
    this.stats = { consumed: 0, produced: 0, errors: 0, startedAt: null };
    this.lastError = null;
    this.ratePerSec = 0;
    this.lag = null;
    this.lastForwardedAt = null;
    this.connections = { source: 'disconnected', target: 'disconnected' };
    this.partitions = [];
    this.history = { intervalMs: 5000, points: [] };
    this.messages = [];
    this.start = jest.fn(async () => {
      this.status = 'starting';
      await Promise.resolve();
      this.status = 'running';
    });
    this.stop = jest.fn(async () => {
      this.status = 'stopped';
    });
  }

  getStatus() {
    return {
      status: this.status,
      stats: { ...this.stats },
      lastError: this.lastError,
    };
  }

  getMetrics() {
    return {
      status: this.status,
      stats: { ...this.stats },
      lastError: this.lastError,
      ratePerSec: this.ratePerSec,
      lag: this.lag,
      lastForwardedAt: this.lastForwardedAt,
      connections: { ...this.connections },
      partitions: [...this.partitions],
      history: Array.isArray(this.history)
        ? [...this.history]
        : {
            intervalMs: this.history?.intervalMs ?? 5000,
            points: Array.isArray(this.history?.points) ? [...this.history.points] : [],
          },
    };
  }

  getRecentMessages() {
    return [...this.messages];
  }
}

function makeSetup(options) {
  const bridges = [];
  const createBridge = jest.fn(() => {
    const b = new FakeBridge();
    bridges.push(b);
    return b;
  });
  const store = createFakeStore(options);
  const manager = new JobManager({ store, createBridge });
  return { manager, store, bridges, createBridge };
}

test('lazily creates job bridge without starting on create/update/query', () => {
  const { manager, bridges } = makeSetup();
  expect(bridges).toHaveLength(0);

  const job = manager.createJob({ id: 'j1', name: 'Job 1', autoStart: true });
  manager.updateJob(job.id, { name: 'Job 1 Updated' });
  expect(manager.listJobs()).toHaveLength(1);
  expect(bridges).toHaveLength(0);

  const b = manager.getBridge(job.id);
  expect(bridges).toHaveLength(1);
  expect(manager.getBridge(job.id)).toBe(b);
  manager.getMetrics(job.id);
  manager.getMessages(job.id);
  manager.getLogs(job.id);

  expect(b.start).not.toHaveBeenCalled();
});

test('throws 404 from store for unknown job across job-scoped methods', async () => {
  const { manager } = makeSetup();
  expect(() => manager.getBridge('missing')).toThrow(expect.objectContaining({ status: 404 }));
  expect(() => manager.getMetrics('missing')).toThrow(expect.objectContaining({ status: 404 }));
  expect(() => manager.getMessages('missing')).toThrow(expect.objectContaining({ status: 404 }));
  expect(() => manager.getLogs('missing')).toThrow(expect.objectContaining({ status: 404 }));
  await expect(manager.start('missing')).rejects.toMatchObject({ status: 404 });
  await expect(manager.stop('missing')).rejects.toMatchObject({ status: 404 });
  expect(() => manager.updateJob('missing', { name: 'x' })).toThrow(expect.objectContaining({ status: 404 }));
  await expect(manager.deleteJob('missing')).rejects.toMatchObject({ status: 404 });
});

test('buffers up to 300 logs per job and prefixes emitted log with cached job name', () => {
  const { manager, store } = makeSetup({
    jobs: [{ id: 'j1', name: 'Alpha', sourceTopic: 'a', targetTopic: 'b', groupId: 'g', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const emitted = [];
  manager.on('log', (line) => emitted.push(line));

  const b = manager.getBridge('j1');
  for (let i = 1; i <= 305; i++) {
    b.emit('log', `line-${i}`);
  }
  const logs = manager.getLogs('j1');
  expect(logs).toHaveLength(300);
  expect(logs[0]).toBe('line-6');
  expect(logs[299]).toBe('line-305');
  expect(emitted[0]).toBe('[Alpha] line-1');

  manager.updateJob('j1', { name: 'Beta' });
  store.getJob.mockImplementation(() => {
    throw new Error('store boom');
  });
  expect(() => b.emit('log', 'after-rename')).not.toThrow();
  expect(emitted[emitted.length - 1]).toBe('[Beta] after-rename');
});

test('listJobs keeps store order and merges runtime metrics', () => {
  const { manager } = makeSetup({
    jobs: [
      { id: 'j1', name: 'One', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false },
      { id: 'j2', name: 'Two', sourceTopic: 'c', targetTopic: 'd', groupId: 'g2', startFrom: 'earliest', preserveTimestamp: true, preservePartition: true, autoStart: false },
    ],
  });
  const b1 = manager.getBridge('j1');
  b1.status = 'running';
  b1.lastError = null;
  b1.stats.produced = 42;
  b1.stats.errors = 1;
  b1.ratePerSec = 5.5;
  b1.lag = 10;
  b1.connections = { source: 'connected', target: 'connected' };

  const list = manager.listJobs();
  expect(list.map((j) => j.id)).toEqual(['j1', 'j2']);
  expect(list[0]).toMatchObject({
    id: 'j1',
    name: 'One',
    status: 'running',
    lastError: null,
    produced: 42,
    errors: 1,
    ratePerSec: 5.5,
    lag: 10,
    connections: { source: 'connected', target: 'connected' },
    recentRates: [],
  });
  expect(list[1]).toMatchObject({
    id: 'j2',
    name: 'Two',
    status: 'stopped',
    lastError: null,
    produced: 0,
    errors: 0,
    ratePerSec: 0,
    lag: null,
    connections: { source: 'disconnected', target: 'disconnected' },
    recentRates: [],
  });

  b1.lag = null;
  expect(manager.listJobs()[0].lag).toBeNull();
});

test('start forwards startFrom and catchUpLimit and listJobs exposes catchUpActive', async () => {
  const { manager, store, bridges, createBridge } = makeSetup();
  const job = store.createJob({
    sourceTopic: 'orders',
    targetTopic: 'orders-out',
    startFrom: 'earliest',
    catchUpLimit: 500
  });

  await manager.start(job.id);
  expect(createBridge).toHaveBeenCalledTimes(1);
  expect(bridges[0].start).toHaveBeenCalledWith(expect.any(Object), {
    startFrom: 'earliest',
    catchUpLimit: 500
  });

  const baseGetMetrics = bridges[0].getMetrics.bind(bridges[0]);

  bridges[0].getMetrics = () => ({ ...baseGetMetrics(), catchUp: { active: true } });
  expect(manager.listJobs().find((j) => j.id === job.id).catchUpActive).toBe(true);

  bridges[0].getMetrics = () => ({ ...baseGetMetrics(), catchUp: { active: false } });
  expect(manager.listJobs().find((j) => j.id === job.id).catchUpActive).toBe(false);

  bridges[0].getMetrics = () => ({ ...baseGetMetrics(), catchUp: undefined });
  expect(manager.listJobs().find((j) => j.id === job.id).catchUpActive).toBe(false);
});

test('listJobs computes up to 24 finished recentRates rounded to 2 decimals', () => {
  const { manager } = makeSetup({
    jobs: [
      { id: 'j1', name: 'One', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false },
      { id: 'j2', name: 'Two', sourceTopic: 'c', targetTopic: 'd', groupId: 'g2', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false },
    ],
  });

  expect(manager.listJobs()[1].recentRates).toEqual([]);

  const b1 = manager.getBridge('j1');
  b1.history = {
    intervalMs: 5000,
    points: [{ time: 1000, produced: 10, errors: 0, lag: 0 }],
  };
  expect(manager.listJobs()[0].recentRates).toEqual([]);

  const points = [];
  for (let i = 1; i <= 26; i++) {
    points.push({ time: i * 5000, produced: i, errors: 0, lag: 0 });
  }
  points[2].produced = 7;
  points.push({ time: 27 * 5000, produced: 999, errors: 0, lag: 0 });
  b1.history = { intervalMs: 3000, points };

  const rates = manager.listJobs()[0].recentRates;
  expect(rates).toHaveLength(24);
  expect(rates[0]).toBe(2.33);
  expect(rates[23]).toBe(8.67);
});

test('updateJob, deleteJob, and saveClusters block with 409 when active', async () => {
  const { manager } = makeSetup({
    jobs: [{ id: 'j1', name: 'One', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const b = manager.getBridge('j1');

  for (const activeStatus of ['starting', 'running', 'stopping']) {
    b.status = activeStatus;
    expect(() => manager.updateJob('j1', { name: 'X' })).toThrow(expect.objectContaining({ status: 409, message: '작업을 먼저 중지하세요.' }));
    await expect(manager.deleteJob('j1')).rejects.toMatchObject({ status: 409, message: '작업을 먼저 중지하세요.' });
    expect(() => manager.saveClusters(makeClusters())).toThrow(expect.objectContaining({ status: 409, message: '실행 중인 작업을 모두 중지한 뒤 바꾸세요.' }));
  }

  b.status = 'error';
  expect(() => manager.saveClusters(makeClusters())).not.toThrow();
  expect(() => manager.updateJob('j1', { name: 'Renamed' })).not.toThrow();
});

test('deleteJob stops bridge, cleans up memory, and blocks restart during cleanup', async () => {
  const { manager } = makeSetup({
    jobs: [{ id: 'j1', name: 'One', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const b = manager.getBridge('j1');
  let resolveStop;
  b.stop.mockImplementation(() => new Promise((resolve) => { resolveStop = resolve; }));

  const delPromise = manager.deleteJob('j1');
  await expect(manager.start('j1')).rejects.toMatchObject({ status: 404 });
  resolveStop();
  await delPromise;

  expect(b.stop).toHaveBeenCalledTimes(1);
  expect(manager.listJobs()).toEqual([]);
});

test('start validates clusters, self-loop, active state, config, synchronous starting, and error propagation', async () => {
  const noCluster = makeSetup({
    clusters: { source: null, target: null },
    jobs: [{ id: 'j1', name: 'One', sourceTopic: 't1', targetTopic: 't2', groupId: 'g1', startFrom: 'earliest', preserveTimestamp: true, preservePartition: false, autoStart: false }],
  });
  await expect(noCluster.manager.start('j1')).rejects.toMatchObject({ status: 400 });

  const selfLoop = makeSetup({
    clusters: {
      source: { brokers: ['LOCALHOST:9092'], clientId: 's', ssl: false, sasl: { mechanism: '', username: '', password: '' } },
      target: { brokers: ['other:9092', 'localhost:9092'], clientId: 't', ssl: false, sasl: { mechanism: '', username: '', password: '' } },
    },
    jobs: [{ id: 'j1', name: 'Loop', sourceTopic: 'same', targetTopic: 'same', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  await expect(selfLoop.manager.start('j1')).rejects.toMatchObject({ status: 400 });

  const ok = makeSetup({
    jobs: [{ id: 'j1', name: 'One', sourceTopic: 'src-t', targetTopic: 'tgt-t', groupId: 'grp-1', startFrom: 'earliest', preserveTimestamp: true, preservePartition: true, autoStart: false }],
  });
  const b = ok.manager.getBridge('j1');
  const startPromise = ok.manager.start('j1');
  expect(b.status).toBe('starting');
  expect(b.start).toHaveBeenCalledWith(
    {
      source: {
        brokers: ['Broker-A:9092'],
        clientId: 'src-client',
        ssl: false,
        sasl: { mechanism: 'plain', username: 'u', password: 'p' },
        topic: 'src-t',
        groupId: 'grp-1',
      },
      target: {
        brokers: ['Broker-B:9092'],
        clientId: 'tgt-client',
        ssl: true,
        sasl: { mechanism: 'plain', username: 'u2', password: 'p2' },
        topic: 'tgt-t',
        preserveTimestamp: true,
        preservePartition: true,
      },
    },
    { startFrom: 'earliest' }
  );
  const status = await startPromise;
  expect(status.status).toBe('running');
  await expect(ok.manager.start('j1')).rejects.toMatchObject({ status: 409 });

  const fail = makeSetup({
    jobs: [{ id: 'j1', name: 'Fail', sourceTopic: 'a', targetTopic: 'b', groupId: 'g', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const bf = fail.manager.getBridge('j1');
  const boom = new Error('kafka down');
  bf.start.mockImplementation(async () => {
    bf.status = 'starting';
    await Promise.resolve();
    bf.status = 'stopped';
    throw boom;
  });
  await expect(fail.manager.start('j1')).rejects.toBe(boom);
});

test('restarting from error stops first, blocks concurrent operations via busy, and honors cancel on stop', async () => {
  const { manager } = makeSetup({
    jobs: [{ id: 'j1', name: 'Err', sourceTopic: 'a', targetTopic: 'b', groupId: 'g', startFrom: 'resume', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const b = manager.getBridge('j1');
  b.status = 'error';

  let resolveStop;
  b.stop.mockImplementation(() => new Promise((resolve) => { resolveStop = resolve; }));

  const restartPromise = manager.start('j1');
  expect(b.stop).toHaveBeenCalledTimes(1);
  expect(b.start).not.toHaveBeenCalled();

  await expect(manager.start('j1')).rejects.toMatchObject({ status: 409 });
  expect(() => manager.updateJob('j1', { name: 'X' })).toThrow(expect.objectContaining({ status: 409 }));
  await expect(manager.deleteJob('j1')).rejects.toMatchObject({ status: 409 });
  expect(() => manager.saveClusters(makeClusters())).toThrow(expect.objectContaining({ status: 409 }));

  resolveStop();
  await restartPromise;
  expect(b.start).toHaveBeenCalledTimes(1);

  // Cancel while stopping before restart
  b.status = 'error';
  b.start.mockClear();
  b.stop.mockImplementation(() => new Promise((resolve) => { resolveStop = resolve; }));

  const restart2 = manager.start('j1');
  const stopPromise = manager.stop('j1');
  resolveStop();
  await expect(restart2).rejects.toMatchObject({ status: 409, message: '시작이 취소되었습니다.' });
  await stopPromise;
  expect(b.start).not.toHaveBeenCalled();
});

test('stopAll stops all created bridges concurrently even if one fails, and blocks new starts', async () => {
  const { manager } = makeSetup({
    jobs: [
      { id: 'j1', name: 'One', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false },
      { id: 'j2', name: 'Two', sourceTopic: 'c', targetTopic: 'd', groupId: 'g2', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false },
    ],
  });
  const b1 = manager.getBridge('j1');
  const b2 = manager.getBridge('j2');
  b1.status = 'running';
  b2.status = 'running';
  b1.stop.mockRejectedValue(new Error('stop failed'));

  await expect(manager.stopAll()).resolves.toBeUndefined();
  expect(b1.stop).toHaveBeenCalledTimes(1);
  expect(b2.stop).toHaveBeenCalledTimes(1);
  expect(b2.status).toBe('stopped');
  await expect(manager.start('j1')).rejects.toMatchObject({ status: 409 });
});

test('autoStart starts only autoStart jobs sequentially with resume and continues on error', async () => {
  const { manager } = makeSetup({
    jobs: [
      { id: 'j1', name: 'AutoFail', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: true },
      { id: 'j2', name: 'Manual', sourceTopic: 'c', targetTopic: 'd', groupId: 'g2', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false },
      { id: 'j3', name: 'AutoOk', sourceTopic: 'e', targetTopic: 'f', groupId: 'g3', startFrom: 'earliest', preserveTimestamp: false, preservePartition: false, autoStart: true },
    ],
  });
  const order = [];
  const logs = [];
  manager.on('log', (line) => logs.push(line));

  const b1 = manager.getBridge('j1');
  const b2 = manager.getBridge('j2');
  const b3 = manager.getBridge('j3');

  b1.start.mockImplementation(async (_cfg, opts) => {
    order.push(`j1:${opts.startFrom}`);
    throw new Error('boom1');
  });
  b3.start.mockImplementation(async (_cfg, opts) => {
    order.push(`j3:${opts.startFrom}`);
    b3.status = 'running';
  });

  await manager.autoStart();
  expect(order).toEqual(['j1:resume', 'j3:resume']);
  expect(b2.start).not.toHaveBeenCalled();
  expect(b3.status).toBe('running');
  expect(logs.some((line) => line.includes('[AutoFail]') && line.includes('boom1'))).toBe(true);
});

test('overlapping stop calls invoke bridge.stop once synchronously, block mutations until settled, and recover on rejection', async () => {
  const { manager } = makeSetup({
    jobs: [{ id: 'j1', name: 'One', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const b = manager.getBridge('j1');
  b.status = 'running';

  let resolveStop;
  b.stop.mockImplementation(() => {
    b.status = 'stopped';
    return new Promise((resolve) => { resolveStop = resolve; });
  });

  const p1 = manager.stop('j1');
  expect(b.stop).toHaveBeenCalledTimes(1);
  const p2 = manager.stop('j1');
  expect(b.stop).toHaveBeenCalledTimes(1);

  await expect(manager.start('j1')).rejects.toMatchObject({ status: 409 });
  expect(() => manager.updateJob('j1', { name: 'X' })).toThrow(expect.objectContaining({ status: 409 }));
  await expect(manager.deleteJob('j1')).rejects.toMatchObject({ status: 409 });
  expect(() => manager.saveClusters(makeClusters())).toThrow(expect.objectContaining({ status: 409 }));

  resolveStop();
  await Promise.all([p1, p2]);

  b.start.mockImplementation(async () => {
    b.status = 'running';
  });
  const st = await manager.start('j1');
  expect(st.status).toBe('running');

  const stopErr = new Error('stop boom');
  b.stop.mockImplementationOnce(() => {
    throw stopErr;
  });
  await expect(manager.stop('j1')).rejects.toBe(stopErr);

  b.stop.mockImplementationOnce(async () => {
    b.status = 'stopped';
  });
  const finalSt = await manager.stop('j1');
  expect(finalSt.status).toBe('stopped');
});

test('covers deleting start guard, error cleanup failure and stopAll cancel, default createBridge, and autoStart shutdown', async () => {
  const defaultStore = createFakeStore({
    jobs: [{ id: 'j1', name: 'Real', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const realManager = new JobManager({ store: defaultStore });
  const realJobBridge = realManager.getBridge('j1');
  expect(realJobBridge).toBeInstanceOf(KafkaBridge);
  expect(realJobBridge.status).toBe('stopped');

  // Start during delete cleanup rejects with 409 (if store still resolves) or 404
  const delSetup = makeSetup({
    jobs: [{ id: 'j1', name: 'Del', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const bd = delSetup.manager.getBridge('j1');
  let resolveDelStop;
  bd.stop.mockImplementation(() => new Promise((resolve) => { resolveDelStop = resolve; }));
  const origGetJob = delSetup.store.getJob.getMockImplementation();
  delSetup.store.getJob.mockImplementation(() => ({
    id: 'j1', name: 'Del', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false,
  }));
  const delP = delSetup.manager.deleteJob('j1');
  await expect(delSetup.manager.start('j1')).rejects.toMatchObject({ status: expect.any(Number) });
  try {
    await delSetup.manager.start('j1');
  } catch (err) {
    expect([404, 409]).toContain(err.status);
  }
  delSetup.store.getJob.mockImplementation(origGetJob);
  resolveDelStop();
  await delP;

  // Error cleanup failure propagates and allows retry; stopAll during error cleanup cancels start
  const errSetup = makeSetup({
    jobs: [{ id: 'j1', name: 'Err', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: false }],
  });
  const be = errSetup.manager.getBridge('j1');
  be.status = 'error';
  const cleanErr = new Error('cleanup failed');
  be.stop.mockRejectedValueOnce(cleanErr);
  await expect(errSetup.manager.start('j1')).rejects.toBe(cleanErr);
  expect(be.start).not.toHaveBeenCalled();

  be.stop.mockImplementationOnce(async () => {
    be.status = 'stopped';
  });
  await expect(errSetup.manager.start('j1')).resolves.toMatchObject({ status: 'running' });
  expect(be.start).toHaveBeenCalledTimes(1);

  be.status = 'error';
  be.start.mockClear();
  let resolveErrStop;
  be.stop.mockImplementationOnce(() => new Promise((resolve) => { resolveErrStop = resolve; }));
  const startDuringShutdown = errSetup.manager.start('j1');
  const stopAllP = errSetup.manager.stopAll();
  resolveErrStop();
  await expect(startDuringShutdown).rejects.toMatchObject({ status: 409 });
  await stopAllP;
  expect(be.start).not.toHaveBeenCalled();

  // autoStart stops launching subsequent jobs when stopAll runs mid-flight
  const autoSetup = makeSetup({
    jobs: [
      { id: 'j1', name: 'First', sourceTopic: 'a', targetTopic: 'b', groupId: 'g1', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: true },
      { id: 'j2', name: 'Second', sourceTopic: 'c', targetTopic: 'd', groupId: 'g2', startFrom: 'latest', preserveTimestamp: false, preservePartition: false, autoStart: true },
    ],
  });
  const ba1 = autoSetup.manager.getBridge('j1');
  const ba2 = autoSetup.manager.getBridge('j2');
  ba1.start.mockImplementation(async () => {
    ba1.status = 'running';
    await autoSetup.manager.stopAll();
  });
  await autoSetup.manager.autoStart();
  expect(ba1.start).toHaveBeenCalledTimes(1);
  expect(ba2.start).not.toHaveBeenCalled();
});
