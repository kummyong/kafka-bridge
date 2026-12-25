const fs = require('fs');
const os = require('os');
const path = require('path');
const EventEmitter = require('events');
const request = require('supertest');
const { JobStore } = require('../jobStore');
const { JobManager } = require('../jobManager');
const { createApp } = require('../app');

function makeFakeBridge(overrides = {}) {
  const bridge = new EventEmitter();
  bridge.status = 'stopped';
  const state = {
    lastError: null,
    stats: { consumed: 0, produced: 0, errors: 0, startedAt: null },
  };
  bridge.start = jest.fn(async () => {
    bridge.status = 'starting';
    bridge.status = 'running';
    state.stats.startedAt = '2026-01-01T00:00:00.000Z';
  });
  bridge.stop = jest.fn(async () => {
    bridge.status = 'stopping';
    bridge.status = 'stopped';
  });
  bridge.getStatus = jest.fn(() => ({
    status: bridge.status,
    stats: { ...state.stats },
    lastError: state.lastError,
  }));
  bridge.getMetrics = jest.fn(() => ({
    status: bridge.status,
    stats: { ...state.stats },
    lastError: state.lastError,
    ratePerSec: 0,
    lag: bridge.status === 'running' ? 0 : null,
    lastForwardedAt: null,
    connections: {
      source: bridge.status === 'running' ? 'connected' : 'disconnected',
      target: bridge.status === 'running' ? 'connected' : 'disconnected',
    },
    partitions: [],
    history: { intervalMs: 5000, points: [] },
  }));
  bridge.getRecentMessages = jest.fn(() => []);
  return Object.assign(bridge, overrides);
}

function setup({ createBridge = () => makeFakeBridge(), staticDir, auth } = {}) {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'kafka-bridge-app-test-'));
  const configPath = path.join(tmpDir, 'config.json');
  const store = new JobStore(configPath);
  const bridges = [];
  const manager = new JobManager({
    store,
    createBridge: () => {
      const b = createBridge(bridges.length);
      bridges.push(b);
      return b;
    },
  });
  const app = createApp({ manager, staticDir, auth });
  return { tmpDir, configPath, store, manager, bridges, app };
}

const validClusters = {
  source: { brokers: 'localhost:9092', clientId: 'src', ssl: true, sasl: { mechanism: 'plain', username: 'u', password: 'secret' } },
  target: { brokers: 'localhost:9093', clientId: 'dst', ssl: false, sasl: { mechanism: 'none', username: '', password: '' } },
};

describe('clusters and jobs API', () => {
  let ctx;

  beforeEach(() => {
    ctx = setup();
  });

  afterEach(() => {
    fs.rmSync(ctx.tmpDir, { recursive: true, force: true });
  });

  test('GET /api/clusters returns nulls before saving', async () => {
    const res = await request(ctx.app).get('/api/clusters');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ source: null, target: null });
  });

  test('PUT /api/clusters saves clusters and masks passwords', async () => {
    const putRes = await request(ctx.app).put('/api/clusters').send(validClusters);
    expect(putRes.status).toBe(200);
    expect(putRes.body.source.sasl).toEqual({
      mechanism: 'plain',
      username: 'u',
      password: '',
      hasPassword: true,
    });
    expect(JSON.stringify(putRes.body)).not.toContain('secret');

    const getRes = await request(ctx.app).get('/api/clusters');
    expect(getRes.status).toBe(200);
    expect(JSON.stringify(getRes.body)).not.toContain('secret');
    expect(getRes.body.source.sasl.hasPassword).toBe(true);
    expect(getRes.body.target.sasl.hasPassword).toBe(false);

    const onDisk = JSON.parse(fs.readFileSync(ctx.configPath, 'utf-8'));
    expect(onDisk.clusters.source.sasl.password).toBe('secret');
  });

  test('CRUD /api/jobs works without starting any bridge', async () => {
    await request(ctx.app).put('/api/clusters').send(validClusters);

    const listEmpty = await request(ctx.app).get('/api/jobs');
    expect(listEmpty.status).toBe(200);
    expect(listEmpty.body.jobs).toEqual([]);

    const createRes = await request(ctx.app).post('/api/jobs').send({
      name: 'Orders',
      sourceTopic: 'orders',
      targetTopic: 'orders-b',
      groupId: 'g-orders',
      startFrom: 'latest',
    });
    expect(createRes.status).toBe(201);
    const jobId = createRes.body.job.id;
    expect(createRes.body.job.name).toBe('Orders');
    expect(JSON.stringify(createRes.body)).not.toContain('secret');

    const updateRes = await request(ctx.app).put(`/api/jobs/${jobId}`).send({
      name: 'Orders v2',
      sourceTopic: 'orders-2',
      targetTopic: 'orders-b2',
      groupId: 'g-orders',
    });
    expect(updateRes.status).toBe(200);
    expect(updateRes.body.job.name).toBe('Orders v2');

    const listRes = await request(ctx.app).get('/api/jobs');
    expect(listRes.body.jobs).toHaveLength(1);
    expect(listRes.body.jobs[0].sourceTopic).toBe('orders-2');

    const deleteRes = await request(ctx.app).delete(`/api/jobs/${jobId}`);
    expect(deleteRes.status).toBe(200);
    expect(deleteRes.body).toEqual({ ok: true });

    for (const bridge of ctx.bridges) {
      expect(bridge.start).not.toHaveBeenCalled();
    }
  });

  test('duplicate groupId returns 409', async () => {
    await request(ctx.app).post('/api/jobs').send({
      name: 'Job 1',
      sourceTopic: 't1',
      targetTopic: 't1-b',
      groupId: 'dup-group',
    });
    const res = await request(ctx.app).post('/api/jobs').send({
      name: 'Job 2',
      sourceTopic: 't2',
      targetTopic: 't2-b',
      groupId: 'dup-group',
    });
    expect(res.status).toBe(409);
    expect(res.body.error).toBeTruthy();
  });

  test('missing job id returns 404 across job routes', async () => {
    const getMetrics = await request(ctx.app).get('/api/jobs/missing/metrics');
    expect(getMetrics.status).toBe(404);
    const startRes = await request(ctx.app).post('/api/jobs/missing/start');
    expect(startRes.status).toBe(404);
    const stopRes = await request(ctx.app).post('/api/jobs/missing/stop');
    expect(stopRes.status).toBe(404);
    const delRes = await request(ctx.app).delete('/api/jobs/missing');
    expect(delRes.status).toBe(404);
  });

  test('two jobs start and stop independently and block edit/delete while running', async () => {
    await request(ctx.app).put('/api/clusters').send(validClusters);
    const j1 = (await request(ctx.app).post('/api/jobs').send({
      name: 'Job A',
      sourceTopic: 'a',
      targetTopic: 'a-out',
      groupId: 'g-a',
    })).body.job;
    const j2 = (await request(ctx.app).post('/api/jobs').send({
      name: 'Job B',
      sourceTopic: 'b',
      targetTopic: 'b-out',
      groupId: 'g-b',
    })).body.job;

    const start1 = await request(ctx.app).post(`/api/jobs/${j1.id}/start`);
    expect(start1.status).toBe(200);
    expect(start1.body.ok).toBe(true);
    expect(start1.body.status.status).toBe('running');
    expect(ctx.manager.getBridge(j2.id).getStatus().status).toBe('stopped');

    const editWhileRunning = await request(ctx.app).put(`/api/jobs/${j1.id}`).send({
      name: 'Job A2',
      sourceTopic: 'a',
      targetTopic: 'a-out',
      groupId: 'g-a',
    });
    expect(editWhileRunning.status).toBe(409);

    const delWhileRunning = await request(ctx.app).delete(`/api/jobs/${j1.id}`);
    expect(delWhileRunning.status).toBe(409);

    const start2 = await request(ctx.app).post(`/api/jobs/${j2.id}/start`);
    expect(start2.status).toBe(200);
    expect(start2.body.status.status).toBe('running');

    const stop1 = await request(ctx.app).post(`/api/jobs/${j1.id}/stop`);
    expect(stop1.status).toBe(200);
    expect(stop1.body.status.status).toBe('stopped');
    expect(ctx.manager.getBridge(j2.id).getStatus().status).toBe('running');

    const stop2 = await request(ctx.app).post(`/api/jobs/${j2.id}/stop`);
    expect(stop2.status).toBe(200);
    expect(stop2.body.status.status).toBe('stopped');
  });

  test('job metrics, messages, and logs endpoints return expected shapes', async () => {
    await request(ctx.app).put('/api/clusters').send(validClusters);
    const job = (await request(ctx.app).post('/api/jobs').send({
      name: 'Orders',
      sourceTopic: 'orders',
      targetTopic: 'orders-out',
      groupId: 'g-orders',
    })).body.job;

    const bridge = ctx.manager.getBridge(job.id);
    bridge.getRecentMessages.mockReturnValue([{ key: 'k1', value: 'v1', status: 'forwarded' }]);
    bridge.emit('log', 'connected');

    const metricsRes = await request(ctx.app).get(`/api/jobs/${job.id}/metrics`);
    expect(metricsRes.status).toBe(200);
    expect(metricsRes.body.status).toBe('stopped');

    const messagesRes = await request(ctx.app).get(`/api/jobs/${job.id}/messages`);
    expect(messagesRes.status).toBe(200);
    expect(messagesRes.body.messages).toEqual([{ key: 'k1', value: 'v1', status: 'forwarded' }]);

    const logsRes = await request(ctx.app).get(`/api/jobs/${job.id}/logs`);
    expect(logsRes.status).toBe(200);
    expect(logsRes.body.logs).toEqual(['connected']);
  });

  test('invalid JSON body returns 400', async () => {
    const res = await request(ctx.app)
      .post('/api/jobs')
      .set('Content-Type', 'application/json')
      .send('{broken json');
    expect(res.status).toBe(400);
    expect(res.body.error).toBeTruthy();
  });

  test('broken config.json returns 500 on GET clusters/jobs and POST jobs without overwriting file', async () => {
    fs.writeFileSync(ctx.configPath, 'not-json');

    const clustersRes = await request(ctx.app).get('/api/clusters');
    expect(clustersRes.status).toBe(500);
    expect(clustersRes.body.error).toBeTruthy();

    const jobsRes = await request(ctx.app).get('/api/jobs');
    expect(jobsRes.status).toBe(500);
    expect(jobsRes.body.error).toBeTruthy();

    const postRes = await request(ctx.app).post('/api/jobs').send({
      name: 'Orders',
      sourceTopic: 'orders',
      targetTopic: 'orders-out',
      groupId: 'g-orders',
    });
    expect(postRes.status).toBe(500);
    expect(postRes.body.error).toBeTruthy();
    expect(fs.readFileSync(ctx.configPath, 'utf-8')).toBe('not-json');
  });

  test('legacy config.json exposes job-1 on GET /api/jobs without modifying file or starting bridge, and start uses legacy groupId', async () => {
    const rawLegacy = JSON.stringify({
      source: {
        brokers: ['localhost:9092'],
        clientId: 'legacy-src',
        ssl: false,
        sasl: { mechanism: 'plain', username: 'u', password: 'pw' },
        topic: 'legacy-in',
        groupId: 'legacy-group-1',
        startFrom: 'earliest',
      },
      target: {
        brokers: ['localhost:9093'],
        clientId: 'legacy-dst',
        ssl: false,
        sasl: { mechanism: 'none', username: '', password: '' },
        topic: 'legacy-out',
        preserveTimestamp: true,
        preservePartition: false,
      },
    });
    fs.writeFileSync(ctx.configPath, rawLegacy);

    const jobsRes = await request(ctx.app).get('/api/jobs');
    expect(jobsRes.status).toBe(200);
    expect(jobsRes.body.jobs).toHaveLength(1);
    expect(jobsRes.body.jobs[0]).toMatchObject({
      id: 'job-1',
      sourceTopic: 'legacy-in',
      targetTopic: 'legacy-out',
      groupId: 'legacy-group-1',
      startFrom: 'earliest',
      preserveTimestamp: true,
      preservePartition: false,
      status: 'stopped',
    });
    expect(fs.readFileSync(ctx.configPath, 'utf-8')).toBe(rawLegacy);
    for (const b of ctx.bridges) {
      expect(b.start).not.toHaveBeenCalled();
    }

    const startRes = await request(ctx.app).post('/api/jobs/job-1/start');
    expect(startRes.status).toBe(200);
    const bridge = ctx.manager.getBridge('job-1');
    expect(bridge.start).toHaveBeenCalledTimes(1);
    expect(bridge.start.mock.calls[0][0].source.groupId).toBe('legacy-group-1');
  });

  test('POST /api/jobs/:id/start returns 400 when clusters are not configured', async () => {
    const job = (await request(ctx.app).post('/api/jobs').send({
      name: 'Orders',
      sourceTopic: 'orders',
      targetTopic: 'orders-out',
      groupId: 'g-orders',
    })).body.job;

    const res = await request(ctx.app).post(`/api/jobs/${job.id}/start`);
    expect(res.status).toBe(400);
    expect(res.body.error).toBeTruthy();
  });

  test('POST /api/jobs/:id/start returns 500 with error message when bridge start rejects', async () => {
    const failCtx = setup({
      createBridge: () => {
        const b = makeFakeBridge();
        b.start = jest.fn(async () => {
          throw new Error('conn fail');
        });
        return b;
      },
    });
    try {
      await request(failCtx.app).put('/api/clusters').send(validClusters);
      const job = (await request(failCtx.app).post('/api/jobs').send({
        name: 'Orders',
        sourceTopic: 'orders',
        targetTopic: 'orders-out',
        groupId: 'g-orders',
      })).body.job;

      const res = await request(failCtx.app).post(`/api/jobs/${job.id}/start`);
      expect(res.status).toBe(500);
      expect(res.body.error).toBe('conn fail');
    } finally {
      fs.rmSync(failCtx.tmpDir, { recursive: true, force: true });
    }
  });

  test('errors without message return default 500 text', async () => {
    jest.spyOn(ctx.store, 'getClusters').mockImplementation(() => {
      throw new Error('');
    });
    const errRes = await request(ctx.app).get('/api/clusters');
    expect(errRes.status).toBe(500);
    expect(errRes.body.error).toBe('서버 오류가 발생했습니다.');
  });

  test('removed legacy single-job endpoints return 404', async () => {
    expect((await request(ctx.app).get('/api/config')).status).toBe(404);
    expect((await request(ctx.app).post('/api/config').send({})).status).toBe(404);
    expect((await request(ctx.app).post('/api/start')).status).toBe(404);
    expect((await request(ctx.app).post('/api/stop')).status).toBe(404);
    expect((await request(ctx.app).get('/api/status')).status).toBe(404);
    expect((await request(ctx.app).get('/api/metrics')).status).toBe(404);
    expect((await request(ctx.app).get('/api/logs')).status).toBe(404);
    expect((await request(ctx.app).get('/api/messages')).status).toBe(404);
  });

  test('serves static files from staticDir when provided', async () => {
    const staticDir = fs.mkdtempSync(path.join(os.tmpdir(), 'kafka-bridge-static-'));
    fs.writeFileSync(path.join(staticDir, 'hello.txt'), 'hi there');
    const staticCtx = setup({ staticDir });
    try {
      const res = await request(staticCtx.app).get('/hello.txt');
      expect(res.status).toBe(200);
      expect(res.text).toBe('hi there');
    } finally {
      fs.rmSync(staticCtx.tmpDir, { recursive: true, force: true });
      fs.rmSync(staticDir, { recursive: true, force: true });
    }
  });
});

describe('basic auth', () => {
  const auth = { username: 'admin', password: 'pw' };
  const basic = (u, p) => 'Basic ' + Buffer.from(`${u}:${p}`).toString('base64');
  let ctx;

  beforeEach(() => {
    ctx = setup({ auth });
  });

  afterEach(() => {
    fs.rmSync(ctx.tmpDir, { recursive: true, force: true });
  });

  test('rejects requests without credentials', async () => {
    const res = await request(ctx.app).get('/api/jobs');
    expect(res.status).toBe(401);
    expect(res.headers['www-authenticate']).toMatch(/^Basic/);
  });

  test('rejects wrong credentials and malformed headers', async () => {
    for (const header of [
      basic('admin', 'nope'),
      basic('other', 'pw'),
      'Basic ' + Buffer.from('nocolon').toString('base64'),
      'Bearer x',
    ]) {
      const res = await request(ctx.app).get('/api/jobs').set('Authorization', header);
      expect(res.status).toBe(401);
    }
  });

  test('accepts correct credentials', async () => {
    const res = await request(ctx.app).get('/api/jobs').set('Authorization', basic('admin', 'pw'));
    expect(res.status).toBe(200);
  });

  test('auth is disabled when no credentials are configured', async () => {
    const openCtx = setup({ auth: { username: '', password: '' } });
    try {
      const res = await request(openCtx.app).get('/api/jobs');
      expect(res.status).toBe(200);
    } finally {
      fs.rmSync(openCtx.tmpDir, { recursive: true, force: true });
    }
  });
});
