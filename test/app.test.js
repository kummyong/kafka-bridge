const fs = require('fs');
const os = require('os');
const path = require('path');
const EventEmitter = require('events');
const request = require('supertest');
const { createApp, normalizeCluster, maskConfig } = require('../app');

function makeFakeBridge(overrides = {}) {
  const bridge = new EventEmitter();
  bridge.start = jest.fn().mockResolvedValue(undefined);
  bridge.stop = jest.fn().mockResolvedValue(undefined);
  bridge.getStatus = jest.fn().mockReturnValue({
    status: 'stopped',
    stats: { consumed: 0, produced: 0, errors: 0, startedAt: null },
    lastError: null,
  });
  bridge.getRecentMessages = jest.fn().mockReturnValue([]);
  return Object.assign(bridge, overrides);
}

const validPayload = {
  source: { brokers: 'localhost:9092', topic: 'orders' },
  target: { brokers: 'localhost:9093', topic: 'orders-mirror' },
};

describe('createApp', () => {
  let configPath;

  beforeEach(() => {
    configPath = path.join(os.tmpdir(), `kafka-bridge-test-${Date.now()}-${Math.random()}.json`);
  });

  afterEach(() => {
    if (fs.existsSync(configPath)) fs.unlinkSync(configPath);
  });

  test('GET /api/config returns an empty shell when no config file exists', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const res = await request(app).get('/api/config');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ source: {}, target: {} });
  });

  test('GET /api/config falls back to empty shell on invalid JSON', async () => {
    fs.writeFileSync(configPath, 'not-json');
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const res = await request(app).get('/api/config');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ source: {}, target: {} });
  });

  test('POST /api/config rejects when source or target missing', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const res = await request(app).post('/api/config').send({ source: {} });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/source and target/);
  });

  test('POST /api/config rejects when source brokers/topic missing', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const res = await request(app)
      .post('/api/config')
      .send({ source: {}, target: { brokers: 'localhost:9093', topic: 't' } });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/Source brokers/);
  });

  test('POST /api/config rejects when target brokers/topic missing', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const res = await request(app)
      .post('/api/config')
      .send({ source: { brokers: 'localhost:9092', topic: 'orders' }, target: {} });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/Target brokers/);
  });

  test('POST /api/config normalizes, persists, and echoes the config; GET reflects it', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const payload = {
      source: {
        brokers: ' localhost:9092 , localhost:9192 ',
        topic: 'orders',
        groupId: 'g1',
        startFrom: 'latest',
        ssl: true,
        sasl: { mechanism: 'plain', username: 'u', password: 'p' },
      },
      target: { brokers: 'localhost:9093', topic: 'orders-mirror' },
    };

    const postRes = await request(app).post('/api/config').send(payload);
    expect(postRes.status).toBe(200);
    expect(postRes.body.config.source.brokers).toEqual(['localhost:9092', 'localhost:9192']);
    expect(postRes.body.config.source.sasl.mechanism).toBe('plain');
    expect(postRes.body.config.target.sasl.mechanism).toBe('none');

    const getRes = await request(app).get('/api/config');
    expect(getRes.body.source.topic).toBe('orders');
    expect(getRes.body.source.startFrom).toBe('latest');
    expect(fs.existsSync(configPath)).toBe(true);
  });

  test('passwords are stored on disk but never returned by the API', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const payload = {
      source: { ...validPayload.source, sasl: { mechanism: 'plain', username: 'u', password: 'secret' } },
      target: validPayload.target,
    };

    const postRes = await request(app).post('/api/config').send(payload);
    expect(postRes.body.config.source.sasl).toEqual({
      mechanism: 'plain',
      username: 'u',
      password: '',
      hasPassword: true,
    });
    expect(postRes.body.config.target.sasl.hasPassword).toBe(false);

    const getRes = await request(app).get('/api/config');
    expect(JSON.stringify(getRes.body)).not.toContain('secret');
    expect(getRes.body.source.sasl.hasPassword).toBe(true);

    const onDisk = JSON.parse(fs.readFileSync(configPath, 'utf-8'));
    expect(onDisk.source.sasl.password).toBe('secret');
  });

  if (process.platform !== 'win32') {
    test('config file is written with 0600 permissions', async () => {
      const app = createApp({ bridge: makeFakeBridge(), configPath });
      await request(app).post('/api/config').send(validPayload);
      expect(fs.statSync(configPath).mode & 0o777).toBe(0o600);
    });
  }

  test('saving with an empty password keeps the previously saved password', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const withPw = {
      source: { ...validPayload.source, sasl: { mechanism: 'plain', username: 'u', password: 'secret' } },
      target: validPayload.target,
    };
    await request(app).post('/api/config').send(withPw);

    const withoutPw = {
      source: { ...validPayload.source, topic: 'orders2', sasl: { mechanism: 'plain', username: 'u', password: '' } },
      target: validPayload.target,
    };
    await request(app).post('/api/config').send(withoutPw);

    const onDisk = JSON.parse(fs.readFileSync(configPath, 'utf-8'));
    expect(onDisk.source.topic).toBe('orders2');
    expect(onDisk.source.sasl.password).toBe('secret');
  });

  test('a new password replaces the saved one, and disabling SASL drops it', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const sasl = (password, mechanism = 'plain') => ({
      source: { ...validPayload.source, sasl: { mechanism, username: 'u', password } },
      target: validPayload.target,
    });

    await request(app).post('/api/config').send(sasl('old'));
    await request(app).post('/api/config').send(sasl('new'));
    expect(JSON.parse(fs.readFileSync(configPath, 'utf-8')).source.sasl.password).toBe('new');

    await request(app).post('/api/config').send(sasl('', 'none'));
    expect(JSON.parse(fs.readFileSync(configPath, 'utf-8')).source.sasl.password).toBe('');
  });

  test('POST /api/start returns 400 when no config has been saved', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath });
    const res = await request(app).post('/api/start');
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/No configuration/);
  });

  test('POST /api/start starts the bridge when a config is present', async () => {
    fs.writeFileSync(configPath, JSON.stringify(validPayload));
    const bridge = makeFakeBridge();
    const app = createApp({ bridge, configPath });

    const res = await request(app).post('/api/start');

    expect(res.status).toBe(200);
    expect(bridge.start).toHaveBeenCalledWith(validPayload, { startFrom: 'resume' });
    expect(res.body.ok).toBe(true);
  });

  test('POST /api/start passes the saved start position to bridge.start', async () => {
    fs.writeFileSync(configPath, JSON.stringify({ ...validPayload, source: { ...validPayload.source, startFrom: 'earliest' } }));
    const bridge = makeFakeBridge();
    const app = createApp({ bridge, configPath });

    await request(app).post('/api/start');

    expect(bridge.start).toHaveBeenCalledWith(expect.any(Object), { startFrom: 'earliest' });
  });

  test('normalizeCluster rejects unknown start positions', () => {
    expect(normalizeCluster({ startFrom: 'earliest' }).startFrom).toBe('earliest');
    expect(normalizeCluster({ startFrom: 'bogus' }).startFrom).toBe('resume');
  });

  test('POST /api/start returns 500 when bridge.start rejects', async () => {
    fs.writeFileSync(configPath, JSON.stringify(validPayload));
    const bridge = makeFakeBridge({ start: jest.fn().mockRejectedValue(new Error('conn fail')) });
    const app = createApp({ bridge, configPath });

    const res = await request(app).post('/api/start');

    expect(res.status).toBe(500);
    expect(res.body.error).toBe('conn fail');
  });

  test('POST /api/stop stops the bridge and returns its status', async () => {
    const bridge = makeFakeBridge();
    const app = createApp({ bridge, configPath });

    const res = await request(app).post('/api/stop');

    expect(res.status).toBe(200);
    expect(bridge.stop).toHaveBeenCalledTimes(1);
    expect(res.body.status.status).toBe('stopped');
  });

  test('GET /api/status proxies bridge.getStatus()', async () => {
    const bridge = makeFakeBridge({
      getStatus: jest.fn().mockReturnValue({ status: 'running', stats: { consumed: 5 }, lastError: null }),
    });
    const app = createApp({ bridge, configPath });

    const res = await request(app).get('/api/status');

    expect(res.status).toBe(200);
    expect(res.body.status).toBe('running');
    expect(res.body.stats.consumed).toBe(5);
  });

  test('GET /api/logs collects lines emitted via the bridge "log" event', async () => {
    const bridge = makeFakeBridge();
    const app = createApp({ bridge, configPath });

    bridge.emit('log', '[ts] first');
    bridge.emit('log', '[ts] second');

    const res = await request(app).get('/api/logs');
    expect(res.body.logs).toEqual(['[ts] first', '[ts] second']);
  });

  test('GET /api/logs caps the buffer at 300 lines, dropping the oldest', async () => {
    const bridge = makeFakeBridge();
    const app = createApp({ bridge, configPath });

    for (let i = 0; i < 305; i += 1) {
      bridge.emit('log', `line-${i}`);
    }

    const res = await request(app).get('/api/logs');
    expect(res.body.logs).toHaveLength(300);
    expect(res.body.logs[0]).toBe('line-5');
    expect(res.body.logs[299]).toBe('line-304');
  });

  test('GET /api/messages proxies bridge.getRecentMessages()', async () => {
    const bridge = makeFakeBridge({
      getRecentMessages: jest.fn().mockReturnValue([{ key: 'k', value: 'v', status: 'forwarded' }]),
    });
    const app = createApp({ bridge, configPath });

    const res = await request(app).get('/api/messages');

    expect(res.status).toBe(200);
    expect(res.body.messages).toEqual([{ key: 'k', value: 'v', status: 'forwarded' }]);
  });

  test('GET /api/metrics returns the snapshot for the requested window', async () => {
    const metrics = { snapshot: jest.fn().mockReturnValue({ samples: [] }) };
    const app = createApp({ bridge: makeFakeBridge(), metrics, configPath });
    const res = await request(app).get('/api/metrics?minutes=5');
    expect(res.body).toEqual({ samples: [] });
    expect(metrics.snapshot).toHaveBeenLastCalledWith(5);
    await request(app).get('/api/metrics?minutes=abc');
    expect(metrics.snapshot).toHaveBeenLastCalledWith(undefined);
  });

  test('serves static files from staticDir when provided', async () => {
    const staticDir = fs.mkdtempSync(path.join(os.tmpdir(), 'kafka-bridge-static-'));
    fs.writeFileSync(path.join(staticDir, 'hello.txt'), 'hi there');
    const app = createApp({ bridge: makeFakeBridge(), configPath, staticDir });

    const res = await request(app).get('/hello.txt');

    expect(res.status).toBe(200);
    expect(res.text).toBe('hi there');
  });
});

describe('normalizeCluster', () => {
  test('applies defaults for a minimal input', () => {
    const result = normalizeCluster({});
    expect(result).toEqual({
      brokers: [],
      clientId: 'kafka-bridge',
      topic: '',
      groupId: undefined,
      startFrom: 'resume',
      ssl: false,
      preserveTimestamp: false,
      preservePartition: false,
      sasl: { mechanism: 'none', username: '', password: '' },
    });
  });

  test('parses comma separated brokers and trims whitespace', () => {
    const result = normalizeCluster({ brokers: ' a:1 ,b:2,, c:3 ' });
    expect(result.brokers).toEqual(['a:1', 'b:2', 'c:3']);
  });
});

describe('basic auth', () => {
  const auth = { username: 'admin', password: 'pw' };
  const basic = (u, p) => 'Basic ' + Buffer.from(`${u}:${p}`).toString('base64');
  let configPath;

  beforeEach(() => {
    configPath = path.join(os.tmpdir(), `kafka-bridge-auth-${Date.now()}-${Math.random()}.json`);
  });

  test('rejects requests without credentials', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath, auth });
    const res = await request(app).get('/api/status');
    expect(res.status).toBe(401);
    expect(res.headers['www-authenticate']).toMatch(/^Basic/);
  });

  test('rejects wrong credentials and malformed headers', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath, auth });
    for (const header of [basic('admin', 'nope'), basic('other', 'pw'), 'Basic ' + Buffer.from('nocolon').toString('base64'), 'Bearer x']) {
      const res = await request(app).get('/api/status').set('Authorization', header);
      expect(res.status).toBe(401);
    }
  });

  test('accepts correct credentials', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath, auth });
    const res = await request(app).get('/api/status').set('Authorization', basic('admin', 'pw'));
    expect(res.status).toBe(200);
  });

  test('auth is disabled when no credentials are configured', async () => {
    const app = createApp({ bridge: makeFakeBridge(), configPath, auth: { username: '', password: '' } });
    const res = await request(app).get('/api/status');
    expect(res.status).toBe(200);
  });
});

describe('maskConfig', () => {
  test('tolerates clusters without sasl', () => {
    expect(maskConfig({ source: { topic: 'a' }, target: undefined })).toEqual({
      source: { topic: 'a' },
      target: undefined,
    });
  });
});
