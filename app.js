const crypto = require('crypto');
const express = require('express');
const { maskCluster } = require('./jobStore');

function safeEqual(a, b) {
  const bufA = Buffer.from(String(a));
  const bufB = Buffer.from(String(b));
  return bufA.length === bufB.length && crypto.timingSafeEqual(bufA, bufB);
}

function basicAuth({ username, password }) {
  return (req, res, next) => {
    const header = req.headers.authorization || '';
    const [scheme, encoded] = header.split(' ');
    if (scheme === 'Basic' && encoded) {
      const decoded = Buffer.from(encoded, 'base64').toString('utf-8');
      const idx = decoded.indexOf(':');
      if (idx >= 0 && safeEqual(decoded.slice(0, idx), username) && safeEqual(decoded.slice(idx + 1), password)) {
        return next();
      }
    }
    res.set('WWW-Authenticate', 'Basic realm="kafka-bridge", charset="UTF-8"');
    return res.status(401).json({ error: 'Authentication required' });
  };
}

const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

function createApp({ manager, staticDir, auth }) {
  const app = express();
  const { store } = manager;

  if (auth && auth.username && auth.password) {
    app.use(basicAuth(auth));
  }
  app.use(express.json());
  if (staticDir) {
    app.use(express.static(staticDir));
  }

  function getMaskedClusters() {
    const clusters = store.getClusters();
    return {
      source: maskCluster(clusters.source),
      target: maskCluster(clusters.target),
    };
  }

  app.get('/api/clusters', wrap((req, res) => {
    res.json(getMaskedClusters());
  }));

  app.put('/api/clusters', wrap(async (req, res) => {
    await manager.saveClusters(req.body || {});
    res.json(getMaskedClusters());
  }));

  app.get('/api/jobs', wrap((req, res) => {
    res.json({ jobs: manager.listJobs() });
  }));

  app.post('/api/jobs', wrap(async (req, res) => {
    const job = await manager.createJob(req.body || {});
    res.status(201).json({ job });
  }));

  app.put('/api/jobs/:id', wrap(async (req, res) => {
    const job = await manager.updateJob(req.params.id, req.body || {});
    res.json({ job });
  }));

  app.delete('/api/jobs/:id', wrap(async (req, res) => {
    await manager.deleteJob(req.params.id);
    res.json({ ok: true });
  }));

  app.post('/api/jobs/:id/start', wrap(async (req, res) => {
    const status = await manager.start(req.params.id);
    res.json({ ok: true, status });
  }));

  app.post('/api/jobs/:id/stop', wrap(async (req, res) => {
    const status = await manager.stop(req.params.id);
    res.json({ ok: true, status });
  }));

  app.get('/api/jobs/:id/metrics', wrap((req, res) => {
    res.json(manager.getMetrics(req.params.id));
  }));

  app.get('/api/jobs/:id/messages', wrap((req, res) => {
    res.json({ messages: manager.getMessages(req.params.id) });
  }));

  app.get('/api/jobs/:id/logs', wrap((req, res) => {
    res.json({ logs: manager.getLogs(req.params.id) });
  }));

  app.use((err, req, res, next) => {
    if (res.headersSent) return next(err);
    if (err && (err.type === 'entity.parse.failed' || (err instanceof SyntaxError && 'body' in err))) {
      return res.status(400).json({ error: '잘못된 JSON 본문입니다.' });
    }
    const status = Number.isInteger(err && err.status) && err.status >= 400 && err.status <= 599 ? err.status : 500;
    return res.status(status).json({ error: (err && err.message) || '서버 오류가 발생했습니다.' });
  });

  return app;
}

module.exports = { createApp };
