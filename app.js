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

function parseBrokers(brokers) {
  const list = Array.isArray(brokers) ? brokers : String(brokers || '').split(',');
  return list.map((b) => String(b).trim()).filter(Boolean);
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

  function getFirstJob() {
    return store.listJobs()[0] || null;
  }

  function buildLegacyConfig() {
    const clusters = store.getClusters();
    if (!clusters.source || !clusters.target) {
      return { source: {}, target: {} };
    }
    const job = getFirstJob();
    return {
      source: {
        ...maskCluster(clusters.source),
        topic: job ? job.sourceTopic : '',
        groupId: job ? job.groupId : undefined,
        startFrom: job ? job.startFrom : 'resume',
      },
      target: {
        ...maskCluster(clusters.target),
        topic: job ? job.targetTopic : '',
        preserveTimestamp: job ? job.preserveTimestamp : false,
        preservePartition: job ? job.preservePartition : false,
      },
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

  // Legacy single-job routes for the current UI; remove with the new UI.
  app.get('/api/config', wrap((req, res) => {
    res.json(buildLegacyConfig());
  }));

  app.post('/api/config', wrap(async (req, res) => {
    const body = req.body && typeof req.body === 'object' ? req.body : {};
    const { source, target } = body;
    if (!source || !target || typeof source !== 'object' || typeof target !== 'object' || Array.isArray(source) || Array.isArray(target)) {
      return res.status(400).json({ error: 'source and target are required' });
    }
    const sourceTopic = String(source.topic || '').trim();
    const targetTopic = String(target.topic || '').trim();
    if (parseBrokers(source.brokers).length === 0 || !sourceTopic) {
      return res.status(400).json({ error: 'Source brokers and topic are required' });
    }
    if (parseBrokers(target.brokers).length === 0 || !targetTopic) {
      return res.status(400).json({ error: 'Target brokers and topic are required' });
    }

    await manager.saveClusters({ source, target });

    const jobInput = {
      sourceTopic,
      targetTopic,
      groupId: String(source.groupId || '').trim() || 'kafka-bridge-group',
      startFrom: ['resume', 'latest', 'earliest'].includes(source.startFrom) ? source.startFrom : 'resume',
      preserveTimestamp: Boolean(target.preserveTimestamp),
      preservePartition: Boolean(target.preservePartition),
    };
    const existing = getFirstJob();
    if (existing) {
      await manager.updateJob(existing.id, jobInput);
    } else {
      await manager.createJob(jobInput);
    }

    return res.json({ ok: true, config: buildLegacyConfig() });
  }));

  app.post('/api/start', wrap(async (req, res) => {
    const clusters = store.getClusters();
    const job = getFirstJob();
    if (!job || !clusters.source || !clusters.target) {
      return res.status(400).json({ error: 'No configuration saved yet' });
    }
    const status = await manager.start(job.id);
    return res.json({ ok: true, status });
  }));

  app.post('/api/stop', wrap(async (req, res) => {
    const job = getFirstJob();
    if (!job) {
      return res.json({ ok: true, status: manager.idleBridge.getStatus() });
    }
    const status = await manager.stop(job.id);
    return res.json({ ok: true, status });
  }));

  app.get('/api/status', wrap((req, res) => {
    const job = getFirstJob();
    const bridge = job ? manager.getBridge(job.id) : manager.idleBridge;
    res.json(bridge.getStatus());
  }));

  app.get('/api/metrics', wrap((req, res) => {
    const job = getFirstJob();
    res.json(job ? manager.getMetrics(job.id) : manager.idleBridge.getMetrics());
  }));

  app.get('/api/logs', wrap((req, res) => {
    const job = getFirstJob();
    res.json({ logs: job ? manager.getLogs(job.id) : [] });
  }));

  app.get('/api/messages', wrap((req, res) => {
    const job = getFirstJob();
    res.json({ messages: job ? manager.getMessages(job.id) : manager.idleBridge.getRecentMessages() });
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
