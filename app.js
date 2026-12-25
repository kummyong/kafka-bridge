const crypto = require('crypto');
const express = require('express');
const fs = require('fs');

const MAX_LOGS = 300;

function normalizeCluster(raw) {
  return {
    brokers: String(raw.brokers || '')
      .split(',')
      .map((b) => b.trim())
      .filter(Boolean),
    clientId: raw.clientId || 'kafka-bridge',
    topic: raw.topic || '',
    groupId: raw.groupId || undefined,
    startFrom: ['resume', 'latest', 'earliest'].includes(raw.startFrom) ? raw.startFrom : 'resume',
    ssl: !!raw.ssl,
    preserveTimestamp: !!raw.preserveTimestamp,
    preservePartition: !!raw.preservePartition,
    sasl: {
      mechanism: raw.sasl && raw.sasl.mechanism ? raw.sasl.mechanism : 'none',
      username: (raw.sasl && raw.sasl.username) || '',
      password: (raw.sasl && raw.sasl.password) || '',
    },
  };
}

// Never send stored passwords back to the browser.
function maskCluster(cluster) {
  if (!cluster || !cluster.sasl) return cluster;
  const { password, ...sasl } = cluster.sasl;
  return { ...cluster, sasl: { ...sasl, password: '', hasPassword: !!password } };
}

function maskConfig(config) {
  return { source: maskCluster(config.source), target: maskCluster(config.target) };
}

// An empty password field means "keep the saved one" as long as SASL stays enabled.
function keepSavedPassword(next, prev) {
  if (
    prev &&
    prev.sasl &&
    prev.sasl.password &&
    !next.sasl.password &&
    next.sasl.mechanism !== 'none'
  ) {
    next.sasl.password = prev.sasl.password;
  }
  return next;
}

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

function createApp({ bridge, metrics, configPath, staticDir, auth }) {
  const app = express();
  const logs = [];

  bridge.on('log', (line) => {
    logs.push(line);
    if (logs.length > MAX_LOGS) logs.shift();
  });

  if (auth && auth.username && auth.password) {
    app.use(basicAuth(auth));
  }
  app.use(express.json());
  if (staticDir) {
    app.use(express.static(staticDir));
  }

  function loadConfig() {
    if (!fs.existsSync(configPath)) return null;
    try {
      return JSON.parse(fs.readFileSync(configPath, 'utf-8'));
    } catch {
      return null;
    }
  }

  function saveConfig(config) {
    fs.writeFileSync(configPath, JSON.stringify(config, null, 2), { encoding: 'utf-8', mode: 0o600 });
    try {
      fs.chmodSync(configPath, 0o600);
    } catch {
      // Not supported on every platform (e.g. some Windows filesystems); best effort only.
    }
  }

  app.get('/api/config', (req, res) => {
    const config = loadConfig();
    res.json(config ? maskConfig(config) : { source: {}, target: {} });
  });

  app.post('/api/config', (req, res) => {
    const { source, target } = req.body;
    if (!source || !target) {
      return res.status(400).json({ error: 'source and target are required' });
    }
    const prev = loadConfig() || {};
    const config = {
      source: keepSavedPassword(normalizeCluster(source), prev.source),
      target: keepSavedPassword(normalizeCluster(target), prev.target),
    };
    if (config.source.brokers.length === 0 || !config.source.topic) {
      return res.status(400).json({ error: 'Source brokers and topic are required' });
    }
    if (config.target.brokers.length === 0 || !config.target.topic) {
      return res.status(400).json({ error: 'Target brokers and topic are required' });
    }
    saveConfig(config);
    res.json({ ok: true, config: maskConfig(config) });
  });

  app.post('/api/start', async (req, res) => {
    const config = loadConfig();
    if (!config) {
      return res.status(400).json({ error: 'No configuration saved yet' });
    }
    try {
      // The chosen start position applies only to this explicit start, never to auto-start.
      await bridge.start(config, { startFrom: (config.source && config.source.startFrom) || 'resume' });
      res.json({ ok: true, status: bridge.getStatus() });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.post('/api/stop', async (req, res) => {
    await bridge.stop();
    res.json({ ok: true, status: bridge.getStatus() });
  });

  app.get('/api/status', (req, res) => {
    res.json(bridge.getStatus());
  });

  app.get('/api/logs', (req, res) => {
    res.json({ logs });
  });

  app.get('/api/messages', (req, res) => {
    res.json({ messages: bridge.getRecentMessages() });
  });

  if (metrics) {
    app.get('/api/metrics', (req, res) => {
      const minutes = Number(req.query.minutes);
      res.json(metrics.snapshot(minutes > 0 ? minutes : undefined));
    });
  }

  return app;
}

module.exports = { createApp, normalizeCluster, maskConfig };
