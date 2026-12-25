const EventEmitter = require('events');
const KafkaBridge = require('./bridge');

const MAX_LOGS = 300;

function createError(message, status) {
  return Object.assign(new Error(message), { status });
}

function defaultCreateBridge() {
  return new KafkaBridge();
}

function hasOverlappingBroker(sourceBrokers, targetBrokers) {
  const sourceSet = new Set(sourceBrokers.map((b) => b.trim().toLowerCase()));
  return targetBrokers.some((b) => sourceSet.has(b.trim().toLowerCase()));
}

function buildBridgeConfig(clusters, job) {
  return {
    source: {
      brokers: clusters.source.brokers,
      clientId: clusters.source.clientId,
      ssl: clusters.source.ssl,
      sasl: clusters.source.sasl,
      topic: job.sourceTopic,
      groupId: job.groupId,
    },
    target: {
      brokers: clusters.target.brokers,
      clientId: clusters.target.clientId,
      ssl: clusters.target.ssl,
      sasl: clusters.target.sasl,
      topic: job.targetTopic,
      preserveTimestamp: job.preserveTimestamp,
      preservePartition: job.preservePartition,
    },
  };
}

class JobManager extends EventEmitter {
  constructor({ store, createBridge = defaultCreateBridge } = {}) {
    super();
    this.store = store;
    this._createBridge = createBridge;
    this._entries = new Map();
    this._shuttingDown = false;
  }

  _isEntryActive(entry) {
    if (!entry) {
      return false;
    }
    if (entry.busy || entry.stopPromise) {
      return true;
    }
    const status = entry.bridge.status;
    return status !== 'stopped' && status !== 'error';
  }

  _stopEntry(entry) {
    if (!entry.stopPromise) {
      let rawPromise;
      try {
        rawPromise = Promise.resolve(entry.bridge.stop());
      } catch (err) {
        rawPromise = Promise.reject(err);
      }
      entry.stopPromise = rawPromise.finally(() => {
        entry.stopPromise = null;
      });
    }
    return entry.stopPromise;
  }

  _hasAnyActive() {
    for (const entry of this._entries.values()) {
      if (this._isEntryActive(entry)) {
        return true;
      }
    }
    return false;
  }

  _ensureEntry(job) {
    let entry = this._entries.get(job.id);
    if (!entry) {
      const bridge = this._createBridge();
      entry = {
        bridge,
        logs: [],
        name: job.name,
        busy: false,
        cancelStart: false,
        deleting: false,
        stopPromise: null,
      };
      bridge.on('log', (line) => {
        const text = String(line);
        entry.logs.push(text);
        if (entry.logs.length > MAX_LOGS) {
          entry.logs.splice(0, entry.logs.length - MAX_LOGS);
        }
        const label = entry.name || job.id;
        this.emit('log', `[${label}] ${text}`);
      });
      this._entries.set(job.id, entry);
    } else if (job.name !== undefined) {
      entry.name = job.name;
    }
    return entry;
  }

  getBridge(id) {
    const job = this.store.getJob(id);
    return this._ensureEntry(job).bridge;
  }

  listJobs() {
    const jobs = this.store.listJobs();
    return jobs.map((job) => {
      const entry = this._entries.get(job.id);
      if (entry && job.name !== undefined) {
        entry.name = job.name;
      }
      if (!entry) {
        return {
          ...job,
          status: 'stopped',
          lastError: null,
          produced: 0,
          errors: 0,
          ratePerSec: 0,
          lag: null,
          connections: { source: 'disconnected', target: 'disconnected' },
          recentRates: [],
          catchUpActive: false,
        };
      }
      const metrics = entry.bridge.getMetrics();
      const history = metrics.history;
      const points = Array.isArray(history?.points) ? history.points : [];
      const intervalSec = history && history.intervalMs > 0 ? history.intervalMs / 1000 : 5;
      const recentRates = points.length > 1
        ? points.slice(0, -1).slice(-24).map((p) => Math.round(((p.produced || 0) / intervalSec) * 100) / 100)
        : [];
      return {
        ...job,
        status: metrics.status,
        lastError: metrics.lastError,
        produced: metrics.stats.produced,
        errors: metrics.stats.errors,
        ratePerSec: metrics.ratePerSec,
        lag: metrics.lag ?? null,
        connections: { ...metrics.connections },
        recentRates,
        catchUpActive: Boolean(metrics.catchUp && metrics.catchUp.active),
      };
    });
  }

  createJob(raw) {
    const job = this.store.createJob(raw);
    const existing = this._entries.get(job.id);
    if (existing) {
      existing.name = job.name;
    }
    return job;
  }

  updateJob(id, raw) {
    const entry = this._entries.get(id);
    if (this._isEntryActive(entry)) {
      throw createError('작업을 먼저 중지하세요.', 409);
    }
    const updated = this.store.updateJob(id, raw);
    if (entry) {
      entry.name = updated.name;
    }
    return updated;
  }

  async deleteJob(id) {
    const entry = this._entries.get(id);
    if (this._isEntryActive(entry)) {
      throw createError('작업을 먼저 중지하세요.', 409);
    }
    if (!entry) {
      this.store.deleteJob(id);
      return;
    }
    entry.busy = true;
    entry.deleting = true;
    try {
      this.store.deleteJob(id);
    } catch (err) {
      entry.busy = false;
      entry.deleting = false;
      throw err;
    }
    try {
      await this._stopEntry(entry);
    } finally {
      entry.bridge.removeAllListeners('log');
      this._entries.delete(id);
    }
  }

  saveClusters(raw) {
    if (this._hasAnyActive()) {
      throw createError('실행 중인 작업을 모두 중지한 뒤 바꾸세요.', 409);
    }
    return this.store.saveClusters(raw);
  }

  _validateStartable(job) {
    const clusters = this.store.getClusters();
    if (!clusters || !clusters.source || !clusters.target) {
      throw createError('클러스터 설정을 먼저 저장하세요.', 400);
    }
    if (
      job.sourceTopic === job.targetTopic &&
      hasOverlappingBroker(clusters.source.brokers, clusters.target.brokers)
    ) {
      throw createError('원본과 대상의 브로커와 토픽이 같아 무한 반복됩니다.', 400);
    }
    return clusters;
  }

  async _startWithMode(id, startFromOverride) {
    const job = this.store.getJob(id);
    if (this._shuttingDown) {
      throw createError('서버가 종료 중입니다.', 409);
    }
    const existing = this._entries.get(id);
    if (existing && existing.deleting) {
      throw createError('작업을 삭제하는 중입니다.', 409);
    }
    const entry = this._ensureEntry(job);
    if (this._isEntryActive(entry)) {
      throw createError('이미 실행 중인 작업입니다.', 409);
    }

    let clusters = this._validateStartable(job);

    if (entry.bridge.status === 'error') {
      entry.busy = true;
      entry.cancelStart = false;
      try {
        await this._stopEntry(entry);
      } catch (err) {
        entry.busy = false;
        entry.cancelStart = false;
        throw err;
      }
      const cancelled = entry.cancelStart;
      entry.busy = false;
      entry.cancelStart = false;

      if (cancelled || this._shuttingDown) {
        throw createError('시작이 취소되었습니다.', 409);
      }

      // Re-validate synchronously right before bridge.start with no await in between.
      const latestJob = this.store.getJob(id);
      entry.name = latestJob.name;
      if (this._isEntryActive(entry)) {
        throw createError('이미 실행 중인 작업입니다.', 409);
      }
      clusters = this._validateStartable(latestJob);
      const config = buildBridgeConfig(clusters, latestJob);
      const startFrom = startFromOverride || latestJob.startFrom;
      const startPromise = entry.bridge.start(config, {
        startFrom,
        catchUpLimit: latestJob.catchUpLimit,
      });
      await startPromise;
      return entry.bridge.getStatus();
    }

    const config = buildBridgeConfig(clusters, job);
    const startFrom = startFromOverride || job.startFrom;
    const startPromise = entry.bridge.start(config, {
      startFrom,
      catchUpLimit: job.catchUpLimit,
    });
    await startPromise;
    return entry.bridge.getStatus();
  }

  async start(id) {
    return this._startWithMode(id, null);
  }

  async stop(id) {
    this.store.getJob(id);
    const entry = this._entries.get(id);
    if (!entry) {
      return this.getBridge(id).getStatus();
    }
    if (entry.busy && !entry.deleting) {
      entry.cancelStart = true;
    }
    await this._stopEntry(entry);
    return entry.bridge.getStatus();
  }

  async stopAll() {
    this._shuttingDown = true;
    const entries = Array.from(this._entries.values());
    for (const entry of entries) {
      if (entry.busy && !entry.deleting) {
        entry.cancelStart = true;
      }
    }
    await Promise.allSettled(entries.map((entry) => this._stopEntry(entry)));
  }

  getMetrics(id) {
    return this.getBridge(id).getMetrics();
  }

  getMessages(id) {
    return this.getBridge(id).getRecentMessages();
  }

  getLogs(id) {
    const job = this.store.getJob(id);
    const entry = this._ensureEntry(job);
    return entry.logs.slice();
  }

  async autoStart() {
    const jobs = this.store.listJobs();
    for (const job of jobs) {
      if (!job.autoStart) {
        continue;
      }
      if (this._shuttingDown) {
        break;
      }
      try {
        await this._startWithMode(job.id, 'resume');
      } catch (err) {
        const label = job.name || job.id;
        const message = err && err.message ? err.message : String(err);
        this.emit('log', `[${label}] 자동 시작 실패: ${message}`);
      }
    }
  }
}

module.exports = { JobManager };
