const SAMPLE_INTERVAL_MS = 5000;
const LAG_INTERVAL_MS = 10000;
const RETENTION_MS = 60 * 60 * 1000;
// A lag reading older than this is reported as unknown rather than shown as current.
const LAG_STALE_MS = LAG_INTERVAL_MS * 3;
const MAX_SAMPLES = Math.ceil(RETENTION_MS / SAMPLE_INTERVAL_MS);

/**
 * Turns the bridge's cumulative counters into a time series for the dashboard.
 * Everything is kept in memory (last hour only) and is lost when the process restarts.
 */
class MetricsCollector {
  constructor(bridge) {
    this.bridge = bridge;
    this.samples = [];
    this.lag = null; // { at, total, partitions }
    this.lagError = null;
    this.lagPending = false;
    this.timers = [];
    this.prevAt = Date.now();
    this.prevStats = bridge.stats;
    this.prevCounts = { ...bridge.stats };
  }

  start() {
    if (this.timers.length > 0) return;
    this.timers = [
      setInterval(() => this.sample(), SAMPLE_INTERVAL_MS),
      setInterval(() => this.pollLag(), LAG_INTERVAL_MS),
    ];
    // Never keep the process alive just to collect metrics.
    this.timers.forEach((timer) => timer.unref());
  }

  stop() {
    this.timers.forEach(clearInterval);
    this.timers = [];
  }

  currentLag() {
    if (this.bridge.status !== 'running' || !this.lag) return null;
    return Date.now() - this.lag.at > LAG_STALE_MS ? null : this.lag;
  }

  sample() {
    const now = Date.now();
    const { stats, status } = this.bridge;
    // bridge.start() replaces the stats object, so a new object means counters began at 0.
    const base = stats === this.prevStats ? this.prevCounts : { produced: 0, errors: 0 };
    const seconds = (now - this.prevAt) / 1000;
    const produced = stats.produced - base.produced;
    const errors = stats.errors - base.errors;
    this.prevAt = now;
    this.prevStats = stats;
    this.prevCounts = { ...stats };
    if (seconds <= 0) return; // the system clock moved backwards

    // null (a gap in the chart) means "not running", which is different from "0 messages".
    const active = status === 'running' || produced > 0 || errors > 0;
    const lag = this.currentLag();
    this.samples.push({
      t: now,
      rate: active ? Math.round((produced / seconds) * 10) / 10 : null,
      errors: active ? errors : null,
      lag: lag ? lag.total : null,
    });
    if (this.samples.length > MAX_SAMPLES) this.samples.shift();
  }

  async pollLag() {
    if (this.lagPending) return; // a slow or unreachable cluster must not pile up requests
    if (this.bridge.status !== 'running') {
      this.lag = null;
      this.lagError = null;
      return;
    }
    this.lagPending = true;
    const run = this.bridge.stats;
    try {
      const partitions = await this.bridge.fetchLag();
      if (this.bridge.stats !== run) return; // restarted meanwhile, possibly on another topic
      const known = partitions.filter((p) => p.lag !== null);
      this.lag = { at: Date.now(), total: known.reduce((sum, p) => sum + p.lag, 0), partitions };
      this.lagError = null;
    } catch (err) {
      if (this.bridge.stats !== run) return;
      this.lag = null;
      this.lagError = err.message;
    } finally {
      this.lagPending = false;
    }
  }

  snapshot(minutes = 60) {
    const now = Date.now();
    const since = now - minutes * 60 * 1000;
    return {
      now,
      intervalMs: SAMPLE_INTERVAL_MS,
      ...this.bridge.getStatus(),
      route: this.bridge.route,
      lag: this.currentLag(),
      lagError: this.bridge.status === 'running' ? this.lagError : null,
      samples: this.samples.filter((s) => s.t >= since),
    };
  }
}

module.exports = MetricsCollector;
