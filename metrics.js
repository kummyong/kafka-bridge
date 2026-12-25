'use strict';

const INTERVAL_MS = 5000;
const MAX_POINTS = 180;
const RATE_WINDOW_SEC = 10;

function bucketOf(ms) {
  return Math.floor(ms / INTERVAL_MS) * INTERVAL_MS;
}

class BridgeMetrics {
  constructor({ now = Date.now } = {}) {
    this._now = now;
    this.reset();
  }

  reset() {
    const nowMs = this._now();
    this._startedBucket = bucketOf(nowMs);
    this._lastForwardedAt = null;
    this._lastLagBeforeWindow = null;
    this._partitions = new Map();
    this._buckets = new Map();
    this.connections = {
      source: 'disconnected',
      target: 'disconnected',
    };
  }

  setConnection(side, state) {
    this.connections[side] = state;
  }

  _getPartition(partition) {
    let entry = this._partitions.get(partition);
    if (!entry) {
      entry = {
        partition,
        lastOffset: null,
        highWatermark: null,
        nextOffset: '0',
        lastForwardedAt: null,
      };
      this._partitions.set(partition, entry);
    }
    return entry;
  }

  _getBucket(key) {
    let bucket = this._buckets.get(key);
    if (!bucket) {
      bucket = {
        produced: 0,
        errors: 0,
        lag: undefined,
      };
      this._buckets.set(key, bucket);
    }
    return bucket;
  }

  _computePartitionLag(entry) {
    if (entry.highWatermark === null) {
      return null;
    }
    const diff = BigInt(entry.highWatermark) - BigInt(entry.nextOffset);
    return diff > 0n ? Number(diff) : 0;
  }

  _computeTotalLag() {
    let total = 0;
    let hasLag = false;
    for (const entry of this._partitions.values()) {
      const lag = this._computePartitionLag(entry);
      if (lag !== null) {
        total += lag;
        hasLag = true;
      }
    }
    return hasLag ? total : null;
  }

  _prune(currentBucket) {
    const minBucket = currentBucket - (MAX_POINTS - 1) * INTERVAL_MS;
    for (const [key, bucket] of this._buckets) {
      if (key < minBucket) {
        if (bucket.lag !== undefined) {
          this._lastLagBeforeWindow = bucket.lag;
        }
        this._buckets.delete(key);
      }
    }
  }

  seedPartitions(list) {
    if (!Array.isArray(list) || list.length === 0) {
      return;
    }
    for (const { partition, nextOffset, highWatermark } of list) {
      const entry = this._getPartition(partition);
      entry.nextOffset = String(nextOffset);
      entry.highWatermark = highWatermark == null ? null : String(highWatermark);
    }
    const key = bucketOf(this._now());
    const bucket = this._getBucket(key);
    bucket.lag = this._computeTotalLag();
    this._prune(key);
  }

  recordBatch(partition, highWatermark, nextOffset) {
    const nowMs = this._now();
    const entry = this._getPartition(partition);
    entry.highWatermark = highWatermark == null ? null : String(highWatermark);
    entry.nextOffset = String(nextOffset);
    const key = bucketOf(nowMs);
    const bucket = this._getBucket(key);
    bucket.lag = this._computeTotalLag();
    this._prune(key);
  }

  recordForwarded(partition, count, lastOffset) {
    const nowMs = this._now();
    const iso = new Date(nowMs).toISOString();
    const entry = this._getPartition(partition);
    entry.lastOffset = String(lastOffset);
    entry.nextOffset = (BigInt(lastOffset) + 1n).toString();
    entry.lastForwardedAt = iso;
    this._lastForwardedAt = iso;
    const key = bucketOf(nowMs);
    const bucket = this._getBucket(key);
    bucket.produced += count;
    bucket.lag = this._computeTotalLag();
    this._prune(key);
  }

  recordError(count) {
    const nowMs = this._now();
    const key = bucketOf(nowMs);
    const bucket = this._getBucket(key);
    bucket.errors += count;
    this._prune(key);
  }

  markLagUnknown() {
    const key = bucketOf(this._now());
    const bucket = this._getBucket(key);
    bucket.lag = null;
    this._prune(key);
  }

  snapshot({ running = false } = {}) {
    const nowMs = this._now();
    const currentBucket = bucketOf(nowMs);
    this._prune(currentBucket);

    // Sum only the two completed 5s buckets preceding the current one.
    const prev1 = this._buckets.get(currentBucket - INTERVAL_MS);
    const prev2 = this._buckets.get(currentBucket - 2 * INTERVAL_MS);
    const producedSum = (prev1 ? prev1.produced : 0) + (prev2 ? prev2.produced : 0);
    const ratePerSec = running ? Math.round(producedSum) / RATE_WINDOW_SEC : 0;

    const sortedPartitions = [...this._partitions.values()].sort((a, b) => a.partition - b.partition);
    let totalLag = 0;
    let hasLag = false;
    const partitions = sortedPartitions.map((entry) => {
      const pLag = this._computePartitionLag(entry);
      if (pLag !== null) {
        totalLag += pLag;
        hasLag = true;
      }
      return {
        partition: entry.partition,
        lastOffset: entry.lastOffset,
        highWatermark: entry.highWatermark,
        lag: running ? pLag : null,
        lastForwardedAt: entry.lastForwardedAt,
      };
    });

    const startBucket = Math.max(this._startedBucket, currentBucket - (MAX_POINTS - 1) * INTERVAL_MS);
    const points = [];
    let carryLag = this._lastLagBeforeWindow;
    for (let t = startBucket; t <= currentBucket; t += INTERVAL_MS) {
      const bucket = this._buckets.get(t);
      if (bucket && bucket.lag !== undefined) {
        carryLag = bucket.lag;
      }
      points.push({
        time: new Date(t).toISOString(),
        produced: bucket ? bucket.produced : 0,
        errors: bucket ? bucket.errors : 0,
        lag: carryLag,
      });
    }

    return {
      ratePerSec,
      lag: running && hasLag ? totalLag : null,
      lastForwardedAt: this._lastForwardedAt,
      connections: {
        source: this.connections.source,
        target: this.connections.target,
      },
      partitions,
      history: {
        intervalMs: INTERVAL_MS,
        points,
      },
    };
  }
}

module.exports = BridgeMetrics;
