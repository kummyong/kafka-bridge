const { Kafka, logLevel } = require('kafkajs');
const EventEmitter = require('events');
const BridgeMetrics = require('./metrics');
const { commitGroupOffsets } = require('./groupOffsets');
const { withTopicGuide } = require('./kafkaErrors');

const MAX_RECENT_MESSAGES = 20;
const MAX_PREVIEW_LENGTH = 500;
// Upper bound on messages per producer.send; offsets are resolved after each chunk.
const MAX_SEND_BATCH = 500;
// Enable catch-up rate limiting on resume when total backlog exceeds this many seconds at catchUpLimit.
const CATCH_UP_BACKLOG_SECONDS = 10;
const START_POSITIONS = ['resume', 'latest', 'earliest'];
const MAX_COORDINATOR_RETRIES = 10;
const COORDINATOR_RETRY_TYPES = [
  'NOT_COORDINATOR_FOR_GROUP',
  'GROUP_COORDINATOR_NOT_AVAILABLE',
  'GROUP_LOAD_IN_PROGRESS',
  'REQUEST_TIMED_OUT',
];

function toPreview(buffer) {
  if (buffer === null || buffer === undefined) return null;
  const str = buffer.toString('utf-8');
  return str.length > MAX_PREVIEW_LENGTH ? str.slice(0, MAX_PREVIEW_LENGTH) + '…' : str;
}

function buildKafkaConfig(clusterCfg) {
  const kafkaConfig = {
    clientId: clusterCfg.clientId || 'kafka-bridge',
    brokers: clusterCfg.brokers,
    logLevel: logLevel.NOTHING,
  };

  if (clusterCfg.ssl) {
    kafkaConfig.ssl = true;
  }

  if (clusterCfg.sasl && clusterCfg.sasl.mechanism && clusterCfg.sasl.mechanism !== 'none') {
    kafkaConfig.sasl = {
      mechanism: clusterCfg.sasl.mechanism,
      username: clusterCfg.sasl.username,
      password: clusterCfg.sasl.password,
    };
  }

  return kafkaConfig;
}

function toOutgoing(message, partition, target) {
  const out = { key: message.key, value: message.value, headers: message.headers };
  if (target.preserveTimestamp) out.timestamp = message.timestamp;
  if (target.preservePartition) out.partition = partition;
  return out;
}

function disconnectInBackground(client) {
  if (!client) return;
  try {
    Promise.resolve(client.disconnect()).catch(() => {});
  } catch {}
}

function createCancelError() {
  const err = new Error('Start cancelled by stop request');
  err.isStartCancelled = true;
  return err;
}

class KafkaBridge extends EventEmitter {
  constructor() {
    super();
    this.status = 'stopped'; // stopped | starting | running | stopping | error
    this.stats = { consumed: 0, produced: 0, errors: 0, startedAt: null };
    this.lastError = null;
    this.sendErrors = new WeakSet();
    this.consumer = null;
    this.producer = null;
    this.recentMessages = [];
    this.startPromise = null;
    this.stopRequested = false;
    this.startAbort = null;
    this.runId = 0;
    this.topics = { source: null, target: null };
    this.coordinatorRetryDelayMs = 1000;
    this.joinGraceMs = 5000;
    this.metrics = new BridgeMetrics();
    this.now = Date.now;
    this.sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
    this.catchUpLimit = 0;
    this.catchUpTargets = new Map();
    this.nextSendAt = 0;
  }

  log(message) {
    const line = `[${new Date().toISOString()}] ${message}`;
    this.emit('log', line);
  }

  recordMessage(entry) {
    this.recentMessages.push(entry);
    if (this.recentMessages.length > MAX_RECENT_MESSAGES) this.recentMessages.shift();
  }

  getStatus() {
    return {
      status: this.status,
      stats: this.stats,
      lastError: this.lastError,
    };
  }

  getRecentMessages() {
    return this.recentMessages;
  }

  getMetrics() {
    const snapshot = this.metrics.snapshot({ running: this.status === 'running' });
    const connections =
      this.status === 'stopped' || this.status === 'error'
        ? { source: 'disconnected', target: 'disconnected' }
        : snapshot.connections;
    return {
      status: this.status,
      stats: this.stats,
      lastError: this.lastError,
      ...snapshot,
      connections,
      catchUp: this.getCatchUpState(),
    };
  }

  getCatchUpState() {
    const hasLimit = this.catchUpLimit > 0 && this.catchUpTargets.size > 0;
    if (!hasLimit) {
      return { active: false, limit: 0 };
    }
    const stoppedOrError =
      this.status === 'stopped' || this.status === 'stopping' || this.status === 'error';
    return {
      active: !stoppedOrError,
      limit: this.catchUpLimit,
    };
  }

  /**
   * @param {object} config  { source, target }
   * @param {object} [options]
   * @param {'resume'|'latest'|'earliest'} [options.startFrom='resume']
   *   resume: continue from the group's committed offsets (latest if the group is new).
   *   latest/earliest: move the group's offsets to the end/start of the topic right now,
   *   before consuming. Only pass this for an explicit user action (the start button);
   *   automatic restarts should always resume so nothing is skipped or re-sent.
   */
  async start(config, options = {}) {
    if (this.status === 'running' || this.status === 'starting') {
      throw new Error('Bridge is already running');
    }

    this.status = 'starting';
    this.runId += 1;
    this.lastError = null;
    this.sendErrors = new WeakSet();
    this.stats = { consumed: 0, produced: 0, errors: 0, startedAt: null };
    this.metrics.reset();
    this.recentMessages = [];
    this.stopRequested = false;
    this.startAbort = new AbortController();
    this.catchUpLimit = 0;
    this.catchUpTargets = new Map();
    this.nextSendAt = 0;

    const rawLimit = options.catchUpLimit;
    const requestedLimit =
      typeof rawLimit === 'number' && Number.isInteger(rawLimit) && rawLimit > 0 ? rawLimit : 0;

    this.startPromise = this.doStart(config, options.startFrom || 'resume', requestedLimit);
    try {
      await this.startPromise;
    } finally {
      this.startPromise = null;
    }
  }

  startCancelled() {
    if (!this.stopRequested) return false;
    this.log('Start cancelled by stop request');
    return true;
  }

  async cancellable(client, operation) {
    const signal = this.startAbort && this.startAbort.signal;
    const op = Promise.resolve(operation);
    if (!signal) return op;

    const cancel = () => {
      if (this.producer === client) this.producer = null;
      if (this.consumer === client) this.consumer = null;
      disconnectInBackground(client);
      // Disconnect again after settlement so a connection that finishes late does not stay open.
      op.then(
        () => disconnectInBackground(client),
        () => disconnectInBackground(client)
      );
      return createCancelError();
    };

    if (signal.aborted) {
      throw cancel();
    }

    let onAbort;
    try {
      return await new Promise((resolve, reject) => {
        onAbort = () => reject(cancel());
        signal.addEventListener('abort', onAbort, { once: true });
        op.then(resolve, reject);
      });
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
  }

  // Closing the lookup connection must not hide the error (or result) of the lookup itself.
  async releaseAdmin(admin) {
    if (this.stopRequested) {
      disconnectInBackground(admin);
      return;
    }
    try {
      await this.cancellable(admin, admin.disconnect());
    } catch (err) {
      if (err.isStartCancelled) throw err;
      this.log(`WARNING: could not close admin connection: ${err.message}`);
    }
  }

  /**
   * Waits for consumer.run() to join the group. On stop, allow the join a short grace period:
   * kafkajs only sends LeaveGroup after joining, so dropping the connection earlier would leave
   * an orphaned member. If the broker does not answer in time, finish the stop and leave later.
   */
  async waitForJoin(consumer, running) {
    const { signal } = this.startAbort;
    let timer = null;
    let onAbort;
    const expired = new Promise((_, reject) => {
      onAbort = () => {
        timer = setTimeout(() => {
          if (this.consumer === consumer) this.consumer = null;
          const leave = () => disconnectInBackground(consumer);
          running.then(leave, leave);
          reject(createCancelError());
        }, this.joinGraceMs);
      };
    });
    if (signal.aborted) {
      onAbort();
    } else {
      signal.addEventListener('abort', onAbort, { once: true });
    }
    try {
      await Promise.race([running, expired]);
    } finally {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
    }
  }

  async doStart(config, startFrom, requestedCatchUpLimit = 0) {
    const { source, target } = config;
    const groupId = source.groupId || 'kafka-bridge-group';
    this.topics = { source: source.topic, target: target.topic };
    // committed, latest: offsets of the first attempt, kept across retries. commitState: what is known
    // about moving the start position, kept until the bridge runs so an unfinished start can report it.
    const position = { committed: null, latest: new Map(), commitState: null };

    try {
      if (!START_POSITIONS.includes(startFrom)) {
        throw new Error(`Invalid start position "${startFrom}" (expected one of ${START_POSITIONS.join(', ')})`);
      }
      const sourceKafka = new Kafka(buildKafkaConfig(source));
      const targetKafka = new Kafka(buildKafkaConfig(target));

      const producer = targetKafka.producer();
      this.producer = producer;
      await this.cancellable(producer, producer.connect());
      this.metrics.setConnection('target', 'connected');
      this.log(`Connected producer to target cluster (${target.brokers.join(', ')})`);
      if (this.startCancelled()) return;

      if (target.preservePartition) {
        await this.checkPartitionCounts(sourceKafka, source.topic, targetKafka, target.topic);
        if (this.startCancelled()) return;
      }

      for (let attempt = 1; attempt <= MAX_COORDINATOR_RETRIES; attempt++) {
        try {
          const catchUpOffsets = await this.prepareGroupOffsets(
            sourceKafka,
            groupId,
            source.topic,
            startFrom,
            requestedCatchUpLimit,
            position
          );
          if (requestedCatchUpLimit > 0 && Array.isArray(catchUpOffsets)) {
            const targets = new Map();
            for (const { partition, nextOffset, high } of catchUpOffsets) {
              if (BigInt(nextOffset) < BigInt(high)) {
                targets.set(partition, BigInt(high));
              }
            }
            if (targets.size > 0) {
              this.catchUpLimit = requestedCatchUpLimit;
              this.catchUpTargets = targets;
              this.nextSendAt = 0;
              this.log(
                `Rate limit ${requestedCatchUpLimit} msg/s until existing messages are forwarded`
              );
            }
          }
          break;
        } catch (err) {
          if (this.stopRequested) throw err;
          const errType = [err && err.type, err && err.cause && err.cause.type]
            .find((t) => COORDINATOR_RETRY_TYPES.includes(t));
          if (!errType || attempt === MAX_COORDINATOR_RETRIES) {
            throw withTopicGuide(err, { side: 'A', topic: source.topic });
          }
          this.log(
            `Coordinator not ready (${errType}, attempt ${attempt}/${MAX_COORDINATOR_RETRIES}); retrying in ${this.coordinatorRetryDelayMs}ms`
          );
          await this.cancellable(
            null,
            new Promise((resolve) => setTimeout(resolve, this.coordinatorRetryDelayMs))
          );
        }
      }
      if (this.startCancelled()) return;

      const consumer = sourceKafka.consumer({
        groupId,
        // Passing `retry` replaces kafkajs defaults, so preserve `retries: 5` explicitly.
        retry: {
          retries: 5,
          restartOnFailure: async () => this.consumer === consumer && !this.stopRequested,
        },
      });
      this.consumer = consumer;
      consumer.on(consumer.events.CRASH, ({ payload }) => {
        if (this.consumer !== consumer || this.stopRequested) return;
        this.handleCrash(payload);
      });
      consumer.on(consumer.events.GROUP_JOIN, () => {
        if (this.consumer !== consumer) return;
        this.metrics.setConnection('source', 'connected');
      });
      consumer.on(consumer.events.END_BATCH_PROCESS, ({ payload }) => {
        if (this.consumer !== consumer || payload.batchSize !== 0) return;
        const { partition, highWatermark, lastOffset } = payload;
        this.metrics.recordBatch(partition, highWatermark, (BigInt(lastOffset) + 1n).toString());
        this.updateCatchUp(partition, lastOffset);
      });
      await this.cancellable(consumer, consumer.connect());
      this.metrics.setConnection('source', 'connected');
      if (this.startCancelled()) return;
      // Every partition already has a committed start offset above; fromBeginning: true only
      // ensures an offset purged mid-run resets to the oldest remaining message instead of latest.
      await this.cancellable(consumer, consumer.subscribe({ topic: source.topic, fromBeginning: true }));
      this.log(`Subscribed to source topic "${source.topic}" on (${source.brokers.join(', ')})`);
      if (this.startCancelled()) return;

      const running = consumer.run({
        eachBatchAutoResolve: false,
        eachBatch: async (payload) => {
          if (this.consumer !== consumer || this.stopRequested) return;
          await this.forwardBatch(producer, target, payload);
        },
      });
      await this.waitForJoin(consumer, running);

      if (this.startCancelled()) return;
      if (this.consumer !== consumer) {
        throw new Error(this.lastError || 'Consumer stopped while starting');
      }

      position.commitState = null;
      this.status = 'running';
      this.stats.startedAt = new Date().toISOString();
      this.log('Bridge is running');
    } catch (err) {
      // Once stop() is requested, any failure of the abandoned start counts as a cancellation.
      if (this.startCancelled()) return;
      this.lastError = err.message;
      this.log(`ERROR starting bridge: ${err.message}`);
      await this.disconnectClients();
      this.status = 'stopped';
      throw err;
    } finally {
      this.warnIfPositionMoved(position.commitState, groupId, startFrom);
    }
  }

  async saveStartPosition(kafka, position, options) {
    try {
      await commitGroupOffsets(kafka, {
        ...options,
        signal: this.startAbort.signal,
        leaveGraceMs: this.joinGraceMs,
      });
      position.commitState = 'verified';
    } catch (err) {
      // Record it here: a stop while closing the admin replaces this error with a cancellation.
      if (err && err.commitState && position.commitState !== 'saved') {
        position.commitState = err.commitState;
      }
      throw err;
    }
  }

  warnIfPositionMoved(commitState, groupId, startFrom) {
    const reasons = {
      verified: `, but the start position of group "${groupId}" was already moved (${startFrom})`,
      saved: `, but Kafka already accepted the new start position of group "${groupId}" (${startFrom}); it was not verified`,
      unknown: ` while saving the start position of group "${groupId}" (${startFrom}); it may or may not have been moved`,
    };
    if (commitState) this.log(`WARNING: start did not finish${reasons[commitState]}`);
  }

  async countPartitions(kafka, topic, side) {
    const admin = kafka.admin();
    await this.cancellable(admin, admin.connect());
    try {
      const { topics } = await this.cancellable(
        admin,
        admin.fetchTopicMetadata({ topics: [topic] })
      );
      return topics[0].partitions.length;
    } catch (err) {
      if (err && err.isStartCancelled) throw err;
      throw withTopicGuide(err, { side, topic });
    } finally {
      await this.releaseAdmin(admin);
    }
  }

  async checkPartitionCounts(sourceKafka, sourceTopic, targetKafka, targetTopic) {
    const [sourceCount, targetCount] = await Promise.all([
      this.countPartitions(sourceKafka, sourceTopic, 'A'),
      this.countPartitions(targetKafka, targetTopic, 'B'),
    ]);
    if (targetCount < sourceCount) {
      throw new Error(
        `Target topic "${targetTopic}" has ${targetCount} partition(s) but source topic "${sourceTopic}" has ` +
          `${sourceCount}; "preserve partition" needs at least as many partitions on the target`
      );
    }
  }

  /**
   * Sets the group's committed offsets before the consumer joins and returns the partitions
   * to throttle while catching up as [{ partition, nextOffset, high }].
   * - earliest: all partitions (nextOffset = low).
   * - latest: none.
   * - resume: in-range committed offsets are left alone. Missing ones (-1 or absent) and
   *   offsets beyond high are moved to high; offsets below low are moved to low so remaining
   *   messages are forwarded instead of skipped. Returns all partitions with nextOffset < high
   *   when catchUpLimit > 0 and total backlog exceeds catchUpLimit * CATCH_UP_BACKLOG_SECONDS;
   *   otherwise returns only expired-offset partitions.
   *
   * position keeps the offsets of the first attempt across retries. Otherwise messages arriving between
   * attempts would be skipped, and a position saved by a failed attempt would be taken for the original
   * one, losing the deleted-message warning and the rate limit.
   */
  async prepareGroupOffsets(
    kafka,
    groupId,
    topic,
    startFrom,
    catchUpLimit = 0,
    position = { committed: null, latest: new Map(), commitState: null }
  ) {
    const latestOffsets = position.latest;
    const admin = kafka.admin();
    await this.cancellable(admin, admin.connect());
    try {
      if (startFrom === 'resume' && !position.committed) {
        const [committed] = await this.cancellable(
          admin,
          admin.fetchOffsets({ groupId, topics: [topic] })
        );
        position.committed = new Map(committed.partitions.map((p) => [p.partition, p.offset]));
      }

      const offsets = await this.cancellable(admin, admin.fetchTopicOffsets(topic));
      for (const { partition, high, low } of offsets) {
        const first = latestOffsets.get(partition);
        // Stay within the topic if it was recreated or old messages were deleted between attempts.
        if (first === undefined || BigInt(high) < BigInt(first)) latestOffsets.set(partition, high);
        else if (BigInt(first) < BigInt(low)) latestOffsets.set(partition, low);
      }

      if (startFrom !== 'resume') {
        const partitions = offsets.map(({ partition, low }) => ({
          partition,
          offset: startFrom === 'earliest' ? low : latestOffsets.get(partition),
        }));
        await this.saveStartPosition(kafka, position, { admin, groupId, topic, partitions });

        const seeds = offsets.map(({ partition, high, low }) => ({
          partition,
          nextOffset: startFrom === 'earliest' ? low : latestOffsets.get(partition),
          highWatermark: high,
        }));
        this.metrics.seedPartitions(seeds);

        const summary = partitions.map((p) => `p${p.partition}=${p.offset}`).join(', ');
        this.log(`Start position: moved group "${groupId}" to ${startFrom} offsets (${summary})`);
        return startFrom === 'earliest'
          ? offsets.map(({ partition, low, high }) => ({ partition, nextOffset: low, high }))
          : [];
      }

      const missing = [];
      const expired = [];
      const beyond = [];
      const updates = [];
      let deletedCount = 0n;
      let backlog = 0n;

      const seeds = offsets.map((entry) => {
        const { partition, high, low } = entry;
        const highBig = BigInt(high);
        const lowBig = BigInt(low);
        const saved = position.committed.get(partition);
        const latest = latestOffsets.get(partition);
        let nextOffset;
        if (saved === undefined || saved === '-1') {
          nextOffset = latest;
          missing.push({ partition, offset: latest });
          updates.push({ partition, offset: latest });
        } else {
          const savedBig = BigInt(saved);
          if (savedBig < lowBig) {
            nextOffset = low;
            expired.push(entry);
            updates.push({ partition, offset: low });
            deletedCount += lowBig - (savedBig > 0n ? savedBig : 0n);
          } else if (savedBig > BigInt(latest)) {
            // Compare with the first topic end: by a retry the topic may have grown past this position.
            nextOffset = latest;
            beyond.push({ partition, offset: latest });
            updates.push({ partition, offset: latest });
          } else {
            nextOffset = saved;
          }
        }
        const nextOffsetBig = BigInt(nextOffset);
        if (highBig > nextOffsetBig) {
          backlog += highBig - nextOffsetBig;
        }
        return { partition, nextOffset, highWatermark: high };
      });

      if (updates.length > 0) {
        await this.saveStartPosition(kafka, position, { admin, groupId, topic, partitions: updates });
      }

      this.metrics.seedPartitions(seeds);

      if (updates.length === 0) {
        this.log(`Start position: resume from committed offsets of group "${groupId}"`);
      } else {
        if (missing.length > 0) {
          const summary = missing.map((p) => `p${p.partition}=${p.offset}`).join(', ');
          this.log(
            `Start position: resume group "${groupId}"; partitions without a committed offset pinned to latest (${summary})`
          );
        }
        if (expired.length > 0) {
          const summary = expired.map((p) => `p${p.partition}=${p.low}`).join(', ');
          this.log(
            `WARNING: ${deletedCount} message(s) after the committed offsets were already deleted from "${topic}"; continuing from the oldest remaining messages (${summary})`
          );
        }
        if (beyond.length > 0) {
          const summary = beyond.map((p) => `p${p.partition}=${p.offset}`).join(', ');
          this.log(
            `WARNING: committed offsets are beyond the end of "${topic}"; continuing from latest (${summary})`
          );
        }
      }

      const threshold =
        catchUpLimit > 0 ? BigInt(catchUpLimit) * BigInt(CATCH_UP_BACKLOG_SECONDS) : null;
      if (threshold !== null && backlog > threshold) {
        return seeds
          .filter(({ nextOffset, highWatermark }) => BigInt(nextOffset) < BigInt(highWatermark))
          .map(({ partition, nextOffset, highWatermark }) => ({
            partition,
            nextOffset,
            high: highWatermark,
          }));
      }

      return expired.map(({ partition, low, high }) => ({ partition, nextOffset: low, high }));
    } finally {
      await this.releaseAdmin(admin);
    }
  }

  async waitForRateLimitSlot(count, limit, { heartbeat, isRunning, isStale }) {
    let lastHeartbeatAt = this.now();
    while (this.now() < this.nextSendAt) {
      if (!isRunning() || isStale()) return false;
      const now = this.now();
      const remaining = this.nextSendAt - now;
      if (remaining <= 0) break;
      await this.sleep(Math.min(200, remaining));
      if (!isRunning() || isStale()) return false;
      const afterSleep = this.now();
      if (afterSleep - lastHeartbeatAt >= 1000) {
        await heartbeat();
        lastHeartbeatAt = this.now();
        if (!isRunning() || isStale()) return false;
      }
    }
    if (!isRunning() || isStale()) return false;
    const sendAt = this.now();
    this.nextSendAt = Math.max(sendAt, this.nextSendAt) + (count / limit) * 1000;
    return true;
  }

  async forwardBatch(producer, target, { batch, resolveOffset, heartbeat, isRunning, isStale }) {
    this.metrics.setConnection('source', 'connected');
    if (batch.messages.length > 0) {
      this.metrics.recordBatch(batch.partition, batch.highWatermark, batch.messages[0].offset);
    }
    for (let i = 0; i < batch.messages.length; ) {
      if (!isRunning() || isStale()) return;
      const limit = this.catchUpLimit > 0 && this.catchUpTargets.size > 0 ? this.catchUpLimit : 0;
      const chunkSize = limit > 0 ? Math.min(MAX_SEND_BATCH, limit) : MAX_SEND_BATCH;
      const chunk = batch.messages.slice(i, i + chunkSize);
      if (limit > 0) {
        const ready = await this.waitForRateLimitSlot(chunk.length, limit, {
          heartbeat,
          isRunning,
          isStale,
        });
        if (!ready) return;
      }
      this.stats.consumed += chunk.length;

      // Only the newest few are ever shown in the UI, so only build previews for those.
      const entries = chunk.slice(-MAX_RECENT_MESSAGES).map((message) => ({
        timestamp: new Date().toISOString(),
        partition: batch.partition,
        offset: message.offset,
        key: toPreview(message.key),
        value: toPreview(message.value),
        status: 'consumed',
      }));

      try {
        await producer.send({
          topic: target.topic,
          messages: chunk.map((message) => toOutgoing(message, batch.partition, target)),
        });
      } catch (err) {
        // KafkaJS re-wraps errors keeping only e.cause || e, so record the cause chain too.
        let cur = err;
        for (let depth = 0; depth < 5 && cur && typeof cur === 'object'; depth += 1) {
          this.sendErrors.add(cur);
          cur = cur.cause;
        }
        const guided = withTopicGuide(err, { side: 'B', topic: target.topic });
        this.stats.errors += chunk.length;
        this.metrics.recordError(chunk.length);
        this.metrics.setConnection('target', 'error');
        this.lastError = guided.message;
        entries.forEach((entry) => {
          entry.status = 'error';
          entry.error = guided.message;
          this.recordMessage(entry);
        });
        this.log(
          `ERROR forwarding ${chunk.length} message(s) (partition ${batch.partition}, offsets ` +
            `${chunk[0].offset}-${chunk[chunk.length - 1].offset}): ${guided.message}`
        );
        // Re-throw so kafkajs does NOT commit these offsets. The messages will be retried
        // (or the consumer will crash) instead of being silently dropped.
        throw err;
      }

      const lastOffset = chunk[chunk.length - 1].offset;
      const isLastChunk = i + chunk.length >= batch.messages.length;
      const progressOffset =
        isLastChunk && typeof batch.lastOffset === 'function' ? batch.lastOffset() : lastOffset;
      this.stats.produced += chunk.length;
      this.metrics.recordForwarded(batch.partition, chunk.length, progressOffset);
      this.metrics.setConnection('target', 'connected');
      entries.forEach((entry) => {
        entry.status = 'forwarded';
        this.recordMessage(entry);
      });
      resolveOffset(lastOffset);
      this.updateCatchUp(batch.partition, progressOffset);
      i += chunk.length;
      await heartbeat();
    }
  }

  updateCatchUp(partition, lastOffset) {
    if (this.catchUpLimit <= 0 || !this.catchUpTargets.has(partition)) return;
    const targetHigh = this.catchUpTargets.get(partition);
    if (BigInt(lastOffset) + 1n >= targetHigh) {
      this.catchUpTargets.delete(partition);
      if (this.catchUpTargets.size === 0) {
        this.catchUpLimit = 0;
        this.nextSendAt = 0;
        this.log('Caught up with existing messages; rate limit removed');
      }
    }
  }

  handleCrash({ error, restart }) {
    const isTarget = this.metrics.connections.target === 'error';
    let isSendError = false;
    let cur = error;
    for (let i = 0; i <= 5 && cur; i += 1) {
      if (typeof cur === 'object' && this.sendErrors.has(cur)) {
        isSendError = true;
        break;
      }
      cur = typeof cur === 'object' ? cur.cause : null;
    }
    const guided = withTopicGuide(error, {
      side: isSendError ? 'B' : 'A',
      topic: isSendError ? this.topics.target : this.topics.source,
    });
    const message = guided && guided.message ? guided.message : String(guided);
    this.lastError = message;
    if (restart) {
      // Keep target errors attributed to target rather than marking source as errored.
      if (!isTarget) {
        this.metrics.setConnection('source', 'error');
      }
      this.log(`Consumer crashed and will restart automatically: ${message}`);
      return;
    }
    this.log(`ERROR consumer crashed and will not restart: ${message}`);
    this.status = 'error';
    this.disconnectClients();
  }

  async disconnectClients() {
    const runId = this.runId;
    this.metrics.setConnection('source', 'disconnected');
    this.metrics.setConnection('target', 'disconnected');
    const clients = [
      ['consumer', this.consumer],
      ['producer', this.producer],
    ];
    this.consumer = null;
    this.producer = null;
    for (const [name, client] of clients) {
      if (!client) continue;
      try {
        await client.disconnect();
      } catch (err) {
        if (this.runId === runId && !this.lastError) {
          this.lastError = err.message;
        }
        this.log(`ERROR disconnecting ${name}: ${err.message}`);
      }
    }
    // Mark lag unknown after clients drain so late sends cannot overwrite it.
    if (this.runId === runId) {
      this.metrics.markLagUnknown();
    }
  }

  async stop() {
    if (this.startPromise) {
      this.stopRequested = true;
      if (this.startAbort) {
        this.startAbort.abort();
      }
      await this.startPromise.catch(() => {});
    }
    if (this.status === 'stopped') return;
    this.status = 'stopping';
    await this.disconnectClients();
    this.status = 'stopped';
    this.log('Bridge stopped');
  }
}

module.exports = KafkaBridge;
