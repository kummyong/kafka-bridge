jest.mock('kafkajs');
jest.mock('../groupOffsets', () => ({ commitGroupOffsets: jest.fn() }));

const KafkaBridge = require('../bridge');
const { commitGroupOffsets } = require('../groupOffsets');
const {
  __producerInstances,
  __consumerInstances,
  __kafkaConstructorCalls,
  __adminInstances,
  __setTopicPartitions,
  __setCommittedOffsets,
  __setNextProducerConnectError,
  __setNextConsumerConnectError,
  __reset,
} = require('kafkajs');

const baseConfig = {
  source: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'g1' },
  target: { brokers: ['localhost:9093'], topic: 'orders-mirror' },
};

describe('KafkaBridge', () => {
  let bridge;

  beforeEach(() => {
    __reset();
    commitGroupOffsets.mockReset().mockResolvedValue(undefined);
    bridge = new KafkaBridge();
  });

  test('starts in stopped state with empty stats and no messages', () => {
    expect(bridge.getStatus()).toEqual({
      status: 'stopped',
      stats: { consumed: 0, produced: 0, errors: 0, startedAt: null },
      lastError: null,
    });
    expect(bridge.getRecentMessages()).toEqual([]);
  });

  test('log() emits a timestamped line', () => {
    const handler = jest.fn();
    bridge.on('log', handler);
    bridge.log('hello world');
    expect(handler).toHaveBeenCalledTimes(1);
    expect(handler.mock.calls[0][0]).toMatch(/^\[.+\] hello world$/);
  });

  test('recordMessage caps the buffer at 20 entries, dropping the oldest', () => {
    for (let i = 0; i < 25; i += 1) {
      bridge.recordMessage({ i });
    }
    const messages = bridge.getRecentMessages();
    expect(messages).toHaveLength(20);
    expect(messages[0].i).toBe(5);
    expect(messages[19].i).toBe(24);
  });

  test('start() connects producer/consumer, subscribes, and becomes running', async () => {
    await bridge.start(baseConfig);

    expect(bridge.status).toBe('running');
    expect(bridge.stats.startedAt).not.toBeNull();

    const producer = __producerInstances[0];
    const consumer = __consumerInstances[0];
    expect(producer.connect).toHaveBeenCalledTimes(1);
    expect(consumer.connect).toHaveBeenCalledTimes(1);
    expect(consumer.subscribe).toHaveBeenCalledWith({ topic: 'orders', fromBeginning: true });

    expect(__kafkaConstructorCalls[0]).toMatchObject({ brokers: ['localhost:9092'] });
    expect(__kafkaConstructorCalls[1]).toMatchObject({ brokers: ['localhost:9093'] });
  });

  test('start() defaults groupId and, for a new group, pins every partition to latest', async () => {
    __setTopicPartitions('orders', 2);
    await bridge.start({
      source: { brokers: ['localhost:9092'], topic: 'orders' },
      target: { brokers: ['localhost:9093'], topic: 'orders-mirror' },
    });
    const [admin] = __adminInstances;
    expect(admin.fetchOffsets).toHaveBeenCalledWith({ groupId: 'kafka-bridge-group', topics: ['orders'] });
    expect(commitGroupOffsets).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({
        groupId: 'kafka-bridge-group',
        topic: 'orders',
        partitions: [
          { partition: 0, offset: '100' },
          { partition: 1, offset: '101' },
        ],
      })
    );
    expect(__consumerInstances[0].subscribe).toHaveBeenCalledWith({ topic: 'orders', fromBeginning: true });
  });

  test('resume pins only partitions that have no committed offset', async () => {
    __setTopicPartitions('orders', 3);
    __setCommittedOffsets('orders', { 0: '7', 2: '9' });
    const logs = [];
    bridge.on('log', (l) => logs.push(l));

    await bridge.start(baseConfig);

    expect(commitGroupOffsets).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({
        groupId: 'g1',
        topic: 'orders',
        partitions: [{ partition: 1, offset: '101' }],
      })
    );
    expect(logs.some((l) => l.includes('without a committed offset pinned to latest (p1=101)'))).toBe(true);
  });

  test('resume leaves offsets untouched when every partition has a committed offset', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '7', 1: '8' });
    const logs = [];
    bridge.on('log', (l) => logs.push(l));

    await bridge.start(baseConfig);

    const [admin] = __adminInstances;
    expect(commitGroupOffsets).not.toHaveBeenCalled();
    expect(admin.fetchTopicOffsets).toHaveBeenCalledTimes(1);
    expect(admin.disconnect).toHaveBeenCalledTimes(1);
    expect(logs.some((l) => l.includes('resume from committed offsets of group "g1"'))).toBe(true);
  });

  test.each([
    ['latest', ['100', '101']],
    ['earliest', ['0', '1']],
  ])('start({ startFrom: %s }) moves group offsets before consuming', async (startFrom, expected) => {
    __setTopicPartitions('orders', 2);
    const logs = [];
    bridge.on('log', (l) => logs.push(l));

    await bridge.start(baseConfig, { startFrom });

    const [admin] = __adminInstances;
    expect(admin.fetchTopicOffsets).toHaveBeenCalledWith('orders');
    expect(commitGroupOffsets).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({
        groupId: 'g1',
        topic: 'orders',
        partitions: [
          { partition: 0, offset: expected[0] },
          { partition: 1, offset: expected[1] },
        ],
      })
    );
    expect(admin.disconnect).toHaveBeenCalledTimes(1);
    // offsets are moved before the consumer joins the group
    expect(commitGroupOffsets.mock.invocationCallOrder[0]).toBeLessThan(
      __consumerInstances[0].connect.mock.invocationCallOrder[0]
    );
    expect(__consumerInstances[0].subscribe).toHaveBeenCalledWith({
      topic: 'orders',
      fromBeginning: true,
    });
    expect(logs.some((l) => l.includes(`moved group "g1" to ${startFrom} offsets (p0=${expected[0]}, p1=${expected[1]})`))).toBe(true);
    expect(bridge.status).toBe('running');
  });

  test('start() fails cleanly when moving offsets fails (e.g. group still active)', async () => {
    commitGroupOffsets.mockRejectedValueOnce(new Error('The consumer group must have no running instances'));
    await expect(bridge.start(baseConfig, { startFrom: 'latest' })).rejects.toThrow(/no running instances/);
    expect(bridge.status).toBe('stopped');
    expect(__adminInstances[0].disconnect).toHaveBeenCalledTimes(1);
    expect(__consumerInstances).toHaveLength(0);
    expect(__producerInstances[0].disconnect).toHaveBeenCalledTimes(1);
  });

  test('stop() during start cancels offset commit and finishes cleanly', async () => {
    let signalReceived;
    let notifyEntered;
    const entered = new Promise((resolve) => {
      notifyEntered = resolve;
    });
    commitGroupOffsets.mockImplementationOnce((_kafka, { signal }) => {
      signalReceived = signal;
      notifyEntered();
      return new Promise((_, reject) => {
        if (signal.aborted) {
          reject(new Error('Start cancelled by stop request'));
          return;
        }
        signal.addEventListener('abort', () => {
          reject(new Error('Start cancelled by stop request'));
        }, { once: true });
      });
    });

    const startPromise = bridge.start(baseConfig, { startFrom: 'latest' });
    await entered;
    const stopPromise = bridge.stop();
    await Promise.all([startPromise, stopPromise]);

    expect(signalReceived.aborted).toBe(true);
    expect(bridge.status).toBe('stopped');
    expect(bridge.lastError).toBeNull();
    expect(__consumerInstances).toHaveLength(0);
  });

  test('start() rejects an unknown start position', async () => {
    await expect(bridge.start(baseConfig, { startFrom: 'middle' })).rejects.toThrow(/Invalid start position/);
    expect(bridge.status).toBe('stopped');
  });

  test('start() applies ssl and sasl options to the kafka config', async () => {
    await bridge.start({
      source: {
        brokers: ['localhost:9092'],
        topic: 'orders',
        ssl: true,
        sasl: { mechanism: 'plain', username: 'u', password: 'p' },
      },
      target: { brokers: ['localhost:9093'], topic: 'orders-mirror' },
    });
    expect(__kafkaConstructorCalls[0]).toMatchObject({
      ssl: true,
      sasl: { mechanism: 'plain', username: 'u', password: 'p' },
    });
    // target has no ssl/sasl configured
    expect(__kafkaConstructorCalls[1].ssl).toBeUndefined();
    expect(__kafkaConstructorCalls[1].sasl).toBeUndefined();
  });

  test('start() rejects when already running', async () => {
    await bridge.start(baseConfig);
    await expect(bridge.start(baseConfig)).rejects.toThrow('Bridge is already running');
  });

  test('start() rejects when already starting', async () => {
    const promise = bridge.start(baseConfig);
    expect(bridge.status).toBe('starting');
    await expect(bridge.start(baseConfig)).rejects.toThrow('Bridge is already running');
    await promise;
  });

  function deliver(consumer, partition, messages, { running = true, stale = false } = {}) {
    const resolveOffset = jest.fn();
    const heartbeat = jest.fn().mockResolvedValue(undefined);
    const promise = consumer.eachBatch({
      batch: { topic: 'orders', partition, messages },
      resolveOffset,
      heartbeat,
      isRunning: () => running,
      isStale: () => stale,
    });
    return { promise, resolveOffset, heartbeat };
  }

  const msg = (offset, key, value, extra = {}) => ({
    offset: String(offset),
    key: key === null ? null : Buffer.from(key),
    value: Buffer.from(value),
    headers: {},
    timestamp: '1700000000000',
    ...extra,
  });

  test('run() uses eachBatch with manual offset resolution', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    expect(consumer.run).toHaveBeenCalledWith({ eachBatchAutoResolve: false, eachBatch: expect.any(Function) });
  });

  test('eachBatch forwards a batch in one send, resolves the last offset and heartbeats', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];

    const { promise, resolveOffset, heartbeat } = deliver(consumer, 0, [
      msg(1, 'order-1', '{"a":1}'),
      msg(2, 'order-2', '{"a":2}'),
    ]);
    await promise;

    expect(bridge.stats).toMatchObject({ consumed: 2, produced: 2, errors: 0 });
    expect(producer.send).toHaveBeenCalledTimes(1);
    expect(producer.send).toHaveBeenCalledWith({
      topic: 'orders-mirror',
      messages: [
        { key: Buffer.from('order-1'), value: Buffer.from('{"a":1}'), headers: {} },
        { key: Buffer.from('order-2'), value: Buffer.from('{"a":2}'), headers: {} },
      ],
    });
    expect(resolveOffset).toHaveBeenCalledWith('2');
    expect(heartbeat).toHaveBeenCalledTimes(1);

    const entries = bridge.getRecentMessages();
    expect(entries).toHaveLength(2);
    expect(entries[1]).toMatchObject({
      partition: 0,
      offset: '2',
      key: 'order-2',
      value: '{"a":2}',
      status: 'forwarded',
    });
  });

  test('eachBatch splits large batches into chunks of 500 and resolves after each', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];
    const messages = Array.from({ length: 1200 }, (_, i) => msg(i, `k${i}`, `v${i}`));

    const { promise, resolveOffset, heartbeat } = deliver(consumer, 0, messages);
    await promise;

    expect(producer.send.mock.calls.map(([arg]) => arg.messages.length)).toEqual([500, 500, 200]);
    expect(resolveOffset.mock.calls.map(([o]) => o)).toEqual(['499', '999', '1199']);
    expect(heartbeat).toHaveBeenCalledTimes(3);
    expect(bridge.stats.produced).toBe(1200);
    // previews are only kept for the newest 20
    expect(bridge.getRecentMessages()).toHaveLength(20);
    expect(bridge.getRecentMessages()[19].offset).toBe('1199');
  });

  test('eachBatch stops early when the consumer is no longer running or the batch is stale', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];

    await deliver(consumer, 0, [msg(1, 'k', 'v')], { running: false }).promise;
    await deliver(consumer, 0, [msg(2, 'k', 'v')], { stale: true }).promise;

    expect(producer.send).not.toHaveBeenCalled();
    expect(bridge.stats.consumed).toBe(0);
  });

  test('eachBatch handles a null key gracefully', async () => {
    await bridge.start(baseConfig);
    await deliver(__consumerInstances[0], 0, [msg(2, null, 'v')]).promise;
    const [entry] = bridge.getRecentMessages();
    expect(entry.key).toBeNull();
  });

  test('eachBatch truncates long values in the preview', async () => {
    await bridge.start(baseConfig);
    await deliver(__consumerInstances[0], 0, [msg(3, null, 'x'.repeat(600))]).promise;
    const [entry] = bridge.getRecentMessages();
    expect(entry.value.length).toBe(501); // 500 chars + ellipsis marker
    expect(entry.value.endsWith('…')).toBe(true);
  });

  test('eachBatch rethrows without resolving offsets when forwarding fails', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];
    producer.send.mockRejectedValueOnce(new Error('send failed'));

    const { promise, resolveOffset } = deliver(consumer, 1, [msg(4, 'k', 'v'), msg(5, 'k', 'v')]);
    // The error must propagate so kafkajs does not commit the offsets (no silent message loss).
    await expect(promise).rejects.toThrow('send failed');

    expect(resolveOffset).not.toHaveBeenCalled();
    expect(bridge.stats).toMatchObject({ consumed: 2, produced: 0, errors: 2 });
    expect(bridge.lastError).toBe('send failed');

    const entries = bridge.getRecentMessages();
    expect(entries.map((e) => e.status)).toEqual(['error', 'error']);
    expect(entries[0].error).toBe('send failed');
  });

  test('a failure in a later chunk keeps the offsets of earlier chunks resolved', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];
    producer.send.mockResolvedValueOnce(undefined).mockRejectedValueOnce(new Error('boom'));
    const messages = Array.from({ length: 700 }, (_, i) => msg(i, 'k', 'v'));

    const { promise, resolveOffset } = deliver(consumer, 0, messages);
    await expect(promise).rejects.toThrow('boom');

    expect(resolveOffset.mock.calls).toEqual([['499']]);
    expect(bridge.stats).toMatchObject({ produced: 500, errors: 200 });
  });

  test('preserveTimestamp and preservePartition are applied to outgoing messages', async () => {
    __setTopicPartitions('orders', 3);
    __setTopicPartitions('orders-mirror', 3);
    await bridge.start({
      source: baseConfig.source,
      target: { ...baseConfig.target, preserveTimestamp: true, preservePartition: true },
    });

    await deliver(__consumerInstances[0], 2, [msg(1, 'k', 'v', { timestamp: '1690000000000' })]).promise;

    expect(__producerInstances[0].send.mock.calls[0][0].messages[0]).toEqual({
      key: Buffer.from('k'),
      value: Buffer.from('v'),
      headers: {},
      timestamp: '1690000000000',
      partition: 2,
    });
  });

  test('preservePartition checks partition counts and disconnects the admin clients', async () => {
    __setTopicPartitions('orders', 3);
    __setTopicPartitions('orders-mirror', 4);
    await bridge.start({ source: baseConfig.source, target: { ...baseConfig.target, preservePartition: true } });

    expect(bridge.status).toBe('running');
    const metadataAdmins = __adminInstances.filter((a) => a.fetchTopicMetadata.mock.calls.length > 0);
    expect(metadataAdmins).toHaveLength(2);
    __adminInstances.forEach((admin) => expect(admin.disconnect).toHaveBeenCalledTimes(1));
  });

  test('preservePartition refuses to start when the target has fewer partitions', async () => {
    __setTopicPartitions('orders', 6);
    __setTopicPartitions('orders-mirror', 3);

    await expect(
      bridge.start({ source: baseConfig.source, target: { ...baseConfig.target, preservePartition: true } })
    ).rejects.toThrow(/has 3 partition\(s\) but source topic "orders" has 6/);

    expect(bridge.status).toBe('stopped');
    expect(__consumerInstances).toHaveLength(0);
    expect(__producerInstances[0].disconnect).toHaveBeenCalledTimes(1);
  });

  test('without preserve options no partition check is made and no partition/timestamp is set', async () => {
    await bridge.start(baseConfig);
    await deliver(__consumerInstances[0], 5, [msg(1, 'k', 'v')]).promise;
    __adminInstances.forEach((admin) => expect(admin.fetchTopicMetadata).not.toHaveBeenCalled());
    const [out] = __producerInstances[0].send.mock.calls[0][0].messages;
    expect(out).not.toHaveProperty('partition');
    expect(out).not.toHaveProperty('timestamp');
  });

  test('start() failure on producer.connect leaves the bridge stopped with lastError set', async () => {
    __setNextProducerConnectError(new Error('producer conn fail'));
    await expect(bridge.start(baseConfig)).rejects.toThrow('producer conn fail');
    expect(bridge.status).toBe('stopped');
    expect(bridge.lastError).toBe('producer conn fail');
  });

  test('start() failure on consumer.connect leaves the bridge stopped with lastError set', async () => {
    __setNextConsumerConnectError(new Error('consumer conn fail'));
    await expect(bridge.start(baseConfig)).rejects.toThrow('consumer conn fail');
    expect(bridge.status).toBe('stopped');
    expect(bridge.lastError).toBe('consumer conn fail');
    // producer was connected successfully before the consumer failed, so it must be cleaned up
    expect(__producerInstances[0].disconnect).toHaveBeenCalledTimes(1);
  });

  test('stop() disconnects consumer and producer and returns to stopped', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];

    await bridge.stop();

    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(producer.disconnect).toHaveBeenCalledTimes(1);
    expect(bridge.status).toBe('stopped');
    expect(bridge.consumer).toBeNull();
    expect(bridge.producer).toBeNull();
  });

  test('stop() is a no-op when already stopped', async () => {
    await bridge.stop();
    expect(bridge.status).toBe('stopped');
  });

  test('stop() skips producer disconnect when producer reference is already cleared', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    bridge.producer = null;

    await bridge.stop();

    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(bridge.status).toBe('stopped');
  });

  test('stop() skips consumer disconnect when consumer reference is already cleared', async () => {
    await bridge.start(baseConfig);
    const producer = __producerInstances[0];
    bridge.consumer = null;

    await bridge.stop();

    expect(producer.disconnect).toHaveBeenCalledTimes(1);
    expect(bridge.status).toBe('stopped');
  });

  test('stop() records lastError when disconnect fails but still ends stopped', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    consumer.disconnect.mockRejectedValueOnce(new Error('disconnect fail'));

    await bridge.stop();

    expect(bridge.lastError).toBe('disconnect fail');
    expect(bridge.status).toBe('stopped');
  });

  test('stop() still disconnects the producer when consumer disconnect fails', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];
    consumer.disconnect.mockRejectedValueOnce(new Error('disconnect fail'));

    await bridge.stop();

    expect(producer.disconnect).toHaveBeenCalledTimes(1);
    expect(bridge.consumer).toBeNull();
    expect(bridge.producer).toBeNull();
  });

  test('registers a CRASH listener on the consumer', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    expect(consumer.on).toHaveBeenCalledWith('consumer.crash', expect.any(Function));
  });

  test('a restartable consumer crash keeps the bridge running and records lastError', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];

    consumer.emit('consumer.crash', { error: new Error('broker gone'), restart: true });

    expect(bridge.status).toBe('running');
    expect(bridge.lastError).toBe('broker gone');
    expect(__producerInstances[0].disconnect).not.toHaveBeenCalled();
  });

  test('a non-restartable consumer crash moves the bridge to error and disconnects', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];

    consumer.emit('consumer.crash', { error: new Error('fatal'), restart: false });
    await new Promise((r) => setImmediate(r));

    expect(bridge.status).toBe('error');
    expect(bridge.lastError).toBe('fatal');
    expect(producer.disconnect).toHaveBeenCalledTimes(1);

    // stop() from the error state returns to stopped; start() is allowed again
    await bridge.stop();
    expect(bridge.status).toBe('stopped');
    await bridge.start(baseConfig);
    expect(bridge.status).toBe('running');
  });

  describe('catch-up rate limit', () => {
    function installFakeClock(targetBridge, startTime = 0) {
      let now = startTime;
      const sleeps = [];
      targetBridge.now = () => now;
      targetBridge.sleep = jest.fn(async (ms) => {
        sleeps.push(ms);
        now += ms;
      });
      return {
        getNow: () => now,
        sleeps,
      };
    }

    function makeMessages(startOffset, count) {
      return Array.from({ length: count }, (_, idx) =>
        msg(startOffset + idx, `k-${startOffset + idx}`, `v-${startOffset + idx}`)
      );
    }

    function countReleaseLogs(logs) {
      return logs.filter((line) =>
        line.includes('Caught up with existing messages; rate limit removed')
      ).length;
    }

    test('throttles earliest catch-up to limit per second with short sleeps and heartbeats', async () => {
      const logs = [];
      bridge.on('log', (line) => logs.push(line));
      const clock = installFakeClock(bridge, 0);

      await bridge.start(baseConfig, {
        startFrom: 'earliest',
        catchUpLimit: 10,
      });

      const consumer = __consumerInstances.at(-1);
      const producer = __producerInstances.at(-1);
      const { promise, heartbeat } = deliver(consumer, 0, makeMessages(0, 30));
      await promise;

      expect(producer.send).toHaveBeenCalledTimes(3);
      for (const [call] of producer.send.mock.calls) {
        expect(call.messages).toHaveLength(10);
      }
      expect(clock.getNow()).toBe(2000);
      expect(clock.sleeps.length).toBeGreaterThan(0);
      expect(Math.max(...clock.sleeps)).toBeLessThanOrEqual(200);
      expect(heartbeat.mock.calls.length).toBeGreaterThan(3);

      await bridge.stop();
    });

    test('removes rate limit and logs once after forwarding through target high offset', async () => {
      const logs = [];
      bridge.on('log', (line) => logs.push(line));
      installFakeClock(bridge, 0);

      await bridge.start(baseConfig, {
        startFrom: 'earliest',
        catchUpLimit: 10,
      });

      expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });

      const consumer = __consumerInstances.at(-1);
      await deliver(consumer, 0, makeMessages(0, 99)).promise;

      expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });
      expect(countReleaseLogs(logs)).toBe(0);

      await deliver(consumer, 0, [msg(99, 'k-99', 'v-99')]).promise;

      expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
      expect(countReleaseLogs(logs)).toBe(1);

      bridge.sleep.mockClear();
      await deliver(consumer, 0, makeMessages(100, 15)).promise;

      expect(bridge.sleep).not.toHaveBeenCalled();

      await bridge.stop();
    });

    test('keeps rate limit until all partitions catch up', async () => {
      __setTopicPartitions('orders', 2);
      const logs = [];
      bridge.on('log', (line) => logs.push(line));
      installFakeClock(bridge, 0);

      await bridge.start(baseConfig, {
        startFrom: 'earliest',
        catchUpLimit: 10,
      });

      const consumer = __consumerInstances.at(-1);
      await deliver(consumer, 0, [msg(99, 'p0', 'done')]).promise;

      expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });
      expect(countReleaseLogs(logs)).toBe(0);

      await deliver(consumer, 1, [msg(99, 'p1', 'almost')]).promise;

      expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });
      expect(countReleaseLogs(logs)).toBe(0);

      await deliver(consumer, 1, [msg(100, 'p1', 'done')]).promise;

      expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
      expect(countReleaseLogs(logs)).toBe(1);

      await bridge.stop();
    });

    test('stops without sending or resolving offset when isRunning becomes false while waiting', async () => {
      let now = 0;
      let running = true;
      bridge.now = () => now;
      bridge.sleep = jest.fn(async (ms) => {
        now += ms;
        running = false;
      });

      await bridge.start(baseConfig, {
        startFrom: 'earliest',
        catchUpLimit: 10,
      });

      const consumer = __consumerInstances.at(-1);
      const producer = __producerInstances.at(-1);
      await deliver(consumer, 0, makeMessages(0, 10)).promise;

      producer.send.mockClear();
      const resolveOffset = jest.fn();
      const heartbeat = jest.fn().mockResolvedValue(undefined);

      await consumer.eachBatch({
        batch: { topic: 'orders', partition: 0, messages: [msg(10, 'k-10', 'v-10')] },
        resolveOffset,
        heartbeat,
        isRunning: () => running,
        isStale: () => false,
      });

      expect(bridge.sleep).toHaveBeenCalled();
      expect(producer.send).not.toHaveBeenCalled();
      expect(resolveOffset).not.toHaveBeenCalled();

      await bridge.stop();
    });

    test.each([
      { startFrom: 'resume', catchUpLimit: 10 },
      { startFrom: 'latest', catchUpLimit: 10 },
      { startFrom: 'earliest', catchUpLimit: 0 },
    ])('does not sleep for startFrom=$startFrom with catchUpLimit=$catchUpLimit', async ({ startFrom, catchUpLimit }) => {
      installFakeClock(bridge, 0);

      await bridge.start(baseConfig, {
        startFrom,
        catchUpLimit,
      });

      const consumer = __consumerInstances.at(-1);
      await deliver(consumer, 0, makeMessages(0, 25)).promise;

      expect(bridge.sleep).not.toHaveBeenCalled();
      expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });

      await bridge.stop();
    });

    test('clears previous catch-up limit after stop and restart with resume', async () => {
      installFakeClock(bridge, 0);

      await bridge.start(baseConfig, {
        startFrom: 'earliest',
        catchUpLimit: 10,
      });

      const consumer1 = __consumerInstances.at(-1);
      await deliver(consumer1, 0, makeMessages(0, 10)).promise;
      expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });

      await bridge.stop();
      bridge.sleep.mockClear();

      await bridge.start(baseConfig, {
        startFrom: 'resume',
      });

      expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
      const consumer2 = __consumerInstances.at(-1);
      await deliver(consumer2, 0, makeMessages(10, 15)).promise;
      expect(bridge.sleep).not.toHaveBeenCalled();

      await bridge.stop();
    });
  });

  test('handles a crash payload whose error is not an Error instance', async () => {
    await bridge.start(baseConfig);
    __consumerInstances[0].emit('consumer.crash', { error: 'weird', restart: true });
    expect(bridge.lastError).toBe('weird');
  });

  test('configures consumer retry with retries: 5 and restartOnFailure tied to active consumer', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];

    expect(consumer.options.retry.retries).toBe(5);
    await expect(consumer.options.retry.restartOnFailure(new Error('fail'))).resolves.toBe(true);

    const stopPromise = bridge.stop();
    await expect(consumer.options.retry.restartOnFailure(new Error('fail'))).resolves.toBe(false);
    await stopPromise;
    await expect(consumer.options.retry.restartOnFailure(new Error('fail'))).resolves.toBe(false);
  });

  test('ignores CRASH and GROUP_JOIN events from a stale consumer after stop()', async () => {
    await bridge.start(baseConfig);
    const oldConsumer = __consumerInstances[0];
    await bridge.stop();

    const errorBefore = bridge.lastError;
    const connectionsBefore = { ...bridge.metrics.connections };

    oldConsumer.emit('consumer.crash', { error: new Error('late restartable'), restart: true });
    expect(bridge.status).toBe('stopped');
    expect(bridge.lastError).toBe(errorBefore);
    expect(bridge.metrics.connections).toEqual(connectionsBefore);

    oldConsumer.emit('consumer.crash', { error: new Error('late fatal'), restart: false });
    await new Promise((r) => setImmediate(r));
    expect(bridge.status).toBe('stopped');
    expect(bridge.lastError).toBe(errorBefore);
    expect(bridge.metrics.connections).toEqual(connectionsBefore);

    oldConsumer.emit('consumer.group_join', {});
    expect(bridge.status).toBe('stopped');
    expect(bridge.lastError).toBe(errorBefore);
    expect(bridge.metrics.connections).toEqual(connectionsBefore);
  });

  test('ignores eachBatch and CRASH from a stale consumer after stop and restart', async () => {
    await bridge.start(baseConfig);
    const oldConsumer = __consumerInstances[0];
    const oldProducer = __producerInstances[0];

    await bridge.stop();
    await bridge.start(baseConfig);
    const newProducer = __producerInstances[1];

    const { promise, resolveOffset } = deliver(oldConsumer, 0, [
      msg(1, 'order-1', '{"a":1}'),
    ]);
    await promise;

    expect(oldProducer.send).not.toHaveBeenCalled();
    expect(newProducer.send).not.toHaveBeenCalled();
    expect(resolveOffset).not.toHaveBeenCalled();
    expect(bridge.stats.consumed).toBe(0);

    oldConsumer.emit('consumer.crash', { error: new Error('old fatal'), restart: false });
    await new Promise((r) => setImmediate(r));
    expect(bridge.status).toBe('running');
  });

  test('stop() called during start waits for start to finish, then stops', async () => {
    const startPromise = bridge.start(baseConfig);
    expect(bridge.status).toBe('starting');

    await bridge.stop();
    await startPromise;

    expect(bridge.status).toBe('stopped');
    expect(__consumerInstances[0].disconnect).toHaveBeenCalledTimes(1);
    expect(__producerInstances[0].disconnect).toHaveBeenCalledTimes(1);
  });

  test('stop() called during a failing start leaves the bridge stopped', async () => {
    __setNextConsumerConnectError(new Error('consumer conn fail'));
    const startPromise = bridge.start(baseConfig);

    await bridge.stop();
    await expect(startPromise).rejects.toThrow('consumer conn fail');

    expect(bridge.status).toBe('stopped');
  });

  test('start() retries prepareGroupOffsets on transient coordinator error type and succeeds', async () => {
    const { Kafka } = require('kafkajs');
    const origAdmin = Kafka.prototype.admin;
    bridge.coordinatorRetryDelayMs = 0;
    let calls = 0;
    Kafka.prototype.admin = function admin() {
      const a = origAdmin.call(this);
      calls += 1;
      if (calls <= 2) {
        const err = new Error('This is not the correct coordinator for this group');
        err.type = 'NOT_COORDINATOR_FOR_GROUP';
        a.fetchOffsets.mockRejectedValueOnce(err);
      }
      return a;
    };
    try {
      await bridge.start(baseConfig);
    } finally {
      Kafka.prototype.admin = origAdmin;
    }
    expect(calls).toBe(3);
    expect(bridge.status).toBe('running');
    expect(bridge.lastError).toBeNull();
    expect(__adminInstances).toHaveLength(3);
    for (const a of __adminInstances) {
      expect(a.disconnect).toHaveBeenCalledTimes(1);
    }
  });

  test('start() retries prepareGroupOffsets when coordinator error is wrapped in cause', async () => {
    const { Kafka } = require('kafkajs');
    const origAdmin = Kafka.prototype.admin;
    bridge.coordinatorRetryDelayMs = 0;
    let calls = 0;
    Kafka.prototype.admin = function admin() {
      const a = origAdmin.call(this);
      calls += 1;
      if (calls === 1) {
        const cause = new Error('The group coordinator is not available');
        cause.type = 'GROUP_COORDINATOR_NOT_AVAILABLE';
        const err = new Error('Number of retries exceeded');
        err.cause = cause;
        a.fetchOffsets.mockRejectedValueOnce(err);
      }
      return a;
    };
    try {
      await bridge.start(baseConfig);
    } finally {
      Kafka.prototype.admin = origAdmin;
    }
    expect(calls).toBe(2);
    expect(bridge.status).toBe('running');
    expect(bridge.lastError).toBeNull();
  });

  test('start() gives up after 10 coordinator error attempts and records lastError', async () => {
    const { Kafka } = require('kafkajs');
    const origAdmin = Kafka.prototype.admin;
    bridge.coordinatorRetryDelayMs = 0;
    let calls = 0;
    Kafka.prototype.admin = function admin() {
      const a = origAdmin.call(this);
      calls += 1;
      const err = new Error('The group is loading');
      err.type = 'GROUP_LOAD_IN_PROGRESS';
      a.fetchOffsets.mockRejectedValueOnce(err);
      return a;
    };
    try {
      await expect(bridge.start(baseConfig)).rejects.toThrow('The group is loading');
    } finally {
      Kafka.prototype.admin = origAdmin;
    }
    expect(calls).toBe(10);
    expect(bridge.status).toBe('stopped');
    expect(bridge.lastError).toBe('The group is loading');
  });

  test('start() does not retry non-coordinator errors', async () => {
    const { Kafka } = require('kafkajs');
    const origAdmin = Kafka.prototype.admin;
    bridge.coordinatorRetryDelayMs = 0;
    let calls = 0;
    Kafka.prototype.admin = function admin() {
      const a = origAdmin.call(this);
      calls += 1;
      const err = new Error('Authorization failed');
      err.type = 'GROUP_AUTHORIZATION_FAILED';
      a.fetchOffsets.mockRejectedValueOnce(err);
      return a;
    };
    try {
      await expect(bridge.start(baseConfig)).rejects.toThrow('Authorization failed');
    } finally {
      Kafka.prototype.admin = origAdmin;
    }
    expect(calls).toBe(1);
    expect(bridge.status).toBe('stopped');
  });

  test('stop() before the coordinator retry wait cancels start cleanly', async () => {
    const { Kafka } = require('kafkajs');
    const origAdmin = Kafka.prototype.admin;
    bridge.coordinatorRetryDelayMs = 20;
    let onFirstFail;
    const firstFail = new Promise((resolve) => {
      onFirstFail = resolve;
    });
    let calls = 0;
    Kafka.prototype.admin = function admin() {
      const a = origAdmin.call(this);
      calls += 1;
      const err = new Error('This is not the correct coordinator for this group');
      err.type = 'NOT_COORDINATOR_FOR_GROUP';
      a.fetchOffsets.mockImplementationOnce(() => {
        onFirstFail();
        return Promise.reject(err);
      });
      return a;
    };
    try {
      const startPromise = bridge.start(baseConfig);
      await firstFail;
      await bridge.stop();
      await expect(startPromise).resolves.toBeUndefined();
    } finally {
      Kafka.prototype.admin = origAdmin;
    }
    expect(calls).toBe(1);
    expect(bridge.status).toBe('stopped');
    expect(__consumerInstances).toHaveLength(0);
    expect(bridge.lastError).toBeNull();
  });

  test('stop() during coordinator retry wait cancels start cleanly', async () => {
    const { Kafka } = require('kafkajs');
    const origAdmin = Kafka.prototype.admin;
    const origProducer = Kafka.prototype.producer;
    bridge.coordinatorRetryDelayMs = 20;
    let calls = 0;
    const admins = [];
    const producers = [];
    Kafka.prototype.admin = function admin() {
      const a = origAdmin.call(this);
      calls += 1;
      admins.push(a);
      const err = new Error('This is not the correct coordinator for this group');
      err.type = 'NOT_COORDINATOR_FOR_GROUP';
      a.fetchOffsets.mockImplementationOnce(() => Promise.reject(err));
      return a;
    };
    Kafka.prototype.producer = function producer() {
      const p = origProducer.call(this);
      producers.push(p);
      return p;
    };
    const logs = [];
    let stopPromise = null;
    const onLog = (entry) => {
      const msg = typeof entry === 'string' ? entry : (entry && entry.message) || '';
      logs.push(msg);
      if (!stopPromise && msg.includes('Coordinator not ready')) {
        stopPromise = bridge.stop();
      }
    };
    bridge.on('log', onLog);
    try {
      const startPromise = bridge.start(baseConfig);
      await expect(startPromise).resolves.toBeUndefined();
      expect(stopPromise).not.toBeNull();
      await stopPromise;
    } finally {
      bridge.removeListener('log', onLog);
      Kafka.prototype.admin = origAdmin;
      Kafka.prototype.producer = origProducer;
    }
    expect(calls).toBe(1);
    expect(bridge.status).toBe('stopped');
    expect(__consumerInstances).toHaveLength(0);
    expect(bridge.lastError).toBeNull();
    expect(logs.some((msg) => msg.includes('Start cancelled by stop request'))).toBe(true);
    expect(admins.length).toBeGreaterThan(0);
    for (const a of admins) {
      expect(a.disconnect).toHaveBeenCalled();
    }
    for (const p of producers) {
      expect(p.disconnect).toHaveBeenCalled();
    }
  });

  const metricsConfig = {
    source: { brokers: ['src:9092'], topic: 'orders', groupId: 'g1' },
    target: { brokers: ['dst:9092'], topic: 'orders-out' },
  };

  test('getMetrics seeds initial lag for earliest start', async () => {
    __setTopicPartitions('orders', 2);
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig, { startFrom: 'earliest' });
    const admin = __adminInstances[__adminInstances.length - 1];
    expect(admin.fetchTopicOffsets).toHaveBeenCalledTimes(1);
    const m = bridge.getMetrics();
    expect(m.lag).toBe(200);
    expect(m.partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 100, lastForwardedAt: null },
      { partition: 1, lastOffset: null, highWatermark: '101', lag: 100, lastForwardedAt: null },
    ]);
    await bridge.stop();
  });

  test('getMetrics seeds initial lag for latest start', async () => {
    __setTopicPartitions('orders', 2);
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig, { startFrom: 'latest' });
    const admin = __adminInstances[__adminInstances.length - 1];
    expect(admin.fetchTopicOffsets).toHaveBeenCalledTimes(1);
    const m = bridge.getMetrics();
    expect(m.lag).toBe(0);
    expect(m.partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 0, lastForwardedAt: null },
      { partition: 1, lastOffset: null, highWatermark: '101', lag: 0, lastForwardedAt: null },
    ]);
    await bridge.stop();
  });

  test('getMetrics seeds initial lag for resume with partial committed offsets', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '60' });
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig, { startFrom: 'resume' });
    const admin = __adminInstances[__adminInstances.length - 1];
    expect(admin.fetchTopicOffsets).toHaveBeenCalledTimes(1);
    const m = bridge.getMetrics();
    expect(m.lag).toBe(40);
    expect(m.partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 40, lastForwardedAt: null },
      { partition: 1, lastOffset: null, highWatermark: '101', lag: 0, lastForwardedAt: null },
    ]);
    await bridge.stop();
  });

  test('getMetrics seeds initial lag for resume with all committed offsets without setOffsets', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '60', 1: '81' });
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig, { startFrom: 'resume' });
    const admin = __adminInstances[__adminInstances.length - 1];
    expect(admin.fetchTopicOffsets).toHaveBeenCalledTimes(1);
    expect(commitGroupOffsets).not.toHaveBeenCalled();
    const m = bridge.getMetrics();
    expect(m.lag).toBe(60);
    expect(m.partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 40, lastForwardedAt: null },
      { partition: 1, lastOffset: null, highWatermark: '101', lag: 20, lastForwardedAt: null },
    ]);
    await bridge.stop();
  });

  test('resume rewinds expired offsets to low, resets beyond-high offsets to high, and logs both warnings', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '500', 1: '0' });
    const bridge = new KafkaBridge();
    const logs = [];
    bridge.on('log', (line) => logs.push(line));
    await bridge.start(metricsConfig, { startFrom: 'resume' });
    const admin = __adminInstances[__adminInstances.length - 1];
    expect(admin.fetchTopicOffsets).toHaveBeenCalledTimes(1);
    expect(commitGroupOffsets).toHaveBeenCalledTimes(1);
    expect(commitGroupOffsets).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({
        topic: 'orders',
        partitions: [
          { partition: 0, offset: '100' },
          { partition: 1, offset: '1' },
        ],
      })
    );
    const m = bridge.getMetrics();
    expect(m.lag).toBe(100);
    expect(m.partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 0, lastForwardedAt: null },
      { partition: 1, lastOffset: null, highWatermark: '101', lag: 100, lastForwardedAt: null },
    ]);
    expect(
      logs.some((l) =>
        l.includes(
          'WARNING: 1 message(s) after the committed offsets were already deleted from "orders"; continuing from the oldest remaining messages (p1=1)'
        )
      )
    ).toBe(true);
    expect(
      logs.some((l) =>
        l.includes('WARNING: committed offsets are beyond the end of "orders"; continuing from latest (p0=100)')
      )
    ).toBe(true);
    await bridge.stop();
  });

  test('resume applies catchUpLimit to expired partitions until caught up', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '100', 1: '0' });
    const bridge = new KafkaBridge();
    let now = 0;
    bridge.now = () => now;
    bridge.sleep = jest.fn(async (ms) => {
      now += ms;
    });
    await bridge.start(metricsConfig, { startFrom: 'resume', catchUpLimit: 10 });
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });
    const consumer = __consumerInstances[__consumerInstances.length - 1];
    await deliver(consumer, 1, [msg('100', 'k', 'v')]).promise;
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('resume disables catch-up rate limit when catchUpLimit is 0', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '50', 1: '0' });
    const bridge = new KafkaBridge();
    bridge.now = () => 0;
    bridge.sleep = jest.fn().mockResolvedValue(undefined);
    await bridge.start(metricsConfig, { startFrom: 'resume', catchUpLimit: 0 });
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('resume does not enable catch-up rate limit when backlog is at the threshold', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '50', 1: '51' });
    const bridge = new KafkaBridge();
    bridge.now = () => 0;
    bridge.sleep = jest.fn().mockResolvedValue(undefined);
    await bridge.start(metricsConfig, { startFrom: 'resume', catchUpLimit: 10 });
    expect(commitGroupOffsets).not.toHaveBeenCalled();
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('resume enables catch-up rate limit when backlog exceeds the threshold until all lagging partitions catch up', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '50', 1: '50' });
    const bridge = new KafkaBridge();
    let now = 0;
    bridge.now = () => now;
    bridge.sleep = jest.fn(async (ms) => {
      now += ms;
    });
    await bridge.start(metricsConfig, { startFrom: 'resume', catchUpLimit: 10 });
    expect(commitGroupOffsets).not.toHaveBeenCalled();
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });
    const consumer = __consumerInstances[__consumerInstances.length - 1];
    await deliver(consumer, 0, [msg('99', 'k', 'v')]).promise;
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });
    await deliver(consumer, 1, [msg('100', 'k', 'v')]).promise;
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('resume disables catch-up rate limit for large backlog when catchUpLimit is 0', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '50', 1: '50' });
    const bridge = new KafkaBridge();
    bridge.now = () => 0;
    bridge.sleep = jest.fn().mockResolvedValue(undefined);
    await bridge.start(metricsConfig, { startFrom: 'resume', catchUpLimit: 0 });
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('resume still enables catch-up rate limit for expired partitions when backlog is below the threshold', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '100', 1: '0' });
    const bridge = new KafkaBridge();
    let now = 0;
    bridge.now = () => now;
    bridge.sleep = jest.fn(async (ms) => {
      now += ms;
    });
    await bridge.start(metricsConfig, { startFrom: 'resume', catchUpLimit: 1000 });
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 1000 });
    const consumer = __consumerInstances[__consumerInstances.length - 1];
    await deliver(consumer, 1, [msg('100', 'k', 'v')]).promise;
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('resume only targets lagging partitions when backlog exceeds the threshold', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '100', 1: '1' });
    const bridge = new KafkaBridge();
    let now = 0;
    bridge.now = () => now;
    bridge.sleep = jest.fn(async (ms) => {
      now += ms;
    });
    await bridge.start(metricsConfig, { startFrom: 'resume', catchUpLimit: 5 });
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 5 });
    const consumer = __consumerInstances[__consumerInstances.length - 1];
    await deliver(consumer, 1, [msg('100', 'k', 'v')]).promise;
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('resume with mixed missing and expired offsets calls setOffsets once with high and low', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '-1', 1: '0' });
    const bridge = new KafkaBridge();
    const logs = [];
    bridge.on('log', (line) => logs.push(line));
    await bridge.start(metricsConfig, { startFrom: 'resume' });
    expect(commitGroupOffsets).toHaveBeenCalledTimes(1);
    expect(commitGroupOffsets).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({
        topic: 'orders',
        partitions: [
          { partition: 0, offset: '100' },
          { partition: 1, offset: '1' },
        ],
      })
    );
    expect(
      logs.some((l) => l.includes('partitions without a committed offset pinned to latest (p0=100)'))
    ).toBe(true);
    expect(
      logs.some((l) =>
        l.includes(
          'WARNING: 1 message(s) after the committed offsets were already deleted from "orders"; continuing from the oldest remaining messages (p1=1)'
        )
      )
    ).toBe(true);
    await bridge.stop();
  });

  test('getMetrics keeps committed offset equal to low when seeding resume lag', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '0', 1: '1' });
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig, { startFrom: 'resume' });
    const m = bridge.getMetrics();
    expect(m.lag).toBe(200);
    expect(m.partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 100, lastForwardedAt: null },
      { partition: 1, lastOffset: null, highWatermark: '101', lag: 100, lastForwardedAt: null },
    ]);
    await bridge.stop();
  });

  test('getMetrics reports lag and connection state after forwarding', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    await bridge.consumer.eachBatch({
      batch: { topic: 'orders', partition: 0, highWatermark: '10', messages: [msg(5, 'k1', 'v1'), msg(6, 'k2', 'v2')] },
      resolveOffset: jest.fn(),
      heartbeat: jest.fn().mockResolvedValue(undefined),
      isRunning: () => true,
      isStale: () => false,
    });
    const m = bridge.getMetrics();
    expect(m.connections).toEqual({ source: 'connected', target: 'connected' });
    expect(m.lag).toBe(3);
    expect(m.partitions).toHaveLength(1);
    expect(m.partitions[0].partition).toBe(0);
    expect(m.partitions[0].lastOffset).toBe('6');
    expect(m.partitions[0].highWatermark).toBe('10');
    expect(m.partitions[0].lag).toBe(3);
    await bridge.stop();
  });

  test('getMetrics marks target error on send failure and keeps source connected on restartable crash', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    bridge.producer.send.mockRejectedValueOnce(new Error('send failed'));
    await expect(deliver(bridge.consumer, 0, [msg(0, 'k', 'v')]).promise).rejects.toThrow('send failed');
    expect(bridge.getMetrics().connections).toEqual({ source: 'connected', target: 'error' });
    bridge.consumer.emit(bridge.consumer.events.CRASH, { error: new Error('send failed'), restart: true });
    expect(bridge.getMetrics().connections).toEqual({ source: 'connected', target: 'error' });
    await bridge.stop();
  });

  test('getMetrics marks source error on restartable crash and restores connected on GROUP_JOIN', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    bridge.consumer.emit(bridge.consumer.events.CRASH, { error: new Error('broker down'), restart: true });
    expect(bridge.getMetrics().connections.source).toBe('error');
    bridge.consumer.emit(bridge.consumer.events.GROUP_JOIN, {});
    expect(bridge.getMetrics().connections.source).toBe('connected');
    await bridge.stop();
  });

  test('getMetrics resets metrics on restart', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    await deliver(bridge.consumer, 0, [msg(0, 'k', 'v')]).promise;
    expect(bridge.getMetrics().partitions).toHaveLength(1);
    await bridge.stop();
    await bridge.start(metricsConfig);
    const m = bridge.getMetrics();
    expect(m.partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 0, lastForwardedAt: null },
    ]);
    expect(m.lastForwardedAt).toBeNull();
    expect(m.lag).toBe(0);
    await bridge.stop();
  });

  test('getMetrics returns null lag and disconnected connections after stop', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    await bridge.consumer.eachBatch({
      batch: { topic: 'orders', partition: 0, highWatermark: '10', messages: [msg(5, 'k', 'v')] },
      resolveOffset: jest.fn(),
      heartbeat: jest.fn().mockResolvedValue(undefined),
      isRunning: () => true,
      isStale: () => false,
    });
    await bridge.stop();
    const m = bridge.getMetrics();
    expect(m.lag).toBeNull();
    expect(m.connections).toEqual({ source: 'disconnected', target: 'disconnected' });
    expect(m.partitions[0].lag).toBeNull();
  });

  test('getMetrics handles empty batch without error', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    await expect(deliver(bridge.consumer, 0, []).promise).resolves.toBeUndefined();
    expect(bridge.getMetrics().partitions).toEqual([
      { partition: 0, lastOffset: null, highWatermark: '100', lag: 0, lastForwardedAt: null },
    ]);
    await bridge.stop();
  });

  test('getMetrics reports disconnected when in-flight send finishes during stop', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    const { consumer, producer } = bridge;

    let markSendStarted;
    const sendStarted = new Promise((resolve) => {
      markSendStarted = resolve;
    });
    let resolveSend;
    const sendPending = new Promise((resolve) => {
      resolveSend = resolve;
    });
    producer.send.mockImplementationOnce(async () => {
      markSendStarted();
      await sendPending;
    });

    const delivery = deliver(consumer, 0, [msg('0', null, 'v')]);
    await sendStarted;

    consumer.disconnect.mockImplementationOnce(() => delivery.promise);
    const stopPromise = bridge.stop();
    resolveSend();
    await stopPromise;

    const metrics = bridge.getMetrics();
    expect(metrics.status).toBe('stopped');
    expect(metrics.connections).toEqual({
      source: 'disconnected',
      target: 'disconnected',
    });
  });

  test('stop marks latest history lag as null', async () => {
    const bridge = new KafkaBridge();
    await bridge.start(metricsConfig);
    const { consumer } = bridge;

    await consumer.eachBatch({
      batch: {
        partition: 0,
        highWatermark: '10',
        messages: [msg('0', null, 'v')],
      },
      resolveOffset: () => {},
      heartbeat: async () => {},
      commitOffsetsIfNecessary: async () => {},
      isRunning: () => true,
      isStale: () => false,
    });

    const beforePoints = bridge.getMetrics().history.points;
    expect(beforePoints[beforePoints.length - 1].lag).toBe(9);

    await bridge.stop();
    const afterPoints = bridge.getMetrics().history.points;
    expect(afterPoints[afterPoints.length - 1].lag).toBe(null);
  });
});
