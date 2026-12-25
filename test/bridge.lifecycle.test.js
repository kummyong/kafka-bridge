jest.mock('kafkajs');
jest.mock('../groupOffsets', () => ({ commitGroupOffsets: jest.fn() }));

const KafkaBridge = require('../bridge');
const { commitGroupOffsets } = require('../groupOffsets');
const {
  Kafka,
  __producerInstances,
  __consumerInstances,
  __adminInstances,
  __setTopicPartitions,
  __setCommittedOffsets,
  __reset,
} = require('kafkajs');

const baseConfig = {
  source: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'g1' },
  target: { brokers: ['localhost:9093'], topic: 'orders-mirror' },
};

const msg = (offset, key, value, extra = {}) => ({
  offset: String(offset),
  key: key === null ? null : Buffer.from(key),
  value: Buffer.from(value),
  headers: {},
  timestamp: '1700000000000',
  ...extra,
});

function deliver(consumer, partition, messages, { running = true, stale = false, lastOffset } = {}) {
  const resolveOffset = jest.fn();
  const heartbeat = jest.fn().mockResolvedValue(undefined);
  const batch = { topic: 'orders', partition, messages };
  if (lastOffset) {
    batch.lastOffset = lastOffset;
  }
  const promise = consumer.eachBatch({
    batch,
    resolveOffset,
    heartbeat,
    isRunning: () => running,
    isStale: () => stale,
  });
  return { promise, resolveOffset, heartbeat };
}

describe('KafkaBridge lifecycle and safety', () => {
  let bridge;

  beforeEach(() => {
    __reset();
    commitGroupOffsets.mockReset().mockResolvedValue(undefined);
    bridge = new KafkaBridge();
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  test('rejects start and disconnects clients when CRASH(restart: false) fires during run', async () => {
    const origConsumer = Kafka.prototype.consumer;
    let createdConsumer;
    jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
      createdConsumer = origConsumer.call(this, opts);
      createdConsumer.run.mockImplementationOnce(async ({ eachBatch }) => {
        createdConsumer.eachBatch = eachBatch;
        createdConsumer.emit(createdConsumer.events.CRASH, {
          error: new Error('group join failed'),
          restart: false,
        });
      });
      return createdConsumer;
    });

    await expect(bridge.start(baseConfig)).rejects.toThrow('group join failed');
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBe('group join failed');
    expect(__producerInstances[0].disconnect).toHaveBeenCalled();
    expect(createdConsumer.disconnect).toHaveBeenCalled();
  });

  test('transitions to running when CRASH(restart: true) fires during run', async () => {
    const origConsumer = Kafka.prototype.consumer;
    jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
      const consumer = origConsumer.call(this, opts);
      consumer.run.mockImplementationOnce(async ({ eachBatch }) => {
        consumer.eachBatch = eachBatch;
        consumer.emit(consumer.events.CRASH, {
          error: new Error('transient error'),
          restart: true,
        });
      });
      return consumer;
    });

    await bridge.start(baseConfig);
    expect(bridge.getStatus().status).toBe('running');
    await bridge.stop();
  });

  test('passes connected admin to commitGroupOffsets and retries on REQUEST_TIMED_OUT cause', async () => {
    bridge.coordinatorRetryDelayMs = 1;
    const timeoutErr = new Error('coordinator failed');
    timeoutErr.cause = { type: 'REQUEST_TIMED_OUT' };
    commitGroupOffsets
      .mockRejectedValueOnce(timeoutErr)
      .mockResolvedValueOnce(undefined);

    await bridge.start(baseConfig, { startFrom: 'latest' });

    expect(commitGroupOffsets).toHaveBeenCalledTimes(2);
    const firstOptions = commitGroupOffsets.mock.calls[0][1];
    expect(firstOptions.admin).toBeDefined();
    expect(__adminInstances).toContain(firstOptions.admin);
    expect(bridge.getStatus().status).toBe('running');
    await bridge.stop();
  });

  test('finishes start and stop without waiting for admin.disconnect when cancelled during prepare', async () => {
    let stopPromise;
    let capturedAdmin;
    commitGroupOffsets.mockImplementationOnce(async (_kafka, { admin }) => {
      capturedAdmin = admin;
      admin.disconnect.mockImplementationOnce(() => new Promise(() => {}));
      stopPromise = bridge.stop();
      throw new Error('Start cancelled by stop request');
    });

    await bridge.start(baseConfig, { startFrom: 'latest' });
    await stopPromise;

    expect(capturedAdmin.disconnect).toHaveBeenCalled();
    expect(__consumerInstances).toHaveLength(0);
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test('cancels start without creating consumer when stop is called during prepare', async () => {
    let stopPromise;
    commitGroupOffsets.mockImplementationOnce(async () => {
      stopPromise = bridge.stop();
    });

    await bridge.start(baseConfig, { startFrom: 'latest' });
    await stopPromise;

    expect(__consumerInstances).toHaveLength(0);
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test('cancels start without calling run when stop is called during consumer.connect', async () => {
    const origConsumer = Kafka.prototype.consumer;
    let createdConsumer;
    let stopPromise;
    jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
      createdConsumer = origConsumer.call(this, opts);
      createdConsumer.connect.mockImplementationOnce(async () => {
        stopPromise = bridge.stop();
      });
      return createdConsumer;
    });

    await bridge.start(baseConfig);
    await stopPromise;

    expect(createdConsumer.run).not.toHaveBeenCalled();
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test('cancels start without calling run when stop is called during subscribe', async () => {
    const origConsumer = Kafka.prototype.consumer;
    let createdConsumer;
    let stopPromise;
    jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
      createdConsumer = origConsumer.call(this, opts);
      createdConsumer.subscribe.mockImplementationOnce(async () => {
        stopPromise = bridge.stop();
      });
      return createdConsumer;
    });

    await bridge.start(baseConfig);
    await stopPromise;

    expect(createdConsumer.run).not.toHaveBeenCalled();
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test('releases catch-up limit on END_BATCH_PROCESS with batchSize 0 and ignores batchSize > 0', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '50', 1: '50' });
    bridge.now = () => 0;
    bridge.sleep = jest.fn().mockResolvedValue(undefined);

    await bridge.start(baseConfig, { startFrom: 'resume', catchUpLimit: 10 });
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });

    const consumer = __consumerInstances[__consumerInstances.length - 1];
    const recordBatchSpy = jest.spyOn(bridge.metrics, 'recordBatch');

    consumer.emit(consumer.events.END_BATCH_PROCESS, {
      partition: 0,
      batchSize: 1,
      lastOffset: '99',
      highWatermark: '100',
    });
    consumer.emit(consumer.events.END_BATCH_PROCESS, {
      partition: 1,
      batchSize: 1,
      lastOffset: '100',
      highWatermark: '101',
    });
    expect(recordBatchSpy).not.toHaveBeenCalled();
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });

    consumer.emit(consumer.events.END_BATCH_PROCESS, {
      partition: 0,
      batchSize: 0,
      lastOffset: '99',
      highWatermark: '100',
    });
    expect(recordBatchSpy).toHaveBeenCalledWith(0, '100', '100');
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });

    consumer.emit(consumer.events.END_BATCH_PROCESS, {
      partition: 1,
      batchSize: 0,
      lastOffset: '100',
      highWatermark: '101',
    });
    expect(recordBatchSpy).toHaveBeenCalledWith(1, '101', '101');
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('releases catch-up limit using batch.lastOffset() even when last message offset is smaller', async () => {
    __setTopicPartitions('orders', 2);
    __setCommittedOffsets('orders', { 0: '50', 1: '50' });
    let now = 0;
    bridge.now = () => now;
    bridge.sleep = jest.fn(async (ms) => { now += ms; });

    await bridge.start(baseConfig, { startFrom: 'resume', catchUpLimit: 10 });
    const consumer = __consumerInstances[__consumerInstances.length - 1];

    const res0 = deliver(consumer, 0, [msg('80', 'k', 'v')], { lastOffset: () => '99' });
    await res0.promise;
    expect(res0.resolveOffset).toHaveBeenCalledWith('80');
    expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 10 });

    const res1 = deliver(consumer, 1, [msg('80', 'k', 'v')], { lastOffset: () => '100' });
    await res1.promise;
    expect(res1.resolveOffset).toHaveBeenCalledWith('80');
    expect(bridge.getMetrics().catchUp).toEqual({ active: false, limit: 0 });
    await bridge.stop();
  });

  test('ignores stale producer.disconnect error after a new start', async () => {
    await bridge.start(baseConfig);
    const oldConsumer = __consumerInstances[0];
    const oldProducer = __producerInstances[0];

    let rejectOldDisconnect;
    oldProducer.disconnect.mockImplementationOnce(
      () =>
        new Promise((_, reject) => {
          rejectOldDisconnect = reject;
        })
    );

    oldConsumer.emit(oldConsumer.events.CRASH, { error: new Error('old crash'), restart: false });
    await Promise.resolve();

    await bridge.start(baseConfig);
    const markLagUnknownSpy = jest.spyOn(bridge.metrics, 'markLagUnknown');

    rejectOldDisconnect(new Error('old disconnect failed'));
    await new Promise((resolve) => setImmediate(resolve));

    expect(bridge.getStatus().lastError).toBeNull();
    expect(markLagUnknownSpy).not.toHaveBeenCalled();
    expect(bridge.status).toBe('running');
    await bridge.stop();
  });

  test('sets B topic guide on send TOPIC_AUTHORIZATION_FAILED while rethrowing original error', async () => {
    const authErr = new Error('not authorized');
    authErr.type = 'TOPIC_AUTHORIZATION_FAILED';
    await bridge.start(baseConfig);
    const producer = __producerInstances[0];
    const consumer = __consumerInstances[0];
    producer.send.mockRejectedValueOnce(authErr);

    await expect(deliver(consumer, 0, [msg('100', 'k', 'v')]).promise).rejects.toBe(authErr);
    expect(bridge.getStatus().lastError).toBe(
      'B 토픽 "orders-mirror"에 쓸 권한이 없습니다. B 계정에 토픽 쓰기(Write) 권한이 있는지 확인하세요.'
    );
    await bridge.stop();
  });

  test('sets A topic guide on CRASH auth error, and B guide only for the failed send error or its cause', async () => {
    const authErr = new Error('not authorized');
    authErr.type = 'TOPIC_AUTHORIZATION_FAILED';

    await bridge.start(baseConfig);
    const consumerA = __consumerInstances[0];
    consumerA.emit(consumerA.events.CRASH, { error: authErr, restart: false });
    expect(bridge.getStatus().lastError).toBe(
      'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.'
    );

    await bridge.start(baseConfig);
    bridge.metrics.connections.target = 'error';
    const consumerB = __consumerInstances[1];
    consumerB.emit(consumerB.events.CRASH, { error: authErr, restart: false });
    expect(bridge.getStatus().lastError).toBe(
      'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.'
    );

    const sendErr = new Error('not authorized');
    sendErr.type = 'TOPIC_AUTHORIZATION_FAILED';
    await bridge.start(baseConfig);
    const consumerC = __consumerInstances[2];
    const producerC = __producerInstances[2];
    producerC.send.mockRejectedValueOnce(sendErr);
    await deliver(consumerC, 0, [msg('100', 'k', 'v')]).promise.catch(() => {});
    consumerC.emit(consumerC.events.CRASH, { error: sendErr, restart: false });
    expect(bridge.getStatus().lastError).toBe(
      'B 토픽 "orders-mirror"에 쓸 권한이 없습니다. B 계정에 토픽 쓰기(Write) 권한이 있는지 확인하세요.'
    );

    const wrappedErr = new Error('wrapper', { cause: sendErr });
    wrappedErr.type = 'TOPIC_AUTHORIZATION_FAILED';
    await bridge.start(baseConfig);
    const consumerD = __consumerInstances[3];
    const producerD = __producerInstances[3];
    producerD.send.mockRejectedValueOnce(sendErr);
    await deliver(consumerD, 0, [msg('100', 'k', 'v')]).promise.catch(() => {});
    consumerD.emit(consumerD.events.CRASH, { error: wrappedErr, restart: false });
    expect(bridge.getStatus().lastError).toBe(
      'B 토픽 "orders-mirror"에 쓸 권한이 없습니다. B 계정에 토픽 쓰기(Write) 권한이 있는지 확인하세요.'
    );
  });

  test('sets B topic guide on CRASH for first failed send error when two sends fail', async () => {
    const firstErr = new Error('not authorized');
    firstErr.type = 'TOPIC_AUTHORIZATION_FAILED';
    const secondErr = new Error('not authorized');
    secondErr.type = 'TOPIC_AUTHORIZATION_FAILED';

    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];
    producer.send.mockRejectedValueOnce(firstErr);
    await deliver(consumer, 0, [msg('100', 'k', 'v')]).promise.catch(() => {});
    producer.send.mockRejectedValueOnce(secondErr);
    await deliver(consumer, 1, [msg('101', 'k', 'v')]).promise.catch(() => {});

    consumer.emit(consumer.events.CRASH, { error: firstErr, restart: false });
    expect(bridge.getStatus().lastError).toBe(
      'B 토픽 "orders-mirror"에 쓸 권한이 없습니다. B 계정에 토픽 쓰기(Write) 권한이 있는지 확인하세요.'
    );
  });

  test('sets B guide when CRASH wraps the same send error cause, and A guide for a different cause', async () => {
    await bridge.start(baseConfig);
    const consumer = __consumerInstances[0];
    const producer = __producerInstances[0];

    const root = Object.assign(new Error('auth failed'), { type: 'TOPIC_AUTHORIZATION_FAILED' });
    const sendErr = new Error('outer', { cause: root });
    producer.send.mockRejectedValueOnce(sendErr);
    await deliver(consumer, 0, [msg('100', 'k', 'v')]).promise.catch(() => {});

    consumer.emit(consumer.events.CRASH, {
      error: new Error('outer again', { cause: root }),
      restart: false,
    });
    expect(bridge.getStatus().lastError).toBe(
      'B 토픽 "orders-mirror"에 쓸 권한이 없습니다. B 계정에 토픽 쓰기(Write) 권한이 있는지 확인하세요.'
    );

    await bridge.start(baseConfig);
    const nextConsumer = __consumerInstances[__consumerInstances.length - 1];
    const otherRoot = Object.assign(new Error('other auth failed'), {
      type: 'TOPIC_AUTHORIZATION_FAILED',
    });
    nextConsumer.emit(nextConsumer.events.CRASH, {
      error: new Error('outer other', { cause: otherRoot }),
      restart: false,
    });
    expect(bridge.getStatus().lastError).toBe(
      'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.'
    );
  });

  test.each([
    [
      'producer.connect',
      baseConfig,
      (reached) => {
        const orig = Kafka.prototype.producer;
        let client;
        jest.spyOn(Kafka.prototype, 'producer').mockImplementationOnce(function () {
          client = orig.call(this);
          client.connect.mockImplementation(() => {
            reached();
            return new Promise(() => {});
          });
          client.disconnect.mockReturnValue(new Promise(() => {}));
          return client;
        });
        return () => client;
      },
    ],
    [
      'admin.connect',
      baseConfig,
      (reached) => {
        const orig = Kafka.prototype.admin;
        let client;
        jest.spyOn(Kafka.prototype, 'admin').mockImplementationOnce(function () {
          client = orig.call(this);
          client.connect.mockImplementation(() => {
            reached();
            return new Promise(() => {});
          });
          client.disconnect.mockReturnValue(new Promise(() => {}));
          return client;
        });
        return () => client;
      },
    ],
    [
      'fetchTopicOffsets',
      baseConfig,
      (reached) => {
        const orig = Kafka.prototype.admin;
        let client;
        jest.spyOn(Kafka.prototype, 'admin').mockImplementationOnce(function () {
          client = orig.call(this);
          client.fetchTopicOffsets.mockImplementation(() => {
            reached();
            return new Promise(() => {});
          });
          return client;
        });
        return () => client;
      },
    ],
    [
      'fetchOffsets',
      baseConfig,
      (reached) => {
        const orig = Kafka.prototype.admin;
        let client;
        jest.spyOn(Kafka.prototype, 'admin').mockImplementationOnce(function () {
          client = orig.call(this);
          client.fetchOffsets.mockImplementation(() => {
            reached();
            return new Promise(() => {});
          });
          return client;
        });
        return () => client;
      },
    ],
    [
      'fetchTopicMetadata',
      { ...baseConfig, target: { ...baseConfig.target, preservePartition: true } },
      (reached) => {
        const orig = Kafka.prototype.admin;
        let client;
        jest.spyOn(Kafka.prototype, 'admin').mockImplementationOnce(function () {
          client = orig.call(this);
          client.fetchTopicMetadata.mockImplementation(() => {
            reached();
            return new Promise(() => {});
          });
          return client;
        });
        return () => client;
      },
    ],
    [
      'consumer.connect',
      baseConfig,
      (reached) => {
        const orig = Kafka.prototype.consumer;
        let client;
        jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
          client = orig.call(this, opts);
          client.connect.mockImplementation(() => {
            reached();
            return new Promise(() => {});
          });
          return client;
        });
        return () => client;
      },
    ],
    [
      'consumer.subscribe',
      baseConfig,
      (reached) => {
        const orig = Kafka.prototype.consumer;
        let client;
        jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
          client = orig.call(this, opts);
          client.subscribe.mockImplementation(() => {
            reached();
            return new Promise(() => {});
          });
          return client;
        });
        return () => client;
      },
    ],
  ])('stop() cancels immediately while hung in %s', async (_name, config, setup) => {
    let reached;
    const reachedPromise = new Promise((resolve) => {
      reached = resolve;
    });
    const getClient = setup(reached);

    const startPromise = bridge.start(config);
    await reachedPromise;
    await bridge.stop();
    await expect(startPromise).resolves.toBeUndefined();

    expect(getClient().disconnect).toHaveBeenCalled();
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test('disconnects again if a cancelled connect resolves later', async () => {
    let resolveConnect;
    const orig = Kafka.prototype.producer;
    let producer;
    jest.spyOn(Kafka.prototype, 'producer').mockImplementationOnce(function () {
      producer = orig.call(this);
      producer.connect.mockReturnValue(
        new Promise((resolve) => {
          resolveConnect = resolve;
        })
      );
      return producer;
    });

    const startPromise = bridge.start(baseConfig);
    await bridge.stop();
    await expect(startPromise).resolves.toBeUndefined();

    const callsAfterStop = producer.disconnect.mock.calls.length;
    expect(callsAfterStop).toBeGreaterThanOrEqual(1);

    resolveConnect();
    await new Promise((resolve) => setImmediate(resolve));

    expect(producer.disconnect.mock.calls.length).toBe(callsAfterStop + 1);
  });

  test('ignores a late rejection from a cancelled connect', async () => {
    let rejectConnect;
    const orig = Kafka.prototype.producer;
    jest.spyOn(Kafka.prototype, 'producer').mockImplementationOnce(function () {
      const producer = orig.call(this);
      producer.connect.mockReturnValue(
        new Promise((_, reject) => {
          rejectConnect = reject;
        })
      );
      return producer;
    });

    const startPromise = bridge.start(baseConfig);
    await bridge.stop();
    await expect(startPromise).resolves.toBeUndefined();

    rejectConnect(new Error('late boom'));
    await new Promise((resolve) => setImmediate(resolve));

    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test.each([
    ['prepareGroupOffsets', baseConfig],
    ['countPartitions', { ...baseConfig, target: { ...baseConfig.target, preservePartition: true } }],
  ])('stop() cancels immediately while admin.disconnect hangs in %s', async (_name, config) => {
    const orig = Kafka.prototype.admin;
    let admin;
    let reached;
    const reachedPromise = new Promise((resolve) => {
      reached = resolve;
    });
    jest.spyOn(Kafka.prototype, 'admin').mockImplementationOnce(function () {
      admin = orig.call(this);
      admin.disconnect.mockImplementation(() => {
        reached();
        return new Promise(() => {});
      });
      return admin;
    });

    const startPromise = bridge.start(config);
    await reachedPromise;
    await bridge.stop();
    await expect(startPromise).resolves.toBeUndefined();

    expect(__consumerInstances).toHaveLength(0);
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test('keeps the original error when admin.disconnect also fails', async () => {
    const authErr = Object.assign(new Error('not authorized'), { type: 'TOPIC_AUTHORIZATION_FAILED' });
    const orig = Kafka.prototype.admin;
    jest.spyOn(Kafka.prototype, 'admin').mockImplementationOnce(function () {
      const admin = orig.call(this);
      admin.fetchOffsets.mockRejectedValue(authErr);
      admin.disconnect.mockRejectedValue(new Error('close failed'));
      return admin;
    });

    await expect(bridge.start(baseConfig)).rejects.toThrow('A 토픽 "orders"을 읽을 권한이 없습니다');
    expect(bridge.getStatus().lastError).toContain('읽을 권한이 없습니다');
  });

  test('stop() does not wait for the coordinator retry delay', async () => {
    bridge.coordinatorRetryDelayMs = 60000;
    jest.spyOn(global, 'setTimeout').mockImplementation(() => 0);
    const waiting = new Promise((resolve) => {
      bridge.on('log', (line) => {
        if (line.includes('Coordinator not ready')) resolve();
      });
    });
    commitGroupOffsets.mockRejectedValue(
      Object.assign(new Error('moving'), { type: 'NOT_COORDINATOR_FOR_GROUP' })
    );

    const startPromise = bridge.start(baseConfig, { startFrom: 'latest' });
    await waiting;
    await bridge.stop();
    await expect(startPromise).resolves.toBeUndefined();
    expect(commitGroupOffsets).toHaveBeenCalledTimes(1);
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  test.each([
    ['saved', 'already accepted the new start position'],
    ['unknown', 'may or may not have been moved'],
    [null, null],
  ])('logs the start position state when stopped during the commit (%s)', async (commitState, text) => {
    const lines = [];
    bridge.on('log', (line) => lines.push(line));
    let stopPromise;
    commitGroupOffsets.mockImplementationOnce(async () => {
      stopPromise = bridge.stop();
      throw Object.assign(new Error('Start cancelled by stop request'), { commitState });
    });

    await bridge.start(baseConfig, { startFrom: 'latest' });
    await stopPromise;

    const warnings = lines.filter((line) => line.includes('WARNING'));
    expect(warnings).toHaveLength(text ? 1 : 0);
    if (text) expect(warnings[0]).toContain(text);
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBeNull();
  });

  describe('retrying after a coordinator error', () => {
    const moving = (extra) =>
      Object.assign(new Error('moving'), { type: 'NOT_COORDINATOR_FOR_GROUP' }, extra);
    const setHighs = (...highs) => {
      const orig = Kafka.prototype.admin;
      jest.spyOn(Kafka.prototype, 'admin').mockImplementation(function () {
        const admin = orig.call(this);
        const high = highs.length > 1 ? highs.shift() : highs[0];
        admin.fetchTopicOffsets.mockResolvedValue([{ partition: 0, offset: high, high, low: '0' }]);
        admin.fetchOffsets.mockResolvedValue([
          { topic: 'orders', partitions: [{ partition: 0, offset: '-1' }] },
        ]);
        return admin;
      });
    };

    beforeEach(() => {
      bridge.coordinatorRetryDelayMs = 0;
    });

    test.each([
      ['latest', ['100', '120'], '100'],
      ['resume', ['100', '120'], '100'],
      ['latest', ['100', '30'], '30'],
    ])('%s with topic ends %j starts at %s', async (startFrom, highs, expected) => {
      setHighs(...highs);
      commitGroupOffsets.mockRejectedValueOnce(
        moving({ type: 'REQUEST_TIMED_OUT', commitState: 'unknown' })
      );

      await bridge.start(baseConfig, { startFrom });

      expect(commitGroupOffsets).toHaveBeenCalledTimes(2);
      expect(commitGroupOffsets.mock.calls[1][1].partitions).toEqual([
        { partition: 0, offset: expected },
      ]);
      await bridge.stop();
    });

    test('keeps the deleted-message warning and rate limit when a saved position is retried', async () => {
      const lines = [];
      bridge.on('log', (line) => lines.push(line));
      let saved = '10';
      const orig = Kafka.prototype.admin;
      jest.spyOn(Kafka.prototype, 'admin').mockImplementation(function () {
        const admin = orig.call(this);
        admin.fetchTopicOffsets.mockResolvedValue([{ partition: 0, offset: '5500', high: '5500', low: '50' }]);
        admin.fetchOffsets.mockImplementation(async () => [
          { topic: 'orders', partitions: [{ partition: 0, offset: saved }] },
        ]);
        return admin;
      });
      commitGroupOffsets.mockImplementationOnce(async (_kafka, { partitions }) => {
        saved = partitions[0].offset;
        throw moving({ commitState: 'saved' });
      });

      await bridge.start(baseConfig, { startFrom: 'resume', catchUpLimit: 1000 });

      expect(commitGroupOffsets.mock.calls[1][1].partitions).toEqual([{ partition: 0, offset: '50' }]);
      expect(lines.some((line) => line.includes('40 message(s) after the committed offsets'))).toBe(true);
      expect(bridge.getMetrics().catchUp).toEqual({ active: true, limit: 1000 });
      await bridge.stop();
    });

    test('still corrects a position beyond the first topic end after the topic grew', async () => {
      const highs = ['100', '130'];
      const orig = Kafka.prototype.admin;
      jest.spyOn(Kafka.prototype, 'admin').mockImplementation(function () {
        const admin = orig.call(this);
        const high = highs.shift();
        admin.fetchTopicOffsets.mockResolvedValue([{ partition: 0, offset: high, high, low: '0' }]);
        admin.fetchOffsets.mockResolvedValue([
          { topic: 'orders', partitions: [{ partition: 0, offset: '120' }] },
        ]);
        return admin;
      });
      commitGroupOffsets.mockRejectedValueOnce(moving());

      await bridge.start(baseConfig, { startFrom: 'resume' });

      expect(commitGroupOffsets).toHaveBeenCalledTimes(2);
      expect(commitGroupOffsets.mock.calls[1][1].partitions).toEqual([{ partition: 0, offset: '100' }]);
      expect(bridge.getMetrics().lag).toBe(30);
      await bridge.stop();
    });

    test('moves the first latest position up when it was deleted between attempts', async () => {
      const ranges = [['0', '100'], ['110', '150']];
      const orig = Kafka.prototype.admin;
      jest.spyOn(Kafka.prototype, 'admin').mockImplementation(function () {
        const admin = orig.call(this);
        const [low, high] = ranges.shift();
        admin.fetchTopicOffsets.mockResolvedValue([{ partition: 0, offset: high, high, low }]);
        return admin;
      });
      commitGroupOffsets.mockRejectedValueOnce(moving());

      await bridge.start(baseConfig, { startFrom: 'latest' });

      expect(commitGroupOffsets.mock.calls[1][1].partitions).toEqual([{ partition: 0, offset: '110' }]);
      expect(bridge.getMetrics().lag).toBe(40);
      await bridge.stop();
    });

    test('warns when stopped while closing the admin after an unconfirmed commit', async () => {
      const lines = [];
      bridge.on('log', (line) => lines.push(line));
      let stopPromise;
      commitGroupOffsets.mockImplementationOnce(async (_kafka, { admin }) => {
        admin.disconnect.mockImplementationOnce(() => {
          setImmediate(() => {
            stopPromise = bridge.stop();
          });
          return new Promise(() => {});
        });
        throw moving({ commitState: 'unknown' });
      });

      await bridge.start(baseConfig, { startFrom: 'latest' });
      await stopPromise;

      const warnings = lines.filter((line) => line.includes('WARNING'));
      expect(warnings).toHaveLength(1);
      expect(warnings[0]).toContain('may or may not have been moved');
      expect(bridge.getStatus().lastError).toBeNull();
    });

    test('warns when a later attempt fails after an unconfirmed commit', async () => {
      const lines = [];
      bridge.on('log', (line) => lines.push(line));
      commitGroupOffsets
        .mockRejectedValueOnce(moving({ commitState: 'unknown' }))
        .mockRejectedValueOnce(new Error('still in use'));

      await expect(bridge.start(baseConfig, { startFrom: 'latest' })).rejects.toThrow('still in use');

      const warnings = lines.filter((line) => line.includes('WARNING'));
      expect(warnings).toHaveLength(1);
      expect(warnings[0]).toContain('may or may not have been moved');
      expect(bridge.getStatus().lastError).toBe('still in use');
    });

    test('does not warn when a later attempt saves the start position', async () => {
      const lines = [];
      bridge.on('log', (line) => lines.push(line));
      commitGroupOffsets.mockRejectedValueOnce(moving({ commitState: 'unknown' }));

      await bridge.start(baseConfig, { startFrom: 'latest' });

      expect(lines.filter((line) => line.includes('WARNING'))).toHaveLength(0);
      await bridge.stop();
    });
  });

  describe('when start ends after the start position was saved', () => {
    let lines;
    const warnings = () => lines.filter((line) => line.includes('WARNING'));
    const onConnect = (connect) => {
      const orig = Kafka.prototype.consumer;
      jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
        const consumer = orig.call(this, opts);
        consumer.connect.mockImplementationOnce(connect);
        return consumer;
      });
    };

    beforeEach(() => {
      lines = [];
      bridge.on('log', (line) => lines.push(line));
    });

    test.each([
      ['latest', '-1', 1],
      ['resume', '-1', 1],
      ['resume', '5', 0],
    ])('%s with committed offset %s logs %i warning(s) if the consumer cannot connect', async (startFrom, offset, count) => {
      const orig = Kafka.prototype.admin;
      jest.spyOn(Kafka.prototype, 'admin').mockImplementation(function () {
        const admin = orig.call(this);
        admin.fetchTopicOffsets.mockResolvedValue([{ partition: 0, offset: '10', high: '10', low: '0' }]);
        admin.fetchOffsets.mockResolvedValue([{ topic: 'orders', partitions: [{ partition: 0, offset }] }]);
        return admin;
      });
      onConnect(async () => {
        throw new Error('connect failed');
      });

      await expect(bridge.start(baseConfig, { startFrom })).rejects.toThrow('connect failed');

      expect(warnings()).toHaveLength(count);
      if (count) expect(warnings()[0]).toContain('was already moved');
      expect(bridge.getStatus().lastError).toBe('connect failed');
    });

    test('warns when stopped while the consumer connects', async () => {
      let stopPromise;
      onConnect(async () => {
        stopPromise = bridge.stop();
      });

      await bridge.start(baseConfig, { startFrom: 'latest' });
      await stopPromise;

      expect(warnings()).toHaveLength(1);
      expect(warnings()[0]).toContain('was already moved');
      expect(bridge.getStatus().lastError).toBeNull();
    });

    test('warns when stopped right after the commit', async () => {
      let stopPromise;
      commitGroupOffsets.mockImplementationOnce(async () => {
        stopPromise = bridge.stop();
      });

      await bridge.start(baseConfig, { startFrom: 'latest' });
      await stopPromise;

      expect(warnings()).toHaveLength(1);
    });

    test('does not warn once the bridge is running', async () => {
      await bridge.start(baseConfig, { startFrom: 'latest' });
      await bridge.stop();
      expect(warnings()).toHaveLength(0);
    });
  });

  describe('stop() while consumer.run is joining', () => {
    let consumer;
    let settle;
    let joining;

    beforeEach(() => {
      const orig = Kafka.prototype.consumer;
      joining = new Promise((reached) => {
        jest.spyOn(Kafka.prototype, 'consumer').mockImplementationOnce(function (opts) {
          consumer = orig.call(this, opts);
          consumer.run.mockImplementation(({ eachBatch }) => {
            consumer.eachBatch = eachBatch;
            reached();
            return new Promise((resolve, reject) => {
              settle = { resolve, reject };
            });
          });
          return consumer;
        });
      });
    });

    test('waits for a join that finishes within the grace period, then leaves once', async () => {
      const startPromise = bridge.start(baseConfig);
      await joining;
      const stopPromise = bridge.stop();
      await new Promise((resolve) => setImmediate(resolve));
      expect(consumer.disconnect).not.toHaveBeenCalled();

      settle.resolve();
      await stopPromise;
      await expect(startPromise).resolves.toBeUndefined();
      expect(consumer.disconnect).toHaveBeenCalledTimes(1);
      expect(bridge.getStatus().status).toBe('stopped');
    });

    test.each(['run rejects', 'CRASH fires'])(
      'treats a join failure after stop() as a cancellation when %s',
      async (how) => {
        const startPromise = bridge.start(baseConfig);
        await joining;
        const stopPromise = bridge.stop();
        const error = new Error('join failed');
        if (how === 'run rejects') {
          settle.reject(error);
        } else {
          consumer.emit(consumer.events.CRASH, { error, restart: false });
          settle.resolve();
        }

        await expect(startPromise).resolves.toBeUndefined();
        await stopPromise;
        expect(consumer.disconnect).toHaveBeenCalled();
        expect(bridge.getStatus().status).toBe('stopped');
        expect(bridge.getStatus().lastError).toBeNull();
      }
    );

    test.each(['resolve', 'reject'])(
      'finishes after the grace period and leaves only when a hung join later %ss',
      async (outcome) => {
        bridge.joinGraceMs = 10;
        const startPromise = bridge.start(baseConfig);
        await joining;
        await bridge.stop();
        await expect(startPromise).resolves.toBeUndefined();
        expect(bridge.getStatus().status).toBe('stopped');
        expect(consumer.disconnect).not.toHaveBeenCalled();

        // A new run must not be affected by the late join of the old consumer.
        await bridge.start(baseConfig);
        const late = deliver(consumer, 0, [msg('100', 'k', 'v')]);
        await late.promise;
        expect(late.resolveOffset).not.toHaveBeenCalled();
        settle[outcome](new Error('late join result'));
        await new Promise((resolve) => setImmediate(resolve));

        expect(consumer.disconnect).toHaveBeenCalledTimes(1);
        expect(bridge.getStatus().status).toBe('running');
        expect(bridge.getStatus().lastError).toBeNull();
        expect(bridge.getStatus().stats.produced).toBe(0);
        await bridge.stop();
      }
    );
  });

  test('still rejects when connect fails without cancellation', async () => {
    const orig = Kafka.prototype.producer;
    jest.spyOn(Kafka.prototype, 'producer').mockImplementationOnce(function () {
      const producer = orig.call(this);
      producer.connect.mockRejectedValue(new Error('connect failed'));
      return producer;
    });

    await expect(bridge.start(baseConfig)).rejects.toThrow('connect failed');
    expect(bridge.getStatus().status).toBe('stopped');
    expect(bridge.getStatus().lastError).toBe('connect failed');
  });

  test('sets A topic guide when fetchTopicOffsets fails with TOPIC_AUTHORIZATION_FAILED', async () => {
    const authErr = new Error('not authorized');
    authErr.type = 'TOPIC_AUTHORIZATION_FAILED';
    const origAdmin = Kafka.prototype.admin;
    jest.spyOn(Kafka.prototype, 'admin').mockImplementation(function () {
      const admin = origAdmin.call(this);
      const origFetch = admin.fetchTopicOffsets;
      admin.fetchTopicOffsets.mockImplementation(async (topic) => {
        if (topic === 'orders') {
          throw authErr;
        }
        return origFetch(topic);
      });
      return admin;
    });

    await expect(bridge.start(baseConfig, { startFrom: 'latest' })).rejects.toThrow(
      'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.'
    );
  });
});
