const { commitGroupOffsets } = require('../groupOffsets');

const EVENTS = {
  CRASH: 'consumer.crash',
};

function createFakeKafka({ groupState = 'Empty', savedOffsets } = {}) {
  const listeners = new Map();
  const consumerOptions = [];

  const consumer = {
    events: EVENTS,
    on: jest.fn((event, handler) => {
      if (!listeners.has(event)) {
        listeners.set(event, []);
      }
      listeners.get(event).push(handler);
      return () => {};
    }),
    connect: jest.fn().mockResolvedValue(undefined),
    subscribe: jest.fn().mockResolvedValue(undefined),
    describeGroup: jest.fn().mockResolvedValue({ state: groupState }),
    run: jest.fn().mockResolvedValue(undefined),
    pause: jest.fn(),
    commitOffsets: jest.fn().mockResolvedValue(undefined),
    disconnect: jest.fn().mockResolvedValue(undefined),
  };

  const defaultSavedOffsets = [
    {
      topic: 'orders',
      partitions: [
        { partition: 0, offset: '100', metadata: null },
        { partition: 1, offset: '101', metadata: null },
      ],
    },
  ];

  const admin = {
    fetchOffsets: jest.fn().mockResolvedValue(savedOffsets !== undefined ? savedOffsets : defaultSavedOffsets),
  };

  const emit = (event, payload) => {
    const handlers = listeners.get(event) || [];
    handlers.forEach((handler) => handler({ payload }));
  };

  const kafka = {
    consumer: jest.fn((options) => {
      consumerOptions.push(options);
      return consumer;
    }),
  };

  return { kafka, admin, consumer, emit, consumerOptions };
}

const flush = () => new Promise((resolve) => setImmediate(resolve));

const baseArgs = {
  groupId: 'g1',
  topic: 'orders',
  partitions: [
    { partition: 0, offset: '100' },
    { partition: 1, offset: '101' },
  ],
};

describe('commitGroupOffsets', () => {
  test('joins paused, commits all partitions once, disconnects, and verifies offsets', async () => {
    const { kafka, admin, consumer, consumerOptions } = createFakeKafka();
    const callOrder = [];
    consumer.run.mockImplementation(async () => {
      callOrder.push('run');
    });
    consumer.pause.mockImplementation(() => {
      callOrder.push('pause');
    });
    consumer.commitOffsets.mockImplementation(async () => {
      callOrder.push('commitOffsets');
    });
    consumer.disconnect.mockImplementation(async () => {
      callOrder.push('disconnect');
    });
    admin.fetchOffsets.mockImplementation(async () => {
      callOrder.push('fetchOffsets');
      return [
        {
          topic: 'orders',
          partitions: [
            { partition: 0, offset: '100', metadata: null },
            { partition: 1, offset: '101', metadata: null },
          ],
        },
      ];
    });

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin })).resolves.toBeUndefined();

    expect(kafka.consumer).toHaveBeenCalledTimes(1);
    expect(consumerOptions[0].groupId).toBe('g1');
    expect(consumerOptions[0].maxWaitTimeInMs).toBe(100);
    expect(await consumerOptions[0].retry.restartOnFailure()).toBe(false);
    expect(consumer.connect).toHaveBeenCalledTimes(1);
    expect(consumer.subscribe).toHaveBeenCalledWith({ topic: 'orders', fromBeginning: true });
    expect(consumer.describeGroup).toHaveBeenCalledTimes(1);
    expect(consumer.run).toHaveBeenCalledWith({
      autoCommit: false,
      eachBatchAutoResolve: false,
      eachBatch: expect.any(Function),
    });
    expect(consumer.pause).toHaveBeenCalledWith([{ topic: 'orders' }]);
    expect(consumer.commitOffsets).toHaveBeenCalledTimes(1);
    expect(consumer.commitOffsets).toHaveBeenCalledWith([
      { topic: 'orders', partition: 0, offset: '100' },
      { topic: 'orders', partition: 1, offset: '101' },
    ]);
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(admin.fetchOffsets).toHaveBeenCalledWith({ groupId: 'g1', topics: ['orders'] });
    expect(callOrder).toEqual(['run', 'pause', 'commitOffsets', 'disconnect', 'fetchOffsets']);
  });

  test('rejects without calling run when consumer group has running instances', async () => {
    const { kafka, admin, consumer } = createFakeKafka({ groupState: 'Stable' });

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin })).rejects.toThrow(
      'The consumer group must have no running instances, current state: Stable'
    );

    expect(consumer.run).not.toHaveBeenCalled();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('wraps CRASH with direct TOPIC_AUTHORIZATION_FAILED type in Korean message with cause', async () => {
    const { kafka, admin, consumer, emit } = createFakeKafka();
    const rawError = Object.assign(new Error('not authorized'), { type: 'TOPIC_AUTHORIZATION_FAILED' });
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.CRASH, { error: rawError }));
      return new Promise(() => {});
    });

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin })).rejects.toMatchObject({
      message: 'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.',
      cause: rawError,
      isTopicGuide: true,
    });
    expect(consumer.disconnect).toHaveBeenCalledTimes(0);
  });

  test('wraps CRASH with cause.type TOPIC_AUTHORIZATION_FAILED in Korean message with cause', async () => {
    const { kafka, admin, consumer, emit } = createFakeKafka();
    const rawError = new Error('wrapped', {
      cause: { type: 'TOPIC_AUTHORIZATION_FAILED' },
    });
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.CRASH, { error: rawError }));
      return new Promise(() => {});
    });

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin })).rejects.toMatchObject({
      message: 'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.',
      cause: rawError,
      isTopicGuide: true,
    });
    expect(consumer.disconnect).toHaveBeenCalledTimes(0);
  });

  test('rejects with the exact same error object for non-authorization CRASH errors', async () => {
    const { kafka, admin, consumer, emit } = createFakeKafka();
    const rawError = Object.assign(new Error('boom'), { type: 'UNKNOWN_ERROR' });
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.CRASH, { error: rawError }));
      return new Promise(() => {});
    });

    let caught;
    try {
      await commitGroupOffsets(kafka, { ...baseArgs, admin });
    } catch (err) {
      caught = err;
    }

    expect(caught).toBe(rawError);
  });

  test('rejects when consumer.run rejects', async () => {
    const { kafka, admin, consumer } = createFakeKafka();
    const runError = new Error('run failed');
    consumer.run.mockRejectedValueOnce(runError);

    let caught;
    try {
      await commitGroupOffsets(kafka, { ...baseArgs, admin });
    } catch (err) {
      caught = err;
    }

    expect(caught).toBe(runError);
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('does not call commitOffsets when CRASH fires during join and run resolves', async () => {
    const { kafka, admin, consumer, emit } = createFakeKafka();
    const crashError = new Error('join crashed');
    let resolveRun;
    consumer.run.mockImplementation(() => new Promise((resolve) => {
      resolveRun = resolve;
    }));

    const promise = commitGroupOffsets(kafka, { ...baseArgs, admin });
    const assertion = expect(promise).rejects.toBe(crashError);
    await flush();
    emit(EVENTS.CRASH, { error: crashError });
    resolveRun();
    await flush();

    await assertion;
    expect(consumer.commitOffsets).not.toHaveBeenCalled();
    expect(admin.fetchOffsets).not.toHaveBeenCalled();
  });

  test('rejects when consumer.commitOffsets rejects', async () => {
    const { kafka, admin, consumer } = createFakeKafka();
    const commitError = new Error('commit failed');
    consumer.commitOffsets.mockRejectedValueOnce(commitError);

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin })).rejects.toBe(commitError);
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(admin.fetchOffsets).not.toHaveBeenCalled();
  });

  test('rejects with partition numbers when fetched offsets differ or are -1', async () => {
    const args = {
      groupId: 'g1',
      topic: 'orders',
      partitions: [
        { partition: 0, offset: '100' },
        { partition: 1, offset: '101' },
        { partition: 2, offset: '102' },
      ],
    };
    const { kafka, admin } = createFakeKafka({
      savedOffsets: [
        {
          topic: 'orders',
          partitions: [
            { partition: 0, offset: '99', metadata: null },
            { partition: 1, offset: '101', metadata: null },
            { partition: 2, offset: '-1', metadata: null },
          ],
        },
      ],
    });

    await expect(commitGroupOffsets(kafka, { ...args, admin })).rejects.toThrow(
      'Start position of group "g1" was not saved for partition(s) 0, 2'
    );
  });

  test('rejects immediately when aborted during hanging connect and never calls subscribe', async () => {
    let resolveConnect;
    const { kafka, admin, consumer } = createFakeKafka();
    consumer.connect.mockReturnValue(new Promise((resolve) => {
      resolveConnect = resolve;
    }));
    const controller = new AbortController();

    const promise = commitGroupOffsets(kafka, { ...baseArgs, admin, signal: controller.signal });
    controller.abort();

    await expect(promise).rejects.toThrow('Start cancelled by stop request');
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);

    resolveConnect();
    await flush();

    expect(consumer.subscribe).not.toHaveBeenCalled();
    expect(consumer.run).not.toHaveBeenCalled();
    expect(consumer.disconnect).toHaveBeenCalledTimes(2);
  });

  test.each(['resolves', 'rejects', 'crashes'])(
    'leaves the group before reporting a cancellation when the join %s in time',
    async (outcome) => {
      let settleRun;
      let resolveDisconnect;
      const { kafka, admin, consumer, emit } = createFakeKafka();
      consumer.run.mockImplementation(() => new Promise((resolve, reject) => {
        settleRun = { resolve, reject };
      }));
      consumer.disconnect.mockImplementation(() => new Promise((resolve) => {
        resolveDisconnect = resolve;
      }));
      const controller = new AbortController();
      let finished = false;

      const promise = commitGroupOffsets(kafka, { ...baseArgs, admin, signal: controller.signal });
      const assertion = expect(promise).rejects.toThrow('Start cancelled by stop request');
      promise.catch(() => {
        finished = true;
      });
      await flush();
      controller.abort();
      await flush();
      expect(consumer.disconnect).not.toHaveBeenCalled();

      if (outcome === 'rejects') {
        settleRun.reject(new Error('join failed'));
      } else {
        if (outcome === 'crashes') emit(EVENTS.CRASH, { error: new Error('join crashed') });
        settleRun.resolve();
      }
      await flush();
      expect(consumer.disconnect).toHaveBeenCalledTimes(1);
      expect(finished).toBe(false);

      resolveDisconnect();
      await assertion;
      expect(consumer.disconnect).toHaveBeenCalledTimes(1);
      expect(consumer.commitOffsets).not.toHaveBeenCalled();
    }
  );

  test('reports a cancellation after the grace period and leaves once a hung join ends', async () => {
    let resolveRun;
    const { kafka, admin, consumer } = createFakeKafka();
    consumer.run.mockImplementation(() => new Promise((resolve) => {
      resolveRun = resolve;
    }));
    const controller = new AbortController();

    const promise = commitGroupOffsets(kafka, {
      ...baseArgs, admin, signal: controller.signal, leaveGraceMs: 10,
    });
    await flush();
    controller.abort();

    await expect(promise).rejects.toThrow('Start cancelled by stop request');
    expect(consumer.disconnect).not.toHaveBeenCalled();

    resolveRun();
    await flush();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(consumer.commitOffsets).not.toHaveBeenCalled();
  });

  test.each([
    ['resolves', 'saved'],
    ['rejects', 'unknown'],
  ])('waits for an in-flight commit that %s and reports it as %s when aborted', async (how, state) => {
    let settleCommit;
    let finished = false;
    const { kafka, admin, consumer } = createFakeKafka();
    consumer.commitOffsets.mockImplementation(() => new Promise((resolve, reject) => {
      settleCommit = { resolves: resolve, rejects: () => reject(new Error('commit failed')) };
    }));
    const controller = new AbortController();

    const promise = commitGroupOffsets(kafka, { ...baseArgs, admin, signal: controller.signal });
    const assertion = expect(promise).rejects.toMatchObject({
      message: 'Start cancelled by stop request',
      commitState: state,
    });
    promise.catch(() => {
      finished = true;
    });
    await flush();
    controller.abort();
    await flush();
    expect(finished).toBe(false);
    expect(consumer.disconnect).not.toHaveBeenCalled();

    settleCommit[how]();
    await assertion;
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(admin.fetchOffsets).not.toHaveBeenCalled();
  });

  test('leaves the group within the grace period even if the commit hangs', async () => {
    let resolveCommit;
    const { kafka, admin, consumer } = createFakeKafka();
    consumer.commitOffsets.mockImplementation(() => new Promise((resolve) => {
      resolveCommit = resolve;
    }));
    // kafkajs resolves a pending commit once the consumer stops, whether it was saved or not.
    consumer.disconnect.mockImplementation(async () => resolveCommit());
    const controller = new AbortController();

    const promise = commitGroupOffsets(kafka, {
      ...baseArgs, admin, signal: controller.signal, leaveGraceMs: 50,
    });
    await flush();
    controller.abort();

    await expect(promise).rejects.toMatchObject({ commitState: 'unknown' });
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    await flush();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(admin.fetchOffsets).not.toHaveBeenCalled();
  });

  test('reports a cancellation, not a timeout, when timeoutMs elapses while leaving', async () => {
    const { kafka, admin, consumer } = createFakeKafka();
    consumer.run.mockImplementation(() => new Promise(() => {}));
    const controller = new AbortController();

    const promise = commitGroupOffsets(kafka, {
      ...baseArgs, admin, signal: controller.signal, timeoutMs: 100, leaveGraceMs: 200,
    });
    await flush();
    controller.abort();

    await expect(promise).rejects.toThrow('Start cancelled by stop request');
  });

  test('reports what is known about the commit when saving fails without a stop', async () => {
    const lost = createFakeKafka();
    lost.consumer.commitOffsets.mockRejectedValueOnce(new Error('response lost'));
    await expect(
      commitGroupOffsets(lost.kafka, { ...baseArgs, admin: lost.admin })
    ).rejects.toMatchObject({ message: 'response lost', commitState: 'unknown' });

    const unverified = createFakeKafka();
    unverified.admin.fetchOffsets.mockRejectedValueOnce(new Error('lookup failed'));
    await expect(
      commitGroupOffsets(unverified.kafka, { ...baseArgs, admin: unverified.admin })
    ).rejects.toMatchObject({ message: 'lookup failed', commitState: 'saved' });

    const mismatched = createFakeKafka({ savedOffsets: [] });
    await expect(
      commitGroupOffsets(mismatched.kafka, { ...baseArgs, admin: mismatched.admin })
    ).rejects.toMatchObject({ commitState: 'unknown' });

    const denied = createFakeKafka();
    denied.consumer.commitOffsets.mockRejectedValueOnce(
      Object.assign(new Error('not authorized'), { type: 'TOPIC_AUTHORIZATION_FAILED' })
    );
    const deniedErr = await commitGroupOffsets(denied.kafka, { ...baseArgs, admin: denied.admin }).catch((e) => e);
    expect(deniedErr.isTopicGuide).toBe(true);
    expect(deniedErr.commitState).toBeUndefined();

    const inUse = createFakeKafka({ groupState: 'Stable' });
    const err = await commitGroupOffsets(inUse.kafka, { ...baseArgs, admin: inUse.admin }).catch((e) => e);
    expect(err.commitState).toBeUndefined();
  });

  test('rejects without creating a consumer when signal is already aborted', async () => {
    const { kafka, admin } = createFakeKafka();
    const controller = new AbortController();
    controller.abort();

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin, signal: controller.signal })).rejects.toThrow(
      'Start cancelled by stop request'
    );
    expect(kafka.consumer).not.toHaveBeenCalled();
  });

  test('rejects with timeout error when timeoutMs elapses', async () => {
    jest.useFakeTimers({ doNotFake: ['queueMicrotask', 'setImmediate'] });
    try {
      const { kafka, admin, consumer } = createFakeKafka();
      consumer.connect.mockReturnValue(new Promise(() => {}));

      const promise = commitGroupOffsets(kafka, { ...baseArgs, admin, timeoutMs: 5000 });
      jest.advanceTimersByTime(5000);

      await expect(promise).rejects.toThrow(
        'Timed out after 5s while saving the start position of group "g1"'
      );
      expect(consumer.disconnect).toHaveBeenCalledTimes(1);
    } finally {
      jest.useRealTimers();
    }
  });

  test('rejects without waiting for a hanging disconnect on failure', async () => {
    const { kafka, admin, consumer } = createFakeKafka({ groupState: 'Stable' });
    consumer.disconnect.mockReturnValue(new Promise(() => {}));

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin })).rejects.toThrow(
      'The consumer group must have no running instances, current state: Stable'
    );
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('fails with cancel error when aborted while disconnect hangs after commitOffsets', async () => {
    const { kafka, admin, consumer } = createFakeKafka();
    const controller = new AbortController();
    consumer.disconnect.mockImplementation(() => new Promise(() => {}));

    const promise = commitGroupOffsets(kafka, {
      ...baseArgs, admin, signal: controller.signal, leaveGraceMs: 10,
    });
    await flush();
    expect(consumer.commitOffsets).toHaveBeenCalledTimes(1);
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);

    controller.abort();

    await expect(promise).rejects.toThrow('Start cancelled by stop request');
  });

  test('fails with timeout error when disconnect hangs after commitOffsets', async () => {
    jest.useFakeTimers({ doNotFake: ['queueMicrotask', 'setImmediate'] });
    try {
      const { kafka, admin, consumer } = createFakeKafka();
      consumer.disconnect.mockImplementation(() => new Promise(() => {}));

      const promise = commitGroupOffsets(kafka, { ...baseArgs, admin, timeoutMs: 1000 });
      await flush();
      expect(consumer.commitOffsets).toHaveBeenCalledTimes(1);
      expect(consumer.disconnect).toHaveBeenCalledTimes(1);

      const assertion = expect(promise).rejects.toThrow('Timed out after 1s');
      await jest.advanceTimersByTimeAsync(1000);
      await assertion;
    } finally {
      jest.useRealTimers();
    }
  });

  test('fails with cancel error when aborted while admin.fetchOffsets hangs', async () => {
    const { kafka, admin, consumer } = createFakeKafka();
    const controller = new AbortController();
    admin.fetchOffsets.mockReturnValue(new Promise(() => {}));

    const promise = commitGroupOffsets(kafka, { ...baseArgs, admin, signal: controller.signal });
    await flush();
    expect(admin.fetchOffsets).toHaveBeenCalledTimes(1);

    controller.abort();

    await expect(promise).rejects.toMatchObject({
      message: 'Start cancelled by stop request',
      commitState: 'saved',
    });
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('resolves when CRASH fires after commitOffsets completes', async () => {
    const { kafka, admin, consumer, emit } = createFakeKafka();
    let resolveDisconnect;
    consumer.disconnect.mockImplementation(
      () => new Promise((resolve) => {
        resolveDisconnect = resolve;
      })
    );

    const promise = commitGroupOffsets(kafka, { ...baseArgs, admin });
    await flush();
    expect(consumer.commitOffsets).toHaveBeenCalledTimes(1);

    emit(EVENTS.CRASH, { error: new Error('late crash') });
    resolveDisconnect();

    await expect(promise).resolves.toBeUndefined();
  });

  test('resolves even if disconnect rejects after commitOffsets succeeded', async () => {
    const { kafka, admin, consumer } = createFakeKafka();
    consumer.disconnect.mockRejectedValueOnce(new Error('disconnect failed'));

    await expect(commitGroupOffsets(kafka, { ...baseArgs, admin })).resolves.toBeUndefined();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });
});
