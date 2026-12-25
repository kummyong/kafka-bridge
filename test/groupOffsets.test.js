const { commitGroupOffsets } = require('../groupOffsets');

const EVENTS = {
  CRASH: 'consumer.crash',
  FETCH: 'consumer.fetch',
};

function createFakeKafka({ groupState = 'Empty' } = {}) {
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
    run: jest.fn(() => new Promise(() => {})),
    pause: jest.fn(),
    seek: jest.fn(),
    disconnect: jest.fn().mockResolvedValue(undefined),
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

  return { kafka, consumer, emit, consumerOptions };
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
  test('pauses, seeks partitions, disables restartOnFailure, and disconnects on first FETCH', async () => {
    const { kafka, consumer, emit, consumerOptions } = createFakeKafka();
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.FETCH, {}));
      return new Promise(() => {});
    });

    await expect(commitGroupOffsets(kafka, baseArgs)).resolves.toBeUndefined();

    expect(kafka.consumer).toHaveBeenCalledTimes(1);
    expect(consumerOptions[0].groupId).toBe('g1');
    expect(await consumerOptions[0].retry.restartOnFailure()).toBe(false);
    expect(consumer.connect).toHaveBeenCalledTimes(1);
    expect(consumer.subscribe).toHaveBeenCalledWith({ topic: 'orders', fromBeginning: true });
    expect(consumer.describeGroup).toHaveBeenCalledTimes(1);
    expect(consumer.pause).toHaveBeenCalledWith([{ topic: 'orders' }]);
    expect(consumer.seek).toHaveBeenNthCalledWith(1, { topic: 'orders', partition: 0, offset: '100' });
    expect(consumer.seek).toHaveBeenNthCalledWith(2, { topic: 'orders', partition: 1, offset: '101' });
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('rejects without calling run when consumer group has running instances', async () => {
    const { kafka, consumer } = createFakeKafka({ groupState: 'Stable' });

    await expect(commitGroupOffsets(kafka, baseArgs)).rejects.toThrow(
      'The consumer group must have no running instances, current state: Stable'
    );

    expect(consumer.run).not.toHaveBeenCalled();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('wraps CRASH with direct TOPIC_AUTHORIZATION_FAILED type in Korean message with cause', async () => {
    const { kafka, consumer, emit } = createFakeKafka();
    const rawError = Object.assign(new Error('not authorized'), { type: 'TOPIC_AUTHORIZATION_FAILED' });
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.CRASH, { error: rawError }));
      return new Promise(() => {});
    });

    await expect(commitGroupOffsets(kafka, baseArgs)).rejects.toMatchObject({
      message: 'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.',
      cause: rawError,
    });
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('wraps CRASH with cause.type TOPIC_AUTHORIZATION_FAILED in Korean message with cause', async () => {
    const { kafka, consumer, emit } = createFakeKafka();
    const rawError = new Error('wrapped', {
      cause: { type: 'TOPIC_AUTHORIZATION_FAILED' },
    });
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.CRASH, { error: rawError }));
      return new Promise(() => {});
    });

    await expect(commitGroupOffsets(kafka, baseArgs)).rejects.toMatchObject({
      message: 'A 토픽 "orders"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.',
      cause: rawError,
    });
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('rejects with the exact same error object for non-authorization CRASH errors', async () => {
    const { kafka, consumer, emit } = createFakeKafka();
    const rawError = Object.assign(new Error('boom'), { type: 'UNKNOWN_ERROR' });
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.CRASH, { error: rawError }));
      return new Promise(() => {});
    });

    let caught;
    try {
      await commitGroupOffsets(kafka, baseArgs);
    } catch (err) {
      caught = err;
    }

    expect(caught).toBe(rawError);
  });

  test('rejects when consumer.run rejects', async () => {
    const { kafka, consumer } = createFakeKafka();
    const runError = new Error('run failed');
    consumer.run.mockRejectedValueOnce(runError);

    let caught;
    try {
      await commitGroupOffsets(kafka, baseArgs);
    } catch (err) {
      caught = err;
    }

    expect(caught).toBe(runError);
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('rejects immediately when aborted during hanging connect and never calls subscribe', async () => {
    let resolveConnect;
    const { kafka, consumer } = createFakeKafka();
    consumer.connect.mockReturnValue(new Promise((resolve) => {
      resolveConnect = resolve;
    }));
    const controller = new AbortController();

    const promise = commitGroupOffsets(kafka, { ...baseArgs, signal: controller.signal });
    controller.abort();

    await expect(promise).rejects.toThrow('Start cancelled by stop request');
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);

    resolveConnect();
    await flush();

    expect(consumer.subscribe).not.toHaveBeenCalled();
    expect(consumer.run).not.toHaveBeenCalled();
    expect(consumer.disconnect).toHaveBeenCalledTimes(2);
  });

  test('rejects without creating a consumer when signal is already aborted', async () => {
    const { kafka } = createFakeKafka();
    const controller = new AbortController();
    controller.abort();

    await expect(commitGroupOffsets(kafka, { ...baseArgs, signal: controller.signal })).rejects.toThrow(
      'Start cancelled by stop request'
    );
    expect(kafka.consumer).not.toHaveBeenCalled();
  });

  test('rejects with timeout error when timeoutMs elapses', async () => {
    jest.useFakeTimers();
    try {
      const { kafka, consumer } = createFakeKafka();
      consumer.connect.mockReturnValue(new Promise(() => {}));

      const promise = commitGroupOffsets(kafka, { ...baseArgs, timeoutMs: 5000 });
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
    const { kafka, consumer } = createFakeKafka({ groupState: 'Stable' });
    consumer.disconnect.mockReturnValue(new Promise(() => {}));

    await expect(commitGroupOffsets(kafka, baseArgs)).rejects.toThrow(
      'The consumer group must have no running instances, current state: Stable'
    );
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('fails with cancel error when aborted while disconnect hangs after FETCH', async () => {
    const { kafka, consumer, emit } = createFakeKafka();
    const controller = new AbortController();
    consumer.disconnect.mockImplementation(() => new Promise(() => {}));
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.FETCH, {}));
      return new Promise(() => {});
    });

    const promise = commitGroupOffsets(kafka, { ...baseArgs, signal: controller.signal });
    await flush();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);

    controller.abort();

    await expect(promise).rejects.toThrow('Start cancelled by stop request');
  });

  test('fails with timeout error when disconnect hangs after FETCH', async () => {
    jest.useFakeTimers({ doNotFake: ['queueMicrotask'] });
    try {
      const { kafka, consumer, emit } = createFakeKafka();
      consumer.disconnect.mockImplementation(() => new Promise(() => {}));
      consumer.run.mockImplementation(() => {
        queueMicrotask(() => emit(EVENTS.FETCH, {}));
        return new Promise(() => {});
      });

      const promise = commitGroupOffsets(kafka, { ...baseArgs, timeoutMs: 1000 });
      for (let i = 0; i < 15; i++) {
        await Promise.resolve();
      }
      expect(consumer.disconnect).toHaveBeenCalledTimes(1);

      const assertion = expect(promise).rejects.toThrow('Timed out after 1s');
      await jest.advanceTimersByTimeAsync(1000);
      await assertion;
    } finally {
      jest.useRealTimers();
    }
  });

  test('calls disconnect only once when FETCH fires multiple times', async () => {
    const { kafka, consumer, emit } = createFakeKafka();
    let resolveDisconnect;
    consumer.disconnect.mockImplementation(
      () => new Promise((resolve) => {
        resolveDisconnect = resolve;
      })
    );
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => {
        emit(EVENTS.FETCH, {});
        emit(EVENTS.FETCH, {});
      });
      return new Promise(() => {});
    });

    const promise = commitGroupOffsets(kafka, baseArgs);
    await flush();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);

    resolveDisconnect();
    await expect(promise).resolves.toBeUndefined();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });

  test('resolves when CRASH fires after FETCH', async () => {
    const { kafka, consumer, emit } = createFakeKafka();
    let resolveDisconnect;
    consumer.disconnect.mockImplementation(
      () => new Promise((resolve) => {
        resolveDisconnect = resolve;
      })
    );
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => {
        emit(EVENTS.FETCH, {});
        emit(EVENTS.CRASH, { error: new Error('late crash') });
      });
      return new Promise(() => {});
    });

    const promise = commitGroupOffsets(kafka, baseArgs);
    await flush();
    resolveDisconnect();
    await expect(promise).resolves.toBeUndefined();
  });

  test('resolves even if disconnect rejects after FETCH succeeded', async () => {
    const { kafka, consumer, emit } = createFakeKafka();
    consumer.run.mockImplementation(() => {
      queueMicrotask(() => emit(EVENTS.FETCH, {}));
      return new Promise(() => {});
    });
    consumer.disconnect.mockRejectedValueOnce(new Error('disconnect failed'));

    await expect(commitGroupOffsets(kafka, baseArgs)).resolves.toBeUndefined();
    expect(consumer.disconnect).toHaveBeenCalledTimes(1);
  });
});
