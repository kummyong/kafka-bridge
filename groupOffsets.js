// kafkajs admin.setOffsets can hang forever when its internal consumer crashes
// (e.g. TOPIC_AUTHORIZATION_FAILED), ignoring stop requests during startup.
// This helper manages the temporary consumer directly so every stage races
// against cancellation, timeout, and crash events.

const CANCEL_MESSAGE = 'Start cancelled by stop request';

function normalizeError(err, topic) {
  const isTopicAuthFailed =
    (err && err.type === 'TOPIC_AUTHORIZATION_FAILED') ||
    (err && err.cause && err.cause.type === 'TOPIC_AUTHORIZATION_FAILED');
  if (isTopicAuthFailed) {
    return new Error(
      `A 토픽 "${topic}"을 읽을 권한이 없습니다. A 계정에 토픽 읽기(Read) 권한이 있는지 확인하세요.`,
      { cause: err }
    );
  }
  return err;
}

function disconnectWithoutWaiting(consumer) {
  try {
    Promise.resolve(consumer.disconnect()).catch(() => {});
  } catch {}
}

async function commitGroupOffsets(kafka, { groupId, topic, partitions, signal, timeoutMs = 60000 }) {
  if (signal && signal.aborted) {
    throw new Error(CANCEL_MESSAGE);
  }

  const consumer = kafka.consumer({
    groupId,
    retry: { retries: 5, restartOnFailure: async () => false },
  });

  let settled = false;
  let fetched = false;
  let finish;
  let timer = null;

  const onAbort = () => {
    finish(new Error(CANCEL_MESSAGE));
  };

  const done = new Promise((resolve, reject) => {
    finish = (err) => {
      if (settled) return;
      settled = true;
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
      if (signal) {
        signal.removeEventListener('abort', onAbort);
      }
      if (err) {
        reject(err);
      } else {
        resolve();
      }
    };
  });

  if (signal) {
    signal.addEventListener('abort', onAbort, { once: true });
  }

  timer = setTimeout(() => {
    finish(
      new Error(`Timed out after ${timeoutMs / 1000}s while saving the start position of group "${groupId}"`)
    );
  }, timeoutMs);

  consumer.on(consumer.events.CRASH, ({ payload }) => {
    if (fetched) return;
    finish((payload && payload.error) || new Error('Consumer crashed while saving start position'));
  });
  consumer.on(consumer.events.FETCH, () => {
    if (settled || fetched) return;
    fetched = true;
    try {
      Promise.resolve(consumer.disconnect()).then(
        () => finish(null),
        () => finish(null)
      );
    } catch {
      finish(null);
    }
  });

  const workflow = (async () => {
    await consumer.connect();
    if (settled) {
      // Disconnect again if kafkajs connected or reconnected after settlement.
      disconnectWithoutWaiting(consumer);
      return;
    }

    await consumer.subscribe({ topic, fromBeginning: true });
    if (settled) {
      disconnectWithoutWaiting(consumer);
      return;
    }

    const group = await consumer.describeGroup();
    if (settled) {
      disconnectWithoutWaiting(consumer);
      return;
    }

    if (group.state !== 'Empty' && group.state !== 'Dead') {
      throw new Error(
        `The consumer group must have no running instances, current state: ${group.state}`
      );
    }

    const runPromise = consumer.run({
      eachBatchAutoResolve: false,
      eachBatch: async () => {},
    });
    Promise.resolve(runPromise).catch((err) => {
      if (fetched) return;
      finish(err);
    });

    consumer.pause([{ topic }]);
    for (const { partition, offset } of partitions) {
      consumer.seek({ topic, partition, offset });
    }
  })();
  workflow.catch((err) => finish(err));

  try {
    await done;
  } catch (err) {
    disconnectWithoutWaiting(consumer);
    throw normalizeError(err, topic);
  }
}

module.exports = { commitGroupOffsets };
