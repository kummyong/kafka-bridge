// kafkajs admin.setOffsets can hang forever when its internal consumer crashes
// (e.g. TOPIC_AUTHORIZATION_FAILED), ignoring stop requests during startup.
// This helper joins with a paused temporary consumer, commits all requested
// offsets explicitly, disconnects, and verifies them via admin.fetchOffsets so
// every stage races against cancellation, timeout, and crash events.

const { withTopicGuide } = require('./kafkaErrors');

const CANCEL_MESSAGE = 'Start cancelled by stop request';

function disconnectWithoutWaiting(consumer) {
  try {
    Promise.resolve(consumer.disconnect()).catch(() => {});
  } catch {}
}

async function commitGroupOffsets(kafka, { admin, groupId, topic, partitions, signal, timeoutMs = 60000 }) {
  if (signal && signal.aborted) {
    throw new Error(CANCEL_MESSAGE);
  }

  const consumer = kafka.consumer({
    groupId,
    maxWaitTimeInMs: 100,
    retry: { retries: 5, restartOnFailure: async () => false },
  });

  let settled = false;
  let committed = false;
  let disconnected = false;
  let joining = false;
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
    if (committed) return;
    finish((payload && payload.error) || new Error('Consumer crashed while saving start position'));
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

    let runPromise;
    joining = true;
    try {
      runPromise = consumer.run({
        autoCommit: false,
        eachBatchAutoResolve: false,
        eachBatch: async () => {},
      });
    } catch (err) {
      joining = false;
      throw err;
    }

    let runSettled = false;
    const onRunSettled = () => {
      if (runSettled) return;
      runSettled = true;
      joining = false;
      if (settled && !disconnected) {
        disconnected = true;
        disconnectWithoutWaiting(consumer);
      }
    };

    Promise.resolve(runPromise).then(onRunSettled, (err) => {
      if (committed) {
        joining = false;
        return;
      }
      finish(err);
      onRunSettled();
    });

    consumer.pause([{ topic }]);

    await runPromise;
    if (settled) {
      return;
    }

    await consumer.commitOffsets(
      partitions.map(({ partition, offset }) => ({ topic, partition, offset }))
    );
    if (settled) {
      disconnectWithoutWaiting(consumer);
      return;
    }
    committed = true;

    try {
      await consumer.disconnect();
    } catch {} finally {
      disconnected = true;
    }
    if (settled) {
      return;
    }

    const saved = await admin.fetchOffsets({ groupId, topics: [topic] });
    if (settled) {
      return;
    }

    const topicOffsets = Array.isArray(saved)
      ? saved.find((entry) => entry && entry.topic === topic)
      : null;
    const savedPartitions = topicOffsets && Array.isArray(topicOffsets.partitions)
      ? topicOffsets.partitions
      : [];
    const savedByPartition = new Map(
      savedPartitions.map((entry) => [entry.partition, entry.offset])
    );
    const mismatched = partitions
      .filter(({ partition, offset }) => {
        if (!savedByPartition.has(partition)) return true;
        const savedOffset = savedByPartition.get(partition);
        if (savedOffset === undefined || savedOffset === null || savedOffset === '') return true;
        try {
          return BigInt(savedOffset) !== BigInt(offset);
        } catch {
          return true;
        }
      })
      .map(({ partition }) => partition);

    if (mismatched.length > 0) {
      throw new Error(
        `Start position of group "${groupId}" was not saved for partition(s) ${mismatched.join(', ')}`
      );
    }

    finish(null);
  })();
  workflow.catch((err) => finish(err));

  try {
    await done;
  } catch (err) {
    // Defer disconnect while joining so kafkajs finishes JoinGroup and leaves
    // the group cleanly instead of leaving an orphaned member on the broker.
    if (!disconnected && !joining) {
      disconnectWithoutWaiting(consumer);
    }
    throw withTopicGuide(err, { side: 'A', topic });
  }
}

module.exports = { commitGroupOffsets };
