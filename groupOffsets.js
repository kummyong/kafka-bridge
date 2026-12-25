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

async function commitGroupOffsets(
  kafka,
  { admin, groupId, topic, partitions, signal, timeoutMs = 60000, leaveGraceMs = 5000 }
) {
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
  let cancelling = false;
  let leaving = false;
  let runPromise = null;
  let commitPromise = null;
  // null: nothing sent yet, 'unknown': sent without a confirmed result, 'saved': Kafka accepted the
  // commit, which does not mean that the fetchOffsets check below passed.
  let commitState = null;
  let finish;
  let timer = null;
  let graceTimer = null;
  let commitWaitTimer = null;

  const cancel = () => finish(new Error(CANCEL_MESSAGE));

  const onAbort = () => {
    if (!runPromise || disconnected) {
      cancel();
      return;
    }
    // Already in (or joining) the group: leave before reporting the cancellation, otherwise an
    // immediate restart finds this member. A broker that does not answer only delays us briefly.
    cancelling = true;
    clearTimeout(timer);
    graceTimer = setTimeout(cancel, leaveGraceMs);
    // Stop waiting for a stuck commit early enough to leave the group: kafkajs would keep retrying it
    // (moving the position after the stop) and keep this member alive.
    const commitWait = new Promise((resolve) => {
      commitWaitTimer = setTimeout(resolve, leaveGraceMs * 0.8);
    });
    runPromise
      .then(() => Promise.race([commitPromise, commitWait]))
      .catch(() => {})
      .then(() => {
        leaving = true;
        return consumer.disconnect();
      })
      .catch(() => {})
      .then(cancel);
  };

  const done = new Promise((resolve, reject) => {
    finish = (err) => {
      if (settled) return;
      settled = true;
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
      clearTimeout(graceTimer);
      clearTimeout(commitWaitTimer);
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
    if (committed || cancelling) return;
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

    joining = true;
    runPromise = (async () =>
      consumer.run({
        autoCommit: false,
        eachBatchAutoResolve: false,
        eachBatch: async () => {},
      }))();

    let runSettled = false;
    const onRunSettled = () => {
      if (runSettled) return;
      runSettled = true;
      joining = false;
      if (settled && !disconnected && !cancelling) {
        disconnected = true;
        disconnectWithoutWaiting(consumer);
      }
    };

    runPromise.then(onRunSettled, (err) => {
      if (!cancelling) finish(err);
      onRunSettled();
    });

    consumer.pause([{ topic }]);

    await runPromise;
    if (settled || cancelling) {
      return;
    }

    commitState = 'unknown';
    commitPromise = (async () => {
      await consumer.commitOffsets(
        partitions.map(({ partition, offset }) => ({ topic, partition, offset }))
      );
      // Once the consumer is stopping, kafkajs resolves a failed commit as well.
      if (!leaving) commitState = 'saved';
    })();
    await commitPromise;
    if (cancelling) {
      return;
    }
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
    if (settled || cancelling) {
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
      commitState = 'unknown';
      throw new Error(
        `Start position of group "${groupId}" was not saved for partition(s) ${mismatched.join(', ')}`
      );
    }

    finish(null);
  })();
  workflow.catch((err) => {
    if (!cancelling) finish(err);
  });

  try {
    await done;
  } catch (err) {
    // Defer disconnect while joining so kafkajs finishes JoinGroup and leaves
    // the group cleanly instead of leaving an orphaned member on the broker.
    if (!disconnected && !joining && !cancelling) {
      disconnectWithoutWaiting(consumer);
    }
    const failure = withTopicGuide(err, { side: 'A', topic });
    // A commit that was already sent cannot be taken back, so report what is known about it.
    // Without permission on the topic Kafka rejects the commit, so nothing was moved.
    if (commitState && !failure.isTopicGuide) failure.commitState = commitState;
    throw failure;
  }
}

module.exports = { commitGroupOffsets };
