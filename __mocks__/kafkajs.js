const producerInstances = [];
const consumerInstances = [];
const kafkaConstructorCalls = [];

let nextProducerConnectError = null;
let nextConsumerConnectError = null;
// topic name -> partition count reported by admin.fetchTopicMetadata (default 1)
const topicPartitions = {};
const adminInstances = [];
// topic name -> { partition: committedOffset }
const committedOffsets = {};

function createAdmin() {
  const admin = {
    connect: jest.fn().mockResolvedValue(undefined),
    disconnect: jest.fn().mockResolvedValue(undefined),
    fetchTopicOffsets: jest.fn(async (topic) =>
      Array.from({ length: topicPartitions[topic] || 1 }, (_, i) => ({
        partition: i,
        offset: String(100 + i),
        high: String(100 + i),
        low: String(i),
      }))
    ),
    setOffsets: jest.fn().mockResolvedValue(undefined),
    // committed offsets per partition; '-1' means none (override per test via __setCommittedOffsets)
    fetchOffsets: jest.fn(async ({ topics }) =>
      topics.map((topic) => ({
        topic,
        partitions: Array.from({ length: topicPartitions[topic] || 1 }, (_, i) => ({
          partition: i,
          offset: (committedOffsets[topic] && committedOffsets[topic][i]) || '-1',
        })),
      }))
    ),
    fetchTopicMetadata: jest.fn(async ({ topics }) => ({
      topics: topics.map((name) => ({
        name,
        partitions: Array.from({ length: topicPartitions[name] || 1 }, (_, i) => ({ partitionId: i })),
      })),
    })),
  };
  adminInstances.push(admin);
  return admin;
}

function createProducer() {
  const producer = {
    connect: jest.fn(() => {
      if (nextProducerConnectError) {
        const err = nextProducerConnectError;
        nextProducerConnectError = null;
        return Promise.reject(err);
      }
      return Promise.resolve();
    }),
    disconnect: jest.fn().mockResolvedValue(undefined),
    send: jest.fn().mockResolvedValue(undefined),
  };
  producerInstances.push(producer);
  return producer;
}

function createConsumer(options) {
  const consumer = {
    options,
    connect: jest.fn(() => {
      if (nextConsumerConnectError) {
        const err = nextConsumerConnectError;
        nextConsumerConnectError = null;
        return Promise.reject(err);
      }
      return Promise.resolve();
    }),
    disconnect: jest.fn().mockResolvedValue(undefined),
    subscribe: jest.fn().mockResolvedValue(undefined),
    run: jest.fn().mockImplementation(async ({ eachBatch }) => {
      consumer.eachBatch = eachBatch;
    }),
    events: { CRASH: 'consumer.crash', GROUP_JOIN: 'consumer.group_join', END_BATCH_PROCESS: 'consumer.end_batch_process' },
    listeners: {},
    on: jest.fn((eventName, listener) => {
      consumer.listeners[eventName] = listener;
    }),
    // Test helper: simulate kafkajs emitting an instrumentation event.
    emit: (eventName, payload) => consumer.listeners[eventName]({ payload }),
  };
  consumerInstances.push(consumer);
  return consumer;
}

class Kafka {
  constructor(config) {
    kafkaConstructorCalls.push(config);
    this.config = config;
  }

  producer() {
    return createProducer();
  }

  consumer(options) {
    return createConsumer(options);
  }

  admin() {
    return createAdmin();
  }
}

module.exports = {
  Kafka,
  logLevel: { NOTHING: 0 },
  __producerInstances: producerInstances,
  __consumerInstances: consumerInstances,
  __kafkaConstructorCalls: kafkaConstructorCalls,
  __adminInstances: adminInstances,
  __setCommittedOffsets: (topic, byPartition) => {
    committedOffsets[topic] = byPartition;
  },
  __setTopicPartitions: (topic, count) => {
    topicPartitions[topic] = count;
  },
  __setNextProducerConnectError: (err) => {
    nextProducerConnectError = err;
  },
  __setNextConsumerConnectError: (err) => {
    nextConsumerConnectError = err;
  },
  __reset: () => {
    producerInstances.length = 0;
    consumerInstances.length = 0;
    kafkaConstructorCalls.length = 0;
    adminInstances.length = 0;
    Object.keys(topicPartitions).forEach((k) => delete topicPartitions[k]);
    Object.keys(committedOffsets).forEach((k) => delete committedOffsets[k]);
    nextProducerConnectError = null;
    nextConsumerConnectError = null;
  },
};
