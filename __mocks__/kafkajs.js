const producerInstances = [];
const consumerInstances = [];
const kafkaConstructorCalls = [];

let nextProducerConnectError = null;
let nextConsumerConnectError = null;
// topic name -> partition count reported by admin.fetchTopicMetadata (default 1)
const topicPartitions = {};
const adminInstances = [];

function createAdmin() {
  const admin = {
    connect: jest.fn().mockResolvedValue(undefined),
    disconnect: jest.fn().mockResolvedValue(undefined),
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

function createConsumer() {
  const consumer = {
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
    events: { CRASH: 'consumer.crash' },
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

  consumer() {
    return createConsumer();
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
    nextProducerConnectError = null;
    nextConsumerConnectError = null;
  },
};
