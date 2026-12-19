const { Kafka, logLevel } = require('kafkajs');
const EventEmitter = require('events');

const MAX_RECENT_MESSAGES = 20;
const MAX_PREVIEW_LENGTH = 500;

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

class KafkaBridge extends EventEmitter {
  constructor() {
    super();
    this.status = 'stopped'; // stopped | starting | running | stopping | error
    this.stats = { consumed: 0, produced: 0, errors: 0, startedAt: null };
    this.lastError = null;
    this.consumer = null;
    this.producer = null;
    this.recentMessages = [];
    this.startPromise = null;
    this.stopRequested = false;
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

  async start(config) {
    if (this.status === 'running' || this.status === 'starting') {
      throw new Error('Bridge is already running');
    }

    this.status = 'starting';
    this.lastError = null;
    this.stats = { consumed: 0, produced: 0, errors: 0, startedAt: null };
    this.recentMessages = [];
    this.stopRequested = false;

    this.startPromise = this.doStart(config);
    try {
      await this.startPromise;
    } finally {
      this.startPromise = null;
    }
  }

  async doStart(config) {
    const { source, target } = config;

    try {
      const sourceKafka = new Kafka(buildKafkaConfig(source));
      const targetKafka = new Kafka(buildKafkaConfig(target));

      this.producer = targetKafka.producer();
      await this.producer.connect();
      this.log(`Connected producer to target cluster (${target.brokers.join(', ')})`);

      this.consumer = sourceKafka.consumer({ groupId: source.groupId || 'kafka-bridge-group' });
      this.consumer.on(this.consumer.events.CRASH, ({ payload }) => this.handleCrash(payload));
      await this.consumer.connect();
      await this.consumer.subscribe({ topic: source.topic, fromBeginning: !!source.fromBeginning });
      this.log(`Subscribed to source topic "${source.topic}" on (${source.brokers.join(', ')})`);

      await this.consumer.run({
        eachMessage: (payload) => this.forwardMessage(target.topic, payload),
      });

      if (this.stopRequested) {
        // stop() was called while we were starting; it will disconnect once we return.
        this.log('Start cancelled by stop request');
        return;
      }

      this.status = 'running';
      this.stats.startedAt = new Date().toISOString();
      this.log('Bridge is running');
    } catch (err) {
      this.lastError = err.message;
      this.log(`ERROR starting bridge: ${err.message}`);
      await this.disconnectClients();
      this.status = 'stopped';
      throw err;
    }
  }

  async forwardMessage(targetTopic, { partition, message }) {
    this.stats.consumed += 1;
    const entry = {
      timestamp: new Date().toISOString(),
      partition,
      offset: message.offset,
      key: toPreview(message.key),
      value: toPreview(message.value),
      status: 'consumed',
    };
    try {
      await this.producer.send({
        topic: targetTopic,
        messages: [
          {
            key: message.key,
            value: message.value,
            headers: message.headers,
          },
        ],
      });
      this.stats.produced += 1;
      entry.status = 'forwarded';
      this.recordMessage(entry);
    } catch (err) {
      this.stats.errors += 1;
      this.lastError = err.message;
      entry.status = 'error';
      entry.error = err.message;
      this.recordMessage(entry);
      this.log(`ERROR forwarding message (partition ${partition}, offset ${message.offset}): ${err.message}`);
      // Re-throw so kafkajs does NOT commit this offset. The message will be retried
      // (or the consumer will crash) instead of being silently dropped.
      throw err;
    }
  }

  handleCrash({ error, restart }) {
    const message = error && error.message ? error.message : String(error);
    this.lastError = message;
    if (restart) {
      this.log(`Consumer crashed and will restart automatically: ${message}`);
      return;
    }
    this.log(`ERROR consumer crashed and will not restart: ${message}`);
    this.status = 'error';
    this.disconnectClients();
  }

  async disconnectClients() {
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
        this.lastError = err.message;
        this.log(`ERROR disconnecting ${name}: ${err.message}`);
      }
    }
  }

  async stop() {
    if (this.startPromise) {
      this.stopRequested = true;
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
