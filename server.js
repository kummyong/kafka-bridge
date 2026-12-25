const fs = require('fs');
const path = require('path');
const KafkaBridge = require('./bridge');
const MetricsCollector = require('./metrics');
const { createApp } = require('./app');

const PORT = process.env.PORT || 3000;
const HOST = process.env.HOST || '127.0.0.1';
const CONFIG_PATH = path.join(__dirname, 'config.json');
const auth = {
  username: process.env.BRIDGE_USERNAME,
  password: process.env.BRIDGE_PASSWORD,
};
const authEnabled = !!(auth.username && auth.password);

const bridge = new KafkaBridge();
bridge.on('log', (line) => console.log(line));

const metrics = new MetricsCollector(bridge);
metrics.start();

const app = createApp({
  bridge,
  metrics,
  configPath: CONFIG_PATH,
  staticDir: path.join(__dirname, 'public'),
  auth: authEnabled ? auth : undefined,
});

const server = app.listen(PORT, HOST, () => {
  console.log(`Kafka bridge web UI listening on http://${HOST}:${PORT}`);
  if (!authEnabled && !['127.0.0.1', 'localhost', '::1'].includes(HOST)) {
    console.warn(
      'WARNING: the web UI is reachable from the network without authentication. ' +
        'Set BRIDGE_USERNAME and BRIDGE_PASSWORD to enable HTTP basic auth.'
    );
  }
  if (process.env.BRIDGE_AUTO_START === 'true') autoStart();
});

async function autoStart() {
  let config;
  try {
    config = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf-8'));
  } catch (err) {
    console.error(`Auto-start skipped: cannot read ${CONFIG_PATH} (${err.message})`);
    return;
  }
  try {
    await bridge.start(config);
  } catch (err) {
    console.error(`Auto-start failed: ${err.message}`);
  }
}

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`Received ${signal}, shutting down...`);
  const forceExit = setTimeout(() => process.exit(1), 15000);
  forceExit.unref();
  try {
    await bridge.stop();
  } finally {
    server.close(() => process.exit(0));
    server.closeAllConnections();
  }
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
