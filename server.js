const path = require('path');
const KafkaBridge = require('./bridge');
const { JobStore } = require('./jobStore');
const { JobManager } = require('./jobManager');
const { createApp } = require('./app');

const PORT = process.env.PORT || 3000;
const HOST = process.env.HOST || '127.0.0.1';
const CONFIG_PATH = process.env.BRIDGE_CONFIG
  ? path.resolve(process.env.BRIDGE_CONFIG)
  : path.join(__dirname, 'config.json');
const auth = {
  username: process.env.BRIDGE_USERNAME,
  password: process.env.BRIDGE_PASSWORD,
};
const hasUsername = !!auth.username;
const hasPassword = !!auth.password;
if (hasUsername !== hasPassword) {
  console.error('Set both BRIDGE_USERNAME and BRIDGE_PASSWORD, or neither. Refusing to start without authentication.');
  process.exit(1);
}
const authEnabled = hasUsername && hasPassword;

const store = new JobStore(CONFIG_PATH);
const manager = new JobManager({
  store,
  createBridge: () => new KafkaBridge(),
});
manager.on('log', (line) => console.log(line));

const app = createApp({
  manager,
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
  if (process.env.BRIDGE_AUTO_START === 'true') {
    manager.autoStart().catch((err) => {
      console.error(`Auto-start failed: ${err.message}`);
    });
  }
});

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`Received ${signal}, shutting down...`);
  const forceExit = setTimeout(() => process.exit(1), 15000);
  forceExit.unref();
  try {
    await manager.stopAll();
  } finally {
    server.close(() => process.exit(0));
    server.closeAllConnections();
  }
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
