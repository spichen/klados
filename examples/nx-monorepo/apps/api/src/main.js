'use strict';

const fs = require('fs');
const http = require('http');
const { fetchJSON, redisRoundTrip, postgresHandshake, forwardPreviewHeaders } = require('../../../libs/shared');

const PORT = Number(process.env.PORT || 8080);
const APP_VERSION = process.env.APP_VERSION || 'baseline';
const BILLING_URL = process.env.BILLING_URL || 'http://billing.staging.svc:80';
const CONFIG_PATH = process.env.APP_CONFIG_PATH || '/etc/nx-api/config.json';

function readConfig() {
  try {
    return JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'));
  } catch {
    return null;
  }
}

const server = http.createServer(async (req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('ok');
  }

  const [redis, postgres, billing] = await Promise.all([
    redisRoundTrip(process.env.REDIS_URL, `nx:ping:${APP_VERSION}`, `pong-${APP_VERSION}`),
    postgresHandshake(process.env.DATABASE_URL),
    fetchJSON(`${BILLING_URL}/quote`, forwardPreviewHeaders(req))
      .then((r) => r.data)
      .catch((err) => ({ error: err.message })),
  ]);

  const payload = {
    service: 'api',
    version: APP_VERSION,
    sweepEnabled: process.env.SWEEP_ENABLED || 'true',
    seedTagEnv: process.env.SEED_TAG || '',
    configFile: readConfig(),
    redis,
    postgres,
    billing,
    receivedHeaders: {
      baggage: req.headers['baggage'] || '',
      previewId: req.headers['x-preview-id'] || '',
    },
  };

  console.log(`[api:${APP_VERSION}] ${req.method} ${req.url} sweep=${payload.sweepEnabled} redis=${redis.ok} pg=${postgres.ok}`);
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(payload, null, 2));
});

server.listen(PORT, () => {
  console.log(`nx-monorepo api (${APP_VERSION}) listening on :${PORT} (SWEEP_ENABLED=${process.env.SWEEP_ENABLED || 'true'})`);
});
