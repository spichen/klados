'use strict';

const fs = require('fs');

const APP_VERSION = process.env.APP_VERSION || 'baseline';
const SWEEP_ENABLED = process.env.SWEEP_ENABLED || 'true';

const report = {
  service: 'worker',
  version: APP_VERSION,
  sweepEnabled: SWEEP_ENABLED,
  hasDatabaseURL: Boolean(process.env.DATABASE_URL),
  hasRedisURL: Boolean(process.env.REDIS_URL),
};

fs.writeFileSync('/tmp/worker-ready.json', JSON.stringify(report));
console.log(`nx-monorepo worker started: ${JSON.stringify(report)}`);

setInterval(() => {
  fs.writeFileSync('/tmp/worker-ready.json', JSON.stringify({ ...report, ts: new Date().toISOString() }));
}, 15000);
