'use strict';

const http = require('http');

const PORT = Number(process.env.PORT || 8080);
const APP_VERSION = process.env.APP_VERSION || 'baseline';

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('ok');
  }
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(
    JSON.stringify({
      service: 'billing',
      version: APP_VERSION,
      currency: 'USD',
      receivedBaggage: req.headers['baggage'] || '',
    })
  );
});

server.listen(PORT, () => {
  console.log(`nx-monorepo billing (${APP_VERSION}) listening on :${PORT}`);
});
