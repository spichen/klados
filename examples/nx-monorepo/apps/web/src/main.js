'use strict';

const http = require('http');
const { fetchJSON, forwardPreviewHeaders } = require('../../../libs/shared');

const PORT = Number(process.env.PORT || 8080);
const APP_VERSION = process.env.APP_VERSION || 'baseline';
const API_URL = process.env.API_URL || 'http://api.staging.svc:80';

const server = http.createServer(async (req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('ok');
  }

  let apiResult = null;
  let apiError = null;
  try {
    const r = await fetchJSON(`${API_URL}/info`, forwardPreviewHeaders(req));
    apiResult = r.data;
  } catch (err) {
    apiError = err.message;
  }

  const payload = {
    service: 'web',
    version: APP_VERSION,
    apiURL: API_URL,
    receivedHeaders: {
      baggage: req.headers['baggage'] || '',
      previewId: req.headers['x-preview-id'] || '',
      forwardedHost: req.headers['x-forwarded-host'] || '',
    },
    api: apiResult,
    apiError,
  };

  console.log(`[web:${APP_VERSION}] ${req.method} ${req.url} -> api=${API_URL}`);
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(payload, null, 2));
});

server.listen(PORT, () => {
  console.log(`nx-monorepo web (${APP_VERSION}) listening on :${PORT} (API_URL=${API_URL})`);
});
