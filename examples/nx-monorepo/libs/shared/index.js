'use strict';

const http = require('http');
const net = require('net');
const { URL } = require('url');

function fetchJSON(targetURL, extraHeaders = {}, timeoutMs = 4000) {
  return new Promise((resolve, reject) => {
    const u = new URL(targetURL);
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port || 80,
        path: u.pathname + u.search,
        method: 'GET',
        headers: extraHeaders,
        timeout: timeoutMs,
      },
      (res) => {
        let body = '';
        res.on('data', (chunk) => (body += chunk));
        res.on('end', () => {
          try {
            resolve({ status: res.statusCode, data: JSON.parse(body) });
          } catch {
            resolve({ status: res.statusCode, data: body });
          }
        });
      }
    );
    req.on('timeout', () => {
      req.destroy(new Error(`timeout calling ${targetURL}`));
    });
    req.on('error', reject);
    req.end();
  });
}

function encodeRESP(args) {
  let out = `*${args.length}\r\n`;
  for (const a of args) {
    const s = String(a);
    out += `$${Buffer.byteLength(s)}\r\n${s}\r\n`;
  }
  return out;
}

// Executes AUTH (if password present), SELECT (if db > 0), SET, and GET over raw TCP RESP.
function redisRoundTrip(redisURL, key, value, timeoutMs = 4000) {
  return new Promise((resolve) => {
    if (!redisURL) {
      return resolve({ ok: false, error: 'REDIS_URL not set' });
    }
    let u;
    try {
      u = new URL(redisURL);
    } catch (err) {
      return resolve({ ok: false, error: `invalid REDIS_URL: ${err.message}` });
    }
    const host = u.hostname;
    const port = Number(u.port || 6379);
    const password = decodeURIComponent(u.password || '');
    const dbPath = (u.pathname || '').replace(/^\//, '');
    const dbIndex = dbPath ? Number(dbPath) : 0;

    const cmds = [];
    if (password) cmds.push(['AUTH', password]);
    if (dbIndex > 0) cmds.push(['SELECT', String(dbIndex)]);
    cmds.push(['SET', key, value]);
    cmds.push(['GET', key]);

    const socket = net.createConnection({ host, port });
    socket.setTimeout(timeoutMs);

    let buffer = '';
    let step = 0;
    let finished = false;
    const done = (res) => {
      if (finished) return;
      finished = true;
      socket.destroy();
      resolve(res);
    };

    const sendNext = () => {
      if (step >= cmds.length) return;
      socket.write(encodeRESP(cmds[step]));
    };

    socket.on('connect', () => sendNext());
    socket.on('data', (chunk) => {
      buffer += chunk.toString('utf8');
      while (buffer.includes('\r\n')) {
        if (buffer.startsWith('-')) {
          const line = buffer.slice(1, buffer.indexOf('\r\n'));
          return done({ ok: false, host, port, error: line });
        }
        if (buffer.startsWith('+')) {
          buffer = buffer.slice(buffer.indexOf('\r\n') + 2);
          step++;
          if (step < cmds.length) sendNext();
          continue;
        }
        if (buffer.startsWith('$')) {
          const idx = buffer.indexOf('\r\n');
          const len = Number(buffer.slice(1, idx));
          if (len < 0) {
            return done({ ok: false, host, port, error: 'nil bulk reply' });
          }
          const totalNeeded = idx + 2 + len + 2;
          if (buffer.length < totalNeeded) break;
          const gotVal = buffer.slice(idx + 2, idx + 2 + len);
          return done({ ok: gotVal === value, host, port, dbIndex, value: gotVal });
        }
        return done({ ok: false, host, port, error: `unexpected RESP: ${buffer}` });
      }
    });
    socket.on('timeout', () => done({ ok: false, host, port, error: 'redis timeout' }));
    socket.on('error', (err) => done({ ok: false, host, port, error: err.message }));
  });
}

// Performs a real PostgreSQL wire protocol SSLRequest handshake against DATABASE_URL.
function postgresHandshake(pgURL, timeoutMs = 4000) {
  return new Promise((resolve) => {
    if (!pgURL) {
      return resolve({ ok: false, error: 'DATABASE_URL not set' });
    }
    let u;
    try {
      u = new URL(pgURL);
    } catch (err) {
      return resolve({ ok: false, error: `invalid DATABASE_URL: ${err.message}` });
    }
    const host = u.hostname;
    const port = Number(u.port || 5432);
    const database = (u.pathname || '').replace(/^\//, '');

    const socket = net.createConnection({ host, port });
    socket.setTimeout(timeoutMs);

    let finished = false;
    const done = (res) => {
      if (finished) return;
      finished = true;
      socket.destroy();
      resolve(res);
    };

    socket.on('connect', () => {
      // PostgreSQL SSLRequest message: length=8, code=80877103 (0x04d2162f)
      const buf = Buffer.alloc(8);
      buf.writeInt32BE(8, 0);
      buf.writeInt32BE(80877103, 4);
      socket.write(buf);
    });
    socket.on('data', (chunk) => {
      const reply = chunk.toString('ascii', 0, 1);
      if (reply === 'N' || reply === 'S') {
        return done({ ok: true, host, port, database, sslReply: reply });
      }
      return done({ ok: false, host, port, database, error: `unexpected pg reply: ${reply}` });
    });
    socket.on('timeout', () => done({ ok: false, host, port, database, error: 'postgres timeout' }));
    socket.on('error', (err) => done({ ok: false, host, port, database, error: err.message }));
  });
}

function forwardPreviewHeaders(req) {
  const out = {};
  if (req.headers['baggage']) out['baggage'] = req.headers['baggage'];
  if (req.headers['x-preview-id']) out['x-preview-id'] = req.headers['x-preview-id'];
  return out;
}

module.exports = {
  fetchJSON,
  redisRoundTrip,
  postgresHandshake,
  forwardPreviewHeaders,
};
