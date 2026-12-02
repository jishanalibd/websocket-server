/**
 * ==============================================================================
 * BDWebs Desk - Lightweight Real-Time WebSocket Hub
 * ==============================================================================
 * Designed to deploy in Coolify with zero maintenance (<15MB RAM).
 *
 * - Clients (Mac, Windows, Android) connect via: wss://<your-domain>
 *   and must send {"type":"auth","pass":"<pass>"} within 5 s (feature 019).
 *   Passes are issued by the WHMCS addon (api/getHubPass), signed with the same
 *   hub token as BROADCAST_SECRET.
 * - n8n broadcasts ticket events via: POST /broadcast with header
 *   X-BDWebs-Secret: <hub token>  (or Authorization: Bearer <hub token>)
 * ==============================================================================
 */

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '3000', 10);
const BROADCAST_SECRET = (process.env.BROADCAST_SECRET || '').trim();
const AUTH_TIMEOUT_MS = parseInt(process.env.AUTH_TIMEOUT_MS || '5000', 10);
const CLOCK_SKEW_S = 60;

if (!BROADCAST_SECRET) {
  console.error('BROADCAST_SECRET is not set');
  process.exit(1);
}

const CLOSE_BAD_PASS = 4401;
const CLOSE_AUTH_TIMEOUT = 4408;

/** Constant-time string compare. */
function safeEqual(a, b) {
  const x = Buffer.from(String(a));
  const y = Buffer.from(String(b));
  if (x.length !== y.length) return false;
  return crypto.timingSafeEqual(x, y);
}

function b64url(buf) {
  return buf.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

/**
 * Verifies "<payload>.<sig>" (contract C1/C2). Returns the payload or null.
 * Never logs the pass.
 */
function verifyPass(pass, nowS = Math.floor(Date.now() / 1000)) {
  if (typeof pass !== 'string' || pass.length > 1024) return null;
  const dot = pass.indexOf('.');
  if (dot <= 0 || dot !== pass.lastIndexOf('.')) return null;
  const body = pass.slice(0, dot);
  const sig = pass.slice(dot + 1);
  const expected = b64url(crypto.createHmac('sha256', BROADCAST_SECRET).update(body).digest());
  if (!safeEqual(sig, expected)) return null;
  let payload;
  try {
    payload = JSON.parse(Buffer.from(body.replace(/-/g, '+').replace(/_/g, '/'), 'base64').toString('utf8'));
  } catch {
    return null;
  }
  if (!payload || payload.v !== 1) return null;
  const iat = Number(payload.iat);
  const exp = Number(payload.exp);
  if (!Number.isFinite(iat) || !Number.isFinite(exp)) return null;
  if (iat - CLOCK_SKEW_S > nowS || nowS >= exp) return null;
  return payload;
}

function authedClients() {
  let n = 0;
  wss.clients.forEach(c => { if (c.authed && c.readyState === WebSocket.OPEN) n++; });
  return n;
}

function isBroadcastAuthorized(req) {
  const header = req.headers['x-bdwebs-secret'] || req.headers['authorization'] || '';
  const value = String(header).startsWith('Bearer ') ? String(header).slice(7) : String(header);
  return safeEqual(value, BROADCAST_SECRET);
}

// 1. HTTP Server for Health Checks & n8n Ingest
const server = http.createServer((req, res) => {
  // CORS Headers
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, X-BDWebs-Secret, Authorization');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  // Health Check Endpoint
  if (req.method === 'GET' && (req.url === '/' || req.url === '/health')) {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      service: 'BDWebs Desk WebSocket Hub',
      connectedClients: authedClients(),
      timestamp: Date.now()
    }));
    return;
  }

  // Broadcast Ingest Endpoint (called by n8n when ticket events occur)
  if (req.method === 'POST' && req.url === '/broadcast') {
    if (!isBroadcastAuthorized(req)) {
      res.writeHead(401, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Unauthorized: Invalid broadcast secret' }));
      return;
    }

    let body = '';
    req.on('data', chunk => {
      body += chunk;
      if (body.length > 1024 * 1024) req.destroy();
    });
    req.on('end', () => {
      try {
        const payload = JSON.parse(body || '{}');
        const messageString = JSON.stringify(payload);

        let sentCount = 0;
        wss.clients.forEach(client => {
          if (client.authed && client.readyState === WebSocket.OPEN) {
            client.send(messageString);
            sentCount++;
          }
        });

        console.log(`[Broadcast] Event: ${payload.event || 'unknown'} -> Sent to ${sentCount} clients`);

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
          success: true,
          event: payload.event,
          dispatchedToClients: sentCount,
          timestamp: Date.now()
        }));
      } catch (err) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Invalid JSON payload' }));
      }
    });
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'Not Found' }));
});

// 2. WebSocket Server — every socket starts "pending" and must authenticate.
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

wss.on('connection', (ws) => {
  ws.authed = false;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  const authTimer = setTimeout(() => {
    if (!ws.authed) ws.close(CLOSE_AUTH_TIMEOUT, 'auth timeout');
  }, AUTH_TIMEOUT_MS);

  ws.on('message', message => {
    let parsed;
    try {
      parsed = JSON.parse(message.toString());
    } catch {
      return;
    }
    if (!parsed || typeof parsed !== 'object') return;

    if (!ws.authed) {
      // Anything other than auth is ignored before auth_ok (contract C2).
      if (parsed.type !== 'auth') return;
      const payload = verifyPass(parsed.pass);
      if (!payload) {
        clearTimeout(authTimer);
        ws.close(CLOSE_BAD_PASS, 'bad pass');
        return;
      }
      clearTimeout(authTimer);
      ws.authed = true;
      ws.passExp = Number(payload.exp);
      ws.send(JSON.stringify({ type: 'auth_ok', exp: ws.passExp }));
      console.log(`[Connect] Client authenticated (Total: ${authedClients()})`);
      return;
    }

    if (parsed.type === 'auth') {
      // Renewal on an open socket: a fresh pass extends it, a bad one closes it.
      const payload = verifyPass(parsed.pass);
      if (!payload) { ws.close(CLOSE_BAD_PASS, 'bad pass'); return; }
      ws.passExp = Number(payload.exp);
      ws.send(JSON.stringify({ type: 'auth_ok', exp: ws.passExp }));
      return;
    }

    if (parsed.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong', timestamp: Date.now() }));
    }
  });

  ws.on('close', () => {
    clearTimeout(authTimer);
    if (ws.authed) console.log(`[Disconnect] Client disconnected (Remaining: ${authedClients()})`);
  });

  ws.on('error', err => {
    console.warn('[WS Error]', err && err.message ? err.message : 'socket error');
  });
});

// 3. Heartbeat Ping/Pong (every 30 seconds to prevent reverse proxy timeouts).
//    Sockets whose pass has expired are closed with 4401 so the app fetches a new one.
const interval = setInterval(() => {
  const nowS = Math.floor(Date.now() / 1000);
  wss.clients.forEach(ws => {
    if (ws.authed && ws.passExp && nowS >= ws.passExp) {
      ws.close(CLOSE_BAD_PASS, 'pass expired');
      return;
    }
    if (ws.isAlive === false) {
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => {
  clearInterval(interval);
});

// 4. Start Server
server.listen(PORT, '0.0.0.0', () => {
  console.log(`====================================================`);
  console.log(` BDWebs Desk Real-Time WebSocket Hub Running`);
  console.log(` Listening on port: ${PORT}`);
  console.log(` Broadcast Endpoint: POST /broadcast (secret required)`);
  console.log(` WebSocket Endpoint: ws://0.0.0.0:${PORT} (pass required)`);
  console.log(`====================================================`);
});
