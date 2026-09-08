/**
 * ==============================================================================
 * BDWebs Desk - Lightweight Real-Time WebSocket Hub
 * ==============================================================================
 * Designed to deploy in Coolify with zero maintenance (<15MB RAM).
 * 
 * - Clients (Mac, Windows, Android) connect via: wss://<your-domain>
 * - n8n broadcasts ticket events via: POST http://localhost:3000/broadcast
 * ==============================================================================
 */

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '3000', 10);
const BROADCAST_SECRET = process.env.BROADCAST_SECRET || 'bdwdws_secret_2026';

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
      connectedClients: wss.clients.size,
      timestamp: Date.now()
    }));
    return;
  }

  // Broadcast Ingest Endpoint (called by n8n when ticket events occur)
  if (req.method === 'POST' && req.url === '/broadcast') {
    const authHeader = req.headers['x-bdwebs-secret'] || req.headers['authorization'];
    if (BROADCAST_SECRET && authHeader !== BROADCAST_SECRET && authHeader !== `Bearer ${BROADCAST_SECRET}`) {
      res.writeHead(401, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Unauthorized: Invalid broadcast secret' }));
      return;
    }

    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      try {
        const payload = JSON.parse(body || '{}');
        const messageString = JSON.stringify(payload);

        let sentCount = 0;
        wss.clients.forEach(client => {
          if (client.readyState === WebSocket.OPEN) {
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

// 2. WebSocket Server
const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  const ip = req.socket.remoteAddress;
  console.log(`[Connect] New client connected from ${ip} (Total: ${wss.clients.size})`);

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  // Welcome message
  ws.send(JSON.stringify({
    type: 'connected',
    message: 'BDWebs Desk Real-Time Stream Connected',
    activeClients: wss.clients.size,
    timestamp: Date.now()
  }));

  ws.on('message', message => {
    try {
      const parsed = JSON.parse(message.toString());
      if (parsed.type === 'ping') {
        ws.send(JSON.stringify({ type: 'pong', timestamp: Date.now() }));
      }
    } catch { }
  });

  ws.on('close', () => {
    console.log(`[Disconnect] Client disconnected (Remaining: ${wss.clients.size})`);
  });

  ws.on('error', err => {
    console.warn('[WS Error]', err.message);
  });
});

// 3. Heartbeat Ping/Pong (every 30 seconds to prevent reverse proxy timeouts)
const interval = setInterval(() => {
  wss.clients.forEach(ws => {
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
  console.log(` Broadcast Endpoint: POST /broadcast`);
  console.log(` WebSocket Endpoint: ws://0.0.0.0:${PORT}`);
  console.log(`====================================================`);
});
