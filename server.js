/**
 * CoTab v2 — WebSocket Relay Server
 *
 * Handles: room management, URL sync, annotations, cursors,
 *          sticky notes, chat, host transfer
 *
 * Deploy options:
 *   Railway  → https://railway.app   (free tier, always-on)
 *   Render   → https://render.com    (free tier)
 *   Glitch   → https://glitch.com    (free, easy)
 *   Fly.io   → https://fly.io        (free tier)
 *
 * Local dev: node server.js
 * Then set WS_URL = 'ws://localhost:8080' in background/sw.js
 */

const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 8080;

// rooms: Map<roomCode, Map<userId, ClientRecord>>
const rooms = new Map();

// ─── HTTP ─────────────────────────────────────────────────────────────────────
const server = http.createServer((req, res) => {
  const body = JSON.stringify({
    ok: true,
    rooms: rooms.size,
    connections: [...rooms.values()].reduce((n,r) => n + r.size, 0),
    ts: new Date().toISOString()
  });
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(body);
});

// ─── WS ───────────────────────────────────────────────────────────────────────
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://x');
  const roomCode = url.searchParams.get('room');
  const userId   = url.searchParams.get('user');
  const userName = url.searchParams.get('name') || 'Guest';

  if (!roomCode || !userId) return ws.close(1008, 'Missing params');

  if (!rooms.has(roomCode)) rooms.set(roomCode, new Map());
  const room = rooms.get(roomCode);

  const isHost = room.size === 0;
  const member = { ws, userId, userName, isHost, currentUrl: '', tabTitle: '' };
  room.set(userId, member);

  console.log(`[+] ${userName} → room ${roomCode} (${room.size} total)`);

  // Send existing members + notes snapshot to new joiner
  const members = [...room.values()]
    .filter(m => m.userId !== userId)
    .map(m => ({ userId: m.userId, userName: m.userName, isHost: m.isHost, currentUrl: m.currentUrl, tabTitle: m.tabTitle }));

  send(ws, { type: 'MEMBERS_LIST', members });

  // Notify others
  broadcast(room, { type: 'MEMBER_JOINED', userId, userName, isHost }, userId);

  // ─── Message routing ────────────────────────────────────────────────────────
  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    if (!msg.type) return;

    switch (msg.type) {
      case 'PING': send(ws, { type: 'PONG' }); break;

      case 'URL_SYNC':
        member.currentUrl = msg.url || '';
        member.tabTitle   = msg.title || '';
        broadcast(room, { type:'URL_SYNC', userId, userName, url:msg.url, title:msg.title, isHost:member.isHost }, null);
        break;

      case 'HOST_SYNC_TOGGLE':
        broadcast(room, { type:'HOST_SYNC_TOGGLE', userId, enabled:msg.enabled }, userId);
        break;

      case 'ANNOTATION':
        broadcast(room, { type:'ANNOTATION', ann:msg.ann }, userId);
        break;

      case 'ANN_CLEAR':
        broadcast(room, { type:'ANN_CLEAR', url:msg.url }, userId);
        break;

      case 'CURSOR':
        broadcast(room, { type:'CURSOR', cursor:msg.cursor }, userId);
        break;

      case 'NOTE_ADD':
        broadcast(room, { type:'NOTE_ADD', note:msg.note }, userId);
        break;

      case 'NOTE_EDIT':
        broadcast(room, { type:'NOTE_EDIT', note:msg.note }, userId);
        break;

      case 'NOTE_DELETE':
        broadcast(room, { type:'NOTE_DELETE', noteId:msg.noteId }, userId);
        break;

      case 'CHAT':
        broadcast(room, { type:'CHAT', msg:msg.msg }, null); // include sender's other tabs
        break;

      case 'LEAVE':
        handleLeave();
        break;
    }
  });

  ws.on('close', handleLeave);
  ws.on('error', handleLeave);

  function handleLeave() {
    if (!room.has(userId)) return;
    room.delete(userId);
    console.log(`[-] ${userName} left room ${roomCode} (${room.size} remaining)`);
    broadcast(room, { type:'MEMBER_LEFT', userId, userName }, null);

    // Hand off host
    if (isHost && room.size > 0) {
      const next = room.values().next().value;
      next.isHost = true;
      broadcast(room, { type:'HOST_CHANGED', userId: next.userId }, null);
    }

    if (room.size === 0) {
      rooms.delete(roomCode);
      console.log(`[x] Room ${roomCode} closed`);
    }
  }
});

// ─── HELPERS ──────────────────────────────────────────────────────────────────
function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}

function broadcast(room, data, excludeId) {
  for (const [uid, m] of room) {
    if (uid !== excludeId) send(m.ws, data);
  }
}

// ─── START ────────────────────────────────────────────────────────────────────
server.listen(PORT, () => {
  console.log(`\n✅ CoTab server running on :\x1b[36m${PORT}\x1b[0m`);
  console.log(`   Local:  ws://localhost:${PORT}`);
  console.log(`   Health: http://localhost:${PORT}\n`);
});
