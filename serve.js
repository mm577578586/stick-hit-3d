/* 木棒敲敲乐 3D 版服务器：静态文件 + 双人联机（SSE + POST，零依赖） */
const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');

const ROOT = __dirname;
const PORT = Number(process.env.PORT) || 8000;
const MATCH_MS = 30000;      // 对战时长 30 秒
const COUNTDOWN_MS = 3000;   // 倒计时 3 秒
const MAX_ROOMS = 50;
const MAX_HIT = 1000;
const MIN_HIT_INTERVAL = 30; // 防作弊：上报间隔最小 30ms

const MIME = {
  '.html': 'text/html; charset=utf-8', '.htm': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8', '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8',
  '.glb': 'model/gltf-binary', '.gltf': 'model/gltf+json',
  '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg',
  '.gif': 'image/gif', '.svg': 'image/svg+xml', '.ico': 'image/x-icon'
};

/* ---------------- 房间管理 ---------------- */
const rooms = new Map();
const SSE_CLIENTS = new Map(); // key: roomId -> Set<res>

function randomId(len) {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let s = '';
  for (let i = 0; i < len; i++) s += chars[Math.floor(Math.random() * chars.length)];
  return s;
}
function newPlayerId() { return randomId(8); }

function getRoom(roomId) { return rooms.get(roomId); }

function roomState(room) {
  return {
    id: room.id,
    phase: room.phase,
    maxHp: room.maxHp,
    durationMs: MATCH_MS,
    countdownEndsAt: room.countdownEndsAt,
    startedAt: room.startedAt,
    endsAt: room.endsAt,
    players: room.players.map(p => ({
      id: p.id, name: p.name, score: p.score, hp: p.hp,
      combo: p.combo, ready: p.ready, connected: p.connected
    })),
    winner: room.winner || null
  };
}

function broadcast(room) {
  const set = SSE_CLIENTS.get(room.id);
  if (!set) return;
  const data = 'data: ' + JSON.stringify(roomState(room)) + '\n\n';
  for (const res of set) {
    try { res.write(data); } catch (e) { set.delete(res); }
  }
}

let hitFlushTimer = null;
const dirtyRooms = new Set();
function scheduleBroadcast(room) {
  dirtyRooms.add(room.id);
  if (hitFlushTimer) return;
  hitFlushTimer = setTimeout(() => {
    hitFlushTimer = null;
    for (const id of dirtyRooms) {
      const r = rooms.get(id);
      if (r) broadcast(r);
    }
    dirtyRooms.clear();
  }, 100);
}

function findPlayer(room, playerId) { return room.players.find(p => p.id === playerId); }

function finishMatch(room, reason) {
  if (room.phase === 'finished') return;
  room.phase = 'finished';
  const [a, b] = room.players;
  if (!b || !b.connected) room.winner = a ? a.id : null;
  else if (!a || !a.connected) room.winner = b.id;
  else if (a.score > b.score) room.winner = a.id;
  else if (b.score > a.score) room.winner = b.id;
  else room.winner = 'draw';
  room.finishReason = reason || 'timeup';
  broadcast(room);
}

function tick() {
  const now = Date.now();
  for (const room of rooms.values()) {
    if (room.phase === 'countdown' && now >= room.countdownEndsAt) {
      room.phase = 'playing';
      room.startedAt = now;
      room.endsAt = now + MATCH_MS;
      room.players.forEach(p => { p.score = 0; p.hp = room.maxHp; p.combo = 0; p.lastHit = 0; });
      broadcast(room);
    } else if (room.phase === 'playing' && now >= room.endsAt) {
      finishMatch(room, 'timeup');
    }
  }
}
setInterval(tick, 200);

/* ---------------- HTTP 工具 ---------------- */
function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-cache' });
  res.end(body);
}
function readBody(req, cb) {
  let data = '';
  req.on('data', chunk => {
    data += chunk;
    if (data.length > 8192) { req.destroy(); }
  });
  req.on('end', () => {
    try { cb(null, data ? JSON.parse(data) : {}); }
    catch (e) { cb(e); }
  });
}

function handleApi(req, res, urlPath) {
  // SSE
  if (urlPath === '/events') {
    const q = new URL(req.url, 'http://127.0.0.1').searchParams;
    const roomId = q.get('roomId');
    const playerId = q.get('playerId');
    const room = getRoom(roomId);
    if (!room || !findPlayer(room, playerId)) return json(res, 404, { ok: false, reason: '房间或玩家不存在' });
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'Access-Control-Allow-Origin': '*'
    });
    res.write('data: ' + JSON.stringify(roomState(room)) + '\n\n');
    if (!SSE_CLIENTS.has(roomId)) SSE_CLIENTS.set(roomId, new Set());
    const set = SSE_CLIENTS.get(roomId);
    const player = findPlayer(room, playerId);
    player.connected = true;
    player.lastSeen = Date.now();
    set.add(res);
    broadcast(room);
    const hb = setInterval(() => { try { res.write(':ping\n\n'); } catch (e) {} }, 15000);
    req.on('close', () => {
      clearInterval(hb);
      set.delete(res);
      player.connected = false;
      broadcast(room);
    });
    return;
  }

  if (req.method !== 'POST') return json(res, 405, { ok: false, reason: 'method' });

  readBody(req, (err, body) => {
    if (err) return json(res, 400, { ok: false, reason: 'bad json' });

    if (urlPath === '/api/room/create') {
      if (rooms.size >= MAX_ROOMS) return json(res, 503, { ok: false, reason: '服务器房间已满' });
      let id;
      do { id = randomId(4); } while (rooms.has(id));
      const playerId = newPlayerId();
      const name = String(body.name || '玩家').slice(0, 12);
      rooms.set(id, {
        id, phase: 'waiting', players: [{ id: playerId, name, score: 0, hp: 1000, combo: 0, ready: false, connected: false, lastSeen: Date.now(), lastHit: 0 }],
        maxHp: 1000, countdownEndsAt: 0, startedAt: 0, endsAt: 0, winner: null
      });
      return json(res, 200, { ok: true, roomId: id, playerId });
    }

    if (urlPath === '/api/room/join') {
      const room = getRoom(String(body.roomId || '').toUpperCase());
      if (!room) return json(res, 404, { ok: false, reason: '房间不存在' });
      if (room.players.length >= 2) return json(res, 409, { ok: false, reason: '房间已满' });
      if (room.phase !== 'waiting') return json(res, 409, { ok: false, reason: '比赛已开始' });
      const playerId = newPlayerId();
      const name = String(body.name || '玩家').slice(0, 12);
      room.players.push({ id: playerId, name, score: 0, hp: room.maxHp, combo: 0, ready: false, connected: false, lastSeen: Date.now(), lastHit: 0 });
      broadcast(room);
      return json(res, 200, { ok: true, roomId: room.id, playerId });
    }

    if (urlPath === '/api/ready') {
      const room = getRoom(body.roomId);
      const p = room && findPlayer(room, body.playerId);
      if (!p) return json(res, 404, { ok: false, reason: '玩家不存在' });
      if (room.phase !== 'waiting') return json(res, 409, { ok: false, reason: '当前阶段不可准备' });
      p.ready = true;
      p.lastSeen = Date.now();
      if (room.players.length === 2 && room.players.every(x => x.ready)) {
        room.phase = 'countdown';
        room.countdownEndsAt = Date.now() + COUNTDOWN_MS;
      }
      broadcast(room);
      return json(res, 200, { ok: true });
    }

    if (urlPath === '/api/hit') {
      const room = getRoom(body.roomId);
      const p = room && findPlayer(room, body.playerId);
      if (!p) return json(res, 404, { ok: false, reason: '玩家不存在' });
      if (room.phase !== 'playing') return json(res, 409, { ok: false, reason: '比赛未开始' });
      const now = Date.now();
      if (now - (p.lastHit || 0) < MIN_HIT_INTERVAL) return json(res, 200, { ok: true, throttled: true });
      let dmg = Number(body.dmg) || 0;
      if (dmg < 0 || dmg > MAX_HIT) dmg = 0;
      p.lastHit = now;
      p.lastSeen = now;
      p.score += dmg;
      p.hp = Math.max(0, p.hp - dmg);
      p.combo = (now - (p.lastComboAt || 0) < 1500) ? p.combo + 1 : 1;
      p.lastComboAt = now;
      scheduleBroadcast(room);
      return json(res, 200, { ok: true, score: p.score, hp: p.hp });
    }

    if (urlPath === '/api/leave') {
      const room = getRoom(body.roomId);
      const p = room && findPlayer(room, body.playerId);
      if (!p) return json(res, 200, { ok: true });
      room.players = room.players.filter(x => x.id !== p.id);
      if (room.phase === 'playing' || room.phase === 'countdown') finishMatch(room, 'opponent_left');
      if (room.players.length === 0) {
        rooms.delete(room.id);
        SSE_CLIENTS.delete(room.id);
      } else {
        room.phase = 'waiting';
        room.players.forEach(x => { x.ready = false; x.score = 0; x.hp = room.maxHp; });
        broadcast(room);
      }
      return json(res, 200, { ok: true });
    }
  });
}

/* ---------------- 服务器 ---------------- */
const server = http.createServer((req, res) => {
  let urlPath;
  try { urlPath = decodeURIComponent(new URL(req.url, 'http://127.0.0.1').pathname); }
  catch (e) { json(res, 400, { ok: false }); return; }
  if (urlPath === '/events' || urlPath.startsWith('/api/')) return handleApi(req, res, urlPath);
  if (req.method !== 'GET' && req.method !== 'HEAD') { json(res, 405, { ok: false }); return; }
  if (urlPath === '/' || urlPath === '') urlPath = '/game.html';
  const filePath = path.resolve(ROOT, '.' + urlPath);
  if (!filePath.startsWith(ROOT + path.sep) && filePath !== ROOT) { res.writeHead(403); res.end('Forbidden'); return; }
  fs.stat(filePath, (err, stat) => {
    if (err || !stat.isFile()) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('404 Not Found: ' + urlPath); return; }
    const ext = path.extname(filePath).toLowerCase();
    res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    fs.createReadStream(filePath).pipe(res);
  });
});

function lanAddresses() {
  const out = [];
  const ifs = os.networkInterfaces();
  for (const name of Object.keys(ifs)) {
    for (const addr of ifs[name] || []) {
      if (addr.family === 'IPv4' && !addr.internal) out.push(addr.address);
    }
  }
  return out;
}

server.listen(PORT, '0.0.0.0', () => {
  console.log('========================================');
  console.log(' 木棒敲敲乐 3D 版 + 双人联机 服务器已启动');
  console.log(' 本机地址: http://127.0.0.1:' + PORT + '/game.html');
  const ips = lanAddresses();
  if (ips.length) ips.forEach(ip => console.log(' 局域网地址(给另一台电脑): http://' + ip + ':' + PORT + '/game.html'));
  else console.log(' 未检测到局域网地址（联机需两台电脑在同一网络）');
  console.log(' 关闭此窗口即可停止服务器');
  console.log('========================================');
});

server.on('error', (err) => {
  if (err.code === 'EADDRINUSE') console.error('[错误] 端口 ' + PORT + ' 已被占用，请关闭占用程序或设置 PORT 环境变量。');
  else console.error('[错误] 服务器启动失败:', err.message);
  process.exit(1);
});
