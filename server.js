// ターン制アキネイター: HTTP(静的配信) + WebSocket(ゲーム進行)
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const INDEX = path.join(__dirname, 'public', 'index.html');
const ANSWERS = ['yes', 'partial_yes', 'neutral', 'partial_no', 'no'];
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // 紛らわしい文字を除外
const MAX_TEXT = 100;

/** @type {Map<string, any>} */
const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') return res.end('ok');
  fs.readFile(INDEX, (err, data) => {
    if (err) { res.writeHead(500); return res.end('index.html not found'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(data);
  });
});
const wss = new WebSocketServer({ server });

function makeCode() {
  for (;;) {
    let c = '';
    for (let i = 0; i < 4; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
}
const clean = (s) => String(s ?? '').trim().slice(0, MAX_TEXT);

function newPlayer(name, ws) {
  return { token: crypto.randomUUID(), name: clean(name) || 'プレイヤー', ws, secret: '' };
}

// 各プレイヤー向けの状態(相手のお題は終了までは送らない)
function view(room, i) {
  const ended = room.phase === 'end';
  return {
    code: room.code,
    you: i,
    phase: room.phase,
    turn: room.turn,
    names: room.players.map((p) => p.name),
    connected: room.players.map((p) => !!p.ws),
    secretSet: room.players.map((p) => !!p.secret),
    mySecret: room.players[i].secret,
    pending: room.pending && { type: room.pending.type, text: room.pending.text, by: room.pending.by },
    log: room.log.map((e) => ({ no: e.no, by: e.by, type: e.type, text: e.text, result: e.result })),
    winner: room.winner,
    secrets: ended ? room.players.map((p) => p.secret) : null,
  };
}

function broadcast(room) {
  room.updated = Date.now();
  room.players.forEach((p, i) => {
    if (p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify({ type: 'state', state: view(room, i) }));
  });
}
const sendTo = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));

function resetRound(room) {
  room.phase = 'setup';
  room.turn = crypto.randomInt(2); // 先攻はランダム
  room.pending = null;
  room.log = [];
  room.winner = null;
  room.players.forEach((p) => (p.secret = ''));
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));
  let room = null;
  let me = -1;

  const fail = (code, message) => sendTo(ws, { type: 'error', code, message });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.type === 'create') {
      room = { code: makeCode(), players: [], phase: 'lobby', turn: 0, pending: null, log: [], winner: null, updated: Date.now() };
      const p = newPlayer(m.name, ws);
      room.players.push(p);
      rooms.set(room.code, room);
      me = 0;
      sendTo(ws, { type: 'session', code: room.code, token: p.token });
      return broadcast(room);
    }

    if (m.type === 'join') {
      const r = rooms.get(clean(m.code).toUpperCase());
      if (!r) return fail('ROOM_NOT_FOUND', '部屋が見つかりません');
      const idx = m.token ? r.players.findIndex((p) => p.token === m.token) : -1;
      if (idx >= 0) { // 再接続
        if (r.players[idx].ws && r.players[idx].ws !== ws) r.players[idx].ws.close();
        r.players[idx].ws = ws; room = r; me = idx;
        sendTo(ws, { type: 'session', code: r.code, token: r.players[idx].token });
        return broadcast(r);
      }
      if (r.players.length >= 2) return fail('ROOM_FULL', 'この部屋は満員です');
      const p = newPlayer(m.name, ws);
      r.players.push(p);
      room = r; me = 1;
      resetRound(r);
      sendTo(ws, { type: 'session', code: r.code, token: p.token });
      return broadcast(r);
    }

    if (!room || me < 0) return;
    const opp = 1 - me;

    switch (m.type) {
      case 'setSecret': {
        const s = clean(m.text);
        if (room.phase !== 'setup' || !s) return;
        room.players[me].secret = s;
        if (room.players.every((p) => p.secret)) room.phase = 'play';
        break;
      }
      case 'ask':
      case 'guess': {
        const t = clean(m.text);
        if (room.phase !== 'play' || room.turn !== me || room.pending || !t) return;
        const entry = { no: room.log.length + 1, by: me, type: m.type === 'ask' ? 'question' : 'guess', text: t, result: null };
        room.log.push(entry);
        room.pending = entry;
        break;
      }
      case 'answer': { // 質問への5択回答
        const e = room.pending;
        if (!e || e.type !== 'question' || e.by !== opp || !ANSWERS.includes(m.value)) return;
        e.result = m.value;
        room.pending = null;
        room.turn = me; // 回答した側のターンへ
        break;
      }
      case 'judge': { // 解答の正誤判定
        const e = room.pending;
        if (!e || e.type !== 'guess' || e.by !== opp) return;
        e.result = m.correct ? 'correct' : 'wrong';
        room.pending = null;
        if (m.correct) { room.phase = 'end'; room.winner = e.by; }
        else room.turn = me;
        break;
      }
      case 'rematch':
        if (room.phase !== 'end') return;
        resetRound(room);
        break;
      default: return;
    }
    broadcast(room);
  });

  ws.on('close', () => {
    if (!room || me < 0) return;
    if (room.players[me].ws === ws) { room.players[me].ws = null; broadcast(room); }
  });
});

// 死活監視 + 放置部屋の削除(誰も接続しておらず30分更新なし)
setInterval(() => {
  wss.clients.forEach((ws) => { if (!ws.isAlive) return ws.terminate(); ws.isAlive = false; ws.ping(); });
  const now = Date.now();
  for (const [code, r] of rooms) {
    if (r.players.every((p) => !p.ws) && now - r.updated > 30 * 60 * 1000) rooms.delete(code);
  }
}, 30000);

server.listen(PORT, () => console.log(`http://localhost:${PORT}`));
