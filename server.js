/* CHESS ARENA — authoritative multiplayer server (room-based, no accounts yet).
   The server is the only source of truth: it validates every move, the side to move,
   the clocks and the game result. Clients only send intents (move, ready, resign, draw). */
const http = require('http');
const crypto = require('crypto');
const { Server } = require('socket.io');
const { Chess } = require('chess.js');

const PORT = process.env.PORT || 3000;
const ORIGINS = (process.env.ALLOWED_ORIGINS || '*').split(',').map(s => s.trim());
const WAIT_TTL_MS = 10 * 60 * 1000;      // empty / waiting rooms expire after 10 minutes
const RECONNECT_MS = 60 * 1000;          // a disconnected player may come back within 60 s
const MIN_GAP_MS = 120;                  // per-socket rate limit between actions
const ALLOWED_MINUTES = [1, 3, 5, 10];

const rooms = new Map();                 // code -> room
const lastAction = new Map();            // socketId -> timestamp (rate limiting)

const http_ = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200, { 'content-type': 'application/json' }); res.end('{"ok":true}'); return; }
  res.writeHead(404); res.end();
});
const io = new Server(http_, { cors: { origin: ORIGINS } });

function newCode() {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';   // no 0/O/1/I to avoid confusion
  let code;
  do {
    const bytes = crypto.randomBytes(6);
    code = Array.from(bytes, b => alphabet[b % alphabet.length]).join('');
  } while (rooms.has(code));
  return code;
}
function otherColor(c) { return c === 'w' ? 'b' : 'w'; }
function seatOf(room, socketId) {
  for (const c of ['w', 'b']) if (room.seats[c] && room.seats[c].socketId === socketId) return c;
  return null;
}
function publicState(room) {
  return {
    code: room.code, status: room.status, fen: room.chess.fen(),
    turn: room.chess.turn(), clocks: room.clocks, minutes: room.minutes, increment: room.increment,
    seats: { w: room.seats.w && { name: room.seats.w.name, ready: room.seats.w.ready, connected: room.seats.w.connected },
             b: room.seats.b && { name: room.seats.b.name, ready: room.seats.b.ready, connected: room.seats.b.connected } },
    drawOfferFrom: room.drawOfferFrom, history: room.chess.history()
  };
}
function broadcast(room, event, payload) { io.to(room.code).emit(event, payload); }
function finish(room, result, reason) {
  room.status = 'finished'; room.result = result; room.reason = reason;
  room.drawOfferFrom = null;
  broadcast(room, 'gameOver', { result, reason, fen: room.chess.fen(), history: room.chess.history() });
}
function ratelimited(socket) {
  const now = Date.now(), prev = lastAction.get(socket.id) || 0;
  if (now - prev < MIN_GAP_MS) return true;
  lastAction.set(socket.id, now); return false;
}
function clampMinutes(m) { return ALLOWED_MINUTES.includes(Number(m)) ? Number(m) : 5; }

io.on('connection', socket => {
  socket.on('createRoom', (opts = {}, ack) => {
    if (ratelimited(socket)) return;
    const minutes = clampMinutes(opts.minutes);
    const pref = ['w', 'b', 'random'].includes(opts.color) ? opts.color : 'random';
    const code = newCode();
    const color = pref === 'random' ? (crypto.randomInt(2) ? 'w' : 'b') : pref;
    const token = crypto.randomUUID();
    const room = {
      code, chess: new Chess(), status: 'waiting', minutes, increment: 0,
      clocks: { w: minutes * 60000, b: minutes * 60000 }, lastTick: 0,
      seats: { w: null, b: null }, drawOfferFrom: null, result: null, reason: null,
      updated: Date.now()
    };
    room.seats[color] = { socketId: socket.id, token, name: String(opts.name || 'لاعب').slice(0, 20), ready: false, connected: true };
    rooms.set(code, room);
    socket.join(code);
    socket.data.code = code; socket.data.token = token;
    const reply = { code, color, token };
    if (typeof ack === 'function') ack({ ok: true, ...reply }); else socket.emit('roomCreated', reply);
  });

  socket.on('joinRoom', (req = {}, ack) => {
    if (ratelimited(socket)) return;
    const reply = (x) => (typeof ack === 'function' ? ack(x) : socket.emit('joinResult', x));
    const room = rooms.get(String(req.code || '').toUpperCase());
    if (!room) return reply({ ok: false, error: 'الغرفة غير موجودة' });
    // Reconnection: same token gets the same seat back.
    for (const c of ['w', 'b']) {
      const s = room.seats[c];
      if (s && req.token && s.token === req.token) {
        s.socketId = socket.id; s.connected = true; s.disconnectedAt = null;
        socket.join(room.code); socket.data.code = room.code; socket.data.token = s.token;
        broadcast(room, 'seatsChanged', publicState(room));
        return reply({ ok: true, color: c, token: s.token, state: publicState(room) });
      }
    }
    const free = room.seats.w ? (room.seats.b ? null : 'b') : 'w';
    if (!free || room.status !== 'waiting') return reply({ ok: false, error: 'الغرفة ممتلئة أو المباراة بدأت' });
    const token = crypto.randomUUID();
    room.seats[free] = { socketId: socket.id, token, name: String(req.name || 'لاعب').slice(0, 20), ready: false, connected: true };
    room.updated = Date.now();
    socket.join(room.code); socket.data.code = room.code; socket.data.token = token;
    reply({ ok: true, color: free, token, state: publicState(room) });
    broadcast(room, 'seatsChanged', publicState(room));
  });

  socket.on('setReady', (ready, ack) => {
    if (ratelimited(socket)) return;
    const room = rooms.get(socket.data.code); if (!room || room.status !== 'waiting') return;
    const c = seatOf(room, socket.id); if (!c) return;
    room.seats[c].ready = !!ready; room.updated = Date.now();
    if (room.seats.w && room.seats.b && room.seats.w.ready && room.seats.b.ready) {
      room.status = 'playing'; room.chess = new Chess();
      room.clocks = { w: room.minutes * 60000, b: room.minutes * 60000 };
      room.lastTick = Date.now(); room.drawOfferFrom = null; room.result = null;
      broadcast(room, 'gameStarted', publicState(room));
    } else broadcast(room, 'seatsChanged', publicState(room));
    if (typeof ack === 'function') ack({ ok: true });
  });

  socket.on('move', (req = {}) => {
    if (ratelimited(socket)) return;
    const room = rooms.get(socket.data.code);
    if (!room || room.status !== 'playing') return socket.emit('moveError', { error: 'لا توجد مباراة جارية' });
    const me = seatOf(room, socket.id);
    if (!me) return socket.emit('moveError', { error: 'أنت لست لاعبًا في هذه الغرفة' });
    if (room.chess.turn() !== me) return socket.emit('moveError', { error: 'ليس دورك' });
    // Idempotency: a repeated or out-of-order move number is ignored, never applied twice.
    if (Number(req.moveNo) !== room.chess.history().length + 1) return socket.emit('moveError', { error: 'نقلة مكررة أو غير متزامنة' });
    const now = Date.now(), elapsed = now - room.lastTick;
    room.clocks[me] -= elapsed;
    if (room.clocks[me] <= 0) { room.clocks[me] = 0; return finish(room, otherColor(me) === 'w' ? '1-0' : '0-1', 'انتهى الوقت'); }
    let mv = null;
    try { mv = room.chess.move({ from: String(req.from || ''), to: String(req.to || ''), promotion: req.promotion || undefined }); }
    catch (e) { mv = null; }
    if (!mv) { room.clocks[me] += elapsed; return socket.emit('moveError', { error: 'نقلة غير قانونية' }); }
    room.clocks[me] += room.increment * 1000;
    room.lastTick = now; room.drawOfferFrom = null; room.updated = now;
    broadcast(room, 'positionUpdated', { fen: room.chess.fen(), move: { from: mv.from, to: mv.to, promotion: mv.promotion, san: mv.san }, turn: room.chess.turn(), clocks: room.clocks, moveNo: room.chess.history().length });
    if (room.chess.isCheckmate()) finish(room, me === 'w' ? '1-0' : '0-1', 'كش مات');
    else if (room.chess.isStalemate()) finish(room, '1/2-1/2', 'تعادل بالخنق');
    else if (room.chess.isInsufficientMaterial()) finish(room, '1/2-1/2', 'تعادل بمواد غير كافية');
    else if (room.chess.isThreefoldRepetition()) finish(room, '1/2-1/2', 'تعادل بالتكرار');
    else if (room.chess.isDraw()) finish(room, '1/2-1/2', 'تعادل بقاعدة الخمسين نقلة');
  });

  socket.on('resign', () => {
    if (ratelimited(socket)) return;
    const room = rooms.get(socket.data.code); if (!room || room.status !== 'playing') return;
    const me = seatOf(room, socket.id); if (!me) return;
    finish(room, me === 'w' ? '0-1' : '1-0', 'استسلام');
  });

  socket.on('offerDraw', () => {
    if (ratelimited(socket)) return;
    const room = rooms.get(socket.data.code); if (!room || room.status !== 'playing') return;
    const me = seatOf(room, socket.id); if (!me) return;
    room.drawOfferFrom = me; broadcast(room, 'drawOffered', { from: me });
  });
  socket.on('respondDraw', (accept) => {
    if (ratelimited(socket)) return;
    const room = rooms.get(socket.data.code); if (!room || room.status !== 'playing' || !room.drawOfferFrom) return;
    const me = seatOf(room, socket.id); if (!me || me === room.drawOfferFrom) return;   // you cannot answer your own offer
    if (accept) finish(room, '1/2-1/2', 'تعادل باتفاق');
    else { room.drawOfferFrom = null; broadcast(room, 'drawDeclined', {}); }
  });

  socket.on('disconnect', () => {
    lastAction.delete(socket.id);
    const room = rooms.get(socket.data.code); if (!room) return;
    const c = seatOf(room, socket.id); if (!c) return;
    room.seats[c].connected = false; room.seats[c].disconnectedAt = Date.now();
    broadcast(room, 'seatsChanged', publicState(room));
  });
});

// Server-side clock: a flagged clock ends the game even if nobody sends a move.
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (room.status === 'playing') {
      const t = room.chess.turn();
      if (room.clocks[t] - (now - room.lastTick) <= 0) { room.clocks[t] = 0; finish(room, t === 'w' ? '0-1' : '1-0', 'انتهى الوقت'); }
      // An opponent who stays away too long loses the game (no reconnection).
      for (const c of ['w', 'b']) {
        const s = room.seats[c];
        if (s && !s.connected && s.disconnectedAt && now - s.disconnectedAt > RECONNECT_MS && room.status === 'playing') finish(room, c === 'w' ? '0-1' : '1-0', 'انقطاع الاتصال');
      }
    }
    if (room.status === 'waiting' && now - room.updated > WAIT_TTL_MS) rooms.delete(code);
    if (room.status === 'finished' && now - room.updated > WAIT_TTL_MS) rooms.delete(code);
  }
}, 1000);

http_.listen(PORT, () => console.log(`CHESS ARENA server listening on port ${PORT}`));
