const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const HERO_ORDER = ['lulu', 'lumi', 'naiwa', 'loopy'];
const htmlPath = path.join(__dirname, 'public', 'index.html');

// HTTP server serving /health (for free keep-alive pings) and GET / (the single-file game)
const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
  } else if (req.url === '/' || req.url.startsWith('/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    fs.createReadStream(htmlPath).pipe(res);
  } else {
    res.writeHead(404);
    res.end('Not found');
  }
});

// WebSocket multiplayer room with STRICT 1-IP = 1-Hero lock
const wss = new WebSocketServer({ server, path: '/ws' });
const ipSessions = new Map(); // ip -> { id, label, hero, ws }

function getClientIP(req) {
  const fwd = req.headers['x-forwarded-for'];
  if (fwd) return String(fwd).split(',')[0].trim();
  return (req.socket && req.socket.remoteAddress) || 'unknown';
}

function getHeroOwnerIP(heroId) {
  for (const [ip, sess] of ipSessions.entries()) {
    if (sess.hero === heroId) return ip;
  }
  return null;
}

function broadcastRoom() {
  const players = Array.from(ipSessions.values()).map((s, idx) => ({
    id: s.id,
    label: `玩家${idx + 1} (${s.shortIp})`,
    hero: s.hero
  }));
  for (const sess of ipSessions.values()) {
    if (sess.ws.readyState === 1) {
      sess.ws.send(JSON.stringify({ type: 'room_state', players, yourHero: sess.hero }));
    }
  }
}

wss.on('connection', (ws, req) => {
  const ip = getClientIP(req);
  const shortIp = ip.includes(':')
    ? ip.split(':').slice(-2).join(':')
    : ip.replace(/^::ffff:/, '').split('.').slice(-2).join('.');
  let sess = ipSessions.get(ip);

  if (sess && sess.ws && sess.ws !== ws && sess.ws.readyState === 1) {
    try { sess.ws.close(1000, 'Reconnected from same IP'); } catch (_) {}
  }

  const assignedHero = sess ? sess.hero : HERO_ORDER.find(h => !getHeroOwnerIP(h)) || null;
  sess = { id: sess ? sess.id : ('IP_' + shortIp), shortIp, hero: assignedHero, ws };
  ipSessions.set(ip, sess);
  broadcastRoom();

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }

    if (msg.type === 'hello' && msg.id) {
      sess.id = msg.id;
      broadcastRoom();
    } else if (msg.type === 'claim' && HERO_ORDER.includes(msg.hero)) {
      const ownerIp = getHeroOwnerIP(msg.hero);
      if (!ownerIp || ownerIp === ip) {
        sess.hero = msg.hero;
        broadcastRoom();
      }
    } else if (msg.type === 'start_match' || msg.type === 'input') {
      const payload = JSON.stringify(msg);
      for (const other of ipSessions.values()) {
        if (other.ws !== ws && other.ws.readyState === 1) {
          other.ws.send(payload);
        }
      }
    }
  });

  ws.on('close', () => {
    const cur = ipSessions.get(ip);
    if (cur && cur.ws === ws) {
      ipSessions.delete(ip);
      broadcastRoom();
    }
  });
});

server.listen(PORT, () => {
  console.log(`萌物温泉大乱斗联机服已启动: http://localhost:${PORT}`);
});
