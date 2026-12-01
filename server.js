// Server del mondo 3D: serve i file statici e sincronizza i visitatori via WebSocket.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.glb': 'model/gltf-binary', '.webm': 'video/webm' };

const server = http.createServer((req, res) => {
  let url;
  try { url = decodeURIComponent(req.url.split('?')[0]); } catch { res.writeHead(400); return res.end(); }
  if (url === '/health') { res.writeHead(200); return res.end('ok'); }
  const file = path.normalize(path.join(PUBLIC, url === '/' ? 'index.html' : url));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404); return res.end('Non trovato'); }
    const type = TYPES[path.extname(file)] || 'application/octet-stream';
    const range = /bytes=(\d*)-(\d*)/.exec(req.headers.range || '');
    if (range) { // richieste parziali, necessarie per il video
      const start = range[1] ? +range[1] : 0, end = range[2] ? Math.min(+range[2], st.size - 1) : st.size - 1;
      if (start > end) { res.writeHead(416, { 'Content-Range': `bytes */${st.size}` }); return res.end(); }
      res.writeHead(206, { 'Content-Type': type, 'Content-Length': end - start + 1, 'Content-Range': `bytes ${start}-${end}/${st.size}`, 'Accept-Ranges': 'bytes' });
      return fs.createReadStream(file, { start, end }).pipe(res);
    }
    res.writeHead(200, { 'Content-Type': type, 'Content-Length': st.size, 'Accept-Ranges': 'bytes', 'Cache-Control': type.startsWith('text/html') ? 'no-cache' : 'public, max-age=3600' });
    fs.createReadStream(file).pipe(res);
  });
});

const wss = new WebSocketServer({ server });
const players = new Map(); // id -> { ws, state }
let nextId = 1;

function broadcast(msg, exceptId) {
  const data = JSON.stringify(msg);
  for (const [id, p] of players) if (id !== exceptId && p.ws.readyState === 1) p.ws.send(data);
}

wss.on('connection', (ws) => {
  const id = String(nextId++);
  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    if (msg.t === 'join') {
      const state = {
        id,
        name: String(msg.name || 'Ospite').slice(0, 20),
        color: /^#[0-9a-f]{6}$/i.test(msg.color) ? msg.color : '#4f8cff',
        x: 0, z: 4, ry: Math.PI, room: 'Atrio',
      };
      players.set(id, { ws, state });
      ws.send(JSON.stringify({ t: 'welcome', id, players: [...players.values()].map(p => p.state).filter(s => s.id !== id) }));
      broadcast({ t: 'join', p: state }, id);
    } else if (msg.t === 'move' && players.has(id)) {
      const s = players.get(id).state;
      s.x = +msg.x || 0; s.z = +msg.z || 0; s.ry = +msg.ry || 0; s.room = String(msg.room || '').slice(0, 30); s.moving = !!msg.moving;
    }
  });
  ws.on('close', () => {
    if (players.delete(id)) broadcast({ t: 'leave', id });
  });
});

// Invia lo stato di tutti 15 volte al secondo
setInterval(() => {
  if (!players.size) return;
  broadcast({ t: 'state', players: [...players.values()].map(p => p.state) });
}, 66);

server.listen(PORT, () => console.log(`Mondo 3D attivo su http://localhost:${PORT}`));
