// fiw-drop – เซิร์ฟเวอร์จับคู่ (signaling) + เสิร์ฟหน้าเว็บ
// ไฟล์ของผู้ใช้ไม่ผ่านเซิร์ฟเวอร์นี้ เซิร์ฟเวอร์แค่ช่วยให้เบราว์เซอร์สองเครื่องรู้จักกัน
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = path.join(__dirname, 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.png': 'image/png', '.ico': 'image/x-icon', '.webmanifest': 'application/manifest+json' };

// ---------- เสิร์ฟไฟล์หน้าเว็บ ----------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/health') { res.writeHead(200); return res.end('ok'); }
  let file = path.normalize(path.join(PUBLIC_DIR, url.pathname === '/' ? 'index.html' : url.pathname));
  if (!file.startsWith(PUBLIC_DIR)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

// ---------- จัดกลุ่มเครื่อง ----------
// เครื่องที่ออกเน็ตผ่าน IP สาธารณะเดียวกัน = อยู่วงแลน/บ้าน/ออฟฟิศเดียวกัน
// ถ้าเปิดเซิร์ฟเวอร์ไว้ในวงแลนเอง (IP ภายใน) ให้ทุกเครื่องอยู่กลุ่มเดียวกัน
function clientIp(req) {
  const fwd = (req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  let ip = fwd || req.socket.remoteAddress || '';
  return ip.replace(/^::ffff:/, '');
}
function isPrivate(ip) {
  return /^(10\.|127\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|169\.254\.)/.test(ip) || ip === '::1' || /^f[cd]/i.test(ip) || /^fe80/i.test(ip);
}
function groupOf(ip) {
  if (isPrivate(ip)) return 'local';
  if (ip.includes(':')) return ip.split(':').slice(0, 4).join(':'); // IPv6: ใช้ /64 เดียวกัน
  return ip;
}

const clients = new Map(); // id -> client
const codes = new Map();   // pair code -> id

function newCode() {
  let c;
  do { c = String(crypto.randomInt(0, 1e6)).padStart(6, '0'); } while (codes.has(c));
  return c;
}
const clean = (s, n) => String(s || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, n);

function visible(a, b) {
  return a !== b && (a.group === b.group || a.paired.has(b.id));
}
function send(c, msg) {
  if (c.ws.readyState === 1) c.ws.send(JSON.stringify(msg));
}
function pushPeers() {
  for (const c of clients.values()) {
    if (!c.ready) continue;
    const peers = [];
    for (const o of clients.values()) {
      if (o.ready && visible(c, o)) peers.push({ id: o.id, name: o.name, device: o.device, role: o.role, paired: c.paired.has(o.id) });
    }
    send(c, { type: 'peers', peers });
  }
}

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 256 * 1024 });

wss.on('connection', (ws, req) => {
  const ip = clientIp(req);
  const c = { id: crypto.randomUUID(), ws, group: groupOf(ip), name: 'Device', device: '', role: 'send', paired: new Set(), code: newCode(), ready: false, alive: true };
  clients.set(c.id, c);
  codes.set(c.code, c.id);
  send(c, { type: 'welcome', id: c.id, code: c.code });

  ws.on('pong', () => { c.alive = true; });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    switch (m.type) {
      case 'hello':
      case 'update':
        if (m.name !== undefined) c.name = clean(m.name, 30) || 'Device';
        if (m.device !== undefined) c.device = clean(m.device, 40);
        if (m.role === 'send' || m.role === 'receive') c.role = m.role;
        c.ready = true;
        pushPeers();
        break;
      case 'pair': {
        const id = codes.get(clean(m.code, 6).replace(/\D/g, ''));
        const o = id && clients.get(id);
        if (!o || o === c) return send(c, { type: 'pair-result', ok: false });
        c.paired.add(o.id); o.paired.add(c.id);
        send(c, { type: 'pair-result', ok: true, id: o.id, name: o.name });
        pushPeers();
        break;
      }
      case 'signal': {
        const o = clients.get(m.to);
        if (!o || !visible(c, o)) return send(c, { type: 'signal-error', to: m.to });
        send(o, { type: 'signal', from: c.id, name: c.name, data: m.data });
        break;
      }
    }
  });

  ws.on('close', () => {
    clients.delete(c.id);
    codes.delete(c.code);
    for (const o of clients.values()) o.paired.delete(c.id);
    pushPeers();
  });
});

// ตรวจว่าใครยังออนไลน์อยู่ ทุก 20 วินาที
setInterval(() => {
  for (const c of clients.values()) {
    if (!c.alive) { c.ws.terminate(); continue; }
    c.alive = false;
    c.ws.ping();
  }
}, 20000);

server.listen(PORT, () => console.log(`fiw-drop พร้อมใช้งานที่ http://localhost:${PORT}`));
