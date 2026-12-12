import http from 'http';
import fs from 'fs';
import { WebSocketServer } from 'ws';
import { TikTokLiveConnection, WebcastEvent } from 'tiktok-live-connector';

const PORT = process.env.PORT || 3000;
const OKHOST = /\.(tiktokcdn\.com|tiktokcdn-us\.com|tiktokv\.com|tiktokv\.us|ibyteimg\.com|byteimg\.com|ibytedtos\.com|muscdn\.com|tiktok\.com)$/i;
const cache = new Map();

async function proxy(req, res) {
  try {
    const u = new URL(decodeURIComponent(req.url.slice(7)));
    if (!/^https?:$/.test(u.protocol) || !OKHOST.test(u.hostname)) { res.writeHead(403); return res.end(); }
    let hit = cache.get(u.href);
    if (!hit) {
      const r = await fetch(u.href, { headers: { 'user-agent': 'Mozilla/5.0' } });
      if (!r.ok) throw new Error('bad');
      hit = { type: r.headers.get('content-type') || 'image/jpeg', buf: Buffer.from(await r.arrayBuffer()) };
      if (cache.size > 400) cache.clear();
      cache.set(u.href, hit);
    }
    res.writeHead(200, { 'Content-Type': hit.type, 'Cache-Control': 'public, max-age=3600' });
    res.end(hit.buf);
  } catch { res.writeHead(404); res.end(); }
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') return res.end('ok');
  if (req.url.startsWith('/img?u=')) return proxy(req, res);
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(fs.readFileSync(new URL('./printer.html', import.meta.url)));
});
const wss = new WebSocketServer({ server });
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const all = o => wss.clients.forEach(c => send(c, o));
const status = text => all({ type: 'status', text });
const E = WebcastEvent || {};
let conn = null;
const seen = {};
const peek = (k, d) => { if (!seen[k]) { seen[k] = 1; console.log('first ' + k + ' event:', JSON.stringify(d).slice(0, 700)); } };

function pickPic(u) {
  const c = [];
  const add = a => { if (!a) return; if (typeof a === 'string') c.push(a); else if (Array.isArray(a)) a.forEach(add); };
  add(u.profilePictureUrl); add(u.profilePictureUrls);
  for (const k of ['profilePicture', 'avatarThumb', 'avatarMedium', 'avatarLarger']) {
    const o = u[k];
    if (o) { add(o); add(o.url); add(o.urls); add(o.urlList); add(o.url_list); }
  }
  const best = c.find(x => !/\.heic/i.test(x)) || c[0];
  return best ? '/img?u=' + encodeURIComponent(best) : '';
}

function levelOf(d) {
  const u = d.user || d;
  for (const v of [d.gifterLevel, u.gifterLevel, u.userGifterLevel, u.gifter_level]) if (Number.isFinite(+v) && +v > 0) return +v;
  let s = '';
  try { s = JSON.stringify(u.badges || u.userBadges || d.userBadges || d.badges || ''); } catch {}
  const m = s.match(/grade_badge[^"]*?lv(\d{1,2})/i);
  return m ? +m[1] : 0;
}

function who(d) {
  const u = d.user || d;
  return {
    user: u.uniqueId || u.nickname || 'viewer',
    name: u.nickname || u.uniqueId || 'viewer',
    pic: pickPic(u),
    level: levelOf(d)
  };
}

function start(username) {
  if (conn) { try { conn.disconnect(); } catch {} conn = null; }
  const opts = { processInitialData: false };
  if (process.env.SIGN_API_KEY) opts.signApiKey = process.env.SIGN_API_KEY;
  const c = new TikTokLiveConnection(username, opts);
  conn = c;
  c.on(E.MEMBER || 'member', d => {
    const kind = [d.displayType, d.action, d.actionId, d.label, d.actionDescription].filter(x => x !== undefined && x !== '').join('|').slice(0, 40) || 'default';
    peek('member ' + kind, d);
    all({ type: 'join', ...who(d), kind });
  });
  c.on(E.LIKE || 'like', d => { peek('like', d); all({ type: 'like', ...who(d), count: d.likeCount || 1 }); });
  c.on(E.GIFT || 'gift', d => {
    peek('gift', d);
    const gd = d.giftDetails || {};
    const streakable = (d.giftType ?? gd.giftType) === 1;
    if (streakable && !d.repeatEnd) return; // wait for the final count of a streak
    const diamonds = d.diamondCount ?? gd.diamondCount ?? d.extendedGiftInfo?.diamond_count ?? 1;
    all({ type: 'gift', ...who(d), coins: diamonds * (d.repeatCount || 1), gift: d.giftName || gd.giftName || gd.name || d.describe || '' });
  });
  c.on(E.SUBSCRIBE || 'subscribe', d => { peek('subscribe', d); all({ type: 'team', ...who(d) }); });
  c.on(E.SOCIAL || 'social', d => {
    const t = String(d.displayType || d.label || '');
    peek('social ' + t, d);
    if (/team|fans?_?club|subscri/i.test(t)) all({ type: 'team', ...who(d) });
  });
  c.on('disconnected', () => status('TikTok disconnected'));
  c.on('streamEnd', () => status('LIVE ended'));
  c.on('error', e => console.error('tiktok error', e?.message || e));
  status('Connecting to @' + username + '...');
  c.connect()
    .then(() => status('Connected to @' + username))
    .catch(e => status('Failed: ' + String(e?.message || e).slice(0, 120)));
}

wss.on('connection', ws => {
  send(ws, { type: 'status', text: conn ? 'Server ready (TikTok linked)' : 'Server ready' });
  ws.on('message', raw => {
    try {
      const m = JSON.parse(raw);
      if (m.type === 'connect' && /^[\w.]{1,40}$/.test(m.username || '')) start(m.username);
    } catch {}
  });
});
server.listen(PORT, () => console.log('listening on ' + PORT));
