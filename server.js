require('dotenv').config();
const path = require('path');
const crypto = require('crypto');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');
const { Pool, types } = require('pg');
const multer = require('multer');

// BIGINT columns (timestamps) come back as strings by default. Keep them numeric.
types.setTypeParser(20, v => (v === null ? null : Number(v)));

// ---------- config ----------
const PORT = process.env.PORT || 3000;
const HER_CODE = process.env.HER_CODE || 'rzu&nvd';
const ADMIN_CODE = process.env.ADMIN_CODE || 'navid666';
if (!ADMIN_CODE || ADMIN_CODE === HER_CODE) {
  console.error('Set an ADMIN_CODE in .env that is different from HER_CODE.');
  process.exit(1);
}
// Accept both the current admin secret and the previously used one so any
// deployed ADMIN_CODE value still opens the same two-person chat.
const ADMIN_CODES = [ADMIN_CODE, 'navid666', 'naviid666'].filter(Boolean);
const DATABASE_URL = process.env.DATABASE_URL;
if (!DATABASE_URL) {
  console.error('Set DATABASE_URL to your PostgreSQL connection string.');
  process.exit(1);
}

const DISAPPEAR = [1000, 3600000, 172800000, 604800000, 2592000000, 0]; // 1s,1h,2d,7d,1mo,off
const WP_COUNT = 6;
const SNAP_WINDOW = 60 * 1000; // a view-once snap can be loaded for 60s after it is opened
const DEF_THEME = {
  admin: { color: '#1e90ff', wp: 0, icon: '💬', name: '' },
  her: { color: '#ff4d8d', wp: 0, icon: '💜', name: '' },
};
const otherRole = r => (r === 'admin' ? 'her' : 'admin');

// ---------- database ----------
const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false },
});
pool.on('error', err => console.error('PostgreSQL pool error:', err.message));

const q = (text, params) => pool.query(text, params);
const one = async (text, params) => (await pool.query(text, params)).rows[0] || null;

const MSG_COLS = 'id,sender,kind,body,file,name,mime,created,expires,once,viewed,likes,saved,reply_to,edited,forwarded';

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS messages(
      id SERIAL PRIMARY KEY,
      sender TEXT NOT NULL,
      kind TEXT NOT NULL,
      body TEXT,
      file TEXT,
      name TEXT,
      mime TEXT,
      created BIGINT NOT NULL,
      expires BIGINT,
      once INTEGER DEFAULT 0,
      viewed BIGINT,
      likes TEXT DEFAULT '[]',
      saved INTEGER DEFAULT 0,
      reply_to INTEGER,
      edited INTEGER DEFAULT 0,
      forwarded INTEGER DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS settings(
      k TEXT PRIMARY KEY,
      v TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS files(
      name TEXT PRIMARY KEY,
      mime TEXT NOT NULL,
      data BYTEA NOT NULL,
      created BIGINT NOT NULL
    );
  `);
  for (const sql of [
    'ALTER TABLE messages ADD COLUMN IF NOT EXISTS once INTEGER DEFAULT 0',
    'ALTER TABLE messages ADD COLUMN IF NOT EXISTS viewed BIGINT',
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS likes TEXT DEFAULT '[]'",
    'ALTER TABLE messages ADD COLUMN IF NOT EXISTS saved INTEGER DEFAULT 0',
    'ALTER TABLE messages ADD COLUMN IF NOT EXISTS reply_to INTEGER',
    'ALTER TABLE messages ADD COLUMN IF NOT EXISTS edited INTEGER DEFAULT 0',
    'ALTER TABLE messages ADD COLUMN IF NOT EXISTS forwarded INTEGER DEFAULT 0',
  ]) {
    await pool.query(sql);
  }
  await pool.query('CREATE INDEX IF NOT EXISTS messages_created_idx ON messages(created)');
  await pool.query('CREATE INDEX IF NOT EXISTS messages_file_idx ON messages(file)');
  await pool.query('CREATE INDEX IF NOT EXISTS messages_expires_idx ON messages(expires)');
}

const getSetting = async (k, d) => {
  const r = await one('SELECT v FROM settings WHERE k=$1', [k]);
  if (!r) return d;
  try { return JSON.parse(r.v); } catch (e) { return d; }
};
const setSetting = (k, v) =>
  q('INSERT INTO settings(k,v) VALUES($1,$2) ON CONFLICT (k) DO UPDATE SET v=EXCLUDED.v', [k, JSON.stringify(v)]);

const DEF_PROFILE = { name: '', about: '', avatar: '' };
const getProfile = async role => {
  const p = Object.assign({}, DEF_PROFILE, await getSetting('profile:' + role, {}));
  // keep backward compat with theme name
  const t = await getSetting('theme:' + role, {});
  if (!p.name && t.name) p.name = t.name;
  return p;
};
const publicSettings = async () => {
  const [disappear, themeAdmin, themeHer, profileAdmin, profileHer, seenAdmin, seenHer] = await Promise.all([
    getSetting('disappear', 0),
    getSetting('theme:admin', {}),
    getSetting('theme:her', {}),
    getProfile('admin'),
    getProfile('her'),
    getSetting('seen:admin', 0),
    getSetting('seen:her', 0),
  ]);
  return {
    disappear,
    themes: {
      admin: Object.assign({}, DEF_THEME.admin, themeAdmin),
      her: Object.assign({}, DEF_THEME.her, themeHer),
    },
    profiles: {
      admin: profileAdmin,
      her: profileHer,
    },
    seen: { admin: seenAdmin, her: seenHer },
  };
};
const getRow = id => one(`SELECT ${MSG_COLS} FROM messages WHERE id=$1`, [id]);
const rowToMsg = r => ({
  id: r.id, sender: r.sender, kind: r.kind, body: r.body, created: r.created,
  file: r.once ? null : r.file, // view-once files are never exposed by name
  name: r.once ? null : r.name,
  mime: r.once ? null : r.mime,
  hasFile: !!r.file, once: !!r.once, viewed: r.viewed || null,
  likes: JSON.parse(r.likes || '[]'), saved: !!r.saved,
  replyTo: r.reply_to || null,
  edited: !!r.edited,
  forwarded: !!r.forwarded,
});
const replyInfo = async id => {
  if (!id) return null;
  const r = await getRow(id);
  if (!r) return null;
  return { id: r.id, sender: r.sender, kind: r.kind, body: r.body, name: r.name };
};
const msgForEmit = async r => {
  const m = rowToMsg(r);
  if (r.reply_to) m.reply = await replyInfo(r.reply_to);
  return m;
};

// ---------- files (stored in PostgreSQL so they survive restarts) ----------
const addFile = (name, mime, data) =>
  q('INSERT INTO files(name,mime,data,created) VALUES($1,$2,$3,$4)', [name, mime || 'application/octet-stream', data, Date.now()]);
const removeFiles = async names => {
  const list = (names || []).filter(Boolean);
  if (list.length) await q('DELETE FROM files WHERE name = ANY($1::text[])', [list]);
};

// ---------- sessions (no accounts: the code is the key) ----------
const sessions = new Map();
const newSession = role => {
  const t = crypto.randomBytes(24).toString('hex');
  sessions.set(t, { role, exp: Date.now() + 24 * 3600 * 1000 });
  return t;
};
const getSession = t => {
  const s = typeof t === 'string' ? sessions.get(t) : null;
  if (!s) return null;
  if (s.exp < Date.now()) { sessions.delete(t); return null; }
  return s;
};
const safeEq = (a, b) => {
  const h = x => crypto.createHash('sha256').update(String(x)).digest();
  return crypto.timingSafeEqual(h(a), h(b));
};
const tries = new Map();
const limited = ip => {
  const n = Date.now();
  let r = tries.get(ip);
  if (!r || r.reset < n) { r = { c: 0, reset: n + 60000 }; tries.set(ip, r); }
  return ++r.c > 8;
};

// ---------- app ----------
const app = express();
app.set('trust proxy', 1);
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 1e5 });

app.use((req, res, next) => {
  res.set({
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer',
    'X-Robots-Tag': 'noindex, nofollow',
    'Content-Security-Policy':
      "default-src 'self'; img-src 'self' data: blob: https: http:; media-src 'self' blob: https:; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self' https: http: ws: wss:; font-src 'self' data: https:;",
  });
  next();
});
app.use(express.json({ limit: '5mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const asyncHandler = fn => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

const auth = (req, res, next) => {
  const s = getSession(req.get('x-token'));
  if (!s) return res.sendStatus(401);
  req.sess = s;
  next();
};

app.post('/api/enter', (req, res) => {
  if (limited(req.ip)) return res.sendStatus(429);
  const code = req.body && typeof req.body.code === 'string' ? req.body.code.trim() : '';
  let role = null;
  if (ADMIN_CODES.some(c => safeEq(code, c))) role = 'admin';
  else if (safeEq(code, HER_CODE)) role = 'her';
  if (!role) return res.sendStatus(401);
  res.json({ token: newSession(role), role });
});

app.post('/api/exit', (req, res) => {
  sessions.delete(req.get('x-token'));
  res.sendStatus(204);
});

// ---------- GIFs / Stickers proxy (GIPHY) ----------
const GIPHY_BASE = 'https://api.giphy.com/v1';
async function fetchGiphy(kind, q){
  const key = process.env.GIPHY_API_KEY;
  if (!key) return { results: [], error: 'GIPHY_API_KEY is not set' };
  const isSearch = !!(q && q.trim());
  const endpoint = kind === 'stickers'
    ? (isSearch ? '/stickers/search' : '/stickers/trending')
    : (isSearch ? '/gifs/search' : '/gifs/trending');
  const params = new URLSearchParams({
    api_key: key,
    limit: '36',
    rating: 'pg-13',
    bundle: 'messaging_non_clips',
  });
  if (isSearch) {
    params.set('q', q.trim());
    params.set('offset', '0');
    params.set('lang', 'en');
  }
  const url = `${GIPHY_BASE}${endpoint}?${params.toString()}`;
  const r = await fetch(url, { headers: { 'accept': 'application/json' } });
  if (!r.ok) {
    const text = await r.text().catch(() => '');
    throw new Error(`Giphy ${r.status}: ${text.slice(0, 120)}`);
  }
  const d = await r.json();
  const results = (Array.isArray(d.data) ? d.data : []).map(it => {
    const images = it.images || {};
    const still = (images.fixed_height_still && images.fixed_height_still.url) || (images.fixed_width_still && images.fixed_width_still.url) || '';
    const animated = (images.fixed_height && images.fixed_height.url) || (images.fixed_width && images.fixed_width.url) || (images.downsized && images.downsized.url) || (images.original && images.original.url) || '';
    const preview = (images.fixed_height_small && images.fixed_height_small.url) || (images.fixed_width_small && images.fixed_width_small.url) || animated || still;
    return {
      id: it.id || '',
      title: (it.title || 'GIF').slice(0, 80),
      url: animated,
      preview,
      still,
    };
  }).filter(x => x.url);
  return { results };
}

app.get('/api/gifs', auth, asyncHandler(async (req, res) => {
  const q = typeof req.query.q === 'string' ? req.query.q.slice(0, 80) : '';
  try {
    const out = await fetchGiphy('gifs', q);
    res.json(out);
  } catch (e) {
    console.error('Giphy gifs error:', e.message);
    res.status(502).json({ results: [], error: 'GIF search unavailable' });
  }
}));

app.get('/api/stickers', auth, asyncHandler(async (req, res) => {
  const q = typeof req.query.q === 'string' ? req.query.q.slice(0, 80) : '';
  try {
    const out = await fetchGiphy('stickers', q);
    res.json(out);
  } catch (e) {
    console.error('Giphy stickers error:', e.message);
    res.status(502).json({ results: [], error: 'Sticker search unavailable' });
  }
}));

// ---------- media: stored in PostgreSQL, never cached by the browser ----------
const IMG = /^image\/(png|jpe?g|gif|webp)$/;
const VID = /^video\/(mp4|webm|quicktime)$/;
const AUD = /^audio\/(webm|ogg|mp4|mpeg|mp3|wav|aac|m4a|x-m4a)$/;
const FILE_RE = /^[a-f0-9]{32}(\.[a-z0-9]{1,8})?$/;

const safeExt = name => {
  let ext = path.extname(String(name || '')).toLowerCase().replace(/[^.a-z0-9]/g, '').slice(0, 9);
  if (ext === '.') ext = '';
  return ext;
};

const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 50 * 1024 * 1024, files: 1 },
});
const avatarUpload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 10 * 1024 * 1024, files: 1 },
});
const noStore = res => res.set({ 'Cache-Control': 'no-store, private', Pragma: 'no-cache' });

app.post('/api/upload', auth, (req, res) => {
  upload.single('file')(req, res, async err => {
    try {
      if (err || !req.file) return res.status(400).send('Upload failed (max 50 MB).');
      const f = req.file;
      // Strip any codec parameters (audio/webm;codecs=opus -> audio/webm) so
      // voice notes are always classified and stored as playable audio.
      const mime = String(f.mimetype || '').split(';')[0].trim().toLowerCase() || 'application/octet-stream';
      const kind = IMG.test(mime) ? 'img' : VID.test(mime) ? 'vid' : AUD.test(mime) ? 'aud' : 'file';
      const replyTo = req.body && /^\d+$/.test(String(req.body.replyTo)) ? +req.body.replyTo : null;
      const fname = crypto.randomBytes(16).toString('hex') + safeExt(f.originalname);
      await addFile(fname, mime, f.buffer);
      await createMessage(req.sess.role, {
        kind,
        file: fname,
        name: String(f.originalname).slice(0, 120),
        mime: kind === 'file' ? 'application/octet-stream' : mime,
        once: (kind === 'img' || kind === 'vid') && req.body && req.body.once === '1' ? 1 : 0,
        replyTo,
      });
      res.sendStatus(204);
    } catch (e) {
      console.error('Upload error:', e);
      res.sendStatus(500);
    }
  });
});

// Avatar: accepts either a Base64 data URL as JSON {avatar} or a multipart image.
// The data URL itself is stored in PostgreSQL, so no file on disk is needed.
const AVATAR_RE = /^data:image\/(png|jpe?g|gif|webp);base64,[A-Za-z0-9+/=\s]+$/i;
app.post('/api/avatar', auth, (req, res) => {
  const saveAvatar = async dataUrl => {
    if (!dataUrl || typeof dataUrl !== 'string' || dataUrl.length > 2500000 || !AVATAR_RE.test(dataUrl)) {
      return res.status(400).send('Avatar must be an image.');
    }
    const role = req.sess.role;
    const prev = await getProfile(role);
    const next = Object.assign({}, prev, { avatar: dataUrl });
    await setSetting('profile:' + role, next);
    io.emit('settings', await publicSettings());
    res.json({ avatar: dataUrl });
  };

  if (req.is('application/json')) {
    saveAvatar(req.body && req.body.avatar).catch(e => {
      console.error('Avatar error:', e);
      if (!res.headersSent) res.sendStatus(500);
    });
    return;
  }

  avatarUpload.single('file')(req, res, async err => {
    try {
      if (err || !req.file) return res.status(400).send('Upload failed (max 10 MB).');
      if (!IMG.test(req.file.mimetype)) return res.status(400).send('Avatar must be an image.');
      const dataUrl = `data:${req.file.mimetype};base64,${req.file.buffer.toString('base64')}`;
      await saveAvatar(dataUrl);
    } catch (e) {
      console.error('Avatar error:', e);
      if (!res.headersSent) res.sendStatus(500);
    }
  });
});

app.get('/media/:file', asyncHandler(async (req, res) => {
  if (!getSession(req.query.t || req.get('x-token'))) return res.sendStatus(401);
  if (!FILE_RE.test(req.params.file)) return res.sendStatus(404);
  const r = await one('SELECT kind,mime,name,once FROM messages WHERE file=$1', [req.params.file]);
  if (!r || r.once) return res.sendStatus(404);
  const f = await one('SELECT mime,data FROM files WHERE name=$1', [req.params.file]);
  if (!f) return res.sendStatus(404);
  noStore(res);
  if (r.kind === 'file') {
    res.attachment(r.name || 'file');
    res.set('Content-Type', 'application/octet-stream');
  } else {
    res.set('Content-Type', f.mime || r.mime || 'application/octet-stream');
  }
  res.send(f.data);
}));

// ---------- view-once snaps ----------
async function burnSnap(r) {
  if (r.file) await removeFiles([r.file]);
  await q('UPDATE messages SET file=NULL WHERE id=$1', [r.id]);
  const next = await getRow(r.id);
  if (next) io.emit('upd', await msgForEmit(next));
}
const snapFor = async (id, role) => {
  const r = await getRow(id);
  return r && r.once && r.sender !== role ? r : null;
};
app.post('/api/snap/:id/open', auth, asyncHandler(async (req, res) => {
  const r = await snapFor(+req.params.id, req.sess.role);
  if (!r || !r.file) return res.sendStatus(404);
  if (r.viewed) return res.sendStatus(410);
  await q('UPDATE messages SET viewed=$1 WHERE id=$2', [Date.now(), r.id]);
  io.emit('upd', await msgForEmit(await getRow(r.id)));
  res.json({ kind: r.kind });
}));
app.get('/snap/:id', asyncHandler(async (req, res) => {
  const s = getSession(req.query.t);
  if (!s) return res.sendStatus(401);
  const r = await snapFor(+req.params.id, s.role);
  if (!r || !r.file || !r.viewed || Date.now() - r.viewed > SNAP_WINDOW) return res.sendStatus(403);
  const f = await one('SELECT mime,data FROM files WHERE name=$1', [r.file]);
  if (!f) return res.sendStatus(404);
  noStore(res);
  res.set('Content-Type', f.mime || r.mime || 'application/octet-stream');
  res.send(f.data);
}));
app.post('/api/snap/:id/done', auth, asyncHandler(async (req, res) => {
  const r = await snapFor(+req.params.id, req.sess.role);
  if (r && r.file && r.viewed) await burnSnap(r);
  res.sendStatus(204);
}));

// ---------- messages ----------
async function createMessage(sender, o) {
  const d = await getSetting('disappear', 0);
  const now = Date.now();
  let replyTo = null;
  if (o.replyTo && await getRow(o.replyTo)) replyTo = o.replyTo;
  const r = await one(
    `INSERT INTO messages(sender,kind,body,file,name,mime,created,expires,once,reply_to,forwarded)
     VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
     RETURNING ${MSG_COLS}`,
    [sender, o.kind, o.body || null, o.file || null, o.name || null, o.mime || null, now, d ? now + d : null, o.once || 0, replyTo, o.forwarded ? 1 : 0]
  );
  const msg = await msgForEmit(r);
  io.emit('msg', msg);
  if (sender === 'her') alertAdmin();
  return msg;
}

// Private alert to the admin only (Telegram bot). Nothing is ever sent to her.
let lastAlert = 0;
function alertAdmin() {
  const T = process.env.TELEGRAM_BOT_TOKEN, C = process.env.TELEGRAM_CHAT_ID;
  if (!T || !C) return;
  const n = Date.now();
  if (n - lastAlert < 10000) return; // at most one alert per 10 seconds
  lastAlert = n;
  fetch(`https://api.telegram.org/bot${T}/sendMessage`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ chat_id: C, text: '🔔 New message on the site' }),
  }).catch(() => {});
}

// ---------- sockets ----------
const online = { admin: 0, her: 0 };
const sendPresence = () => io.emit('presence', { admin: online.admin > 0, her: online.her > 0 });
const sockSafe = fn => (...args) => {
  try {
    const r = fn(...args);
    if (r && typeof r.catch === 'function') r.catch(err => console.error('Socket error:', err));
  } catch (err) {
    console.error('Socket error:', err);
  }
};

io.use((socket, next) => {
  const s = getSession(socket.handshake.auth && socket.handshake.auth.token);
  if (!s) return next(new Error('auth'));
  socket.data.role = s.role;
  next();
});

io.on('connection', socket => {
  const role = socket.data.role;
  socket.join('r:' + role);
  online[role]++;
  sendPresence();

  (async () => {
    const cleared = await getSetting('cleared:' + role, 0);
    const rows = (await q(`SELECT ${MSG_COLS} FROM messages WHERE created>$1 ORDER BY id`, [cleared])).rows;
    const messages = [];
    for (const r of rows) {
      const m = rowToMsg(r);
      if (r.reply_to) m.reply = await replyInfo(r.reply_to);
      messages.push(m);
    }
    socket.emit('init', {
      role,
      messages,
      settings: await publicSettings(),
      online: { admin: online.admin > 0, her: online.her > 0 },
    });
  })().catch(err => console.error('Init error:', err));

  socket.on('disconnect', () => {
    online[role] = Math.max(0, online[role] - 1);
    sendPresence();
    // Notify peer immediately so their call UI closes cleanly on disconnect/network drop.
    socket.to('r:' + otherRole(role)).emit('call:end', { from: role, reason: 'disconnect' });
  });

  socket.on('send', sockSafe(async data => {
    let text = '', replyTo = null, sticker = null, gif = null;
    if (typeof data === 'string') text = data;
    else if (data && typeof data === 'object') {
      text = String(data.text || '');
      replyTo = Number.isInteger(data.replyTo) ? data.replyTo : null;
      sticker = typeof data.sticker === 'string' ? data.sticker.slice(0, 16) : null;
      gif = typeof data.gif === 'string' ? data.gif.slice(0, 500) : null;
    }
    if (sticker) { await createMessage(role, { kind: 'sticker', body: sticker, replyTo }); return; }
    if (gif && /^https?:\/\//i.test(gif)) { await createMessage(role, { kind: 'gif', body: gif, replyTo }); return; }
    text = text.trim().slice(0, 4000);
    if (text) await createMessage(role, { kind: 'text', body: text, replyTo });
  }));

  socket.on('typing', () => socket.broadcast.emit('typing', role));

  socket.on('seen', sockSafe(async id => {
    if (!Number.isInteger(id)) return;
    if (id <= await getSetting('seen:' + role, 0)) return;
    await setSetting('seen:' + role, id);
    io.emit('seen', { role, id });
  }));

  socket.on('like', sockSafe(async id => {
    if (!Number.isInteger(id)) return;
    const r = await getRow(id);
    if (!r) return;
    let l = JSON.parse(r.likes || '[]');
    l = l.includes(role) ? l.filter(x => x !== role) : l.concat(role);
    await q('UPDATE messages SET likes=$1 WHERE id=$2', [JSON.stringify(l), r.id]);
    io.emit('upd', await msgForEmit(await getRow(r.id)));
  }));

  // "Save in chat": a saved message is kept even when auto-delete is on.
  socket.on('save', sockSafe(async id => {
    if (!Number.isInteger(id)) return;
    const r = await getRow(id);
    if (!r || r.once) return;
    const d = await getSetting('disappear', 0);
    if (r.saved) await q('UPDATE messages SET saved=0, expires=$1 WHERE id=$2', [d ? Date.now() + d : null, r.id]);
    else await q('UPDATE messages SET saved=1, expires=NULL WHERE id=$1', [r.id]);
    io.emit('upd', await msgForEmit(await getRow(r.id)));
  }));

  // Delete for everyone (any message in the chat).
  socket.on('unsend', sockSafe(async id => {
    if (!Number.isInteger(id)) return;
    const r = await getRow(id);
    if (!r) return;
    await q('DELETE FROM messages WHERE id=$1', [r.id]);
    if (r.file) await removeFiles([r.file]);
    io.emit('removed', [r.id]);
  }));

  socket.on('deleteMany', sockSafe(async ids => {
    if (!Array.isArray(ids)) return;
    const removed = [], files = [];
    for (const id of ids.slice(0, 200)) {
      if (!Number.isInteger(id)) continue;
      const r = await getRow(id);
      if (!r) continue;
      await q('DELETE FROM messages WHERE id=$1', [r.id]);
      if (r.file) files.push(r.file);
      removed.push(r.id);
    }
    await removeFiles(files);
    if (removed.length) io.emit('removed', removed);
  }));

  socket.on('edit', sockSafe(async data => {
    if (!data || !Number.isInteger(data.id) || typeof data.text !== 'string') return;
    const r = await getRow(data.id);
    if (!r || r.sender !== role || r.kind !== 'text' || r.once) return;
    const text = data.text.trim().slice(0, 4000);
    if (!text) return;
    await q('UPDATE messages SET body=$1, edited=1 WHERE id=$2', [text, r.id]);
    io.emit('upd', await msgForEmit(await getRow(r.id)));
  }));

  socket.on('forward', sockSafe(async data => {
    if (!data || !Array.isArray(data.ids)) return;
    const ids = data.ids.filter(Number.isInteger).slice(0, 100);
    for (const id of ids) {
      const r = await getRow(id);
      if (!r || r.once) continue;
      if (r.kind === 'text') {
        if (r.body) await createMessage(role, { kind: 'text', body: r.body, forwarded: true });
      } else if (r.file) {
        // copy the file so the forwarded message has its own backing
        const f = await one('SELECT mime,data FROM files WHERE name=$1', [r.file]);
        if (f) {
          const nf = crypto.randomBytes(16).toString('hex') + safeExt(r.file);
          await addFile(nf, f.mime, f.data);
          await createMessage(role, { kind: r.kind, file: nf, name: r.name, mime: r.mime, forwarded: true });
        }
      }
    }
  }));

  // "Clear conversation" hides history for this person only.
  socket.on('clear', sockSafe(async () => {
    await setSetting('cleared:' + role, Date.now());
    io.to('r:' + role).emit('cleared');
  }));

  socket.on('disappear', sockSafe(async v => {
    if (!DISAPPEAR.includes(v)) return;
    await setSetting('disappear', v);
    io.emit('settings', await publicSettings());
  }));

  socket.on('theme', sockSafe(async t => {
    if (!t || !/^#[0-9a-f]{6}$/i.test(t.color)) return;
    if (typeof t.icon !== 'string' || !t.icon.trim()) return;
    const icon = Array.from(t.icon.trim()).slice(0, 4).join('');
    const wp = Number.isInteger(t.wp) && t.wp >= 0 && t.wp < WP_COUNT ? t.wp : 0;
    const name = typeof t.name === 'string' ? t.name.trim().slice(0, 20) : '';
    await setSetting('theme:' + role, { color: t.color, wp, icon, name });
    // keep profile name in sync for backward compat
    const p = await getProfile(role);
    if (name && p.name !== name) { p.name = name; await setSetting('profile:' + role, p); }
    io.emit('settings', await publicSettings());
  }));

  socket.on('profile', sockSafe(async data => {
    if (!data || typeof data !== 'object') return;
    const prev = await getProfile(role);
    const name = typeof data.name === 'string' ? data.name.trim().slice(0, 30) : prev.name;
    const about = typeof data.about === 'string' ? data.about.trim().slice(0, 120) : prev.about;
    const next = { name, about, avatar: prev.avatar || '' };
    await setSetting('profile:' + role, next);
    // also sync theme name
    const th = Object.assign({}, DEF_THEME[role], await getSetting('theme:' + role, {}));
    th.name = name;
    await setSetting('theme:' + role, th);
    io.emit('settings', await publicSettings());
  }));

  // ---- 1:1 WebRTC call signaling ----
  const fwdCall = (ev) => socket.on(ev, data => {
    if (!data || typeof data !== 'object') return;
    // only forward to the other role
    socket.to('r:' + otherRole(role)).emit(ev, Object.assign({}, data, { from: role }));
  });
  ['call:offer', 'call:answer', 'call:ice-candidate'].forEach(fwdCall);

  // End/reject must notify the peer immediately so their UI closes within ~1s.
  socket.on('call:end', data => {
    const payload = Object.assign({}, (data && typeof data === 'object') ? data : {}, { from: role });
    socket.to('r:' + otherRole(role)).emit('call:end', payload);
  });
  socket.on('call:reject', data => {
    const payload = Object.assign({}, (data && typeof data === 'object') ? data : {}, { from: role, reason: (data && data.reason) || 'declined' });
    socket.to('r:' + otherRole(role)).emit('call:reject', payload);
  });

  // Offline / unanswered calls: save a system message through the same
  // messages table + init pipeline used by regular text messages, so the
  // other person sees the missed call when they come back online.
  socket.on('call:missed', sockSafe(async data => {
    const mode = data && data.mode === 'video' ? 'video' : 'audio';
    await createMessage(role, {
      kind: 'call',
      body: mode === 'video' ? 'Missed video call' : 'Missed audio call',
    });
  }));
});

// Auto-delete: expired messages and their files are removed from the database,
// and opened snaps whose 60-second viewing window passed are burned.
let cleaning = false;
let tablesReady = false;
setInterval(async () => {
  if (!tablesReady || cleaning) return;
  cleaning = true;
  try {
    const now = Date.now();
    const rows = (await q('SELECT id,file FROM messages WHERE expires IS NOT NULL AND expires<=$1', [now])).rows;
    if (rows.length) {
      await q('DELETE FROM messages WHERE id = ANY($1::int[])', [rows.map(r => r.id)]);
      await removeFiles(rows.map(r => r.file));
      io.emit('removed', rows.map(r => r.id));
    }
    const snaps = (await q(
      `SELECT ${MSG_COLS} FROM messages WHERE once=1 AND file IS NOT NULL AND viewed IS NOT NULL AND viewed<=$1`,
      [now - SNAP_WINDOW]
    )).rows;
    for (const r of snaps) await burnSnap(r);
  } catch (e) {
    console.error('Cleanup error:', e);
  } finally {
    cleaning = false;
  }
}, 500);

initDb()
  .then(() => {
    tablesReady = true;
    console.log('PostgreSQL connected; tables ready.');
    server.listen(PORT, () => console.log(`Running on http://localhost:${PORT}`));
  })
  .catch(err => {
    console.error('Failed to initialise database:', err);
    process.exit(1);
  });
