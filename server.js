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
const ADMIN_CODE = process.env.ADMIN_CODE;
if (!ADMIN_CODE || ADMIN_CODE === HER_CODE) {
  console.error('Set an ADMIN_CODE in .env that is different from HER_CODE.');
  process.exit(1);
}
const DATABASE_URL = process.env.DATABASE_URL;
if (!DATABASE_URL) {
  console.error('Set DATABASE_URL to your PostgreSQL connection string.');
  process.exit(1);
}

const DISAPPEAR = [1000, 3600000, 172800000, 604800000, 2592000000, 0]; // 1s,1h,2d,7d,1mo,off
const WP_COUNT = 6;
const SNAP_WINDOW = 60 * 1000; // a view-once snap can be loaded for 60s after it is opened
const DEF_THEME = {
  admin: { color: '#1e90ff', wp: 0, icon: '??', name: '' },
  her: { color: '#ff3b81', wp: 0, icon: '??', name: '' },
  user: { color: '#ff3b81', wp: 0, icon: '??', name: '' },
};
const normUid = v => (typeof v === 'string' && /^[a-z0-9_-]{1,40}$/i.test(v)) ? v : null;
const genCode = () => crypto.randomBytes(4).toString('hex'); // 8 lowercase alphanumeric chars
const peerRoom = uid => 'user:' + uid;
const adminRoom = 'admin';
const uidIsHer = uid => uid === 'her';
const otherRole = r => (r === 'admin' ? 'her' : 'admin');

// ---------- database ----------
const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false },
});
pool.on('error', err => console.error('PostgreSQL pool error:', err.message));

const q = (text, params) => pool.query(text, params);
const one = async (text, params) => (await pool.query(text, params)).rows[0] || null;

const MSG_COLS = 'id,sender,kind,body,file,name,mime,created,expires,once,viewed,likes,saved,reply_to,edited,forwarded,peer_uid';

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
      forwarded INTEGER DEFAULT 0,
      peer_uid TEXT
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
    CREATE TABLE IF NOT EXISTS users (
      uid TEXT PRIMARY KEY,
      code TEXT UNIQUE NOT NULL,
      name TEXT NOT NULL,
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
    'ALTER TABLE messages ADD COLUMN IF NOT EXISTS peer_uid TEXT',
  ]) {
    await pool.query(sql);
  }
  await pool.query('CREATE INDEX IF NOT EXISTS messages_created_idx ON messages(created)');
  await pool.query('CREATE INDEX IF NOT EXISTS messages_file_idx ON messages(file)');
  await pool.query('CREATE INDEX IF NOT EXISTS messages_expires_idx ON messages(expires)');
  await pool.query('CREATE INDEX IF NOT EXISTS messages_peer_uid_idx ON messages(peer_uid,id)');

  // Backfill legacy history into the original 1-on-1 thread.
  await q(`UPDATE messages SET peer_uid='her' WHERE peer_uid IS NULL`);

  // Auto-seed existing user so old code/history keeps working immediately.
  const readSettingJson = async (k, d) => {
    const r = await one('SELECT v FROM settings WHERE k=$1', [k]);
    if (!r) return d;
    try { return JSON.parse(r.v); } catch (e) { return d; }
  };
  const existingHer = await one('SELECT uid FROM users WHERE uid=$1', ['her']);
  if (!existingHer) {
    const profileHer = await readSettingJson('profile:her', {});
    const themeHer = await readSettingJson('theme:her', {});
    const seededName = (profileHer && profileHer.name) || (themeHer && themeHer.name) || 'User 1';
    const now = Date.now();
    let code = (typeof HER_CODE === 'string' && HER_CODE.trim()) ? HER_CODE.trim() : 'rzu&nvd';
    const codeTaken = await one('SELECT uid FROM users WHERE code=$1', [code]);
    if (codeTaken && codeTaken.uid !== 'her') code = genCode();
    await q(
      `INSERT INTO users(uid,code,name,created) VALUES($1,$2,$3,$4)
       ON CONFLICT (uid) DO NOTHING`,
      ['her', code, String(seededName || 'User 1').slice(0, 40), now]
    );
  } else {
    const row = await one('SELECT uid,code,name FROM users WHERE uid=$1', ['her']);
    if (row && (!row.code || !row.name)) {
      const profileHer = await readSettingJson('profile:her', {});
      const themeHer = await readSettingJson('theme:her', {});
      const seededName = row.name || (profileHer && profileHer.name) || (themeHer && themeHer.name) || 'User 1';
      const fallbackCode = (typeof HER_CODE === 'string' && HER_CODE.trim()) ? HER_CODE.trim() : (row.code || 'rzu&nvd');
      await q('UPDATE users SET code=$1, name=$2 WHERE uid=$3', [row.code || fallbackCode, String(seededName).slice(0, 40), 'her']);
    }
  }
}

const getSetting = async (k, d) => {
  const r = await one('SELECT v FROM settings WHERE k=$1', [k]);
  if (!r) return d;
  try { return JSON.parse(r.v); } catch (e) { return d; }
};
const setSetting = (k, v) =>
  q('INSERT INTO settings(k,v) VALUES($1,$2) ON CONFLICT (k) DO UPDATE SET v=EXCLUDED.v', [k, JSON.stringify(v)]);

const DEF_PROFILE = { name: '', about: '', avatar: '' };
const getProfile = async (key, fallbackName) => {
  const p = Object.assign({}, DEF_PROFILE, await getSetting('profile:' + key, {}));
  // keep backward compat with theme name
  const themeKey = key === 'admin' ? 'admin'
    : key === 'her' ? 'her'
    : key.startsWith('user:') ? key.replace('user:', 'her:')
    : key.startsWith('admin:') ? 'admin'
    : key;
  const t = await getSetting('theme:' + themeKey, {});
  if (!p.name && t.name) p.name = t.name;
  if (!p.name && fallbackName) p.name = fallbackName;
  return p;
};

const getUserByUid = async (uid) => {
  const n = normUid(uid);
  if (!n) return null;
  return await one('SELECT uid,code,name,created FROM users WHERE uid=$1', [n]);
};
const getUserByCode = async (code) => {
  const rows = (await q('SELECT uid,code,name,created FROM users ORDER BY created ASC')).rows;
  for (const u of rows) {
    try { if (safeEq(code, u.code)) return u; } catch (e) {}
  }
  return null;
};

const msgPreview = (m) => {
  if (!m) return '';
  if (m.kind === 'text') return String(m.body || '').slice(0, 80);
  if (m.kind === 'img') return 'Photo';
  if (m.kind === 'vid') return 'Video';
  if (m.kind === 'aud') return 'Voice note';
  if (m.kind === 'sticker') return 'Sticker';
  if (m.kind === 'gif') return 'GIF';
  if (m.kind === 'file') return m.name ? ('File: ' + m.name) : 'File';
  if (m.kind === 'call') return String(m.body || 'Call');
  return 'Message';
};

const getPeerSettings = async (peerUid) => {
  const uid = normUid(peerUid) || 'her';
  const user = await getUserByUid(uid);
  const legacy = uid === 'her';
  const [disappear, themeAdmin, themeUser, profileAdmin, profileUser, seenAdmin, seenUser] = await Promise.all([
    getSetting('disappear:' + uid, legacy ? await getSetting('disappear', 0) : 0),
    getSetting('theme:admin:' + uid, legacy ? await getSetting('theme:admin', {}) : {}),
    getSetting('theme:user:' + uid, legacy ? await getSetting('theme:her', {}) : {}),
    getProfile(legacy ? 'admin' : ('admin:' + uid), 'Admin'),
    getProfile(legacy ? 'her' : ('user:' + uid), user ? user.name : (legacy ? 'User 1' : 'User')),
    getSetting('seen:admin:' + uid, legacy ? await getSetting('seen:admin', 0) : 0),
    getSetting('seen:user:' + uid, legacy ? await getSetting('seen:her', 0) : 0),
  ]);
  const themes = {
    admin: Object.assign({}, DEF_THEME.admin, themeAdmin),
    her: Object.assign({}, DEF_THEME.her, themeUser),
    user: Object.assign({}, DEF_THEME.her, themeUser),
  };
  const profiles = {
    admin: profileAdmin,
    her: profileUser,
    user: profileUser,
  };
  return {
    disappear: DISAPPEAR.includes(disappear) ? disappear : 0,
    themes,
    profiles,
    seen: { admin: seenAdmin, her: seenUser, user: seenUser },
    peerUid: uid,
  };
};
const publicSettings = async () => getPeerSettings('her');

const onlineAdmins = { count: 0 };
const onlineUsers = new Map(); // uid -> count
const userOnline = (uid) => (onlineUsers.get(normUid(uid) || uid) || 0) > 0;
const emitPresenceFor = (uid) => {
  const n = normUid(uid);
  if (!n) return;
  const payload = { uid: n, admin: onlineAdmins.count > 0, user: userOnline(n), peer: onlineAdmins.count > 0, her: userOnline(n) };
  io.to(peerRoom(n)).emit('presence', payload);
  io.to(adminRoom).emit('presence', payload); // compat
};

const userSummary = async (u) => {
  const uid = u.uid;
  const last = await one('SELECT id,sender,kind,body,name,mime,created,once,viewed,file FROM messages WHERE peer_uid=$1 ORDER BY id DESC LIMIT 1', [uid]);
  const seenAdmin = await getSetting('seen:admin:' + uid, uidIsHer(uid) ? await getSetting('seen:admin', 0) : 0);
  const unreadRow = await one(
    "SELECT COUNT(*)::int AS c FROM messages WHERE peer_uid=$1 AND sender='her' AND id > $2",
    [uid, Number(seenAdmin || 0)]
  );
  return {
    uid,
    code: u.code,
    name: u.name,
    created: u.created,
    online: userOnline(uid),
    lastPreview: last ? msgPreview(last) : '',
    lastTime: last ? last.created : u.created,
    unread: unreadRow ? (unreadRow.c || 0) : 0,
  };
};

const parseLikes = v => {
  try { const a = JSON.parse(v || '[]'); return Array.isArray(a) ? a.filter(x => x === 'admin' || x === 'her') : []; } catch (e) { return []; }
};
const rowToMsg = r => ({
  id: r.id,
  sender: r.sender,
  kind: r.kind,
  body: r.body || '',
  file: r.file || '',
  name: r.name || '',
  mime: r.mime || '',
  created: Number(r.created),
  expires: r.expires == null ? null : Number(r.expires),
  once: r.once ? 1 : 0,
  viewed: r.viewed == null ? null : Number(r.viewed),
  likes: parseLikes(r.likes),
  saved: r.saved ? 1 : 0,
  replyTo: r.reply_to || null,
  edited: r.edited ? 1 : 0,
  forwarded: r.forwarded ? 1 : 0,
  peerUid: r.peer_uid || 'her',
});

const replyInfo = async (id) => {
  const r = id ? await getRow(id) : null;
  if (!r) return null;
  return { id: r.id, sender: r.sender, kind: r.kind, body: (r.body || '').slice(0, 120), name: r.name || '', once: r.once ? 1 : 0, file: r.file || '' };
};
const msgForEmit = async (r) => {
  const m = rowToMsg(r);
  if (r.reply_to) m.reply = await replyInfo(r.reply_to);
  return m;
};

const emitToThread = (peerUid, event, payload) => {
  const uid = normUid(peerUid) || 'her';
  io.to(adminRoom).emit(event, payload);
  io.to(peerRoom(uid)).emit(event, payload);
};

async function createMessage(sender, peerUid, o) {
  const uid = normUid(peerUid) || 'her';
  const d = await getSetting('disappear:' + uid, uidIsHer(uid) ? await getSetting('disappear', 0) : 0);
  const now = Date.now();
  let replyTo = null;
  if (o.replyTo && Number.isInteger(o.replyTo)) {
    const rr = await one('SELECT id,peer_uid FROM messages WHERE id=$1', [o.replyTo]);
    if (rr && (rr.peer_uid || 'her') === uid) replyTo = o.replyTo;
  }
  const r = await one(
    'INSERT INTO messages(sender,kind,body,file,name,mime,created,expires,once,reply_to,forwarded,peer_uid) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING ' + MSG_COLS,
    [sender, o.kind, o.body || null, o.file || null, o.name || null, o.mime || null, now, d ? now + d : null, o.once || 0, replyTo, o.forwarded ? 1 : 0, uid]
  );
  const msg = await msgForEmit(r);
  emitToThread(uid, 'msg', msg);
  emitToThread(uid, 'message:new', msg); // backward compat
  if (sender === 'her') alertAdmin(uid, msg);
  return msg;
}

// Private alert to the admin only (Telegram bot). Nothing is ever sent to user.
let lastAlert = 0;
function alertAdmin(uid, msg) {
  const T = process.env.TELEGRAM_BOT_TOKEN, C = process.env.TELEGRAM_CHAT_ID;
  if (!T || !C) return;
  const n = Date.now();
  if (n - lastAlert < 10000) return; // at most one alert per 10 seconds
  lastAlert = n;
  const label = uid && uid !== 'her' ? ('New message (' + uid + ') on the site') : 'New message on the site';
  fetch('https://api.telegram.org/bot' + T + '/sendMessage', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ chat_id: C, text: label }),
  }).catch(() => {});
}


/* ---------- sessions / app / io ---------- */
const sessions = new Map(); // token -> { role, uid, name, exp }
const newSession = (role, uid, name) => {
  const t = crypto.randomBytes(24).toString('hex');
  sessions.set(t, { role, uid: uid || (role === 'admin' ? 'admin' : 'her'), name: name || '', exp: Date.now() + 24 * 3600 * 1000 });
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

const GIPHY_BASE = 'https://api.giphy.com/v1';
const noStore = res => res.set({ 'Cache-Control': 'no-store, private', Pragma: 'no-cache' });

const IMG = /image\/(png|jpe?g|gif|webp)/i;
const VID = /video\/(mp4|webm|quicktime)/i;
const AUD = /audio\/(webm|ogg|mp4|mpeg|mp3|wav|aac|m4a|x-m4a)/i;
const FILE_RE = /^[a-f0-9]{32}(\.[a-z0-9]{1,8})?$/i;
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
const AVATAR_RE = /^data:image\/(png|jpe?g|gif|webp);base64,[A-Za-z0-9+/=\s]+$/i;
// ---------- auth / api ----------
const asyncHandler = fn => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

const auth = (req, res, next) => {
  const s = getSession(req.get('x-token'));
  if (!s) return res.sendStatus(401);
  req.sess = s;
  next();
};
const adminOnly = (req, res, next) => {
  if (!req.sess || req.sess.role !== 'admin') return res.sendStatus(403);
  next();
};

app.post('/api/enter', asyncHandler(async (req, res) => {
  if (limited(req.ip)) return res.sendStatus(429);
  const code = req.body && typeof req.body.code === 'string' ? req.body.code.trim() : '';
  if (!code) return res.sendStatus(401);

  if (safeEq(code, ADMIN_CODE)) {
    return res.json({ token: newSession('admin', 'admin', 'Admin'), role: 'admin', uid: 'admin' });
  }

  // Timing-safe scan of users table.
  const user = await getUserByCode(code);
  if (user) {
    return res.json({ token: newSession('her', user.uid, user.name || 'User 1'), role: 'her', uid: user.uid, name: user.name || 'User 1' });
  }

  // Env fallback for HER_CODE (keeps existing behavior working).
  try {
    if (safeEq(code, HER_CODE)) {
      const her = await getUserByUid('her');
      if (her) return res.json({ token: newSession('her', her.uid, her.name || 'User 1'), role: 'her', uid: her.uid, name: her.name || 'User 1' });
      return res.json({ token: newSession('her', 'her', 'User 1'), role: 'her', uid: 'her', name: 'User 1' });
    }
  } catch (e) {}

  return res.sendStatus(401);
}));

app.post('/api/exit', (req, res) => {
  const t = req.get('x-token');
  if (typeof t === 'string') sessions.delete(t);
  res.sendStatus(204);
});

app.get('/api/me', auth, (req, res) => {
  res.json({ role: req.sess.role, uid: req.sess.uid || (req.sess.role === 'admin' ? 'admin' : null), name: req.sess.name || '' });
});

app.get('/api/admin/users', auth, adminOnly, asyncHandler(async (req, res) => {
  const rows = (await q('SELECT uid,code,name,created FROM users ORDER BY created ASC')).rows;
  const users = [];
  for (const u of rows) users.push(await userSummary(u));
  res.json({ users });
}));

app.post('/api/admin/users', auth, adminOnly, asyncHandler(async (req, res) => {
  const name = String((req.body && req.body.name) || '').trim().slice(0, 40) || 'User';
  let code = String((req.body && req.body.code) || '').trim();
  if (!code) code = genCode();
  if (code.length < 3 || code.length > 80) return res.status(400).json({ error: 'Code must be 3-80 chars' });
  if (safeEq(code, ADMIN_CODE)) return res.status(400).json({ error: 'Code conflicts with admin code' });
  const exists = await one('SELECT uid FROM users WHERE code=$1', [code]);
  if (exists) return res.status(409).json({ error: 'Code already in use' });
  const uid = 'u_' + crypto.randomBytes(4).toString('hex');
  const created = Date.now();
  await q('INSERT INTO users(uid,code,name,created) VALUES($1,$2,$3,$4)', [uid, code, name, created]);
  const user = await userSummary({ uid, code, name, created });
  io.to(adminRoom).emit('admin:users_updated', { action: 'upsert', uid });
  res.json({ user });
}));

app.delete('/api/admin/users/:uid', auth, adminOnly, asyncHandler(async (req, res) => {
  const uid = normUid(req.params.uid);
  if (!uid) return res.status(400).json({ error: 'Invalid uid' });
  const user = await getUserByUid(uid);
  if (!user) return res.status(404).json({ error: 'User not found' });

  await q('DELETE FROM users WHERE uid=$1', [uid]);
  // Delete active sessions for this user
  for (const [t, sess] of sessions.entries()) {
    if (sess && sess.role !== 'admin' && normUid(sess.uid) === uid) sessions.delete(t);
  }
  // Disconnect sockets in that room
  try {
    const sockets = await io.in(peerRoom(uid)).fetchSockets();
    for (const sock of sockets) { try { sock.disconnect(true); } catch (e) {} }
  } catch (e) {}
  io.to(adminRoom).emit('admin:users_updated', { action: 'remove', uid });
  res.json({ ok: true });
}));

// ---------- GIFs / Stickers proxy (GIPHY) ----------
async function fetchGiphy(kind, qstr){
  const key = process.env.GIPHY_API_KEY;
  if (!key) return { results: [], error: 'GIPHY_API_KEY is not set' };
  const isSearch = !!(qstr && qstr.trim());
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
    params.set('q', qstr.trim());
    params.set('offset', '0');
    params.set('lang', 'en');
  }
  const url = GIPHY_BASE + endpoint + '?' + params.toString();
  const r = await fetch(url, { headers: { 'accept': 'application/json' } });
  if (!r.ok) {
    const text = await r.text().catch(() => '');
    throw new Error('Giphy ' + r.status + ': ' + text.slice(0, 120));
  }
  const d = await r.json();
  const results = (Array.isArray(d.data) ? d.data : []).map(it => {
    const images = it.images || {};
    const still = (images.fixed_width_still && images.fixed_width_still.url) || (images.original_still && images.original_still.url) || '';
    const animated = (images.fixed_width && images.fixed_width.url) || (images.original && images.original.url) || '';
    return {
      id: it.id,
      title: it.title || '',
      preview: still || animated,
      url: animated || still,
      width: Number((images.fixed_width && images.fixed_width.width) || 200),
      height: Number((images.fixed_width && images.fixed_width.height) || 200),
    };
  }).filter(x => x.url);
  return { results };
}

app.get('/api/gifs', auth, asyncHandler(async (req, res) => {
  try {
    const qstr = String(req.query.q || '').trim().slice(0, 80);
    const data = await fetchGiphy('gifs', qstr);
    noStore(res);
    res.json(data);
  } catch (e) {
    console.error('GIPHY gifs error:', e && e.message ? e.message : e);
    noStore(res);
    res.status(502).json({ results: [], error: 'GIF service unavailable' });
  }
}));

app.get('/api/stickers', auth, asyncHandler(async (req, res) => {
  try {
    const qstr = String(req.query.q || '').trim().slice(0, 80);
    const data = await fetchGiphy('stickers', qstr);
    noStore(res);
    res.json(data);
  } catch (e) {
    console.error('GIPHY stickers error:', e && e.message ? e.message : e);
    noStore(res);
    res.status(502).json({ results: [], error: 'Sticker service unavailable' });
  }
}));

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
      const bodyPeer = req.body && typeof req.body.peerUid === 'string' ? req.body.peerUid : null;
      const peerUid = req.sess.role === 'admin' ? (normUid(bodyPeer) || 'her') : normUid(req.sess.uid);
      if (!peerUid) return res.status(400).send('peerUid required');
      if (req.sess.role === 'admin' && !(await getUserByUid(peerUid))) return res.status(404).send('User not found');

      const fname = crypto.randomBytes(16).toString('hex') + safeExt(f.originalname);
      await addFile(fname, mime, f.buffer);
      await createMessage(req.sess.role, peerUid, {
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
app.post('/api/avatar', auth, (req, res) => {
  const saveAvatar = async (avatarDataUrl) => {
    if (!AVATAR_RE.test(avatarDataUrl) || avatarDataUrl.length > 900000) {
      return res.status(400).json({ error: 'Invalid avatar' });
    }
    const bodyPeer = req.body && typeof req.body.peerUid === 'string' ? req.body.peerUid : null;
    const peerUid = req.sess.role === 'admin' ? (normUid(bodyPeer) || 'her') : normUid(req.sess.uid);
    if (req.sess.role === 'admin' && !peerUid) return res.status(400).json({ error: 'peerUid required' });
    if (req.sess.role === 'admin' && !(await getUserByUid(peerUid))) return res.status(404).json({ error: 'User not found' });

    const profileKey = req.sess.role === 'admin'
      ? (peerUid === 'her' ? 'admin' : ('admin:' + peerUid))
      : (peerUid === 'her' ? 'her' : ('user:' + peerUid));
    const p = await getProfile(profileKey, req.sess.role === 'admin' ? 'Admin' : (req.sess.name || 'User'));
    p.avatar = avatarDataUrl;
    await setSetting('profile:' + profileKey, p);
    const settings = await getPeerSettings(peerUid);
    emitToThread(peerUid, 'settings', { settings, peerUid });
    res.json({ ok: true, avatar: avatarDataUrl });
  };

  // Multipart file upload (preferred).
  if ((req.headers['content-type'] || '').includes('multipart/form-data')) {
    return upload.single('avatar')(req, res, async err => {
      try {
        if (err || !req.file) return res.status(400).json({ error: 'Upload failed (max 2 MB).' });
        const mime = String(req.file.mimetype || '').toLowerCase();
        if (!/^image\/(png|jpe?g|gif|webp)$/.test(mime)) return res.status(400).json({ error: 'Only image avatars are allowed.' });
        const avatarDataUrl = 'data:' + mime + ';base64,' + req.file.buffer.toString('base64');
        await saveAvatar(avatarDataUrl);
      } catch (e) {
        console.error('Avatar upload error:', e);
        res.sendStatus(500);
      }
    });
  }

  // Legacy JSON Base64 body.
  return asyncHandler(async (req, res) => {
    const avatar = req.body && typeof req.body.avatar === 'string' ? req.body.avatar.trim() : '';
    await saveAvatar(avatar);
  })(req, res, (e) => { console.error('Avatar JSON error:', e); res.sendStatus(500); });
});

app.get('/media/:file', asyncHandler(async (req, res) => {
  const s = getSession(req.query.t || req.get('x-token'));
  if (!s) return res.sendStatus(401);
  if (!FILE_RE.test(req.params.file)) return res.sendStatus(404);
  const r = await one('SELECT kind,mime,name,once,peer_uid FROM messages WHERE file=$1', [req.params.file]);
  if (!r || r.once) return res.sendStatus(404);
  const peerUid = r.peer_uid || 'her';
  if (s.role !== 'admin' && normUid(s.uid) !== peerUid) return res.sendStatus(404);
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
  if (next) emitToThread(next.peer_uid || 'her', 'upd', await msgForEmit(next));
}
const snapFor = async (id, sess) => {
  const r = await getRow(id);
  if (!r || !r.once) return null;
  const peerUid = r.peer_uid || 'her';
  if (sess.role !== 'admin' && normUid(sess.uid) !== peerUid) return null;
  if (r.sender === sess.role) return null;
  return r;
};
app.post('/api/snap/:id/open', auth, asyncHandler(async (req, res) => {
  const r = await snapFor(+req.params.id, req.sess);
  if (!r || !r.file) return res.sendStatus(404);
  if (r.viewed) return res.sendStatus(410);
  await q('UPDATE messages SET viewed=$1 WHERE id=$2', [Date.now(), r.id]);
  const next = await getRow(r.id);
  if (next) emitToThread(next.peer_uid || 'her', 'upd', await msgForEmit(next));
  res.json({ kind: r.kind });
}));
app.get('/snap/:id', asyncHandler(async (req, res) => {
  const s = getSession(req.query.t || req.get('x-token'));
  if (!s) return res.sendStatus(401);
  const r = await snapFor(+req.params.id, s);
  if (!r || !r.file || !r.viewed) return res.sendStatus(404);
  if (Date.now() - Number(r.viewed) > SNAP_WINDOW) {
    await burnSnap(r);
    return res.sendStatus(410);
  }
  const f = await one('SELECT mime,data FROM files WHERE name=$1', [r.file]);
  if (!f) return res.sendStatus(404);
  noStore(res);
  res.set('Content-Type', f.mime || r.mime || 'application/octet-stream');
  res.send(f.data);
}));
app.post('/api/snap/:id/done', auth, asyncHandler(async (req, res) => {
  const r = await snapFor(+req.params.id, req.sess);
  if (r && r.viewed) await burnSnap(r);
  res.sendStatus(204);
}));

app.use((req, res) => res.sendStatus(404));
app.use((err, req, res, next) => { // eslint-disable-line no-unused-vars
  console.error(err);
  res.sendStatus(500);
});

// ---------- sockets / realtime ----------
const scopedPeerUid = (socket, data) => {
  if (socket.data.role === 'admin') {
    const fromData = data && typeof data === 'object' ? (data.peerUid || data.uid) : null;
    return normUid(fromData) || normUid(socket.data.peerUid) || null;
  }
  return normUid(socket.data.uid) || null;
};

const emitSettings = async (uid) => {
  const n = normUid(uid);
  if (!n) return;
  const settings = await getPeerSettings(n);
  emitToThread(n, 'settings', { settings, peerUid: n });
};

const loadThreadMessages = async (uid, role, cleared) => {
  // Legacy-key fallback when uid is 'her': include old rows with peer_uid NULL/'her'
  let rows;
  if (uidIsHer(uid)) {
    rows = (await q('SELECT ' + MSG_COLS + ' FROM messages WHERE (peer_uid=$1 OR peer_uid IS NULL) AND created>$2 ORDER BY id', [uid, cleared])).rows;
  } else {
    rows = (await q('SELECT ' + MSG_COLS + ' FROM messages WHERE peer_uid=$1 AND created>$2 ORDER BY id', [uid, cleared])).rows;
  }
  const messages = [];
  for (const r of rows) messages.push(await msgForEmit(r));
  return messages;
};

io.use((socket, next) => {
  const s = getSession(socket.handshake.auth && socket.handshake.auth.token);
  if (!s) return next(new Error('auth'));
  socket.data.role = s.role;
  socket.data.uid = s.uid || (s.role === 'admin' ? 'admin' : null);
  socket.data.name = s.name || '';
  next();
});

const sockSafe = fn => (...args) => Promise.resolve(fn(...args)).catch(err => console.error('Socket error:', err));

io.on('connection', socket => {
  const role = socket.data.role;
  const sessUid = socket.data.uid;

  if (role === 'admin') {
    socket.join(adminRoom);
    onlineAdmins.count++;
    for (const uid of onlineUsers.keys()) emitPresenceFor(uid);
    socket.emit('admin:ready', { role: 'admin', uid: 'admin' });
    // Legacy/default: open the main "her" thread so older clients work.
    emitInitForPeer('her', socket).catch(err => console.error('Admin init error:', err));
  } else {
    const uid = normUid(sessUid);
    if (!uid) { socket.disconnect(true); return; }
    socket.join(peerRoom(uid));
    socket.data.peerUid = uid;
    onlineUsers.set(uid, (onlineUsers.get(uid) || 0) + 1);
    emitPresenceFor(uid);

    (async () => {
      const cleared = await getSetting('cleared:user:' + uid, uidIsHer(uid) ? await getSetting('cleared:her', 0) : 0);
      const messages = await loadThreadMessages(uid, 'her', cleared);
      const settings = await getPeerSettings(uid);
      socket.emit('init', {
        role: 'her',
        uid,
        peerUid: uid,
        peerName: 'Admin',
        messages,
        settings,
        online: { admin: onlineAdmins.count > 0, her: userOnline(uid), user: userOnline(uid), peer: onlineAdmins.count > 0 },
      });
    })().catch(err => console.error('Init error:', err));
  }

  const emitInitForPeer = async (peerUid, targetSocket) => {
    const uid = normUid(peerUid);
    if (!uid) return;
    let user = await getUserByUid(uid);
    if (!user) {
      if (uidIsHer(uid)) {
        // Legacy/default thread must always be openable for admin (older UI has no directory).
        const profileHer = await getSetting('profile:her', {});
        const themeHer = await getSetting('theme:her', {});
        const seededName = (profileHer && profileHer.name) || (themeHer && themeHer.name) || 'User 1';
        const seededCode = (typeof HER_CODE === 'string' && HER_CODE.trim()) ? HER_CODE.trim() : 'rzu&nvd';
        try {
          await q(
            `INSERT INTO users(uid,code,name,created) VALUES($1,$2,$3,$4)
             ON CONFLICT (uid) DO UPDATE SET code = COALESCE(users.code, EXCLUDED.code), name = COALESCE(users.name, EXCLUDED.name)`,
            ['her', seededCode, String(seededName).slice(0, 40), Date.now()]
          );
        } catch (e) {}
        user = await getUserByUid('her') || { uid: 'her', code: seededCode, name: String(seededName).slice(0, 40), created: Date.now() };
      } else {
        if (role === 'admin') targetSocket.emit('error_msg', { error: 'User not found' });
        return;
      }
    }
    targetSocket.data.peerUid = uid;
    const cleared = await getSetting('cleared:admin:' + uid, uidIsHer(uid) ? await getSetting('cleared:admin', 0) : 0);
    const messages = await loadThreadMessages(uid, 'admin', cleared);
    const settings = await getPeerSettings(uid);
    targetSocket.emit('init', {
      role: 'admin',
      uid: 'admin',
      peerUid: uid,
      peerName: user.name || 'User 1',
      peerCode: user.code,
      messages,
      settings,
      online: { admin: onlineAdmins.count > 0, her: userOnline(uid), user: userOnline(uid), peer: userOnline(uid) },
    });
    emitPresenceFor(uid);
  };

  socket.on('admin:open_thread', sockSafe(async (data) => {
    if (role !== 'admin') return;
    const uid = normUid(data && (data.uid || data.peerUid));
    if (!uid) return;
    await emitInitForPeer(uid, socket);
  }));
  // Backward-compat
  socket.on('join', sockSafe(async (data) => {
    if (role !== 'admin') return;
    const uid = normUid(data && (data.uid || data.peerUid));
    if (!uid) return;
    await emitInitForPeer(uid, socket);
  }));

  socket.on('disconnect', () => {
    if (role === 'admin') {
      onlineAdmins.count = Math.max(0, onlineAdmins.count - 1);
      for (const uid of onlineUsers.keys()) emitPresenceFor(uid);
      const peerUid = normUid(socket.data.peerUid);
      if (peerUid) socket.to(peerRoom(peerUid)).emit('call:end', { from: 'admin', reason: 'disconnect', peerUid });
    } else {
      const uid = normUid(sessUid);
      if (uid) {
        const n = Math.max(0, (onlineUsers.get(uid) || 1) - 1);
        if (n === 0) onlineUsers.delete(uid); else onlineUsers.set(uid, n);
        emitPresenceFor(uid);
        socket.to(adminRoom).emit('call:end', { from: 'her', reason: 'disconnect', peerUid: uid });
      }
    }
  });

  socket.on('send', sockSafe(async data => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? 'her' : null);
    if (!peerUid) { if (role === 'admin') socket.emit('error_msg', { error: 'Select a user first' }); return; }
    if (role === 'admin' && !(await getUserByUid(peerUid))) return socket.emit('error_msg', { error: 'User not found' });

    let text = '', replyTo = null, sticker = null, gif = null;
    if (typeof data === 'string') text = data;
    else if (data && typeof data === 'object') {
      text = String(data.text || '');
      replyTo = Number.isInteger(data.replyTo) ? data.replyTo : null;
      sticker = typeof data.sticker === 'string' ? data.sticker.slice(0, 16) : null;
      gif = typeof data.gif === 'string' ? data.gif.slice(0, 500) : null;
    }
    if (sticker) { await createMessage(role, peerUid, { kind: 'sticker', body: sticker, replyTo }); return; }
    if (gif && /^https?:\/\//i.test(gif)) { await createMessage(role, peerUid, { kind: 'gif', body: gif, replyTo }); return; }
    text = text.trim().slice(0, 4000);
    if (text) await createMessage(role, peerUid, { kind: 'text', body: text, replyTo });
  }));

  socket.on('typing', (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    if (role === 'admin') socket.to(peerRoom(peerUid)).emit('typing', { role, peerUid });
    else socket.to(adminRoom).emit('typing', { role, peerUid });
  });

  socket.on('seen', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    const id = (data && typeof data === 'object') ? data.id : data;
    if (!Number.isInteger(id)) return;
    const key = 'seen:' + (role === 'admin' ? 'admin' : 'user') + ':' + peerUid;
    const legacyKey = uidIsHer(peerUid) ? ('seen:' + role) : null;
    const cur = await getSetting(key, legacyKey ? await getSetting(legacyKey, 0) : 0);
    if (id <= cur) return;
    await setSetting(key, id);
    if (legacyKey) await setSetting(legacyKey, id);
    emitToThread(peerUid, 'seen', { role, id, peerUid });
  }));

  socket.on('like', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    const id = (data && typeof data === 'object') ? data.id : data;
    if (!peerUid || !Number.isInteger(id)) return;
    const r = await one('SELECT id,likes,peer_uid FROM messages WHERE id=$1 AND peer_uid=$2', [id, peerUid]);
    if (!r) return;
    const likes = new Set(parseLikes(r.likes));
    const shouldLike = (data && typeof data === 'object' && typeof data.on === 'boolean') ? data.on : !likes.has(role);
    if (shouldLike) likes.add(role); else likes.delete(role);
    await q('UPDATE messages SET likes=$1 WHERE id=$2', [JSON.stringify([...likes]), id]);
    const next = await getRow(id);
    if (next) emitToThread(peerUid, 'upd', await msgForEmit(next));
  }));

  socket.on('save', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    const id = (data && typeof data === 'object') ? data.id : data;
    if (!peerUid || !Number.isInteger(id)) return;
    const r = await one('SELECT ' + MSG_COLS + ' FROM messages WHERE id=$1 AND peer_uid=$2', [id, peerUid]);
    if (!r || r.once) return;
    const d = await getSetting('disappear:' + peerUid, uidIsHer(peerUid) ? await getSetting('disappear', 0) : 0);
    const nextSaved = (data && typeof data === 'object' && typeof data.on === 'boolean') ? (data.on ? 1 : 0) : (r.saved ? 0 : 1);
    if (nextSaved) await q('UPDATE messages SET saved=1, expires=NULL WHERE id=$1', [id]);
    else await q('UPDATE messages SET saved=0, expires=$1 WHERE id=$2', [d ? Date.now() + d : null, id]);
    const next = await getRow(id);
    if (next) emitToThread(peerUid, 'upd', await msgForEmit(next));
  }));

  socket.on('unsend', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    const id = (data && typeof data === 'object') ? data.id : data;
    if (!peerUid || !Number.isInteger(id)) return;
    const r = await one('SELECT ' + MSG_COLS + ' FROM messages WHERE id=$1 AND peer_uid=$2', [id, peerUid]);
    if (!r) return;
    await q('DELETE FROM messages WHERE id=$1', [id]);
    if (r.file) await removeFiles([r.file]);
    emitToThread(peerUid, 'del', { ids: [id], peerUid });
    emitToThread(peerUid, 'removed', [id]); // compat
  }));

  socket.on('deleteMany', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    const ids = Array.isArray((data && data.ids) || data) ? ((data && data.ids) || data) : [];
    const clean = [...new Set(ids.filter(Number.isInteger))].slice(0, 200);
    if (!clean.length) return;
    const rows = (await q('SELECT ' + MSG_COLS + ' FROM messages WHERE id = ANY($1::int[]) AND peer_uid=$2', [clean, peerUid])).rows;
    if (!rows.length) return;
    const delIds = rows.map(r => r.id);
    await removeFiles(rows.map(r => r.file));
    await q('DELETE FROM messages WHERE id = ANY($1::int[])', [delIds]);
    emitToThread(peerUid, 'del', { ids: delIds, peerUid });
    emitToThread(peerUid, 'removed', delIds); // compat
  }));

  socket.on('edit', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid || !data || !Number.isInteger(data.id) || typeof data.text !== 'string') return;
    const r = await one('SELECT ' + MSG_COLS + ' FROM messages WHERE id=$1 AND peer_uid=$2', [data.id, peerUid]);
    if (!r || r.sender !== role || r.kind !== 'text' || r.once) return;
    const text = data.text.trim().slice(0, 4000);
    if (!text) return;
    await q('UPDATE messages SET body=$1, edited=1 WHERE id=$2', [text, data.id]);
    const next = await getRow(data.id);
    if (next) emitToThread(peerUid, 'upd', await msgForEmit(next));
  }));

  socket.on('forward', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid || !data || !Array.isArray(data.ids)) return;
    const ids = data.ids.filter(Number.isInteger).slice(0, 100);
    for (const id of ids) {
      const r = await one('SELECT ' + MSG_COLS + ' FROM messages WHERE id=$1 AND peer_uid=$2', [id, peerUid]);
      if (!r || r.once) continue;
      if (r.kind === 'text') {
        if (r.body) await createMessage(role, peerUid, { kind: 'text', body: r.body, forwarded: true });
      } else if (r.kind === 'sticker' || r.kind === 'gif' || r.kind === 'call') {
        if (r.body) await createMessage(role, peerUid, { kind: r.kind, body: r.body, forwarded: true });
      } else if (r.file) {
        // copy the file so the forwarded message has its own backing
        const f = await one('SELECT mime,data FROM files WHERE name=$1', [r.file]);
        if (f) {
          const nf = crypto.randomBytes(16).toString('hex') + safeExt(r.file);
          await addFile(nf, f.mime, f.data);
          await createMessage(role, peerUid, { kind: r.kind, file: nf, name: r.name, mime: r.mime, forwarded: true });
        }
      }
    }
  }));

  // "Clear conversation": only hides messages for this role (they stay for the other).
  socket.on('clear', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    const key = 'cleared:' + (role === 'admin' ? 'admin' : 'user') + ':' + peerUid;
    await setSetting(key, Date.now());
    if (uidIsHer(peerUid)) await setSetting('cleared:' + role, Date.now());
    socket.emit('cleared', { peerUid });
  }));

  socket.on('disappear', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    const v = (data && typeof data === 'object' && 'value' in data) ? data.value : data;
    if (!DISAPPEAR.includes(v)) return;
    await setSetting('disappear:' + peerUid, v);
    if (uidIsHer(peerUid)) await setSetting('disappear', v);
    await emitSettings(peerUid);
  }));

  socket.on('theme', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    const t = (data && typeof data.theme === 'object') ? data.theme : (data && typeof data === 'object' ? data : {});
    const cur = (await getPeerSettings(peerUid)).themes[role === 'admin' ? 'admin' : 'user'] || {};
    const next = {
      color: typeof t.color === 'string' && /^#[0-9a-f]{3,8}$/i.test(t.color) ? t.color : (cur.color || (role === 'admin' ? '#1e90ff' : '#ff3b81')),
      wp: Number.isInteger(t.wp) && t.wp >= 0 && t.wp < WP_COUNT ? t.wp : (cur.wp || 0),
      icon: typeof t.icon === 'string' ? t.icon.slice(0, 8) : (cur.icon || ''),
      name: typeof t.name === 'string' ? t.name.slice(0, 30) : (cur.name || ''),
    };
    const key = 'theme:' + (role === 'admin' ? 'admin' : 'user') + ':' + peerUid;
    await setSetting(key, next);
    if (uidIsHer(peerUid)) await setSetting('theme:' + role, next);
    await emitSettings(peerUid);
  }));

  socket.on('profile', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    const p = (data && typeof data.profile === 'object') ? data.profile : (data && typeof data === 'object' ? data : {});
    const profileKey = role === 'admin'
      ? (peerUid === 'her' ? 'admin' : ('admin:' + peerUid))
      : (peerUid === 'her' ? 'her' : ('user:' + peerUid));
    const cur = await getProfile(profileKey, role === 'admin' ? 'Admin' : 'User');
    const next = {
      name: typeof p.name === 'string' ? p.name.trim().slice(0, 40) : (cur.name || ''),
      about: typeof p.about === 'string' ? p.about.trim().slice(0, 120) : (cur.about || ''),
      avatar: typeof p.avatar === 'string' && (p.avatar === '' || AVATAR_RE.test(p.avatar)) ? p.avatar : (cur.avatar || ''),
    };
    await setSetting('profile:' + profileKey, next);
    if (uidIsHer(peerUid)) await setSetting('profile:' + role, next);
    await emitSettings(peerUid);
  }));

  // ---- WebRTC signaling (scoped to thread) ----
  const callTarget = (peerUid) => role === 'admin' ? peerRoom(peerUid) : adminRoom;
  socket.on('call:offer', (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid || !data) return;
    socket.to(callTarget(peerUid)).emit('call:offer', { from: role, mode: data.mode === 'video' ? 'video' : 'audio', sdp: data.sdp || null, peerUid });
  });
  socket.on('call:answer', (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid || !data) return;
    socket.to(callTarget(peerUid)).emit('call:answer', { from: role, sdp: data.sdp || null, peerUid });
  });
  socket.on('call:ice-candidate', (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid || !data) return;
    socket.to(callTarget(peerUid)).emit('call:ice-candidate', { from: role, candidate: data.candidate || null, peerUid });
  });
  socket.on('call:end', (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    socket.to(callTarget(peerUid)).emit('call:end', { from: role, reason: data && data.reason ? String(data.reason) : 'hangup', peerUid });
  });
  socket.on('call:reject', (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    socket.to(callTarget(peerUid)).emit('call:reject', { from: role, reason: data && data.reason ? String(data.reason) : 'declined', peerUid });
  });
  socket.on('call:missed', sockSafe(async (data) => {
    const peerUid = scopedPeerUid(socket, data) || (role === 'admin' ? normUid(socket.data.peerUid) : normUid(socket.data.uid));
    if (!peerUid) return;
    const mode = data && data.mode === 'video' ? 'video' : 'audio';
    const body = mode === 'video' ? 'Missed video call' : 'Missed voice call';
    await createMessage(role, peerUid, { kind: 'call', body, forwarded: 0 });
  }));
});


// ---------- retention / cleanup ----------
let cleaning = false;
setInterval(async () => {
  if (cleaning) return;
  cleaning = true;
  try {
    const now = Date.now();

    // Burn view-once snaps whose open window expired.
    const stale = (await q('SELECT * FROM messages WHERE once=1 AND viewed IS NOT NULL AND viewed < $1 AND file IS NOT NULL', [now - SNAP_WINDOW])).rows;
    for (const r of stale) await burnSnap(r);

    // Delete expired disappearing messages and their files (per-thread emits).
    const expired = (await q('SELECT id,file,peer_uid FROM messages WHERE expires IS NOT NULL AND expires <= $1', [now])).rows;
    if (expired.length) {
      await removeFiles(expired.map(r => r.file));
      const byPeer = new Map();
      for (const r of expired) {
        const uid = r.peer_uid || 'her';
        if (!byPeer.has(uid)) byPeer.set(uid, []);
        byPeer.get(uid).push(r.id);
      }
      const ids = expired.map(r => r.id);
      await q('DELETE FROM messages WHERE id = ANY($1::int[])', [ids]);
      for (const [uid, delIds] of byPeer.entries()) {
        emitToThread(uid, 'del', { ids: delIds, peerUid: uid });
        emitToThread(uid, 'removed', delIds); // compat
      }
    }
  } catch (e) {
    console.error('Cleanup error:', e);
  } finally {
    cleaning = false;
  }
}, 15000);

initDb().then(() => {
  server.listen(PORT, () => console.log('Private chat running on http://localhost:' + PORT));
}).catch(err => {
  console.error('Database init failed:', err);
  process.exit(1);
});
