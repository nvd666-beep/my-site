require('dotenv').config();
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');
const Database = require('better-sqlite3');
const multer = require('multer');

// ---------- config ----------
const PORT = process.env.PORT || 3000;
const HER_CODE = process.env.HER_CODE || 'rzu&nvd';
const ADMIN_CODE = process.env.ADMIN_CODE;
if (!ADMIN_CODE || ADMIN_CODE === HER_CODE) {
  console.error('Set an ADMIN_CODE in .env that is different from HER_CODE.');
  process.exit(1);
}
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const UP = path.join(DATA, 'uploads');
fs.mkdirSync(UP, { recursive: true });

const DISAPPEAR = [1000, 3600000, 172800000, 604800000, 2592000000, 0]; // 1s,1h,2d,7d,1mo,off
const ICONS = ['ðŸ’¬', 'ðŸ’œ', 'ðŸŒ™', 'â­', 'ðŸ”¥', 'ðŸ¦‹', 'ðŸŒ¸', 'ðŸ±'];
const WP_COUNT = 6;
const SNAP_WINDOW = 60 * 1000; // a view-once snap can be loaded for 60s after it is opened
const DEF_THEME = {
  admin: { color: '#1e90ff', wp: 0, icon: 'ðŸ’¬', name: '' },
  her: { color: '#ff4d8d', wp: 0, icon: 'ðŸ’œ', name: '' },
};
const otherRole = r => (r === 'admin' ? 'her' : 'admin');

// ---------- database ----------
const db = new Database(path.join(DATA, 'chat.db'));
db.exec(`
CREATE TABLE IF NOT EXISTS messages(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  sender TEXT NOT NULL, kind TEXT NOT NULL, body TEXT,
  file TEXT, name TEXT, mime TEXT,
  created INTEGER NOT NULL, expires INTEGER,
  once INTEGER DEFAULT 0, viewed INTEGER, likes TEXT DEFAULT '[]', saved INTEGER DEFAULT 0,
  reply_to INTEGER, edited INTEGER DEFAULT 0, forwarded INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT NOT NULL);
`);
for (const sql of [
  'ALTER TABLE messages ADD COLUMN once INTEGER DEFAULT 0',
  'ALTER TABLE messages ADD COLUMN viewed INTEGER',
  "ALTER TABLE messages ADD COLUMN likes TEXT DEFAULT '[]'",
  'ALTER TABLE messages ADD COLUMN saved INTEGER DEFAULT 0',
  'ALTER TABLE messages ADD COLUMN reply_to INTEGER',
  'ALTER TABLE messages ADD COLUMN edited INTEGER DEFAULT 0',
  'ALTER TABLE messages ADD COLUMN forwarded INTEGER DEFAULT 0',
]) { try { db.exec(sql); } catch (e) { /* column already there */ } }

const getSetting = (k, d) => {
  const r = db.prepare('SELECT v FROM settings WHERE k=?').get(k);
  return r ? JSON.parse(r.v) : d;
};
const setSetting = (k, v) =>
  db.prepare('INSERT INTO settings(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v').run(k, JSON.stringify(v));
const DEF_PROFILE = { name: '', about: '', avatar: '' };
const getProfile = role => {
  const p = Object.assign({}, DEF_PROFILE, getSetting('profile:' + role, {}));
  // keep backward compat with theme name
  const t = getSetting('theme:' + role, {});
  if (!p.name && t.name) p.name = t.name;
  return p;
};
const publicSettings = () => ({
  disappear: getSetting('disappear', 0),
  themes: {
    admin: Object.assign({}, DEF_THEME.admin, getSetting('theme:admin', {})),
    her: Object.assign({}, DEF_THEME.her, getSetting('theme:her', {})),
  },
  profiles: {
    admin: getProfile('admin'),
    her: getProfile('her'),
  },
  seen: { admin: getSetting('seen:admin', 0), her: getSetting('seen:her', 0) },
});
const getRow = id => db.prepare('SELECT * FROM messages WHERE id=?').get(id);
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
const msgForEmit = r => {
  const m = rowToMsg(r);
  if (r.reply_to) m.reply = replyInfo(r.reply_to);
  return m;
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
app.use(express.json({ limit: '10kb' }));
app.use(express.static(path.join(__dirname, 'public')));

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
  if (safeEq(code, ADMIN_CODE)) role = 'admin';
  else if (safeEq(code, HER_CODE)) role = 'her';
  if (!role) return res.sendStatus(401);
  res.json({ token: newSession(role), role });
});

app.post('/api/exit', (req, res) => {
  sessions.delete(req.get('x-token'));
  res.sendStatus(204);
});

// ---------- media: stored on the server only, never cached by the browser ----------
const IMG = /^image\/(png|jpe?g|gif|webp)$/;
const VID = /^video\/(mp4|webm|quicktime)$/;
const AUD = /^audio\/(webm|ogg|mp4|mpeg|mp3|wav|aac|m4a|x-m4a)$/;
const FILE_RE = /^[a-f0-9]{32}(\.[a-z0-9]{1,8})?$/;
const upload = multer({
  storage: multer.diskStorage({
    destination: UP,
    filename: (req, file, cb) => {
      let ext = path.extname(file.originalname).toLowerCase().replace(/[^.a-z0-9]/g, '').slice(0, 9);
      if (ext === '.') ext = '';
      cb(null, crypto.randomBytes(16).toString('hex') + ext);
    },
  }),
  limits: { fileSize: 50 * 1024 * 1024, files: 1 },
});
const noStore = res => res.set({ 'Cache-Control': 'no-store, private', Pragma: 'no-cache' });

app.post('/api/upload', auth, (req, res) => {
  upload.single('file')(req, res, err => {
    if (err || !req.file) return res.status(400).send('Upload failed (max 50 MB).');
    const f = req.file;
    const kind = IMG.test(f.mimetype) ? 'img' : VID.test(f.mimetype) ? 'vid' : AUD.test(f.mimetype) ? 'aud' : 'file';
    const replyTo = req.body && /^\d+$/.test(String(req.body.replyTo)) ? +req.body.replyTo : null;
    createMessage(req.sess.role, {
      kind,
      file: f.filename,
      name: String(f.originalname).slice(0, 120),
      mime: kind === 'file' ? 'application/octet-stream' : f.mimetype,
      once: (kind === 'img' || kind === 'vid') && req.body && req.body.once === '1' ? 1 : 0,
      replyTo,
    });
    res.sendStatus(204);
  });
});

app.post('/api/avatar', auth, (req, res) => {
  upload.single('file')(req, res, err => {
    if (err || !req.file) return res.status(400).send('Upload failed (max 50 MB).');
    if (!IMG.test(req.file.mimetype)) { fs.unlink(path.join(UP, req.file.filename), () => {}); return res.status(400).send('Avatar must be an image.'); }
    const role = req.sess.role;
    const prev = getProfile(role);
    if (prev.avatar && prev.avatar !== req.file.filename) fs.unlink(path.join(UP, prev.avatar), () => {});
    const next = Object.assign({}, prev, { avatar: req.file.filename });
    setSetting('profile:' + role, next);
    io.emit('settings', publicSettings());
    res.json({ avatar: req.file.filename });
  });
});

app.get('/media/:file', (req, res) => {
  if (!getSession(req.query.t || req.get('x-token'))) return res.sendStatus(401);
  if (!FILE_RE.test(req.params.file)) return res.sendStatus(404);
  const r = db.prepare('SELECT * FROM messages WHERE file=?').get(req.params.file);
  let allowed = false, mime = 'application/octet-stream', name = 'file', kind = 'file';
  if (r && !r.once) { allowed = true; mime = r.mime; name = r.name || 'file'; kind = r.kind; }
  else {
    const ap = [getProfile('admin').avatar, getProfile('her').avatar];
    if (ap.includes(req.params.file)) { allowed = true; mime = 'image/jpeg'; kind = 'img'; }
  }
  if (!allowed) return res.sendStatus(404);
  noStore(res);
  const fpath = path.join(UP, req.params.file);
  if (kind === 'file') {
    res.attachment(name);
    res.set('Content-Type', 'application/octet-stream');
  } else {
    // detect mime from extension for avatars
    if (!r) {
      const ext = path.extname(req.params.file).toLowerCase();
      mime = ext === '.png' ? 'image/png' : ext === '.webp' ? 'image/webp' : ext === '.gif' ? 'image/gif' : 'image/jpeg';
    }
    res.set('Content-Type', mime);
  }
  res.sendFile(req.params.file, { root: UP, cacheControl: false, etag: false, lastModified: false });
});

// ---------- view-once snaps ----------
function burnSnap(r) {
  if (r.file) fs.unlink(path.join(UP, r.file), () => {});
  db.prepare('UPDATE messages SET file=NULL WHERE id=?').run(r.id);
  io.emit('upd', msgForEmit(getRow(r.id)));
}
const snapFor = (id, role) => {
  const r = getRow(id);
  return r && r.once && r.sender !== role ? r : null;
};
app.post('/api/snap/:id/open', auth, (req, res) => {
  const r = snapFor(+req.params.id, req.sess.role);
  if (!r || !r.file) return res.sendStatus(404);
  if (r.viewed) return res.sendStatus(410);
  db.prepare('UPDATE messages SET viewed=? WHERE id=?').run(Date.now(), r.id);
  io.emit('upd', msgForEmit(getRow(r.id)));
  res.json({ kind: r.kind });
});
app.get('/snap/:id', (req, res) => {
  const s = getSession(req.query.t);
  if (!s) return res.sendStatus(401);
  const r = snapFor(+req.params.id, s.role);
  if (!r || !r.file || !r.viewed || Date.now() - r.viewed > SNAP_WINDOW) return res.sendStatus(403);
  noStore(res);
  res.set('Content-Type', r.mime);
  res.sendFile(r.file, { root: UP, cacheControl: false, etag: false, lastModified: false });
});
app.post('/api/snap/:id/done', auth, (req, res) => {
  const r = snapFor(+req.params.id, req.sess.role);
  if (r && r.file && r.viewed) burnSnap(r);
  res.sendStatus(204);
});

// ---------- messages ----------
function replyInfo(id) {
  if (!id) return null;
  const r = getRow(id);
  if (!r) return null;
  return { id: r.id, sender: r.sender, kind: r.kind, body: r.body, name: r.name };
}
function createMessage(sender, o) {
  const d = getSetting('disappear', 0);
  const now = Date.now();
  const replyTo = (o.replyTo && getRow(o.replyTo)) ? o.replyTo : null;
  const info = db
    .prepare('INSERT INTO messages(sender,kind,body,file,name,mime,created,expires,once,reply_to,forwarded) VALUES(?,?,?,?,?,?,?,?,?,?,?)')
    .run(sender, o.kind, o.body || null, o.file || null, o.name || null, o.mime || null, now, d ? now + d : null, o.once || 0, replyTo, o.forwarded ? 1 : 0);
  const msg = msgForEmit(getRow(info.lastInsertRowid));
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
    body: JSON.stringify({ chat_id: C, text: 'ðŸ”” New message on the site' }),
  }).catch(() => {});
}

// ---------- sockets ----------
const online = { admin: 0, her: 0 };
const sendPresence = () => io.emit('presence', { admin: online.admin > 0, her: online.her > 0 });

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

  const cleared = getSetting('cleared:' + role, 0);
  socket.emit('init', {
    role,
    messages: db.prepare('SELECT * FROM messages WHERE created>? ORDER BY id').all(cleared).map(r => {
      const m = rowToMsg(r);
      if (r.reply_to) m.reply = replyInfo(r.reply_to);
      return m;
    }),
    settings: publicSettings(),
    online: { admin: online.admin > 0, her: online.her > 0 },
  });

  socket.on('disconnect', () => { online[role] = Math.max(0, online[role] - 1); sendPresence(); socket.to('r:' + otherRole(role)).emit('call:end', { from: role, reason: 'disconnect' }); });

  socket.on('send', data => {
    let text = '', replyTo = null, sticker = null, gif = null;
    if (typeof data === 'string') text = data;
    else if (data && typeof data === 'object') {
      text = String(data.text || '');
      replyTo = Number.isInteger(data.replyTo) ? data.replyTo : null;
      sticker = typeof data.sticker === 'string' ? data.sticker.slice(0, 16) : null;
      gif = typeof data.gif === 'string' ? data.gif.slice(0, 500) : null;
    }
    if (sticker) { createMessage(role, { kind: 'sticker', body: sticker, replyTo }); return; }
    if (gif && /^https?:\/\//i.test(gif)) { createMessage(role, { kind: 'gif', body: gif, replyTo }); return; }
    text = text.trim().slice(0, 4000);
    if (text) createMessage(role, { kind: 'text', body: text, replyTo });
  });

  socket.on('typing', () => socket.broadcast.emit('typing', role));

  socket.on('seen', id => {
    if (!Number.isInteger(id) || id <= getSetting('seen:' + role, 0)) return;
    setSetting('seen:' + role, id);
    io.emit('seen', { role, id });
  });

  socket.on('like', id => {
    const r = Number.isInteger(id) && getRow(id);
    if (!r) return;
    let l = JSON.parse(r.likes || '[]');
    l = l.includes(role) ? l.filter(x => x !== role) : l.concat(role);
    db.prepare('UPDATE messages SET likes=? WHERE id=?').run(JSON.stringify(l), r.id);
    io.emit('upd', msgForEmit(getRow(r.id)));
  });

  // "Save in chat": a saved message is kept even when auto-delete is on.
  socket.on('save', id => {
    const r = Number.isInteger(id) && getRow(id);
    if (!r || r.once) return;
    const d = getSetting('disappear', 0);
    if (r.saved) db.prepare('UPDATE messages SET saved=0, expires=? WHERE id=?').run(d ? Date.now() + d : null, r.id);
    else db.prepare('UPDATE messages SET saved=1, expires=NULL WHERE id=?').run(r.id);
    io.emit('upd', msgForEmit(getRow(r.id)));
  });

  // Delete for everyone (any message in the chat).
  socket.on('unsend', id => {
    const r = Number.isInteger(id) && getRow(id);
    if (!r) return;
    db.prepare('DELETE FROM messages WHERE id=?').run(r.id);
    if (r.file) fs.unlink(path.join(UP, r.file), () => {});
    io.emit('removed', [r.id]);
  });

  socket.on('deleteMany', ids => {
    if (!Array.isArray(ids)) return;
    const del = db.prepare('DELETE FROM messages WHERE id=?');
    const removed = [];
    for (const id of ids.slice(0, 200)) {
      if (!Number.isInteger(id)) continue;
      const r = getRow(id);
      if (!r) continue;
      del.run(r.id);
      if (r.file) fs.unlink(path.join(UP, r.file), () => {});
      removed.push(r.id);
    }
    if (removed.length) io.emit('removed', removed);
  });

  socket.on('edit', data => {
    if (!data || !Number.isInteger(data.id) || typeof data.text !== 'string') return;
    const r = getRow(data.id);
    if (!r || r.sender !== role || r.kind !== 'text' || r.once) return;
    const text = data.text.trim().slice(0, 4000);
    if (!text) return;
    db.prepare('UPDATE messages SET body=?, edited=1 WHERE id=?').run(text, r.id);
    io.emit('upd', msgForEmit(getRow(r.id)));
  });

  socket.on('forward', data => {
    if (!data || !Array.isArray(data.ids)) return;
    const ids = data.ids.filter(Number.isInteger).slice(0, 100);
    for (const id of ids) {
      const r = getRow(id);
      if (!r || r.once) continue;
      if (r.kind === 'text') {
        if (r.body) createMessage(role, { kind: 'text', body: r.body, forwarded: true });
      } else if (r.file) {
        // copy the file so the forwarded message has its own backing
        const ext = path.extname(r.file);
        const nf = crypto.randomBytes(16).toString('hex') + ext;
        try {
          fs.copyFileSync(path.join(UP, r.file), path.join(UP, nf));
          createMessage(role, { kind: r.kind, file: nf, name: r.name, mime: r.mime, forwarded: true });
        } catch (e) { /* source missing, skip */ }
      }
    }
  });

  // "Clear conversation" hides history for this person only.
  socket.on('clear', () => {
    setSetting('cleared:' + role, Date.now());
    io.to('r:' + role).emit('cleared');
  });

  socket.on('disappear', v => {
    if (!DISAPPEAR.includes(v)) return;
    setSetting('disappear', v);
    io.emit('settings', publicSettings());
  });

  socket.on('theme', t => {
    if (!t || !/^#[0-9a-f]{6}$/i.test(t.color) || !ICONS.includes(t.icon)) return;
    const wp = Number.isInteger(t.wp) && t.wp >= 0 && t.wp < WP_COUNT ? t.wp : 0;
    const name = typeof t.name === 'string' ? t.name.trim().slice(0, 20) : '';
    setSetting('theme:' + role, { color: t.color, wp, icon: t.icon, name });
    // keep profile name in sync for backward compat
    const p = getProfile(role);
    if (name && p.name !== name) { p.name = name; setSetting('profile:' + role, p); }
    io.emit('settings', publicSettings());
  });

  socket.on('profile', data => {
    if (!data || typeof data !== 'object') return;
    const prev = getProfile(role);
    const name = typeof data.name === 'string' ? data.name.trim().slice(0, 30) : prev.name;
    const about = typeof data.about === 'string' ? data.about.trim().slice(0, 120) : prev.about;
    const next = { name, about, avatar: prev.avatar || '' };
    setSetting('profile:' + role, next);
    // also sync theme name
    const th = Object.assign({}, DEF_THEME[role], getSetting('theme:' + role, {}));
    th.name = name;
    setSetting('theme:' + role, th);
    io.emit('settings', publicSettings());
  });

  // ---- 1:1 WebRTC call signaling ----
  const fwdCall = (ev) => socket.on(ev, data => {
    if (!data || typeof data !== 'object') return;
    // only forward to the other role
    socket.to('r:' + otherRole(role)).emit(ev, Object.assign({}, data, { from: role }));
  });
  ['call:offer', 'call:answer', 'call:ice-candidate', 'call:reject', 'call:end'].forEach(fwdCall);
});

// Auto-delete: expired messages and their files are removed from the database AND the disk,
// and opened snaps whose 60-second viewing window passed are burned.
setInterval(() => {
  const now = Date.now();
  const rows = db.prepare('SELECT id,file FROM messages WHERE expires IS NOT NULL AND expires<=?').all(now);
  if (rows.length) {
    const del = db.prepare('DELETE FROM messages WHERE id=?');
    for (const r of rows) {
      del.run(r.id);
      if (r.file) fs.unlink(path.join(UP, r.file), () => {});
    }
    io.emit('removed', rows.map(r => r.id));
  }
  db.prepare('SELECT * FROM messages WHERE once=1 AND file IS NOT NULL AND viewed IS NOT NULL AND viewed<=?')
    .all(now - SNAP_WINDOW).forEach(burnSnap);
}, 500);

server.listen(PORT, () => console.log(`Running on http://localhost:${PORT}`));






