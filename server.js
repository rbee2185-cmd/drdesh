// شات قعدتنا — خادم Node.js واحد (Express + Socket.IO) للنشر على Render
// البيانات: Postgres عبر DATABASE_URL إن وُجد، وإلا ذاكرة مؤقتة (للتطوير فقط).
const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');

process.on('uncaughtException', e => console.error('uncaught', e));
process.on('unhandledRejection', e => console.error('unhandled', e));
const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 8 * 1024 * 1024, pingInterval: 25000, pingTimeout: 60000 });
app.disable('x-powered-by');
app.use((req,res,next)=>{res.set({'X-Content-Type-Options':'nosniff','X-Frame-Options':'SAMEORIGIN','Referrer-Policy':'same-origin','Permissions-Policy':'camera=(self), microphone=(self)','Strict-Transport-Security':'max-age=31536000; includeSubDomains','Content-Security-Policy':"default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob: https:; media-src 'self' data: blob: https:; connect-src 'self' ws: wss: https:; font-src 'self' data:; worker-src 'self' blob:; manifest-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'self'; form-action 'self'"});next()});
app.use(express.json({ limit: '8mb' }));
// توحيد العنوان: تحويل عنوان Render القديم نهائيًا إلى الدومين الرسمي (301) حتى تتجمع قوة الموقع عند محركات البحث في عنوان واحد.
// /health مستثنى حتى يضل فحص صحة Render شغال؛ UptimeRobot يراقب qaadtna.dpdns.org أصلًا فما بيتأثر.
app.use((req,res,next)=>{
  const host=(req.headers.host||'').split(':')[0].toLowerCase();
  if(host==='drdesh.onrender.com' && req.path!=='/health'){
    return res.redirect(301,'https://qaadtna.dpdns.org'+req.originalUrl);
  }
  next();
});
// إعدادات WebRTC ICE: بيانات TURN الخاصة بالموقع تأتي من متغيرات البيئة فقط
// (TURN_USERNAME / TURN_CREDENTIAL / TURN_URLS اختيارية) ولا تُكتب في الكود أبدًا.
// بدونها نرجع لبديل Open Relay العام (staticauth) بسرّه المشترك الموثّق رسميًا.
const STUN_SERVERS = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
  { urls: 'stun:stun.cloudflare.com:3478' },
];
const DEFAULT_TURN_URLS = [
  'turn:standard.relay.metered.ca:80',
  'turn:standard.relay.metered.ca:443',
  'turn:standard.relay.metered.ca:443?transport=tcp',
  'turns:standard.relay.metered.ca:443?transport=tcp',
];
function rtcConfig() {
  const username = (process.env.TURN_USERNAME || '').trim();
  const credential = (process.env.TURN_CREDENTIAL || '').trim();
  if (username && credential) {
    const urls = (process.env.TURN_URLS || '').split(',').map(s => s.trim()).filter(Boolean);
    return { source: 'env', iceServers: [...STUN_SERVERS, { urls: urls.length ? urls : DEFAULT_TURN_URLS, username, credential }] };
  }
  // coturn REST: username = وقت الانتهاء، credential = base64(HMAC-SHA1(secret, username))
  const user = Math.floor(Date.now() / 1000) + 6 * 3600 + ':qaadtna';
  const cred = crypto.createHmac('sha1', 'openrelayprojectsecret').update(user).digest('base64');
  const turn = u => ({ urls: u, username: user, credential: cred });
  return { source: 'fallback', iceServers: [...STUN_SERVERS,
    turn('turn:staticauth.openrelay.metered.ca:80'),
    turn('turn:staticauth.openrelay.metered.ca:443'),
    turn('turn:staticauth.openrelay.metered.ca:443?transport=tcp'),
    turn('turns:staticauth.openrelay.metered.ca:443?transport=tcp')] };
}
app.get('/api/rtc-config', (req, res) => {
  res.set('Cache-Control', 'no-store');
  res.json(rtcConfig());
});
app.use(express.static(path.join(__dirname, 'public')));
app.get('/old',(req,res)=>res.sendFile(path.join(__dirname,'public','old.html')));
app.get('/third',(req,res)=>res.sendFile(path.join(__dirname,'public','third.html')));
app.get('/admin',(req,res)=>res.sendFile(path.join(__dirname,'public','index.html')));
app.get('/health', (req, res) => res.json({ ok: true, up: process.uptime(), }));

const uid = () => crypto.randomUUID();
const now = () => Date.now();
const hash = (pw, salt) => crypto.scryptSync(pw, salt, 64).toString('hex');
const ROLES = { guest: 0, member: 1, moderator: 2, admin: 3, manager: 4 };
const ROLE_AR = { guest: 'زائر', member: 'عضو', moderator: 'مشرف', admin: 'إداري', manager: 'مدير عام' };

const DEFAULT_ROOMS = ['خيمة قعدتنا الرئيسية','فلسطين','العراق','الأردن','السعودية','مصر','الجزائر','سوريا','ليبيا','عمان','المغرب','اليمن','الإمارات','لبنان','قطر','الكويت','تونس','البحرين','غرفة إسلامية']
  .map((name, i) => ({ id: 'room-' + i, name, desc: i === 0 ? 'الغرفة العامة لكل الزوار' : 'غرفة ' + name, capacity: 1000, locked: false, voice: false }));

// ---------- طبقة البيانات ----------
const TABLES = ['members','rooms','messages','private_messages','gifts','reports','bans','admin_log','site_settings'];
const db = { members: [], rooms: [], messages: [], private_messages: [], gifts: [], reports: [], bans: [], admin_log: [], site_settings: [] };
let pool = null;
async function initDb() {
  if (process.env.DATABASE_URL) {
    const { Pool } = require('pg');
    pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: /localhost|127\.0\.0\.1/.test(process.env.DATABASE_URL) ? false : { rejectUnauthorized: false } });
    for (const t of TABLES) {
      await pool.query(`CREATE TABLE IF NOT EXISTS ${t} (id TEXT PRIMARY KEY, data JSONB NOT NULL, created_at TIMESTAMPTZ DEFAULT now())`);
      const r = await pool.query(`SELECT data FROM ${t} ORDER BY created_at ASC`);
      db[t] = r.rows.map(x => x.data);
    }
    console.log('Postgres connected via DATABASE_URL');
    if (process.env.MIGRATE_FROM_URL && !db.members.length) {
      try { const old = new Pool({ connectionString: process.env.MIGRATE_FROM_URL, ssl: { rejectUnauthorized: false } });
        for (const t of TABLES) { const r = await old.query(`SELECT data FROM ${t} ORDER BY created_at ASC`).catch(() => ({ rows: [] }));
          if (r.rows.length) { db[t] = r.rows.map(x => x.data); for (const row of db[t]) await pool.query(`INSERT INTO ${t} (id,data) VALUES ($1,$2) ON CONFLICT (id) DO UPDATE SET data=$2`, [row.id, JSON.stringify(row)]); } }
        await old.end(); console.log('Migration from old database complete'); } catch (e) { console.error('migration failed', e.message); }
    }
  } else {
    console.log('No DATABASE_URL: using in-memory storage (data resets on restart — dev only)');
  }
  if (!db.rooms.length) { db.rooms = DEFAULT_ROOMS.slice(); for (const r of db.rooms) persist('rooms', r); }
  if (db.site_settings.length && db.site_settings[0].siteName === 'شات دردش') { db.site_settings[0].siteName = 'شات قعدتنا'; persist('site_settings', db.site_settings[0]); }
  db.rooms.forEach(r => { if (r.name === 'خيمة دردش الرئيسية') { r.name = 'خيمة قعدتنا الرئيسية'; persist('rooms', r); } });
  if (!db.site_settings.length) { db.site_settings = [{ id: 'main', siteName: 'شات قعدتنا', announcement: '', rules: 'احترم الجميع، ممنوع الإساءة أو نشر الروابط المزعجة.' }]; persist('site_settings', db.site_settings[0]); }
  // استرجاع كلمة سر المدير: ضع MANAGER_RESET_PASSWORD في متغيرات Render ثم أعد النشر، واحذف المتغير بعد الدخول.
  if (process.env.MANAGER_RESET_PASSWORD) {
    const mgr = db.members.find(m => m.role === 'manager');
    if (mgr) { mgr.salt = crypto.randomBytes(16).toString('hex'); mgr.passHash = hash(process.env.MANAGER_RESET_PASSWORD, mgr.salt); persist('members', mgr); console.log('Manager password reset via MANAGER_RESET_PASSWORD'); }
  }
}
function persist(table, row) {
  if (!pool) return;
  pool.query(`INSERT INTO ${table} (id, data) VALUES ($1,$2) ON CONFLICT (id) DO UPDATE SET data=$2`, [row.id, JSON.stringify(row)]).catch(e => console.error('persist', table, e.message));
}
function unpersist(table, id) { if (pool) pool.query(`DELETE FROM ${table} WHERE id=$1`, [id]).catch(() => {}); }
function add(table, row) { db[table].push(row); persist(table, row); return row; }
function save(table, row) { persist(table, row); }
function remove(table, id) { db[table] = db[table].filter(r => r.id !== id); unpersist(table, id); }

// ---------- الحضور ----------
const online = new Map(); // socketId -> participant
const sessions = new Map(); // token -> participant snapshot
const adminSockets = new Map(); // socketId -> memberId (لوحة الإدارة فقط، ليست حضورًا بالغرف)
const replacedSockets = new Set(); // مقابس أُخرجت لأن الحساب فُتح من مكان آخر
const BOT_NAMES = ['أبو فهد','سارة','محمد','نور الهدى','خالد','ريم','عمر','ليلى','يوسف','هبة','سامر','دانا','كريم','منى','طارق','رنا','حسن','آية','بلال','سلمى','أبو سامر','نادية','فارس','جنى','زياد','رشا','عماد','هيا','باسل','لمى','رامي','شهد','وسام','تالا','نبيل','فرح','مازن','ديما','جاد','رولا'];
const BOT_MSGS = ['هلا بالجميع 👋','مساء الخير 🌙','كيفكم اليوم؟','منورين الغرفة ✨','هلا والله','شو الأخبار؟','أهلًا وسهلًا بالجميع','يسعد مساكم 🌹'];
let botsOn = true;
function botParticipants() { if (!botsOn) return []; const rooms = db.rooms.filter(r => !r.locked); if (!rooms.length) return [];
  return [{ id:'bot-mod', name:'🤖 روبوت المشرف', role:'moderator', gender:'', status:'يراقب الغرفة', avatar:'', points:0, color:'', roomId: rooms[0].id, bot:true }, ...BOT_NAMES.map((name, i) => ({ id: 'bot-' + i, name, role: 'member', gender: i % 2 ? 'أنثى' : 'ذكر', status: '', avatar: '', points: 500, color: i % 5 === 0 ? 'vip' : i % 3 === 0 ? 'green' : '', roomId: rooms[i % Math.min(rooms.length, 6)].id, bot: true }))]; }
setInterval(() => { if (!botsOn) return; const bots = botParticipants(); if (!bots.length) return;
  const bot = bots[Math.floor(Math.random() * bots.length)];
  const row = add('messages', { id: uid(), roomId: bot.roomId, fromId: bot.id, from: bot.name, role: bot.role, text: BOT_MSGS[Math.floor(Math.random() * BOT_MSGS.length)], color: '', at: now() });
  io.to(bot.roomId).emit('message', row); }, 25000);
function participants() { return [...online.values(), ...botParticipants()]; }
function liveInRoom(roomId) { const h = [...online.values()].find(p => p.live && p.roomId === roomId);
  return h ? { fromId: h.id, from: h.name, fromSocket: h.socketId, live: true } : null; }
function publicUser(p) { return { id: p.id, name: p.name, role: p.role, roleAr: ROLE_AR[p.role], gender: p.gender, status: p.status || '', avatar: p.avatar || '', points: p.points, color: p.color || '', roomId: p.roomId, muted: !!p.muted }; }
function roomCounts() { const c = {}; for (const p of participants()) if (p.roomId && !p.hidden) c[p.roomId] = (c[p.roomId] || 0) + 1; return c; }
function roomsPayload() { const c = roomCounts(); return [...db.rooms].sort((a,b)=>(a.sort||0)-(b.sort||0)).map(r => ({ id:r.id, name:r.name, desc:r.desc, capacity:r.capacity, locked:!!r.locked, voice:!!r.voice, sort:r.sort||0, hasPassword:!!r.password, online: c[r.id] || 0 })); }
function broadcastRooms() { io.emit('rooms', roomsPayload()); }
const ROLE_ORDER = { manager: 0, admin: 1, moderator: 2, member: 3, guest: 4 };
function expireColors(){const t=Date.now();for(const m of db.members){if(m.color&&m.colorUntil&&m.colorUntil<t){m.color='';m.colorUntil=0;save('members',m);const on=participants().find(x=>x.id===m.id);if(on)on.color='';}}}
function broadcastUsers(roomId) { expireColors(); io.to(roomId).emit('users', participants().filter(p => p.roomId === roomId && !p.hidden).sort((a,b)=>(ROLE_ORDER[a.role]-ROLE_ORDER[b.role]) || (({pink:0,green:1,vip:2}[a.color]??3)-({pink:0,green:1,vip:2}[b.color]??3)) || a.name.localeCompare(b.name,'ar')).map(publicUser)); }
function logAdmin(actor, action, target) { add('admin_log', { id: uid(), actor: actor.name, action, target: target || '', at: now() }); if (db.admin_log.length > 500) remove('admin_log', db.admin_log[0].id); }
function isBanned(name, ip) { return db.bans.some(b => (!b.until || b.until > Date.now()) && ((b.name && b.name === name) || (b.ip && ip && b.ip === ip))); }
const rateBuckets = new Map();
function rateOk(key, max, windowMs) { const t = Date.now(); const arr = (rateBuckets.get(key) || []).filter(x => t - x < windowMs); arr.push(t); rateBuckets.set(key, arr); return arr.length <= max; }
const RESERVED = /^(admin|administrator|manager|super|mod|moderator|owner|system|root|support|المدير|الادارة|الإدارة|المشرف|المالك)$/i;
function cleanName(n) { const v = String(n || '').trim().replace(/^[!#@👑⭐🛡️]+/u, '').replace(/[\u200B-\u200F\uFEFF]/g, '').slice(0, 24); return RESERVED.test(v) ? '' : v; }
// الزائر لا يُرفض إذا كان الاسم مستخدمًا الآن: نضيف 4 أرقام عشوائية (مثل احمد1234)
// ونعيد المحاولة حتى نجد اسمًا غير مستخدم وغير محظور. هذا للزوار فقط، لا للأعضاء.
function uniqueGuestName(name, ip) {
  const taken = new Set(participants().map(p => p.name));
  if (!taken.has(name)) return name;
  const base = Array.from(name).slice(0, 20).join('').trimEnd() || 'زائر';
  for (let i = 0; i < 100; i++) {
    const candidate = base + crypto.randomInt(1000, 10000);
    if (!taken.has(candidate) && !isBanned(candidate, ip)) return candidate;
  }
  for (let n = 1000; n < 10000; n++) {
    const candidate = base + n;
    if (!taken.has(candidate) && !isBanned(candidate, ip)) return candidate;
  }
  return base + crypto.randomInt(10000, 100000);
}

// ---------- الاتصال اللحظي ----------

setInterval(()=>{ participants().forEach(p=>{ if(p.muted&&p.mutedUntil&&p.mutedUntil<Date.now()){ p.muted=false; p.mutedUntil=0;
  io.to(p.socketId).emit('notify','انتهى وقت الكتم، تقدر تكتب هلق');
  if(p.roomId){ broadcastUsers(p.roomId); io.to(p.roomId).emit('admin-notice',`🔊 انتهى كتم ${p.name}`); } } }); },5000);

io.on('connection', (socket) => {
  const ip = socket.handshake.headers['x-forwarded-for']?.split(',')[0]?.trim() || socket.handshake.address;
  let me = null;
  const fail = (msg) => socket.emit('error-msg', msg);
  const needRole = (min) => me && ROLES[me.role] >= ROLES[min];

  // جلسة واحدة للحساب المسجل (عضو/مشرف/أدمن/مدير عام): أي دخول جديد أو تبويب
  // ثانٍ يُخرج الجلسة القديمة تلقائيًا ويلغي توكنها. الزوار غير مشمولين.
  function kickSocket(sid) {
    replacedSockets.add(sid); online.delete(sid); adminSockets.delete(sid);
    const s = io.sockets.sockets.get(sid);
    if (s) { s.emit('force-logout', 'تم تسجيل خروجك لأن حسابك فُتح من متصفح أو تبويب آخر'); setTimeout(() => s.disconnect(true), 300); }
  }
  function enter(participant) {
    const others = participant.memberId
      ? [...online.entries()].filter(([sid, p]) => sid !== socket.id && p.memberId === participant.memberId)
      : [];
    const otherAdmins = participant.memberId
      ? [...adminSockets.entries()].filter(([sid, mid]) => sid !== socket.id && mid === participant.memberId).map(([sid]) => sid)
      : [];
    me = participant; me.socketId = socket.id; me.ip = ip;
    if (!me.token) me.token = crypto.randomBytes(24).toString('hex');
    sessions.set(me.token, me);
    online.set(socket.id, me);
    socket.emit('entered', { me: publicUser(me), token: me.token, rooms: roomsPayload(), settings: db.site_settings[0], managerExists: db.members.some(m => m.role === 'manager') });
    for (const [sid, p] of others) {
      if (p !== participant && p.token) sessions.delete(p.token);
      kickSocket(sid);
      if (p !== participant && p.roomId) broadcastUsers(p.roomId);
    }
    for (const sid of otherAdmins) kickSocket(sid);
    broadcastRooms(); logAdmin(participant,'دخول الموقع',participant.role);
  }
  socket.on('resume', (token) => { const adminOnly=String(token||'').endsWith('|admin'); const saved = sessions.get(String(token || '').replace('|admin',''));
    if (!saved) return socket.emit('resume-failed');
    if (adminOnly) { // لوحة الإدارة لا تُخرج تبويب الشات، لكن لوحة قديمة لنفس الحساب تُغلق
      if (saved.memberId) for (const [sid, mid] of [...adminSockets.entries()]) if (sid !== socket.id && mid === saved.memberId) kickSocket(sid);
      me={...saved,socketId:socket.id,roomId:null}; if (saved.memberId) adminSockets.set(socket.id, saved.memberId);
      socket.emit('entered',{me:publicUser(me),rooms:roomsPayload(),settings:db.site_settings[0]}); return; }
    const roomId = saved.roomId; enter(saved);
    if (roomId) { const room = db.rooms.find(r => r.id === roomId); if (room) { socket.join(roomId); me.roomId = roomId;
      socket.emit('room-joined', { room: { id: room.id, name: room.name, voice: !!room.voice }, messages: db.messages.filter(m => m.roomId === roomId).slice(-100), live: liveInRoom(roomId) });
      broadcastUsers(roomId); } }
    broadcastRooms(); });
  socket.on('hello', () => socket.emit('hello', { settings: db.site_settings[0], rooms: roomsPayload(), managerExists: db.members.some(m => m.role === 'manager') }));

  socket.on('join-guest', ({ name, gender }) => { if(db.site_settings[0].entryMode==='members') return fail('الدخول للأعضاء فقط حاليًا'); if(db.site_settings[0].maintenance) return fail('الموقع تحت الصيانة حاليًا، ارجع بعد شوي');
    name = cleanName(name); if (!name) return fail('اكتب اسمًا مستعارًا');
    if (isBanned(name, ip)) return fail('هذا الاسم أو العنوان محظور من الإدارة');
    const requestedName = name;
    name = uniqueGuestName(name, ip);
    enter({ id: uid(), name, gender: gender || '', role: 'guest', points: 100, roomId: null, status: '', avatar: '' });
    if (name !== requestedName) socket.emit('notify', 'الاسم مستخدم، دخلت باسم ' + name);
  });

  socket.on('register', ({ name, password, gender }) => { if(db.site_settings[0].lockRegister) return fail('التسجيل مقفل مؤقتًا'); if(db.site_settings[0].entryMode==='guests') return fail('الدخول للزوار فقط حاليًا'); if (!rateOk('reg:'+ip, 5, 10*60*1000)) return fail('محاولات كثيرة، استنى شوي');
    name = cleanName(name);
    if (!name || !password || String(password).length < 8) return fail('الاسم وكلمة سر من 8 أحرف على الأقل');
    if (db.members.some(m => m.name === name)) return fail('الاسم مسجل مسبقًا، سجّل دخولك');
    if (isBanned(name, ip)) return fail('محظور من الإدارة');
    const salt = crypto.randomBytes(16).toString('hex');
    const m = add('members', { id: uid(), name, gender: gender || '', role: 'member', points: 100, salt, passHash: hash(password, salt), status: '', avatar: '', createdAt: now() });
    enter({ id: m.id, name: m.name, gender: m.gender, role: m.role, points: m.points, roomId: null, status: '', avatar: '', memberId: m.id });
  });

  socket.on('login', ({ name, password }) => { if (!rateOk('login:'+ip, 10, 10*60*1000)) return fail('محاولات دخول كثيرة، استنى 10 دقائق');
    const raw = String(name || '').trim().slice(0, 24); const m = db.members.find(x => x.name === raw) || db.members.find(x => x.name === cleanName(name));
    if (!m || !crypto.timingSafeEqual(Buffer.from(hash(String(password || ''), m.salt)), Buffer.from(m.passHash))) return fail('الاسم أو كلمة السر غير صحيحة');
    if (isBanned(m.name, ip)) return fail('محظور من الإدارة');
    if (m.color && m.colorUntil && m.colorUntil < Date.now()) { m.color=''; m.colorUntil=0; save('members', m); }
    enter({ id: m.id, name: m.name, gender: m.gender, role: m.role, points: m.points, color: m.color || '', roomId: null, status: m.status || '', avatar: m.avatar || '', memberId: m.id });
  });

  // إنشاء أول مدير عام — يُغلق تلقائيًا بعد أول حساب
  socket.on('setup-manager', ({ name, password }) => {
    if (db.members.some(m => m.role === 'manager')) return fail('تم إنشاء المدير العام مسبقًا، سجّل دخولك كعضو');
    name = cleanName(name);
    if (!name || !password || password.length < 8) return fail('اسم المدير وكلمة سر من 8 أحرف على الأقل');
    const salt = crypto.randomBytes(16).toString('hex');
    const m = add('members', { id: uid(), name, gender: '', role: 'manager', points: 1000, salt, passHash: hash(password, salt), status: 'المدير العام', avatar: '', createdAt: now() });
    logAdmin({ name }, 'إنشاء حساب المدير العام الأول', name);
    enter({ id: m.id, name: m.name, gender: '', role: 'manager', points: m.points, roomId: null, status: m.status, avatar: '', memberId: m.id });
  });

  socket.on('join-room', (payload) => { const roomId = typeof payload === 'string' ? payload : payload?.roomId; const roomPass = typeof payload === 'object' ? payload?.password : '';
    if (!me) return;
    const room = db.rooms.find(r => r.id === roomId); if (!room) return fail('الغرفة غير موجودة');
    if (room.locked && !needRole('moderator')) return fail('هذه الغرفة مقفلة من الإدارة');
    if (room.password && !needRole('moderator') && roomPass !== room.password) return socket.emit('room-password', { roomId });
    if (['manager','admin'].includes(me.role) && typeof payload === 'object' && payload && 'hidden' in payload) { me.hidden = !!payload.hidden; if (!me.hidden) me._announcedRoom = null; }
    if (me.roomId && !['admin','manager'].includes(me.role)) { socket.leave(me.roomId); const old = me.roomId; me.roomId = null; broadcastUsers(old); }
    me.roomId = roomId; socket.join(roomId);
    socket.emit('room-joined', { room: roomsPayload().find(r=>r.id===roomId), messages: db.messages.filter(m => m.roomId === roomId).slice(-100), live: liveInRoom(roomId), hidden: !!me.hidden });
    if (!me.hidden && me._announcedRoom !== roomId) { io.to(roomId).emit('system', `${me.name} دخل الغرفة`); me._announcedRoom = roomId;
      if (me.role === 'manager') io.to(roomId).emit('manager-entry', { name: me.name }); }
    broadcastUsers(roomId); broadcastRooms();
  });

  socket.on('gift-color', ({ toId, color }) => { if (!me || !me.memberId) return fail('للأعضاء المسجلين فقط');
    const prices = { vip: 5, green: 10, pink: 15 }; if (!(color in prices)) return fail('لون غير معروف');
    if (me.points < prices[color]) return fail(`عملاتك لا تكفي، هاد اللون بده ${prices[color]} 🪙`);
    const member = db.members.find(x => x.id === toId); if (!member) return fail('هاد المستخدم مش عضو مسجل');
    me.points -= prices[color]; syncPoints();
    member.color = color; member.colorUntil = Date.now() + 30*24*60*60*1000; save('members', member);
    const on = participants().find(x => x.id === toId);
    if (on) { on.color = color; io.to(on.socketId).emit('notify', `🎨 ${me.name} لوّن اسمك`); if (on.roomId) broadcastUsers(on.roomId); }
    socket.emit('notify', 'تمت ترقية ' + member.name + ' لمدة شهر ✅'); });
  socket.on('buy-color', (c) => { if (!me || !me.memberId) return fail('لون الاسم للأعضاء المسجلين فقط');
    const prices = { vip: 5, green: 10, pink: 15, none: 0 }; if (!(c in prices)) return fail('لون غير معروف');
    if (me.points < prices[c]) return fail(`عملاتك لا تكفي، هاد اللون بده ${prices[c]} 🪙`);
    me.points -= prices[c]; me.color = c === 'none' ? '' : c;
    const m = db.members.find(x => x.id === me.memberId); if (m) { m.points = me.points; m.color = me.color; m.colorUntil = me.color ? Date.now() + 30*24*60*60*1000 : 0; save('members', m); }
    socket.emit('points', me.points); socket.emit('notify', me.color ? 'تمت ترقيتك لمدة شهر ✅' : 'تم إلغاء الترقية'); if (me.roomId) broadcastUsers(me.roomId); });
  socket.on('logout', () => { if (replacedSockets.has(socket.id)) return; if (me) { for (const m of [...db.messages]) if (m.fromId === me.id) remove('messages', m.id);
      for (const m of [...db.private_messages]) if (m.fromId === me.id || m.toId === me.id) remove('private_messages', m.id);
      io.emit('user-left-clean', me.id); }
    if (me?.token) sessions.delete(me.token); });
  socket.on('voice-join', () => { if ((db.site_settings[0].features||{}).mic===false) return fail('المايك مغلق من الإدارة'); if (!me?.roomId) return; me.onMic = true;
    io.to(me.roomId).emit('voice-users', participants().filter(p => p.roomId === me.roomId && p.onMic).map(p => ({ id: p.id, name: p.name })));
    socket.to(me.roomId).emit('voice-peer', { id: me.id, name: me.name }); });
  socket.on('voice-leave', () => { if (!me) return; me.onMic = false;
    if (me.roomId) io.to(me.roomId).emit('voice-users', participants().filter(p => p.roomId === me.roomId && p.onMic).map(p => ({ id: p.id, name: p.name }))); });
  for (const ev of ['voice-offer','voice-answer','voice-ice']) socket.on(ev, (d) => { const to = targetSocket(d.toId); if (to && me) io.to(to.socketId).emit(ev, { ...d, fromId: me.id }); });
  socket.on('toggle-bots', () => { if (!me || me.role !== 'manager') return fail('للمدير العام فقط'); botsOn = !botsOn;
    socket.emit('notify', botsOn ? '🤖 تم تشغيل المستخدمين الوهميين' : '🤖 تم إيقاف المستخدمين الوهميين');
    for (const r of db.rooms) broadcastUsers(r.id); broadcastRooms(); });
  socket.on('rocket', (text) => { if (!me || me.role !== 'manager') return fail('الرسالة الصاروخية للمدير العام فقط');
    text = String(text || '').slice(0, 300); if (!text) return;
    io.emit('rocket', { from: me.name, text }); logAdmin(me, 'رسالة صاروخية', text); });
  socket.on('clear-public', () => { if (!me || !['manager','admin'].includes(me.role)) return fail('مسح العام للمدير العام والأدمن فقط');
    if (!me.roomId) return fail('ادخل غرفة أولًا');
    const roomId = me.roomId; let cleared = 0;
    for (const m of [...db.messages]) if (m.roomId === roomId) { remove('messages', m.id); cleared++; }
    io.to(roomId).emit('clear-messages', { roomId, by: me.name });
    io.to(roomId).emit('admin-notice', `🧹 تم مسح العام بواسطة ${me.name}`);
    logAdmin(me, 'مسح العام', roomId + ' (' + cleared + ')'); });
  socket.on('toggle-hidden', () => { if (!me || !['manager','admin'].includes(me.role)) return fail('الدخول المخفي للمدير العام والأدمن فقط'); me.hidden = !me.hidden; socket.emit('notify', me.hidden ? '🕵️ أنت الآن مخفي، ما حدا شايفك بقائمة المتواجدين' : '👁️ صرت ظاهر للجميع'); if (me.roomId) broadcastUsers(me.roomId); broadcastRooms(); });
  socket.on('leave-room', () => { if (!me?.roomId) return; const old = me.roomId; if (me.live) { me.live = false; io.to(old).emit('live-state', { fromId: me.id, from: me.name, fromSocket: socket.id, live: false }); } socket.leave(old); me.roomId = null; broadcastUsers(old); broadcastRooms(); });

  const BAD_WORDS = ['كس','طيز','زب','شرموط','قحبة','منيوك','خول','عرص','كلب','حمار','غبي','حقير','وسخ','قذر','لعنة','اخرس','انقلع','تفو'];
  socket.on('message', ({ text, color, size, bold, italic }) => {
    if (!me?.roomId) return; if (!rateOk('msg:'+me.id, 20, 10*1000)) return fail('على مهلك، رسائل كثيرة بسرعة');
    if (me.muted && me.mutedUntil && me.mutedUntil < Date.now()) { me.muted=false; me.mutedUntil=0; } if (me.muted) return fail('أنت مكتوم من الإدارة');
    text = String(text || '').trim().slice(0, 1000); if (!text) return;
    if ((db.site_settings[0].mutedRooms||'').split(',').includes(me.roomId) && !['admin','manager','moderator'].includes(me.role)) return fail('هذه الغرفة مسكوتة من الإدارة');
    if (db.site_settings[0].quietMode && !['admin','manager','moderator'].includes(me.role)) return fail('الوضع الهادئ مفعّل، العام موقوف مؤقتًا');
    if (db.site_settings[0].linkBlock && ['guest','member'].includes(me.role) && /https?:\/\/|www\./i.test(text)) return fail('نشر الروابط ممنوع');
    const msg = { id: uid(), roomId: me.roomId, fromId: me.id, from: me.name, role: me.role, text, color: /^#[0-9a-f]{6}$/i.test(color || '') ? color : '', size: Math.min(29, Math.max(16, +size || 16)), bold:!!bold, italic:!!italic, at: now() };
    io.to(me.roomId).emit('message', msg);
    add('messages', msg);
    if (db.messages.length > 5000) remove('messages', db.messages[0].id);
    me.points += 1; syncPoints(); if(!me._hourAt)me._hourAt=Date.now(); if(Date.now()-me._hourAt>3600000){me._hourAt=Date.now();me.points+=1;syncPoints();socket.emit('notify','تهانينا 🎉 حصلت على 1 🪙 مقابل ساعة حضورك')}
    if (me.role === 'guest' || me.role === 'member') {
      const bw=(db.site_settings[0].badWords?String(db.site_settings[0].badWords).split(/[,،\n]/).map(x=>x.trim()).filter(Boolean):BAD_WORDS); const bad = bw.find(w => text.includes(w));
      if (bad) { me.muted = true; me.mutedUntil = Date.now() + 10 * 60000;
        io.to(me.roomId).emit('admin-notice', `🤖 روبوت المشرف كتم ${me.name} 10 دقائق بسبب كلمات مسيئة`);
        socket.emit('notify', '🤖 تم كتمك 10 دقائق من روبوت المشرف بسبب كلمات مسيئة');
        broadcastUsers(me.roomId); }
    }
    if (botsOn && !String(me.id).startsWith('bot-')) {
      const bots = botParticipants().filter(b => b.roomId === me.roomId);
      const mentioned = bots.find(b => text.includes(b.name));
      const greet = /سلام|هلا|مرحبا|مساء|صباح|اهلا|أهلا/.test(text);
      const question = text.includes('؟') || text.includes('?') || /كيف|شو|من وين|وين/.test(text);
      if (bots.length && (mentioned || greet || question || Math.random() < 0.4)) {
        const bot = mentioned || bots[Math.floor(Math.random() * bots.length)];
        const replies = greet ? [`هلا فيك ${me.name} 👋`, `أهلًا ${me.name}، نورت 🌹`, `مساء النور ${me.name} ✨`]
          : question ? ['سؤال حلو، شو رأي الباقيين؟', 'أنا من هون، وانت من وين؟', 'تمام الحمد لله، وانت كيفك؟']
          : ['صح كلامك 👍', 'هههه حلوة 😄', 'منور الغرفة ✨', 'أي والله', '👍👍'];
        setTimeout(() => { if (!botsOn) return;
          const row = add('messages', { id: uid(), roomId: bot.roomId, fromId: bot.id, from: bot.name, role: bot.role, text: replies[Math.floor(Math.random() * replies.length)], color: '', at: now() });
          io.to(bot.roomId).emit('message', row); }, 3000 + Math.random() * 5000);
      }
    }
  });

  function syncPoints() { socket.emit('points', me.points); if (me.memberId) { const m = db.members.find(x => x.id === me.memberId); if (m) { m.points = me.points; save('members', m); } } }

  // ---------- الخاص: نص/صورة/صوت/هدية ----------
  function targetSocket(id) { return participants().find(p => p.id === id); }
  function privateMsg(toId, payload) {
    if (!me) return;
    const to = targetSocket(toId); if (!to) return fail('الطرف الآخر غير متواجد الآن');
    const row = add('private_messages', { id: uid(), fromId: me.id, from: me.name, toId, to: to.name, at: now(), ...payload });
    if (db.private_messages.length > 5000) remove('private_messages', db.private_messages[0].id);
    socket.emit('private', row);
    io.to(to.socketId).emit('private', row);
    io.to(to.socketId).emit('notify', `رسالة خاصة من ${me.name}`);
  }
  socket.on('private-text', ({ toId, text }) => { if (me && !rateOk('pm:'+me.id, 20, 10*1000)) return fail('على مهلك'); text = String(text || '').trim().slice(0, 1000); if (text) privateMsg(toId, { kind: 'text', text }); });

  socket.on('public-image', ({ dataUrl }) => { const ft=db.site_settings[0].features||{}; if(ft.images===false||ft.camera===false) return fail('إرسال الصور مغلق من الإدارة');
    if (!me?.roomId) return; if (!rateOk('img:'+me.id, 5, 10*1000)) return fail('على مهلك، صور كثيرة بسرعة');
    if (me.muted && me.mutedUntil && me.mutedUntil < Date.now()) { me.muted=false; me.mutedUntil=0; } if (me.muted) return fail('أنت مكتوم من الإدارة');
    if (!/^data:image\/(png|jpe?g|gif|webp);base64,/.test(dataUrl || '') || dataUrl.length > 4*1024*1024) return fail('صورة غير صالحة أو كبيرة');
    const msg = { id: uid(), roomId: me.roomId, fromId: me.id, from: me.name, role: me.role, text: '', image: dataUrl, at: now() };
    io.to(me.roomId).emit('message', msg); add('messages', msg);
    if (db.messages.length > 5000) remove('messages', db.messages[0].id);
  });
  socket.on('private-image', ({ toId, dataUrl, caption }) => { if(me?.role==='guest'&&db.site_settings[0].guestNoImages) return fail('إرسال الصور ممنوع للزوار'); const ft=db.site_settings[0].features||{}; if(ft.images===false||ft.camera===false) return fail('إرسال الصور مغلق من الإدارة');
    if (!/^data:image\/(png|jpe?g|gif|webp);base64,/.test(dataUrl || '') || dataUrl.length > 4 * 1024 * 1024) return fail('صورة غير صالحة أو كبيرة (الحد 3MB تقريبًا)');
    privateMsg(toId, { kind: 'image', dataUrl, text: String(caption || '').slice(0, 200) });
  });

  socket.on('public-voice', ({ dataUrl, duration }) => {
    if (!me?.roomId) return; if (!rateOk('voc:'+me.id, 5, 10*1000)) return fail('على مهلك');
    if (me.muted && me.mutedUntil && me.mutedUntil < Date.now()) { me.muted=false; me.mutedUntil=0; } if (me.muted) return fail('أنت مكتوم من الإدارة');
    if (!/^data:audio\//.test(dataUrl || '') || dataUrl.length > 6*1024*1024) return fail('تسجيل غير صالح أو كبير');
    const msg = { id: uid(), roomId: me.roomId, fromId: me.id, from: me.name, role: me.role, text: '', voice: dataUrl, duration: Math.min(120, +duration || 0), at: now() };
    io.to(me.roomId).emit('message', msg); add('messages', msg);
    if (db.messages.length > 5000) remove('messages', db.messages[0].id);
  });
  socket.on('private-voice', ({ toId, dataUrl, duration }) => {
    if (!/^data:audio\//.test(dataUrl || '') || dataUrl.length > 6 * 1024 * 1024) return fail('تسجيل غير صالح أو طويل');
    privateMsg(toId, { kind: 'audio', dataUrl, duration: Math.min(120, Math.round(duration || 0)) });
  });
  socket.on('gift', ({ toId, gift }) => {
    const GIFTS = { '☕':4,'🌹':5,'🍫':6,'❤️':8,'🎁':10,'⭐':16,'🌸':20,'💎':25,'🧸':30,'🎂':40,'👑':50,'🎸':60,'🏆':100,'🗝️':150,'🦁':200,'🚗':250,'🏰':500,'🛥️':750,'💍':1000,'✈️':1500 };
    const cost = GIFTS[gift]; if (!cost) return fail('هدية غير معروفة');
    if (!me || me.points < cost) return fail('نقاطك لا تكفي لهذه الهدية');
    const to = targetSocket(toId); if (!to) return fail('الطرف الآخر غير متواجد');
    const half = Math.floor(cost / 2);
    me.points -= cost; to.points += half; syncPoints();
    if (to.memberId) { const m = db.members.find(x => x.id === to.memberId); if (m) { m.points = to.points; save('members', m); } }
    io.to(to.socketId).emit('points', to.points);
    add('gifts', { id: uid(), from: me.name, to: to.name, gift: String(gift || '🎁').slice(0, 8), cost, at: now() });
    if (me.roomId) io.to(me.roomId).emit('system', `${me.name} أهدى ${gift || '🎁'} إلى ${to.name}`);
    const giftAnim = { from: me.name, to: to.name, gift: String(gift || '🎁').slice(0, 8), cost };
    if (me.roomId) io.to(me.roomId).emit('gift-anim', giftAnim); else { socket.emit('gift-anim', giftAnim); io.to(to.socketId).emit('gift-anim', giftAnim); }
    privateMsg(toId, { kind: 'text', text: `أهديتك ${gift || '🎁'} (${cost} 🪙) وحصلت على ${half} 🪙` });
  });
  socket.on('pm-list', () => { if (!me) return; const map = new Map();
    for (const m of db.private_messages) { if (m.fromId === me.id) map.set(m.toId, { id: m.toId, name: m.to, last: m.text || m.kind, at: m.at }); else if (m.toId === me.id) map.set(m.fromId, { id: m.fromId, name: m.from, last: m.text || m.kind, at: m.at }); }
    socket.emit('pm-list', [...map.values()].sort((a,b)=>b.at-a.at)); });
  socket.on('private-history', (toId) => {
    if (!me) return;
    socket.emit('private-history', { toId, items: db.private_messages.filter(m => (m.fromId === me.id && m.toId === toId) || (m.fromId === toId && m.toId === me.id)).slice(-100) });
  });

  // ---------- مكالمات WebRTC (إشارة فقط، الصوت/الصورة بين المتصفحين) ----------
  // التوجيه برقم المقبس (toSocket) مثل البث: برقم المستخدم وحده قد تصل الإشارة
  // لجهاز آخر لنفس الحساب. بدون toSocket (بداية المكالمة وICE المتصل قبل القبول)
  // نرنّ كل أجهزة الطرف الآخر ما عدا جهاز المرسل نفسه.
  function callRelay(ev, d, extra) {
    if (!me || !d) return false;
    const payload = { ...extra, fromId: me.id, from: me.name, fromSocket: socket.id };
    if (d.toSocket && io.sockets.sockets.has(d.toSocket)) { io.to(d.toSocket).emit(ev, payload); return true; }
    const dests = [...online.entries()].filter(([sid, p]) => p.id === d.toId && sid !== socket.id).map(([sid]) => sid);
    dests.forEach(sid => io.to(sid).emit(ev, payload));
    return dests.length > 0;
  }
  socket.on('call', (d) => { if ((db.site_settings[0].features||{}).calls===false) return fail('المكالمات مغلقة من الإدارة'); callRelay('call', d, { offer: d?.offer, video: !!d?.video }); });
  socket.on('call-answer', (d) => callRelay('call-answer', d, { answer: d?.answer }));
  socket.on('call-ice', (d) => callRelay('call-ice', d, { candidate: d?.candidate }));
  socket.on('call-end', (d) => { if (callRelay('call-end', d, {}) && me && d.toId !== me.id) privateMsg(d.toId, { kind: 'text', text: `📞 مكالمة ${d.video ? 'مرئية' : 'صوتية'} · ${d.duration || '0:00'}` }); });

  socket.on('report', ({ messageId, reason }) => {
    if (!me) return;
    const m = db.messages.find(x => x.id === messageId);
    add('reports', { id: uid(), by: me.name, about: m ? m.from : '', text: m ? m.text : '', reason: String(reason || '').slice(0, 200), status: 'open', at: now() });
    socket.emit('notify', 'وصل بلاغك للإدارة، شكرًا'); participants().filter(p=>p.role==='manager').forEach(p=>io.to(p.socketId).emit('notify','🚨 بلاغ جديد وصل للإدارة'));
  });

  socket.on('profile', ({ status, avatar, name }) => {
    if (!me) return;
    if (status !== undefined) me.status = String(status).slice(0, 60);
    if (avatar === 'REMOVE') me.avatar = ''; else if (avatar && /^data:image\//.test(avatar) && avatar.length < 1024 * 1024) me.avatar = avatar;
    if (name && cleanName(name) && !participants().some(p => p.id !== me.id && p.name === cleanName(name))) me.name = cleanName(name);
    if (me.memberId) { const m = db.members.find(x => x.id === me.memberId); if (m) { m.status = me.status; m.avatar = me.avatar; m.name = me.name; save('members', m); } }
    socket.emit('entered', { me: publicUser(me), rooms: roomsPayload(), settings: db.site_settings[0] });
    if (me.roomId) broadcastUsers(me.roomId);
  });

  // ---------- لوحة الإدارة (صلاحيات تُفرض هنا في الخادم) ----------

  socket.on('admin-contest', ({ coins }) => { if (!needRole('admin')) return fail('صلاحية إداري فأعلى');
    const pool=participants().filter(p=>!String(p.id).startsWith('bot-')&&p.role!=='manager');
    if(!pool.length) return fail('لا متواجدين للسحب');
    const win=pool[Math.floor(Math.random()*pool.length)]; const c=Math.max(1,Math.min(1000,+coins||10));
    win.points=(win.points||0)+c; io.emit('admin-notice',`🎉 فاز ${win.name} بالسحب وحصل على ${c} عملة`);
    io.to(win.socketId).emit('notify',`🎉 مبروك! فزت بالسحب وحصلت على ${c} عملة`); logAdmin(me,'سحب جوائز',win.name); socket.emit('admin-refresh'); });
  socket.on('admin-clear', ({ roomId }) => { if (!needRole('admin')) return fail('صلاحية إداري فأعلى');
    const before=db.messages.length; db.messages=db.messages.filter(m=>roomId&&m.roomId!==roomId);
    io.emit('clear-messages',{roomId:roomId||null}); logAdmin(me,'مسح رسائل',String(before-db.messages.length)); socket.emit('admin-refresh'); });
  socket.on('admin-backup', () => { if (!needRole('manager')) return fail('للمدير العام فقط');
    socket.emit('admin-backup',{members:db.members.map(m=>({name:m.name,role:m.role,points:m.points})),rooms:db.rooms.map(r=>({name:r.name,desc:r.desc})),settings:db.site_settings[0],at:now()}); });

  socket.on('admin-coins', ({ name, amount }) => { if (!needRole('admin')) return fail('صلاحية إداري فأعلى');
    const p=participants().find(x=>x.name===name); const m=db.members.find(x=>x.name===name);
    if(!p&&!m) return fail('المستخدم غير موجود'); const a=Math.max(-10000,Math.min(10000,+amount||0));
    if(p){p.points=(p.points||0)+a; io.to(p.socketId).emit('points',p.points); io.to(p.socketId).emit('notify',`عملاتك تغيرت ${a>0?'+':''}${a}`)}
    if(m){m.points=(m.points||0)+a; save('members',m)} logAdmin(me,'تعديل عملات '+a,name); socket.emit('admin-refresh'); });
  socket.on('admin-resetpw', ({ name, password }) => { if (!needRole('manager')) return fail('للمدير العام فقط');
    const m=db.members.find(x=>x.name===name); if(!m) return fail('عضو غير موجود'); if(!password||String(password).length<8) return fail('كلمة السر لازم تكون 8 أحرف على الأقل');
    m.salt=crypto.randomBytes(16).toString('hex'); m.passHash=hash(String(password),m.salt); save('members',m); logAdmin(me,'إعادة تعيين كلمة سر',name); socket.emit('notify','تم تغيير كلمة سر '+name); });

  socket.on('admin-move', ({ name, roomId }) => { if (!needRole('admin')) return fail('صلاحية إداري فأعلى');
    const p=participants().find(x=>x.name===name); const room=db.rooms.find(r=>r.id===roomId);
    if(!p||!room) return fail('مستخدم أو غرفة غير موجودة');
    const s=io.sockets.sockets.get(p.socketId); if(p.roomId){s?.leave(p.roomId); broadcastUsers(p.roomId)}
    p.roomId=roomId; s?.join(roomId); io.to(p.socketId).emit('room-joined',{room:{id:room.id,name:room.name,voice:!!room.voice},messages:db.messages.filter(m=>m.roomId===roomId).slice(-100)});
    io.to(p.socketId).emit('notify','تم نقلك إلى غرفة '+room.name); broadcastUsers(roomId); logAdmin(me,'نقل مستخدم',name+' → '+room.name); socket.emit('admin-refresh'); });
  socket.on('admin-data', () => {
    if (!needRole('moderator')) return fail('ليس لديك صلاحية إدارة');
    const full = needRole('admin'); // المشرف: بيانات محدودة بس (متواجدون وغرف وعدد بلاغات)، بدون قائمة أعضاء/بلاغات/حظر/سجل
    socket.emit('admin-data', {
      stats: { online: participants().length, members: full ? db.members.length : 0, messages: full ? db.messages.length : 0, reports: db.reports.filter(r => r.status === 'open').length },
      rooms: roomsPayload(),
      online: participants().map(p => ({ ...publicUser(p), ip: me.role === 'manager' ? (p.ip || '') : '' })),
      members: full ? db.members.map(m => ({ id: m.id, name: m.name, role: m.role, points: m.points, color: m.color || '' })) : [],
      reports: full ? db.reports.slice(-50).reverse() : [],
      bans: full ? db.bans : [], log: full ? db.admin_log.slice(-50).reverse() : [], settings: db.site_settings[0]
    });
  });
  socket.on('admin-room', ({ action, room }) => {
    if (!needRole('admin')) return fail('صلاحية إداري فأعلى');
    if (action === 'add' && room?.name) { add('rooms', { id: uid(), name: String(room.name).slice(0, 40), desc: String(room.desc || '').slice(0, 80), capacity: 1000, locked: false, voice: !!room.voice }); logAdmin(me, 'إضافة غرفة', room.name); }
    if (action === 'edit') { const r = db.rooms.find(x => x.id === room.id); if (r) { r.name = String(room.name || r.name).slice(0, 40); r.desc = String(room.desc ?? r.desc).slice(0, 80); r.locked = !!room.locked; save('rooms', r); logAdmin(me, r.locked ? 'قفل غرفة' : 'تعديل غرفة', r.name); } }
    if (action === 'move') { const sorted=[...db.rooms].sort((a,b)=>(a.sort||0)-(b.sort||0)); sorted.forEach((r,i)=>r.sort=i*10); const i=sorted.findIndex(x=>x.id===room.id); const j=i+(room.dir||0); if(i>=0&&j>=0&&j<sorted.length){[sorted[i].sort,sorted[j].sort]=[sorted[j].sort,sorted[i].sort]; sorted.forEach(r=>save('rooms',r)); logAdmin(me,'ترتيب غرفة',sorted[i].name);} }
    if (action === 'password') { const r=db.rooms.find(x=>x.id===room.id); if(r){ r.password=String(room.password||'').slice(0,40); save('rooms',r); logAdmin(me, r.password?'وضع كلمة سر لغرفة':'إزالة كلمة سر غرفة', r.name);} }
    if (action === 'delete') { const r = db.rooms.find(x => x.id === room.id); if (r) { remove('rooms', r.id); logAdmin(me, 'حذف غرفة', r.name); } }
    broadcastRooms(); socket.emit('admin-refresh');
  });
  socket.on('admin-user', ({ action, targetId, role, amount, minutes }) => {
    if (!needRole('moderator')) return fail('ليس لديك صلاحية إدارة');
    const to = targetSocket(targetId);
    const member = db.members.find(m => m.id === targetId);
    const targetName = to?.name || member?.name || '';
    if (to && ROLES[to.role] >= ROLES[me.role] && me.role !== 'manager') return fail('لا يمكنك إجراء ذلك على من هو بصلاحيتك أو أعلى');
    if (member && ROLES[member.role] >= ROLES[me.role] && me.role !== 'manager' && action !== 'unban') return fail('لا يمكنك إجراء ذلك على من هو بصلاحيتك أو أعلى');
    if (action === 'mute' && to) { const mins=Math.max(0,Math.min(10080,parseInt(minutes)||0)); to.muted=true; to.mutedUntil=mins?Date.now()+mins*60000:0; io.to(to.socketId).emit('notify', mins?`تم كتمك من الإدارة لمدة ${mins} دقيقة`:'تم كتمك من الإدارة'); logAdmin(me,'كتم'+(mins?` ${mins} دقيقة`:''),targetName); if(to.roomId){broadcastUsers(to.roomId);io.to(to.roomId).emit('admin-notice',`🔇 تم كتم ${targetName} من الإدارة${mins?` لمدة ${mins} دقيقة`:''}`)} }
    if (action === 'unmute' && to) { to.muted=false; to.mutedUntil=0; io.to(to.socketId).emit('notify','تم فك الكتم عنك'); logAdmin(me,'فك كتم',targetName); if(to.roomId){broadcastUsers(to.roomId);io.to(to.roomId).emit('admin-notice',`🔊 تم فك الكتم عن ${targetName}`)} }
    if (action === 'kick' && to) { if(to.roomId) io.to(to.roomId).emit('admin-notice',`🚪 تم طرد ${targetName} من الغرفة من الإدارة`); io.to(to.socketId).emit('kicked', `تم طردك من شات قعدتنا بواسطة ${me.name}`); const s = io.sockets.sockets.get(to.socketId); if (to.roomId) { s?.leave(to.roomId); const old = to.roomId; to.roomId = null; broadcastUsers(old); } logAdmin(me, 'طرد', targetName); }
    if (action === 'ban') { if (!needRole('admin')) return fail('الحظر لصلاحية إداري فأعلى'); const mins=Math.max(0,Math.min(525600,parseInt(minutes)||0)); add('bans', { id: uid(), name: targetName, ip: to?.ip || '', by: me.name, at: now(), until: mins?Date.now()+mins*60000:0 }); if (to?.roomId) io.to(to.roomId).emit('admin-notice',`⛔ تم حجب ${targetName} من الموقع من الإدارة`); if (to) { io.to(to.socketId).emit('kicked', `تم حظرك من شات قعدتنا بواسطة ${me.name}`); io.sockets.sockets.get(to.socketId)?.disconnect(true); } logAdmin(me, 'حظر', targetName); }
    if (action === 'unban') { if (!needRole('admin')) return fail('صلاحية إداري فأعلى'); remove('bans', targetId); logAdmin(me, 'فك حظر', targetName); }
    if (action === 'role') {
      if (!needRole('admin') || !member || !['member','moderator','admin','manager'].includes(role)) return fail('غير مسموح');
      // بس المدير العام يقدر يغيّر رتبة مدير عام (ترقية أو تنزيل)، حتى لو المدير غير متصل
      if ((member.role === 'manager' || role === 'manager') && me.role !== 'manager') return fail('تغيير رتبة المدير العام للمدير العام فقط');
      member.role = role; save('members', member);
      if (to) { to.role = role; io.to(to.socketId).emit('notify', `صارت صلاحيتك: ${ROLE_AR[role]}`); if (to.roomId) broadcastUsers(to.roomId); }
      logAdmin(me, 'تغيير صلاحية إلى ' + ROLE_AR[role], targetName);
    }
    if (action === 'rename') { if (!needRole('admin')) return fail('صلاحية إداري فأعلى');
      const member = db.members.find(x => x.id === targetId); if (!member) return fail('عضو غير موجود');
      if (member.role === 'manager' && me.role !== 'manager') return fail('تغيير اسم المدير العام للمدير العام فقط');
      const newName = String(role || '').trim().replace(/[<>]/g,'').slice(0,24); if (!newName) return fail('اسم غير صالح');
      if (db.members.some(x => x.name === newName && x.id !== member.id)) return fail('الاسم مستخدم');
      const old = member.name; member.name = newName; save('members', member);
      const on = participants().find(x => x.id === targetId);
      if (on) { on.name = newName; io.to(on.socketId).emit('notify', 'غيّرت الإدارة اسمك إلى ' + newName); if (on.roomId) broadcastUsers(on.roomId); }
      logAdmin(me, 'تغيير اسم', old + ' -> ' + newName); socket.emit('admin-refresh'); return; }
    if (action === 'color') { if (!needRole('admin')) return fail('تلوين أسماء الأعضاء لصلاحية إداري فأعلى'); const member = db.members.find(x => x.id === targetId); if (!member) return fail('عضو غير موجود');
      member.color = ['green','vip','pink',''].includes(role) ? role : ''; save('members', member);
      const on = participants().find(x => x.id === targetId); if (on) { on.color = member.color; if (on.roomId) broadcastUsers(on.roomId); }
      logAdmin(me, 'تلوين اسم', member.name); socket.emit('admin-refresh'); return; }
    if (action === 'coins') {
      if (!needRole('admin') || !member) return fail('شحن العملات لصلاحية إداري فأعلى وللأعضاء المسجلين');
      const amt = Math.max(-100000, Math.min(100000, parseInt(amount) || 0));
      if (!amt) return fail('اكتب مبلغ عملات صحيح');
      member.points = Math.max(0, (member.points || 0) + amt); save('members', member);
      const onlineMember = participants().find(x => x.memberId === member.id);
      if (onlineMember) { onlineMember.points = member.points; io.to(onlineMember.socketId).emit('points', member.points); io.to(onlineMember.socketId).emit('notify', amt > 0 ? `وصلك ${amt} 🪙 عملة من الإدارة` : `خصمت الإدارة ${-amt} 🪙 من رصيدك`); }
      logAdmin(me, (amt > 0 ? 'شحن ' : 'خصم ') + Math.abs(amt) + ' عملة', targetName);
    }
    broadcastRooms(); socket.emit('admin-refresh');
  });
  socket.on('admin-create-account',({name,password,role})=>{if(!me||me.role!=='manager')return fail('إنشاء حسابات الإدارة للمدير العام فقط');
const n=String(name||'').trim().slice(0,24);if(!n||!password||String(password).length<8)return fail('اكتب الاسم وكلمة سر 8 أحرف على الأقل');
if(db.members.some(m=>m.name===n))return fail('الاسم مستخدم');
const pink=role==='pink';const r=pink?'member':(['manager','admin','moderator'].includes(role)?role:'moderator');const salt=uid();
add('members',{id:uid(),name:n,gender:'',role:r,points:1000,salt,passHash:hash(password,salt),status:pink?'🌸 وردة القعدة':ROLE_AR[r],color:pink?'pink':'',avatar:'',createdAt:now()});
logAdmin(me,'إنشاء حساب '+(pink?'وردة القعدة':ROLE_AR[r]),n);socket.emit('notify','تم إنشاء حساب '+n+(pink?' بلون زهري وردة القعدة':' بصلاحية '+ROLE_AR[r]));socket.emit('admin-refresh')});
socket.on('admin-report', ({ id, status }) => {
    if (!needRole('moderator')) return fail('ليس لديك صلاحية إدارة');
    const r = db.reports.find(x => x.id === id); if (r) { r.status = status === 'closed' ? 'closed' : 'open'; save('reports', r); logAdmin(me, 'مراجعة بلاغ', r.about); }
    socket.emit('admin-refresh');
  });
  socket.on('admin-settings', (s) => {
    if (!needRole('admin')) return fail('صلاحية إداري فأعلى');
    const cur = db.site_settings[0];
    if (s.siteName) cur.siteName = String(s.siteName).slice(0, 40);
    cur.announcement = String(s.announcement ?? cur.announcement).slice(0, 300);
    cur.rules = String(s.rules ?? cur.rules).slice(0, 1000);
    if (s.styleColor !== undefined) cur.styleColor = /^#[0-9a-fA-F]{6}$/.test(s.styleColor) ? s.styleColor : '';
    ['maintenance','ticker','badWords','guestNoPrivate','guestNoImages','quietMode','linkBlock','pinnedMsg','fakeCount','entryMode','lockRegister','mutedRooms','fakeRooms'].forEach(k=>{if(s[k]!==undefined)cur[k]=typeof s[k]==='string'?String(s[k]).slice(0,500):(typeof s[k]==='number'?s[k]:!!s[k])});
    if (s.features && typeof s.features==='object') cur.features={camera:!!s.features.camera,live:!!s.features.live,mic:!!s.features.mic,images:!!s.features.images,calls:!!s.features.calls};
    if (s.radioUrl !== undefined) cur.radioUrl = /^https:\/\//.test(s.radioUrl) ? String(s.radioUrl).slice(0,300) : '';
    save('site_settings', cur); logAdmin(me, 'تعديل إعدادات الموقع', '');
    if (s.mutedRooms) io.to(s.mutedRooms).emit('admin-notice','🔇 تم إغلاق العام ومنع الأعضاء من الكتابة من الإدارة');
    if (s.mutedRooms==='') io.emit('admin-notice','🔊 تم فتح العام والسماح بالكتابة');
    io.emit('settings', cur); socket.emit('admin-refresh');
  });

  // ---------- البث المباشر في الغرف ----------
  // التوجيه برقم المقبس (socket) لا برقم المستخدم فقط: نفس الحساب قد يكون مفتوحًا
  // على جهازين، والتوجيه بالمعرّف وحده قد يوصل طلب المشاهدة للجهاز الخطأ فلا يأتي عرض.
  const liveRelay = (ev, d, extra) => { if (!me) return;
    const dest = d.toSocket && io.sockets.sockets.has(d.toSocket) ? d.toSocket : targetSocket(d.toId)?.socketId;
    if (dest) io.to(dest).emit(ev, { ...extra, fromId: me.id, from: me.name, fromSocket: socket.id }); };
  socket.on('live-start', () => { if ((db.site_settings[0].features||{}).live===false) return fail('البث المباشر مغلق من الإدارة'); if (!me?.roomId) return; me.live = true; io.to(me.roomId).emit('live-state', { fromId: me.id, from: me.name, fromSocket: socket.id, live: true }); io.to(me.roomId).emit('system', `🔴 ${me.name} بدأ بثًا مباشرًا في الغرفة`); });
  socket.on('live-stop', () => { if (!me) return; me.live = false; if (me.roomId) io.to(me.roomId).emit('live-state', { fromId: me.id, from: me.name, fromSocket: socket.id, live: false }); });
  socket.on('live-watch', (d) => liveRelay('live-watch', d, {}));
  socket.on('live-offer', (d) => liveRelay('live-offer', d, { offer: d.offer }));
  socket.on('live-answer', (d) => liveRelay('live-answer', d, { answer: d.answer }));
  socket.on('live-ice', (d) => liveRelay('live-ice', d, { candidate: d.candidate }));

  socket.on('disconnect', () => {
    adminSockets.delete(socket.id);
    // جلسة أُخرجت لأن الحساب فُتح بمكان آخر: لا تمسح رسائل الجلسة الجديدة ولا تعلن خروجها
    if (replacedSockets.delete(socket.id)) { online.delete(socket.id); broadcastRooms(); return; }
    if (me) { for (const m of [...db.messages]) if (m.fromId === me.id) remove('messages', m.id);
      for (const m of [...db.private_messages]) if (m.fromId === me.id || m.toId === me.id) remove('private_messages', m.id);
      io.emit('user-left-clean', me.id); }
    if (me?.live && me.roomId) io.to(me.roomId).emit('live-state', { fromId: me.id, from: me.name, fromSocket: socket.id, live: false });
    if (me?.roomId) { const old = me.roomId; online.delete(socket.id); broadcastUsers(old); }
    else online.delete(socket.id);
    broadcastRooms();
  });
});

initDb().then(() => {
  const PORT = process.env.PORT || 3000;
  server.listen(PORT, () => console.log(`شات قعدتنا يعمل على المنفذ ${PORT}`));
}).catch(e => { console.error('DB init failed', e); process.exit(1); });
