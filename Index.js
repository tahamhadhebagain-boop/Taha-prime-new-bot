}

===== index.js =====
'use strict';
const fs = require('fs');
const path = require('path');
const os = require('os');
const { execFile, execFileSync } = require('child_process');
const { Readable } = require('stream');
const { pipeline } = require('stream/promises');

const CFG = { replyDelay: 3000, gap: 1500, maxBytes: 25 * 1024 * 1024, maxSeconds: 300, maxImages: 6 };
const DATA_DIR = process.env.DATA_DIR || process.env.RAILWAY_VOLUME_MOUNT_PATH || path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ---------- التخزين ---------- */
let db = { mainDev: '', devs: [], locked: true, threads: {} };
function loadDB() {
  fs.mkdirSync(path.join(DATA_DIR, 'images'), { recursive: true });
  if (!fs.existsSync(DB_FILE)) return;
  try { db = { ...db, ...JSON.parse(fs.readFileSync(DB_FILE, 'utf8')) }; }
  catch (e) {
    // لا نكتب فوق ملف تالف: نحتفظ بنسخة منه
    fs.copyFileSync(DB_FILE, DB_FILE + '.broken-' + Date.now());
    console.error('db.json تالف، حُفظت نسخة منه:', e.message);
  }
}
function saveDB() {
  try {
    fs.writeFileSync(DB_FILE + '.tmp', JSON.stringify(db, null, 2));
    fs.renameSync(DB_FILE + '.tmp', DB_FILE);
  } catch (e) { console.error('فشل الحفظ:', e.message); }
}
const thread = id => (db.threads[id] ||= { singles: {}, spam: { on: false, max: 6, secs: 10 } });
const isMain = id => String(id) === String(db.mainDev);
const isDev = id => isMain(id) || db.devs.includes(String(id));

/* ---------- غلاف المكتبة ---------- */
let api;
// يدعم callback و Promise، مع مهلة حتى لا يتعلق الطابور
function call(name, ...args) {
  return new Promise((resolve, reject) => {
    if (typeof api[name] !== 'function') return reject(new Error('الدالة غير موجودة في المكتبة: ' + name));
    let done = false;
    const timer = setTimeout(() => finish(new Error('انتهت المهلة: ' + name)), 90000);
    function finish(err, res) {
      if (done) return;
      done = true; clearTimeout(timer);
      if (!err && res && res.type === 'error_gc') err = new Error(res.error || name);
      err ? reject(err instanceof Error ? err : new Error(JSON.stringify(err))) : resolve(res);
    }
    try {
      const r = api[name](...args, (e, d) => finish(e, d));
      if (r && typeof r.then === 'function') r.then(d => finish(null, d), e => finish(e));
    } catch (e) { finish(e); }
  });
}
const has = n => typeof api[n] === 'function';
// أسماء الدوال تختلف بين نسخ FCA
const setTitle = (t, tid) => has('gcname') ? call('gcname', t, tid) : call('setTitle', t, tid);
const setNick = (n, tid, uid) => has('nickname') ? call('nickname', n, tid, uid) : call('changeNickname', n, tid, uid);
const kickUser = (uid, tid) => has('gcmember') ? call('gcmember', 'remove', uid, tid) : call('removeUserFromGroup', uid, tid);
const addUser = (uid, tid) => has('gcmember') ? call('gcmember', 'add', uid, tid) : call('addUserToGroup', uid, tid);
const setImage = (s, tid) => has('changeGroupImage') ? call('changeGroupImage', s, tid) : call('changeThreadImage', s, tid);

// طابور بفاصل زمني بين عمليات الإرسال والاستعادة
let chain = Promise.resolve();
function queued(fn) {
  const p = chain.then(fn);
  chain = p.catch(() => {}).then(() => sleep(CFG.gap));
  return p;
}
const send = (msg, tid) => queued(() => call('sendMessage', msg, tid)).catch(e => console.error('إرسال:', e.message));

async function info(tid) {
  const i = await call('getThreadInfo', tid);
  return Array.isArray(i) ? i[0] : i;
}
async function botIsAdmin(tid) {
  const me = String(api.getCurrentUserID());
  return ((await info(tid)).adminIDs || []).some(a => String(a.id || a) === me);
}
// ينفذ عملية على المجموعة، ويشرح السبب إن فشلت
async function groupOp(tid, what, fn) {
  try { await queued(fn); return true; }
  catch (e) {
    console.error(what, e.message);
    const admin = await botIsAdmin(tid).catch(() => null);
    await send(admin === false
      ? `⚠️ تعذر ${what}: البوت ليس مشرفاً (admin) في المجموعة.`
      : `⚠️ تعذر ${what}: ${e.message.slice(0, 150)}`, tid);
    return false;
  }
}
async function kick(uid, tid) {
  if (!(await botIsAdmin(tid))) { await send('⚠️ لا أستطيع الطرد لأن البوت ليس مشرفاً (admin).', tid); return false; }
  return groupOp(tid, 'الطرد', () => kickUser(uid, tid));
}
async function userName(uid) {
  try { return (await call('getUserInfo', uid))[uid].name || uid; } catch { return uid; }
}

// مؤشر الكتابة: توقيع ws3-fca هو (active, threadID) وتوقيع FCA القديم (threadID) ويرجع دالة إيقاف
function startTyping(tid) {
  let stopOld;
  const legacy = !has('gcname') && !has('gcmember');
  const on = () => {
    try {
      const r = legacy ? api.sendTypingIndicator(tid, () => {}) : api.sendTypingIndicator(true, tid, () => {});
      if (typeof r === 'function') stopOld = r;
      else r?.catch?.(() => {});
    } catch (e) { console.error('typing:', e.message); }
  };
  on();
  const timer = setInterval(on, 4000);
  return () => {
    clearInterval(timer);
    try {
      if (legacy) stopOld?.(() => {});
      else api.sendTypingIndicator(false, tid, () => {})?.catch?.(() => {});
    } catch (e) { console.error('typing:', e.message); }
  };
}

/* ---------- الوسائط ---------- */
const YTDLP = () => process.env.YTDLP_PATH || path.join(DATA_DIR, 'yt-dlp');

async function download(url, file, headers) {
  const res = await fetch(url, { headers, signal: AbortSignal.timeout(120000) });
  if (!res.ok) throw new Error('HTTP ' + res.status);
  await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(file));
  return res.headers.get('content-type') || '';
}
// ينزّل yt-dlp المستقل (بلا Python) ويحدّثه بعد 3 أيام
async function ensureYtdlp() {
  if (process.env.YTDLP_PATH || process.platform !== 'linux') return;
  const file = YTDLP();
  if (fs.existsSync(file) && Date.now() - fs.statSync(file).mtimeMs < 3 * 864e5) return;
  const asset = process.arch === 'arm64' ? 'yt-dlp_linux_aarch64' : 'yt-dlp_linux';
  await download('https://github.com/yt-dlp/yt-dlp/releases/latest/download/' + asset, file + '.part');
  fs.chmodSync(file + '.part', 0o755);
  execFileSync(file + '.part', ['--version'], { timeout: 60000 });
  fs.renameSync(file + '.part', file);
  console.log('تم تنزيل yt-dlp');
}
function ytdlp(args, dir) {
  const base = ['--no-warnings', '--no-playlist', '--js-runtimes', 'node'];
  if (process.env.YT_COOKIES) {
    const f = path.join(dir, 'cookies.txt');
    fs.writeFileSync(f, process.env.YT_COOKIES);
    base.push('--cookies', f);
  }
  return new Promise((resolve, reject) => {
    execFile(YTDLP(), [...base, ...args], { timeout: 240000, maxBuffer: 30e6 }, (e, out, err) =>
      e ? reject(new Error((err || e.message).trim().split('\n').pop())) : resolve(out));
  });
}
async function withTmp(fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'bot-'));
  try { return await fn(dir); }
  finally { fs.rmSync(dir, { recursive: true, force: true }); }
}
async function sendFiles(tid, body, files) {
  const streams = files.map(f => fs.createReadStream(f).on('error', e => console.error('ملف:', e.message)));
  try { await queued(() => call('sendMessage', { body, attachment: streams }, tid)); }
  finally { streams.forEach(s => s.destroy()); }
}

async function images(tid, query, count) {
  if (!process.env.SERPER_API_KEY) return send('⚠️ أمر الصور يحتاج متغير SERPER_API_KEY.', tid);
  const res = await fetch('https://google.serper.dev/images', {
    method: 'POST',
    headers: { 'X-API-KEY': process.env.SERPER_API_KEY, 'Content-Type': 'application/json' },
    body: JSON.stringify({ q: query, safe: 'active' }),
    signal: AbortSignal.timeout(30000),
  });
  if (!res.ok) throw new Error('Serper HTTP ' + res.status);
  const list = (await res.json()).images || [];
  await withTmp(async dir => {
    const files = [];
    for (const item of list) {
      if (files.length >= count) break;
      const tmp = path.join(dir, `img${files.length}`);
      try {
        const type = await download(item.imageUrl, tmp, { 'User-Agent': 'Mozilla/5.0' });
        const ext = { 'image/jpeg': 'jpg', 'image/png': 'png', 'image/gif': 'gif' }[type.split(';')[0]];
        if (!ext || fs.statSync(tmp).size > 8e6) continue;
        fs.renameSync(tmp, `${tmp}.${ext}`);
        files.push(`${tmp}.${ext}`);
      } catch { /* رابط معطوب: ننتقل للتالي */ }
    }
    if (!files.length) return send('لم أجد صوراً قابلة للتنزيل.', tid);
    await sendFiles(tid, `🖼️ ${query}`, files);
  });
}

async function media(tid, query, video) {
  await withTmp(async dir => {
    const data = JSON.parse(await ytdlp(['-J', '--', 'ytsearch1:' + query], dir));
    const v = data.entries ? data.entries[0] : data;
    if (!v) return send('لم أجد نتائج.', tid);
    if (video && (!v.duration || v.duration > CFG.maxSeconds))
      return send(`⛔ "${v.title}" مدته ${v.duration ? Math.ceil(v.duration / 60) + ' دقيقة تقريباً' : 'غير محددة (بث مباشر؟)'}، والحد 5 دقائق.`, tid);
    const format = video
      ? ['-f', 'bv*[height<=480][vcodec^=avc1]+ba[ext=m4a]/b[height<=480][ext=mp4]/b[height<=480]', '--merge-output-format', 'mp4']
      : ['-f', 'ba/b', '-x', '--audio-format', 'mp3', '--audio-quality', '5'];
    await ytdlp([...format, '--max-filesize', '100M', '--ffmpeg-location', require('ffmpeg-static'),
      '-o', path.join(dir, 'media.%(ext)s'), '--', v.webpage_url || v.url], dir);
    const file = path.join(dir, video ? 'media.mp4' : 'media.mp3');
    if (!fs.existsSync(file)) return send('⛔ الملف أكبر من الحد المسموح أو تعذر تنزيله.', tid);
    const size = fs.statSync(file).size;
    if (size > CFG.maxBytes)
      return send(`⛔ حجم الملف ${(size / 1048576).toFixed(1)}MB، وهو أكبر من حد Messenger (25MB).`, tid);
    await sendFiles(tid, `${video ? '🎬' : '🎵'} ${v.title}`, [file]);
  });
}

/* ---------- الأوامر ---------- */
const MENU_WORDS = ['up', 'menu', 'bot', 'بوت', 'taha'];
const MENU = `📋 قائمة الأوامر

🛡️ حماية المجموعة
• اسم | كنيات | صورة
• كنية (رد/تاغ)
• antiout | ترحيب
• للإيقاف: اسم الميزة + ايقاف
• طرد (رد/تاغ)

🚫 مكافحة السبام
• سبام | سبام ايقاف
• سبام <رسائل> <ثواني>

🎞️ الوسائط
• صور <بحث> <عدد حتى 6>
• اغنية <اسم>
• يوت <اسم> (حتى 5 دقائق)

👑 المطوّر الأساسي
• dev | undev (رد/تاغ)
• lock | unlock`;

const norm = s => s.replace(/[أإآ]/g, 'ا').replace(/[٠-٩]/g, d => '٠١٢٣٤٥٦٧٨٩'.indexOf(d)).toLowerCase();

// يرجع دالة التنفيذ، أو null إن لم تكن الرسالة أمراً مسموحاً لهذا الشخص
function parse(e) {
  const tid = e.threadID, uid = String(e.senderID);
  const body = (e.body || '').trim();
  if (!body) return null;
  const dev = isDev(uid);
  if (!dev && db.locked) return null;

  const [first, ...restArr] = body.split(/\s+/);
  const cmd = norm(first), rest = restArr.join(' ');

  if (MENU_WORDS.includes(norm(body))) return () => send(MENU, tid);

  if (cmd === 'صور') {
    const m = norm(rest).match(/^(.+?)\s+(\d+)$/);
    if (!m || +m[2] < 1) return null;
    const q = rest.replace(/\s+\S+$/, '');
    return () => images(tid, q, Math.min(+m[2], CFG.maxImages));
  }
  if ((cmd === 'اغنية' || cmd === 'يوت') && rest) return () => media(tid, rest, cmd === 'يوت');

  if (!dev) return null;

  // الهدف: الرد أولاً ثم التاغ. ما بعد الأمر يجب ألا يحوي غير التاغ
  const mentions = Object.entries(e.mentions || {});
  const leftover = t => mentions.reduce((s, [, name]) => s.replace(name, ''), t).replace(/@/g, '').trim();
  const target = String(e.messageReply?.senderID || mentions[0]?.[0] || '');
  const bare = leftover(rest) === '';
  const off = norm(leftover(rest)) === 'ايقاف';
  const t = () => thread(tid);
  const done = msg => { saveDB(); return send(msg, tid); };
  const needTarget = () => send('رُدّ على رسالة العضو أو اعمل له تاغ.', tid);

  if (['dev', 'undev', 'lock', 'unlock'].includes(cmd)) {
    if (!isMain(uid) || !bare) return null;
    if (cmd === 'lock' || cmd === 'unlock') {
      if (rest) return null;
      return () => { db.locked = cmd === 'lock'; return done(db.locked ? '🔒 الأوامر للمطوّرين فقط.' : '🔓 القائمة والوسائط متاحة للأعضاء.'); };
    }
    return async () => {
      if (!target) return needTarget();
      if (isMain(target)) return send('هذا المطوّر الأساسي.', tid);
      db.devs = db.devs.filter(d => d !== target);
      if (cmd === 'dev') db.devs.push(target);
      return done(`${cmd === 'dev' ? '✅ صار مطوّراً' : '❎ سُحبت صلاحية'}: ${await userName(target)}`);
    };
  }

  if (cmd === 'طرد') {
    if (!bare) return null;
    return async () => {
      if (!target) return needTarget();
      if (isMain(target)) return send('⛔ لا يمكن طرد المطوّر الأساسي.', tid);
      if (target === String(api.getCurrentUserID())) return send('لن أطرد نفسي.', tid);
      await kick(target, tid);
    };
  }

  if (cmd === 'سبام') {
    const m = norm(rest).match(/^(\d+)\s+(\d+)$/);
    if (rest === '') return () => { t().spam.on = true; return done(`✅ مكافحة السبام: أكثر من ${t().spam.max} رسائل خلال ${t().spam.secs} ثانية.`); };
    if (norm(rest) === 'ايقاف') return () => { t().spam.on = false; return done('❎ أُوقفت مكافحة السبام.'); };
    if (m && +m[1] > 0 && +m[2] > 0) return () => { Object.assign(t().spam, { max: +m[1], secs: +m[2] }); return done(`✅ الحد الجديد: ${m[1]} رسائل / ${m[2]} ثانية.`); };
    return null;
  }

  const feature = { 'اسم': 'name', 'كنيات': 'nicks', 'كنية': 'single', 'صورة': 'image', 'antiout': 'antiout', 'ترحيب': 'welcome' }[cmd];
  if (!feature || !(bare || off)) return null;

  if (feature === 'single') return async () => {
    if (off) {
      if (target) delete t().singles[target]; else t().singles = {};
      return done('❎ أُوقفت حماية الكنية.');
    }
    if (!target) return needTarget();
    t().singles[target] = (await info(tid)).nicknames?.[target] || '';
    return done(`✅ كنية ${await userName(target)} محمية.`);
  };
  if (off) return () => { delete t()[feature]; return done(`❎ أُوقف: ${first}`); };

  return async () => {
    const th = t();
    if (feature === 'antiout' || feature === 'welcome') th[feature] = true;
    else {
      const i = await info(tid);
      if (feature === 'name') th.name = { value: i.threadName || i.name || '' };
      if (feature === 'nicks') {
        const map = {};
        for (const id of i.participantIDs || []) map[id] = '';
        th.nicks = Object.assign(map, i.nicknames || {});
      }
      if (feature === 'image') {
        if (!i.imageSrc) return send('لا توجد صورة للمجموعة لحفظها.', tid);
        const file = path.join(DATA_DIR, 'images', `${String(tid).replace(/\D/g, '')}.jpg`);
        await download(i.imageSrc, file);
        th.image = file;
      }
    }
    return done(`✅ تم تفعيل: ${first}`);
  };
}

/* ---------- السبام ---------- */
const hits = new Map(), warned = new Map();
async function antiSpam(e) {
  const { threadID: tid } = e, uid = String(e.senderID), cfg = db.threads[tid]?.spam;
  if (!cfg?.on || isDev(uid)) return false;
  const key = tid + ':' + uid, now = Date.now();
  const list = (hits.get(key) || []).filter(x => now - x < cfg.secs * 1000);
  list.push(now);
  hits.set(key, list);
  if (list.length <= cfg.max) return false;
  hits.delete(key);
  if (now - (warned.get(key) || 0) < 600000) { // التكرار خلال 10 دقائق
    warned.delete(key);
    await kick(uid, tid);
  } else {
    warned.set(key, now);
    await send(`⚠️ ${await userName(uid)}: توقف عن السبام، التكرار يعني الطرد.`, tid);
  }
  return true;
}

/* ---------- أحداث المجموعة ---------- */
const pending = new Set(); // يمنع تكديس نفس الاستعادة
async function restore(key, tid, what, fn) {
  if (pending.has(key)) return;
  pending.add(key);
  try { await sleep(CFG.gap); await groupOp(tid, what, fn); }
  finally { pending.delete(key); }
}
async function onEvent(e) {
  const tid = e.threadID, th = db.threads[tid];
  if (!th) return;
  const me = String(api.getCurrentUserID()), author = String(e.author || '');
  const d = e.logMessageData || {}, type = e.logMessageType || (e.type === 'change_thread_image' ? 'log:thread-image' : '');

  if (type === 'log:thread-name' && th.name && author !== me)
    await restore('name' + tid, tid, 'استعادة الاسم', () => setTitle(th.name.value, tid));

  if (type === 'log:user-nickname' && author !== me) {
    const id = String(d.participant_id || d.participantID);
    const want = th.singles?.[id] ?? th.nicks?.[id];
    if (want !== undefined && want !== (d.nickname || ''))
      await restore('nick' + tid + id, tid, 'استعادة الكنية', () => setNick(want, tid, id));
  }

  if (type === 'log:thread-image' && th.image && author !== me)
    await restore('img' + tid, tid, 'استعادة الصورة', async () => {
      const s = fs.createReadStream(th.image).on('error', e => console.error('صورة:', e.message));
      try { await setImage(s, tid); } finally { s.destroy(); }
    });

  if (type === 'log:unsubscribe') {
    const left = String(d.leftParticipantFbId);
    if (left === me) return;
    if (th.welcome) await send(`👋 وداعاً ${await userName(left)}`, tid);
    if (th.antiout && author === left)
      await restore('out' + tid + left, tid, 'إعادة العضو (antiout)', () => addUser(left, tid));
  }
  if (type === 'log:subscribe' && th.welcome) {
    const names = (d.addedParticipants || []).filter(p => String(p.userFbId) !== me).map(p => p.fullName);
    if (names.length) await send(`🌟 أهلاً وسهلاً ${names.join('، ')}`, tid);
  }
}

/* ---------- الموجّه ---------- */
let mediaChain = Promise.resolve(); // وسائط واحدة في كل مرة
async function handle(e) {
  if (!e) return;
  if (e.type === 'event' || e.type === 'change_thread_image') return onEvent(e);
  if (e.type !== 'message' && e.type !== 'message_reply') return;
  if (String(e.senderID) === String(api.getCurrentUserID())) return;
  if (await antiSpam(e)) return;
  const run = parse(e);
  if (!run) return;
  const stop = startTyping(e.threadID);
  try {
    await sleep(CFG.replyDelay);
    if (/^(صور|اغنية|يوت)\s/.test(norm(e.body.trim()))) {
      const job = mediaChain.then(run);
      mediaChain = job.catch(() => {});
      await job;
    } else await run();
  } catch (err) {
    console.error('أمر:', err.message);
    await send('⚠️ تعذر تنفيذ الأمر: ' + err.message.slice(0, 200), e.threadID);
  } finally { stop(); }
}

/* ---------- التشغيل ---------- */
function readAppState() {
  if (!process.env.APPSTATE) throw new Error('المتغير APPSTATE غير موجود');
  let list;
  try { list = JSON.parse(process.env.APPSTATE); } catch { throw new Error('APPSTATE ليس JSON صالحاً'); }
  if (!Array.isArray(list)) throw new Error('APPSTATE يجب أن يكون مصفوفة كوكيز');
  const state = list.map(c => ({ ...c, key: c.key || c.name }));
  if (!state.some(c => c.key === 'c_user')) throw new Error('APPSTATE لا يحوي الكوكي c_user');
  return state;
}
async function resolveDev(value, appState) {
  if (!value) throw new Error('المتغير DEV_PROFILE غير موجود');
  const direct = value.trim().match(/^(\d{5,})$/) || value.match(/[?&]id=(\d{5,})/) || value.match(/\/(?:people\/[^/]+\/)?(\d{5,})\/?(?:\?|$)/);
  if (direct) return direct[1];
  const url = new URL(value.trim());
  if (url.protocol !== 'https:' || !/(^|\.)facebook\.com$/.test(url.hostname)) throw new Error('DEV_PROFILE ليس رابط فيسبوك');
  const res = await fetch(url, {
    headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130 Safari/537.36', 'Accept': 'text/html', 'Sec-Fetch-Mode': 'navigate',
      Cookie: appState.map(c => `${c.key}=${c.value}`).join('; ') },
    signal: AbortSignal.timeout(30000),
  });
  const id = (await res.text()).match(/"userID":"(\d+)"/)?.[1];
  const self = appState.find(c => c.key === 'c_user').value;
  if (!id || id === self) throw new Error('تعذر استخراج ID من الرابط. استخدم facebook.com/profile.php?id=رقمك');
  return id;
}

function listen() {
  let dead = false;
  const listener = api.listenMqtt((err, event) => {
    if (err) {
      console.error('الاتصال:', err.error || err.message || err);
      if (dead) return;
      dead = true;
      try { (listener?.stopListening || api.stopListenMqtt)?.call(listener || api); } catch {}
      setTimeout(listen, 15000);
      return;
    }
    handle(event).catch(e => console.error('حدث:', e.message));
  });
}

async function main() {
  loadDB();
  const appState = readAppState();
  db.mainDev = await resolveDev(process.env.DEV_PROFILE, appState);
  saveDB();
  await ensureYtdlp().catch(e => console.error('yt-dlp غير متاح (اغنية/يوت لن يعملا):', e.message));

  const mod = require('ws3-fca');
  const login = mod.login || mod;
  api = await new Promise((resolve, reject) =>
    login({ appState }, { listenEvents: true, selfListen: false, online: true }, (err, a) => err ? reject(err) : resolve(a)));
  api.setOptions?.({ listenEvents: true, selfListen: false });

  const missing = [['gcname', 'setTitle'], ['nickname', 'changeNickname'], ['gcmember', 'removeUserFromGroup'],
    ['changeGroupImage', 'changeThreadImage'], ['sendTypingIndicator'], ['getThreadInfo'], ['getUserInfo'], ['sendMessage'], ['listenMqtt']]
    .filter(names => !names.some(has)).map(n => n.join('/'));
  if (missing.length) console.warn('⚠️ دوال ناقصة في المكتبة:', missing.join(', '));
  listen();
  console.log('✅ البوت يعمل بالحساب', api.getCurrentUserID());
}

process.on('unhandledRejection', e => console.error('unhandledRejection:', e?.message || e));
process.on('uncaughtException', e => console.error('uncaughtException:', e.message));

if (require.main === module) {
  main().catch(e => { console.error('❌ فشل التشغيل:', e.error || e.message || e); process.exit(1); });
}
module.exports = { CFG, handle, resolveDev, readAppState, loadDB, state: () => db, setApi: a => { api = a; } };
