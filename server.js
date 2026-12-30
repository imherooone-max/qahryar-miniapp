const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const zlib = require('node:zlib');

const firebaseConfig = JSON.parse(
  fs.readFileSync(path.join(__dirname, 'firebase-applet-config.json'), 'utf8')
);

const PROJECT_ID = firebaseConfig.projectId;
const DATABASE_ID = firebaseConfig.firestoreDatabaseId || '(default)';
const FS_DOC_BASE = `https://firestore.googleapis.com/v1/projects/${encodeURIComponent(PROJECT_ID)}/databases/${encodeURIComponent(DATABASE_ID)}/documents`;
const FS_DOC_NAME_PREFIX = `projects/${PROJECT_ID}/databases/${DATABASE_ID}/documents`;
const CERTS_URL = 'https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com';

const ADMIN_EMAIL = (process.env.ADMIN_EMAIL || 'im.heroo.one@gmail.com').toLowerCase();
const OWNER_TELEGRAM_ID = String(process.env.OWNER_TELEGRAM_ID || '5414578437').trim();
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN || '';
const ALLOWED_EMOJIS = ['❤️', '🔥', '👍', '👎'];
const ZERO_REACTIONS = { '❤️': 0, '🔥': 0, '👍': 0, '👎': 0 };

// ---------- Firestore Live Client & Short-Lived Single-Instance Cache ----------
const USE_LOCAL_STORE = !process.env.K_SERVICE && process.env.LOCAL_TEST_STORE === '1';
const ALL_COLS = [
  'appSettings', 'privateConfig', 'series', 'seriesViews', 'episodes', 'episodePages', 'pageAssets',
  'vipUsers', 'comments', 'tickets', 'donations', 'userProfiles', 'collabRequests',
  'notifications', 'galleryFiles', 'botSubscribers', 'botChannels',
];
const localStore = Object.fromEntries(ALL_COLS.map(c => [c, new Map()]));

const FS_COL_TTL_MS = 15 * 1000;
const fsColCache = new Map(); // col -> { map: Map<id, data>, expiresAt: number }
const fsDocCache = new Map(); // "col:id" -> { data: object|null, updateTime: string, expiresAt: number }
const fsInflightCol = new Map();
const fsInflightDoc = new Map();

function createTimeoutError(msg = 'زمان انتظار ارتباط با سرویس به پایان رسید.') {
  const e = new Error(msg);
  e.name = 'TimeoutError';
  e.status = 504;
  return e;
}

function raceWithTimeout(promise, timeoutMs, onTimeout) {
  const effectiveTimeout = Math.max(1000, Number(timeoutMs) || 20000);
  return new Promise((resolve, reject) => {
    let settled = false;
    const tid = setTimeout(() => {
      if (settled) return;
      settled = true;
      try { if (typeof onTimeout === 'function') onTimeout(); } catch {}
      reject(createTimeoutError());
    }, effectiveTimeout);
    Promise.resolve(promise).then(
      val => {
        if (settled) return;
        settled = true;
        clearTimeout(tid);
        resolve(val);
      },
      err => {
        if (settled) return;
        settled = true;
        clearTimeout(tid);
        reject(err);
      }
    );
  });
}

async function fetchWithTimeout(url, options = {}, timeoutMs = 20000) {
  const effectiveTimeout = Math.max(1000, Number(timeoutMs) || 20000);
  const ctrl = new AbortController();
  let timedOut = false;
  try {
    return await raceWithTimeout(
      fetch(url, { ...options, signal: ctrl.signal }),
      effectiveTimeout,
      () => {
        timedOut = true;
        try { ctrl.abort(); } catch {}
      }
    );
  } catch (err) {
    if (timedOut || err?.name === 'TimeoutError' || err?.name === 'AbortError' || String(err?.message || '').toLowerCase().includes('aborted')) {
      throw createTimeoutError();
    }
    throw err;
  }
}

async function readResTextWithTimeout(res, timeoutMs = 15000) {
  return raceWithTimeout(res.text(), timeoutMs);
}

async function readResJsonWithTimeout(res, timeoutMs = 15000) {
  const text = await readResTextWithTimeout(res, timeoutMs);
  return JSON.parse(text);
}

function cachePutDoc(col, docId, data, updateTime = 'live') {
  const key = `${col}:${docId}`;
  const now = Date.now();
  const cloned = structuredClone(data);
  if (col !== 'pageAssets' || JSON.stringify(cloned).length < 400000) {
    fsDocCache.set(key, { data: cloned, updateTime, expiresAt: now + FS_COL_TTL_MS });
  }
  const colEntry = fsColCache.get(col);
  if (colEntry && colEntry.map) {
    colEntry.map.set(docId, cloned);
    colEntry.expiresAt = Math.max(colEntry.expiresAt, now + FS_COL_TTL_MS);
  }
}

function cacheDeleteDoc(col, docId) {
  const key = `${col}:${docId}`;
  fsDocCache.set(key, { data: null, updateTime: 'deleted', expiresAt: Date.now() + FS_COL_TTL_MS });
  const colEntry = fsColCache.get(col);
  if (colEntry && colEntry.map) {
    colEntry.map.delete(docId);
  }
}

// ---------- Short-Lived Catalog Cache ----------
const TELEGRAM_API_ORIGIN = String(process.env.TELEGRAM_API_ORIGIN || 'https://api.telegram.org').replace(/\/+$/, '');
const CATALOG_TTL_MS = 15000;
let catalogCache = { data: null, expiresAt: 0, inflight: null };
let vipCache = { docs: null, expiresAt: 0, inflight: null };
let botTokenCache = { token: '', botUsername: '', miniAppShortName: '', miniAppUrl: '', channelChatId: '', expiresAt: 0 };
let notificationsCache = { items: null, expiresAt: 0 };

function invalidateCatalogCache() {
  catalogCache.data = null;
  catalogCache.expiresAt = 0;
}

function invalidateVipCache() {
  vipCache.docs = null;
  vipCache.expiresAt = 0;
}

function invalidateBotConfigCache() {
  botTokenCache.expiresAt = 0;
}

function invalidateNotificationsCache() {
  notificationsCache.items = null;
  notificationsCache.expiresAt = 0;
}


// ---------- GCP Service Account Access Token (Cloud Run Metadata Server) ----------
let cachedSaToken = { token: '', expiresAt: 0 };

async function getGcpAccessToken() {
  if (process.env.FIRESTORE_ACCESS_TOKEN) return process.env.FIRESTORE_ACCESS_TOKEN;
  const now = Date.now();
  if (cachedSaToken.token && cachedSaToken.expiresAt - 60000 > now) {
    return cachedSaToken.token;
  }
  const res = await fetchWithTimeout(
    'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token',
    { headers: { 'Metadata-Flavor': 'Google' } },
    8000
  );
  if (!res.ok) throw new Error(`Metadata token error HTTP ${res.status}`);
  const data = await readResJsonWithTimeout(res, 6000);
  cachedSaToken = {
    token: data.access_token,
    expiresAt: now + (Number(data.expires_in) || 3600) * 1000,
  };
  return cachedSaToken.token;
}

// ---------- Firestore REST v1 Codec ----------
function toFsValue(val) {
  if (val === null || val === undefined) return { nullValue: null };
  if (typeof val === 'boolean') return { booleanValue: val };
  if (typeof val === 'number') {
    if (!Number.isFinite(val)) return { integerValue: '0' };
    return Number.isInteger(val) ? { integerValue: String(val) } : { doubleValue: val };
  }
  if (typeof val === 'string') return { stringValue: val };
  if (Array.isArray(val)) {
    return { arrayValue: { values: val.filter(x => x !== undefined).map(toFsValue) } };
  }
  if (typeof val === 'object') {
    return { mapValue: { fields: toFsFields(val) } };
  }
  return { stringValue: String(val) };
}

function toFsFields(obj) {
  const fields = {};
  for (const [k, v] of Object.entries(obj || {})) {
    if (v !== undefined) fields[k] = toFsValue(v);
  }
  return fields;
}

function fromFsValue(v) {
  if (!v || typeof v !== 'object') return null;
  if ('nullValue' in v) return null;
  if ('booleanValue' in v) return Boolean(v.booleanValue);
  if ('integerValue' in v) return Number(v.integerValue);
  if ('doubleValue' in v) return Number(v.doubleValue);
  if ('stringValue' in v) return v.stringValue;
  if ('timestampValue' in v) return v.timestampValue;
  if ('arrayValue' in v) return (v.arrayValue.values || []).map(fromFsValue);
  if ('mapValue' in v) return fromFsFields(v.mapValue.fields || {});
  return null;
}

function fromFsFields(fields) {
  const out = {};
  for (const [k, v] of Object.entries(fields || {})) {
    out[k] = fromFsValue(v);
  }
  return out;
}

function extractDocId(docName) {
  const parts = String(docName || '').split('/');
  return parts[parts.length - 1] || '';
}

async function fsRequest(url, options = {}) {
  const isGet = !options.method || String(options.method).toUpperCase() === 'GET';
  const maxAttempts = isGet ? 2 : 1;
  let lastErr = null;
  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    try {
      const token = await getGcpAccessToken();
      const res = await fetchWithTimeout(url, {
        ...options,
        headers: {
          Authorization: `Bearer ${token}`,
          'Content-Type': 'application/json',
          ...(options.headers || {}),
        },
      }, 20000);
      if (isGet && attempt === 0 && (res.status === 429 || res.status >= 502)) {
        await new Promise(r => setTimeout(r, 350));
        continue;
      }
      return res;
    } catch (err) {
      lastErr = err;
      if (isGet && attempt === 0) {
        await new Promise(r => setTimeout(r, 350));
        continue;
      }
      if (!err.status) err.status = 503;
      throw err;
    }
  }
  const failErr = lastErr || new Error('خطا در ارتباط با پایگاه داده');
  if (!failErr.status) failErr.status = 503;
  throw failErr;
}

async function fsGetDoc(col, docId, opts = {}) {
  if (USE_LOCAL_STORE) {
    const item = localStore[col]?.get(docId);
    return item ? { id: docId, data: structuredClone(item), updateTime: 'local' } : null;
  }
  const key = `${col}:${docId}`;
  const fresh = Boolean(opts && opts.fresh);
  if (!fresh) {
    const now = Date.now();
    const cachedDoc = fsDocCache.get(key);
    if (cachedDoc && cachedDoc.expiresAt > now) {
      return cachedDoc.data ? { id: docId, data: structuredClone(cachedDoc.data), updateTime: cachedDoc.updateTime } : null;
    }
    const colCache = fsColCache.get(col);
    if (colCache && colCache.expiresAt > now && colCache.map) {
      if (colCache.map.has(docId)) {
        return { id: docId, data: structuredClone(colCache.map.get(docId)), updateTime: 'live' };
      }
      return null;
    }
    if (fsInflightDoc.has(key)) return fsInflightDoc.get(key);
  }
  const p = (async () => {
    try {
      const res = await fsRequest(`${FS_DOC_BASE}/${encodeURIComponent(col)}/${encodeURIComponent(docId)}`);
      if (res.status === 404) {
        fsDocCache.set(key, { data: null, updateTime: '404', expiresAt: Date.now() + FS_COL_TTL_MS });
        return null;
      }
      if (!res.ok) {
        const errText = await readResTextWithTimeout(res, 10000).catch(() => '');
        const err = new Error(`Firestore GET ${col}/${docId} failed (${res.status}): ${errText}`);
        err.status = (res.status >= 500 || res.status === 429) ? 503 : res.status;
        throw err;
      }
      const doc = await readResJsonWithTimeout(res, 15000);
      const data = fromFsFields(doc.fields);
      cachePutDoc(col, docId, data, doc.updateTime || 'live');
      return { id: extractDocId(doc.name), data, updateTime: doc.updateTime };
    } catch (err) {
      if (!err.status) err.status = 503;
      throw err;
    } finally {
      if (!fresh) fsInflightDoc.delete(key);
    }
  })();
  if (!fresh) fsInflightDoc.set(key, p);
  return p;
}

async function fsListCollection(col, opts = {}) {
  if (USE_LOCAL_STORE) {
    return Array.from(localStore[col]?.entries() || []).map(([id, data]) => ({
      id,
      data: structuredClone(data),
    }));
  }
  const fresh = Boolean(opts && opts.fresh);
  if (!fresh) {
    const now = Date.now();
    const cached = fsColCache.get(col);
    if (cached && cached.expiresAt > now) {
      return Array.from(cached.map.entries()).map(([id, data]) => ({ id, data: structuredClone(data) }));
    }
    if (fsInflightCol.has(col)) return fsInflightCol.get(col);
  }
  const p = (async () => {
    try {
      const items = [];
      const map = new Map();
      let pageToken = '';
      do {
        const url = `${FS_DOC_BASE}/${encodeURIComponent(col)}?pageSize=1000${pageToken ? `&pageToken=${encodeURIComponent(pageToken)}` : ''}`;
        const res = await fsRequest(url);
        if (!res.ok) {
          const errText = await readResTextWithTimeout(res, 10000).catch(() => '');
          const err = new Error(`Firestore LIST ${col} failed (${res.status}): ${errText}`);
          err.status = (res.status >= 500 || res.status === 429) ? 503 : res.status;
          throw err;
        }
        const body = await readResJsonWithTimeout(res, 15000);
        for (const doc of body.documents || []) {
          const id = extractDocId(doc.name);
          const data = fromFsFields(doc.fields);
          items.push({ id, data });
          map.set(id, data);
          if (col !== 'pageAssets') {
            fsDocCache.set(`${col}:${id}`, { data, updateTime: doc.updateTime || 'live', expiresAt: Date.now() + FS_COL_TTL_MS });
          }
        }
        pageToken = body.nextPageToken || '';
      } while (pageToken);
      fsColCache.set(col, { map, expiresAt: Date.now() + FS_COL_TTL_MS });
      return items.map(x => ({ id: x.id, data: structuredClone(x.data) }));
    } catch (err) {
      if (!err.status) err.status = 503;
      throw err;
    } finally {
      if (!fresh) fsInflightCol.delete(col);
    }
  })();
  if (!fresh) fsInflightCol.set(col, p);
  return p;
}

async function fsQueryEqual(col, field, value, opts = {}) {
  if (USE_LOCAL_STORE) {
    return Array.from(localStore[col]?.entries() || [])
      .filter(([, d]) => d && d[field] === value)
      .map(([id, data]) => ({ id, data: structuredClone(data) }));
  }
  const docs = await fsListCollection(col, opts);
  return docs.filter(d => d && d.data && d.data[field] === value);
}

async function fsSetDoc(col, docId, data, updateTimePrecondition = null) {
  if (USE_LOCAL_STORE) {
    localStore[col].set(docId, structuredClone(data));
    return;
  }
  const isRealTs = updateTimePrecondition && /^\d{4}-\d{2}-\d{2}T/.test(String(updateTimePrecondition));
  const qs = isRealTs
    ? `?currentDocument.updateTime=${encodeURIComponent(updateTimePrecondition)}`
    : '';
  const res = await fsRequest(
    `${FS_DOC_BASE}/${encodeURIComponent(col)}/${encodeURIComponent(docId)}${qs}`,
    {
      method: 'PATCH',
      body: JSON.stringify({ fields: toFsFields(data) }),
    }
  );
  if (!res.ok) {
    const errText = await res.text();
    const err = new Error(`Firestore PATCH ${col}/${docId} failed (${res.status}): ${errText}`);
    err.status = (res.status >= 500 || res.status === 429) ? 503 : res.status;
    throw err;
  }
  let updateTime = 'live';
  try {
    const saved = await res.json();
    if (saved && saved.updateTime) updateTime = saved.updateTime;
  } catch {}
  cachePutDoc(col, docId, data, updateTime);
}

async function fsUpdateFields(col, docId, partialData) {
  if (USE_LOCAL_STORE) {
    const old = localStore[col].get(docId) || {};
    localStore[col].set(docId, { ...old, ...structuredClone(partialData) });
    return;
  }
  const keys = Object.keys(partialData).filter(k => partialData[k] !== undefined);
  const mask = keys.map(k => `updateMask.fieldPaths=${encodeURIComponent(k)}`).join('&');
  const res = await fsRequest(
    `${FS_DOC_BASE}/${encodeURIComponent(col)}/${encodeURIComponent(docId)}?${mask}`,
    {
      method: 'PATCH',
      body: JSON.stringify({ fields: toFsFields(partialData) }),
    }
  );
  if (!res.ok) {
    const errText = await res.text();
    const err = new Error(`Firestore UPDATE ${col}/${docId} failed (${res.status}): ${errText}`);
    err.status = (res.status >= 500 || res.status === 429) ? 503 : res.status;
    throw err;
  }
  try {
    const saved = await res.json();
    if (saved && saved.fields) {
      cachePutDoc(col, docId, fromFsFields(saved.fields), saved.updateTime || 'live');
    } else {
      fsDocCache.delete(`${col}:${docId}`);
      fsColCache.delete(col);
    }
  } catch {
    fsDocCache.delete(`${col}:${docId}`);
    fsColCache.delete(col);
  }
}

async function fsDeleteDoc(col, docId) {
  if (USE_LOCAL_STORE) {
    localStore[col].delete(docId);
    return;
  }
  const res = await fsRequest(
    `${FS_DOC_BASE}/${encodeURIComponent(col)}/${encodeURIComponent(docId)}`,
    { method: 'DELETE' }
  );
  if (!res.ok && res.status !== 404) {
    const errText = await res.text();
    const err = new Error(`Firestore DELETE ${col}/${docId} failed (${res.status}): ${errText}`);
    err.status = (res.status >= 500 || res.status === 429) ? 503 : res.status;
    throw err;
  }
  cacheDeleteDoc(col, docId);
}

async function fsBatchWrite(writes) {
  if (!writes.length) return;
  if (USE_LOCAL_STORE) {
    for (const w of writes) {
      if (w.type === 'set') localStore[w.col].set(w.id, structuredClone(w.data));
      else if (w.type === 'delete') localStore[w.col].delete(w.id);
    }
    return;
  }
  for (let i = 0; i < writes.length; i += 350) {
    const chunk = writes.slice(i, i + 350).map(w => {
      const name = `${FS_DOC_NAME_PREFIX}/${w.col}/${w.id}`;
      if (w.type === 'delete') return { delete: name };
      return { update: { name, fields: toFsFields(w.data) } };
    });
    const res = await fsRequest(`${FS_DOC_BASE}:commit`, {
      method: 'POST',
      body: JSON.stringify({ writes: chunk }),
    });
    if (!res.ok) {
      const errText = await res.text();
      const err = new Error(`Firestore COMMIT failed (${res.status}): ${errText}`);
      err.status = (res.status >= 500 || res.status === 429) ? 503 : res.status;
      throw err;
    }
  }
  for (const w of writes) {
    if (w.type === 'set') cachePutDoc(w.col, w.id, w.data, 'live');
    else if (w.type === 'delete') cacheDeleteDoc(w.col, w.id);
  }
}

// ---------- Firebase Auth ID Token Verification (RS256) ----------
let certCache = { certs: null, expiresAt: 0 };

async function getFirebaseCerts(forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && certCache.certs && certCache.expiresAt > now) {
    return certCache.certs;
  }
  const res = await fetch(CERTS_URL);
  if (!res.ok) throw new Error(`Cert fetch failed HTTP ${res.status}`);
  const cc = res.headers.get('cache-control') || '';
  const m = cc.match(/max-age=(\d+)/i);
  const maxAgeMs = m ? Number(m[1]) * 1000 : 3600 * 1000;
  const certs = await res.json();
  certCache = { certs, expiresAt: now + maxAgeMs };
  return certs;
}

async function verifyFirebaseIdToken(idToken) {
  const parts = String(idToken || '').split('.');
  if (parts.length !== 3) throw new Error('Malformed JWT');
  const [headerB64, payloadB64, sigB64] = parts;
  const header = JSON.parse(Buffer.from(headerB64, 'base64url').toString('utf8'));
  const payload = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8'));

  if (header.alg !== 'RS256' || !header.kid) throw new Error('Invalid JWT header');
  const nowSec = Math.floor(Date.now() / 1000);
  if (payload.aud !== PROJECT_ID) throw new Error('Invalid audience');
  if (payload.iss !== `https://securetoken.google.com/${PROJECT_ID}`) throw new Error('Invalid issuer');
  if (typeof payload.sub !== 'string' || !payload.sub || payload.sub.length > 128) throw new Error('Invalid sub');
  if (typeof payload.exp !== 'number' || payload.exp <= nowSec) throw new Error('Token expired');
  if (typeof payload.iat !== 'number' || payload.iat > nowSec + 300) throw new Error('Invalid iat');

  let certs = await getFirebaseCerts(false);
  if (!certs[header.kid]) {
    certs = await getFirebaseCerts(true);
  }
  const pem = certs[header.kid];
  if (!pem) throw new Error('Unknown key ID');

  const verifier = crypto.createVerify('RSA-SHA256');
  verifier.update(`${headerB64}.${payloadB64}`);
  const ok = verifier.verify(pem, Buffer.from(sigB64, 'base64url'));
  if (!ok) throw new Error('Invalid signature');
  return payload;
}

async function verifyAdminAuth(req) {
  const header = req.headers.authorization || '';
  if (header.startsWith('Bearer ')) {
    try {
      const decoded = await verifyFirebaseIdToken(header.slice(7).trim());
      const email = String(decoded.email || '').toLowerCase();
      if (decoded.email_verified !== true || email !== ADMIN_EMAIL) {
        const err = new Error('این حساب گوگل دسترسی مدیریت ندارد.');
        err.status = 403;
        throw err;
      }
      return decoded;
    } catch (err) {
      if (!err.status) err.status = 401;
      throw err;
    }
  }
  const tgHeader = req.headers['x-telegram-init-data'] || '';
  if (tgHeader) {
    const botCfg = await getTelegramBotConfig();
    const caller = resolveTelegramIdentity(null, null, req.headers, botCfg.token);
    if (isCallerOwner(caller)) {
      return { sub: `tg:${caller.tgId}`, email: ADMIN_EMAIL, ownerTelegramId: caller.tgId };
    }
  }
  const err = new Error('توکن احراز هویت ارسال نشده است.');
  err.status = 401;
  throw err;
}

async function verifyChannelAdminOrOwnerAuth(req) {
  const header = String(req.headers.authorization || '');
  if (header.startsWith('Bearer ')) {
    const decoded = await verifyAdminAuth(req);
    return { caller: { tgId: OWNER_TELEGRAM_ID, username: 'owner', firstName: 'مالک کل', verified: true, hasInitDataUser: true }, isOwner: true, profile: null, decoded };
  }
  const botCfg = await getTelegramBotConfig();
  const caller = resolveTelegramIdentity(null, null, req.headers, botCfg.token);
  if (isCallerOwner(caller)) {
    const profile = await ensureAndFetchUserProfile(caller);
    return { caller, isOwner: true, profile };
  }
  if (caller.tgId) {
    const profile = await ensureAndFetchUserProfile(caller);
    if (profile && !profile.banned && profile.role === 'channel_admin' && (caller.hasInitDataUser || !process.env.MINIAPP_STRICT_HMAC)) {
      return { caller, isOwner: false, profile };
    }
  }
  const err = new Error('دسترسی فقط برای ادمین کانال‌های تاییدشده یا مدیریت مجاز است.');
  err.status = 403;
  throw err;
}

// ---------- Sanitizers, Level Formula & Telegram Identity ----------
function cleanId(raw, fallbackPrefix = 'id') {
  const s = String(raw || '').trim().replace(/[^a-zA-Z0-9_-]/g, '-').slice(0, 80);
  return s || `${fallbackPrefix}-${Date.now().toString(36)}-${crypto.randomBytes(3).toString('hex')}`;
}

function cleanStr(val, maxLen = 4000) {
  return String(val ?? '').trim().slice(0, maxLen);
}

function calcPointsAndLevel(totalToman, stats = {}) {
  const donationToman = Math.max(0, Math.floor(Number(totalToman) || 0));
  const commentCount = Math.max(0, Math.floor(Number(stats.commentCount) || 0));
  const reactionCount = Math.max(0, Math.floor(Number(stats.reactionCount) || 0));
  const uploadCount = Math.max(0, Math.floor(Number(stats.uploadCount) || 0));
  const joinedMs = stats.joinedAt ? Date.parse(stats.joinedAt) : Date.now();
  const membershipDays = Number.isFinite(joinedMs) ? Math.max(0, (Date.now() - joinedMs) / 86400000) : 0;

  const donationPoints = donationToman * 1;
  const commentPoints = commentCount * 100;
  const reactionPoints = reactionCount * 300;
  const uploadPoints = uploadCount * 9000;
  const membershipPoints = Math.round(membershipDays * 0.00008 * 100000) / 100000;
  const totalPoints = Math.round((donationPoints + commentPoints + reactionPoints + uploadPoints + membershipPoints) * 100000) / 100000;

  const LEVELS = [
    { min: 0, title: 'تازه‌وارد' },
    { min: 2000, title: 'خواننده فعال' },
    { min: 10000, title: 'حامی کلاب' },
    { min: 30000, title: 'پشتیبان نقره‌ای' },
    { min: 100000, title: 'پشتیبان طلایی' },
    { min: 250000, title: 'قهرمان قهریار' },
    { min: 500000, title: 'اسطوره' },
    { min: 1000000, title: 'افسانه‌ای' },
  ];
  let level = 0;
  let curMin = 0;
  let nextMin = 2000;
  let levelTitle = LEVELS[0].title;
  if (totalPoints >= 1000000) {
    level = 7 + Math.floor((totalPoints - 1000000) / 1000000);
    curMin = (level - 6) * 1000000;
    nextMin = curMin + 1000000;
    levelTitle = 'افسانه‌ای';
  } else {
    for (let i = LEVELS.length - 1; i >= 0; i--) {
      if (totalPoints >= LEVELS[i].min) {
        level = i;
        curMin = LEVELS[i].min;
        nextMin = LEVELS[i + 1] ? LEVELS[i + 1].min : 1000000;
        levelTitle = LEVELS[i].title;
        break;
      }
    }
  }
  const span = Math.max(1, nextMin - curMin);
  const progressPct = Math.min(100, Math.max(0, Math.round(((totalPoints - curMin) / span) * 100)));
  const remainingToNext = Math.max(0, Math.round((nextMin - totalPoints) * 100) / 100);
  return {
    totalDonationToman: donationToman,
    totalPoints,
    levelTitle,
    nextLevelThreshold: nextMin,
    pointsBreakdown: {
      donationPoints,
      commentPoints,
      reactionPoints,
      uploadPoints,
      membershipPoints,
      commentCount,
      reactionCount,
      uploadCount,
      membershipDays: Math.floor(membershipDays),
    },
    level,
    progressPct,
    remainingToNext,
  };
}

function calcLevelInfo(totalToman, stats = {}) {
  return calcPointsAndLevel(totalToman, stats);
}

function normalizeReactions(raw) {
  const src = raw && typeof raw === 'object' ? raw : {};
  return {
    '❤️': Math.max(0, Number(src['❤️']) || 0),
    '🔥': Math.max(0, Number(src['🔥']) || 0),
    '👍': Math.max(0, Number(src['👍']) || 0),
    '👎': Math.max(0, Number(src['👎']) || 0),
  };
}

async function fetchTelegramBotUsername(token) {
  if (!token || !/^\d+:[A-Za-z0-9_-]{20,}$/.test(String(token).trim())) return '';
  try {
    const res = await fetchWithTimeout(`${TELEGRAM_API_ORIGIN}/bot${token}/getMe`, {}, 4000);
    const json = await readResJsonWithTimeout(res, 4000).catch(() => ({}));
    return (json && json.ok && json.result && json.result.username)
      ? String(json.result.username).replace(/^@/, '').trim()
      : '';
  } catch {
    return '';
  }
}

async function getTelegramBotConfig() {
  const now = Date.now();
  if (botTokenCache.expiresAt > now) {
    return botTokenCache;
  }
  const [privDoc, setDoc] = await Promise.all([
    fsGetDoc('privateConfig', 'telegram').catch(() => null),
    fsGetDoc('appSettings', 'main').catch(() => null),
  ]);
  const priv = (privDoc && privDoc.data) || {};
  const set = (setDoc && setDoc.data) || {};
  const token = cleanStr(process.env.TELEGRAM_BOT_TOKEN || priv.botToken || '', 240);
  let botUsername = cleanStr(priv.botUsername || set.botUsername || '', 64).replace(/^@/, '').trim();
  const miniAppShortName = cleanStr(priv.miniAppShortName || priv.short_name || set.miniAppShortName || '', 64).replace(/^\/+|\/+$/g, '').trim();
  const miniAppUrl = cleanStr(priv.miniAppUrl || set.miniAppUrl || process.env.PUBLIC_MINIAPP_URL || 'https://imherooone-max.github.io/qahryar-miniapp/', 500);
  const channelChatId = cleanStr(priv.channelChatId || set.channelChatId || '', 80);
  if (token && !botUsername) {
    const realName = await fetchTelegramBotUsername(token);
    if (realName) {
      botUsername = realName;
      fsSetDoc('privateConfig', 'telegram', {
        ...priv,
        botToken: priv.botToken || '',
        botUsername: realName,
        miniAppShortName,
        miniAppUrl,
        channelChatId,
        updatedAt: new Date().toISOString(),
      }).catch(() => {});
    }
  }
  botTokenCache = { token, botUsername, miniAppShortName, miniAppUrl, channelChatId, expiresAt: now + 60000 };
  return botTokenCache;
}

const SHORT_CODE_ALPHABET = 'abcdefghjkmnpqrstuvwxyz23456789';
function generateUniqueShortCode(usedSet, seedId = '') {
  const used = usedSet instanceof Set ? usedSet : new Set();
  if (seedId) {
    const hash = crypto.createHash('sha256').update(String(seedId)).digest();
    let candidate = '';
    for (let i = 0; i < 6; i++) {
      candidate += SHORT_CODE_ALPHABET[hash[i] % SHORT_CODE_ALPHABET.length];
    }
    if (!used.has(candidate.toLowerCase())) {
      used.add(candidate.toLowerCase());
      return candidate;
    }
  }
  for (let attempt = 0; attempt < 32; attempt++) {
    const bytes = crypto.randomBytes(6);
    let candidate = '';
    for (let i = 0; i < 6; i++) {
      candidate += SHORT_CODE_ALPHABET[bytes[i] % SHORT_CODE_ALPHABET.length];
    }
    if (!used.has(candidate.toLowerCase())) {
      used.add(candidate.toLowerCase());
      return candidate;
    }
  }
  const fallback = 'w' + Date.now().toString(36).slice(-5).toLowerCase();
  used.add(fallback);
  return fallback;
}

function buildSeriesDeepLink(cfg, series) {
  const code = String((series && (series.short_code || series.id)) || '').trim().replace(/^w_/, '');
  if (!code) return 'https://t.me/PhonoFileBot';
  return `https://t.me/PhonoFileBot?startapp=w_${encodeURIComponent(code)}`;
}

function appendTimestampParam(rawUrl, ts) {
  const s = String(rawUrl || '').trim();
  if (!s || s.startsWith('data:') || !ts) return s;
  const cleanTs = encodeURIComponent(String(ts));
  if (/([?&])t=[^&]*/i.test(s)) {
    return s.replace(/([?&])t=[^&]*/i, `$1t=${cleanTs}`);
  }
  return `${s}${s.includes('?') ? '&' : '?'}t=${cleanTs}`;
}

function stripTimestampParam(rawUrl) {
  return String(rawUrl || '')
    .trim()
    .replace(/([?&])(?:t|v)=[^&]*(?:&|$)/gi, (m, sep) => (m.endsWith('&') ? sep : ''))
    .replace(/[?&]$/, '');
}

function normalizeCoverRef(raw) {
  const s = String(raw || '').trim();
  if (!s || /^blob:/i.test(s)) return '';
  if (s.startsWith('http://') || s.startsWith('https://') || s.startsWith('data:') || s.startsWith('/')) {
    return s;
  }
  return '/' + s.replace(/^\.\//, '');
}

function isSelfCoverRoute(raw, seriesId) {
  if (!raw || !seriesId) return false;
  const basePath = String(raw).split('?')[0].trim();
  return basePath === `/api/covers/${seriesId}` || basePath === `/api/covers/${encodeURIComponent(seriesId)}`;
}

async function resolveSeriesCoverUpdate(b, oldData, seriesId) {
  const oldRaw = normalizeCoverRef(oldData && oldData.customCover ? String(oldData.customCover) : '');
  const oldSafe = (oldRaw && !isSelfCoverRoute(oldRaw, seriesId)) ? oldRaw : '';
  const oldVersion = cleanStr((oldData && oldData.coverVersion) || '', 40);

  if (b && b.clearCover === true) {
    return { customCover: '', coverVersion: String(Date.now()) };
  }

  const hasCoverKey = b && (
    b.customCover !== undefined ||
    b.coverUrl !== undefined ||
    b.posterUrl !== undefined ||
    b.poster !== undefined ||
    b.cover !== undefined
  );
  if (!hasCoverKey) {
    return { customCover: oldSafe, coverVersion: oldVersion };
  }

  const rawProvided = String(b.customCover ?? b.coverUrl ?? b.posterUrl ?? b.poster ?? b.cover ?? '').trim();
  if (/^blob:/i.test(rawProvided)) {
    const err = new Error('لینک موقت blob برای پوستر مجاز نیست؛ از آپلود مستقیم، گالری یا لینک معتبر استفاده کنید.');
    err.status = 400;
    throw err;
  }
  if (!rawProvided) {
    return { customCover: oldSafe, coverVersion: oldVersion };
  }

  let normalized = normalizeCoverRef(cleanStr(rawProvided, 2000000));
  if (isSelfCoverRoute(normalized, seriesId)) {
    return { customCover: oldSafe, coverVersion: oldVersion };
  }

  const otherCoverMatch = String(normalized.split('?')[0] || '').match(/^\/api\/covers\/([^/]+)$/);
  if (otherCoverMatch) {
    const otherSid = cleanId(decodeURIComponent(otherCoverMatch[1]), 's');
    const otherDoc = await fsGetDoc('series', otherSid).catch(() => null);
    const resolvedOther = otherDoc && otherDoc.data ? normalizeCoverRef(otherDoc.data.customCover) : '';
    if (resolvedOther && !isSelfCoverRoute(resolvedOther, otherSid)) {
      normalized = resolvedOther;
    }
  }

  const tsNow = String(Date.now());
  const nextComparable = stripTimestampParam(normalized);
  const oldComparable = stripTimestampParam(oldSafe);
  const wasReplaced = Boolean(b.coverReplaced === true || b.forceCoverTimestamp === true || nextComparable !== oldComparable);

  if (!wasReplaced && oldSafe) {
    return { customCover: oldSafe, coverVersion: oldVersion || tsNow };
  }
  const finalCover = (!normalized.startsWith('data:') && (normalized.startsWith('http://') || normalized.startsWith('https://') || normalized.startsWith('/')))
    ? appendTimestampParam(normalized, tsNow)
    : normalized;
  return { customCover: finalCover, coverVersion: tsNow };
}

function verifyTelegramInitData(initData, botToken = TELEGRAM_BOT_TOKEN, maxAgeSec = 604800) {
  if (!botToken || !initData) return null;
  try {
    const params = new URLSearchParams(initData);
    const hash = params.get('hash');
    if (!hash || !/^[0-9a-f]{64}$/i.test(hash)) return null;
    const authDate = Number(params.get('auth_date') || 0);
    if (!Number.isFinite(authDate) || Math.abs(Date.now() / 1000 - authDate) > maxAgeSec) {
      return null;
    }
    params.delete('hash');
    const pairs = [];
    for (const [k, v] of params.entries()) {
      pairs.push(`${k}=${v}`);
    }
    pairs.sort();
    const dataCheckString = pairs.join('\n');
    const secretKey = crypto.createHmac('sha256', 'WebAppData').update(botToken).digest();
    const expectedHex = crypto.createHmac('sha256', secretKey).update(dataCheckString).digest('hex');
    const a = Buffer.from(expectedHex, 'hex');
    const b = Buffer.from(hash, 'hex');
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
    const userJson = params.get('user');
    return userJson ? JSON.parse(userJson) : null;
  } catch {
    return null;
  }
}

function toEnDigitsServer(val) {
  return String(val ?? '')
    .replace(/[۰-۹]/g, d => String('۰۱۲۳۴۵۶۷۸۹'.indexOf(d)))
    .replace(/[٠-٩]/g, d => String('٠١٢٣٤٥٦٧٨٩'.indexOf(d)));
}

function normalizePublisherName(raw, fallback = 'Qahryar | قَهریار') {
  const s = cleanStr(raw || '', 120);
  if (!s) return fallback;
  if (s === 'تیم ترجمه قهریار' || s === 'استودیو قهریار' || s === 'تیم قهریار' || s === 'قهریار') {
    return 'Qahryar | قَهریار';
  }
  return s;
}

function normalizePublisherChannel(raw, fallback = 'Qahryar') {
  const s = cleanStr(raw || '', 120).replace(/^@+|@+$/g, '').trim();
  if (!s) return fallback;
  if (s === 'کانال رسمی استودیو قهریار' || s === 'استودیو قهریار' || s === 'تیم ترجمه قهریار' || s.toLowerCase() === 'qahryar') {
    return 'Qahryar';
  }
  return s;
}

function formatServerEpisodeTitle(ep) {
  if (!ep) return 'قسمت ۱';
  const numStr = (ep.num !== undefined && ep.num !== null && ep.num !== '') ? String(ep.num).trim() : '1';
  const numEn = toEnDigitsServer(numStr);
  const raw = String(ep.display_title ?? ep.batchLabel ?? ep.title ?? '').trim();
  if (!raw) return `قسمت ${numStr}`;
  const inferredRange = inferEpisodeRangeFromTitle(raw);
  const isRange = Boolean(ep.isBatch || ep.entry_type === 'range' || (inferredRange && inferredRange.count > 1));
  if (isRange) {
    const legacyRange = raw.match(/^(?:قسمت|فصل)\s*[0-9۰-۹.]+\s*[:：\-]\s*(.+)$/);
    if (legacyRange) {
      const rhs = legacyRange[1].trim();
      if (/^(?:از\s+)?قسمت(?:\s|$)/.test(rhs) || inferEpisodeRangeFromTitle(rhs)) {
        return rhs;
      }
    }
    return raw;
  }
  const colonMatch = raw.match(/^(?:قسمت|فصل)\s*([0-9۰-۹]+(?:\.[0-9۰-۹]+)?)\s*[:：]\s*(.*)$/);
  if (colonMatch) {
    const prefEn = toEnDigitsServer(colonMatch[1]);
    const rest = colonMatch[2].trim();
    if (!rest || toEnDigitsServer(rest) === prefEn || toEnDigitsServer(rest) === numEn) {
      return `قسمت ${colonMatch[1]}`;
    }
    if (/^(?:از\s+)?قسمت(?:\s|$)/.test(rest) || inferEpisodeRangeFromTitle(rest)) return rest;
    return `قسمت ${colonMatch[1]}: ${rest}`;
  }
  if (toEnDigitsServer(raw) === numEn) return `قسمت ${numStr}`;
  if (/^(?:از\s*)?قسمت\s+[0-9۰-۹]+(?:\.[0-9۰-۹]+)?$/.test(raw)) return raw;
  if (/^(?:از\s+)?قسمت(?:\s|$)/.test(raw)) return raw;
  return `قسمت ${numStr}: ${raw}`;
}

function inferEpisodeRangeFromTitle(rawText) {
  const en = toEnDigitsServer(String(rawText ?? '')).trim();
  if (!en) return null;
  let m = en.match(/(?:از\s+)?(?:قسمت|چپتر|فصل)\s*(\d+)\s*(?:تا|الی|to|-|–|~)\s*(?:قسمت|چپتر|فصل)?\s*(\d+)/i);
  if (!m) {
    m = en.match(/(?:^|[\s:：]|از\s+)(\d+)\s*(?:تا|الی|to|-|–|~)\s*(\d+)(?:\s|$)/i);
  }
  if (!m) return null;
  const start = Number(m[1]);
  const end = Number(m[2]);
  if (!Number.isFinite(start) || !Number.isFinite(end) || start < 0 || end < start || (end - start + 1) > 2000) return null;
  return { start, end, count: end - start + 1 };
}

function getEffectiveEpisodeBounds(ep) {
  const rawTitle = String((ep && (ep.display_title ?? ep.batchLabel ?? ep.title)) ?? '').trim();
  const inferred = inferEpisodeRangeFromTitle(rawTitle);
  const rawStart = Number(ep && (ep.range_start ?? ep.batchFrom ?? ep.num));
  const rawEnd = Number(ep && (ep.range_end ?? ep.batchTo ?? ep.num));
  const hasStoredRange = Number.isFinite(rawStart) && Number.isFinite(rawEnd) && rawEnd > rawStart;
  const rangeStart = hasStoredRange ? rawStart : (inferred ? inferred.start : (Number.isFinite(rawStart) ? rawStart : 1));
  const rangeEnd = hasStoredRange ? rawEnd : (inferred ? inferred.end : rangeStart);
  return { rangeStart, rangeEnd, inferred };
}

function getServerEpisodeChapterCount(ep) {
  if (!ep) return 0;
  const storedCC = Number(ep.chapter_count);
  const { rangeStart, rangeEnd } = getEffectiveEpisodeBounds(ep);
  const rangeCount = rangeEnd >= rangeStart ? (Math.floor(rangeEnd) - Math.floor(rangeStart) + 1) : 1;
  if (ep.chapter_count_explicit === true && Number.isFinite(storedCC) && storedCC > 0) {
    return Math.floor(storedCC);
  }
  if (rangeCount > 1) {
    return (Number.isFinite(storedCC) && storedCC > 1) ? Math.floor(storedCC) : rangeCount;
  }
  if (Number.isFinite(storedCC) && storedCC > 0) return Math.floor(storedCC);
  return 1;
}

function getServerEpisodeSortBounds(ep) {
  const rawTitle = String((ep && (ep.display_title ?? ep.batchLabel ?? ep.title)) ?? '').trim();
  const enTitle = toEnDigitsServer(rawTitle);
  const titleSingleMatch = enTitle.match(/^(?:قسمت|چپتر|فصل)\s*(\d+(?:\.\d+)?)(?:\s*[:：\-]|$)/i) || enTitle.match(/^(\d+(?:\.\d+)?)$/);
  const titleSingleNum = titleSingleMatch ? Number(titleSingleMatch[1]) : NaN;
  const bounds = getEffectiveEpisodeBounds(ep);
  const rawRS = ep && (ep.range_start ?? ep.batchFrom);
  const rawRE = ep && (ep.range_end ?? ep.batchTo);
  const rs = (rawRS !== undefined && rawRS !== null && String(rawRS).trim() !== '') ? Number(toEnDigitsServer(rawRS)) : NaN;
  const re = (rawRE !== undefined && rawRE !== null && String(rawRE).trim() !== '') ? Number(toEnDigitsServer(rawRE)) : NaN;
  const hasExplicitSpan = Number.isFinite(rs) && Number.isFinite(re) && re > rs;
  const rawNum = Number(toEnDigitsServer(ep && ep.num));
  const hasRaw = ep && ep.num !== undefined && ep.num !== null && String(ep.num).trim() !== '' && Number.isFinite(rawNum);
  const start = hasExplicitSpan
    ? rs
    : (bounds.inferred ? bounds.inferred.start : (Number.isFinite(titleSingleNum) && titleSingleNum >= 0 ? titleSingleNum : (Number.isFinite(bounds.rangeStart) ? bounds.rangeStart : (hasRaw ? rawNum : 0))));
  const end = hasExplicitSpan ? re : (bounds.inferred ? bounds.inferred.end : start);
  return { start, end };
}

function compareEpisodesNumericAsc(a, b) {
  const ba = getServerEpisodeSortBounds(a);
  const bb = getServerEpisodeSortBounds(b);
  if (ba.start !== bb.start) return ba.start - bb.start;
  if (ba.end !== bb.end) return ba.end - bb.end;
  const ta = Date.parse((a && (a.publishedAt || a.updatedAt)) || '') || 0;
  const tb = Date.parse((b && (b.publishedAt || b.updatedAt)) || '') || 0;
  if (ta !== tb) return ta - tb;
  return String((a && a.id) || '').localeCompare(String((b && b.id) || ''));
}

function compareEpisodesNumericDesc(a, b) {
  return compareEpisodesNumericAsc(b, a);
}

function resolveTelegramIdentity(query, body, headers, botToken = TELEGRAM_BOT_TOKEN) {
  const initData = (headers && headers['x-telegram-init-data']) || (body && body.initData) || (query && query.initData) || '';
  if (initData) {
    const verifiedUser = botToken ? verifyTelegramInitData(initData, botToken, 604800) : null;
    if (verifiedUser && verifiedUser.id) {
      return {
        tgId: cleanId(String(verifiedUser.id), 'tg'),
        username: cleanStr(verifiedUser.username || '', 64).replace(/^@/, '').toLowerCase(),
        firstName: cleanStr([verifiedUser.first_name, verifiedUser.last_name].filter(Boolean).join(' ') || 'کاربر قهریار', 80),
        verified: true,
        hasInitDataUser: true,
      };
    }
    try {
      const userJson = new URLSearchParams(initData).get('user');
      if (userJson) {
        const u = JSON.parse(userJson);
        if (u && u.id) {
          return {
            tgId: cleanId(String(u.id), 'tg'),
            username: cleanStr(u.username || '', 64).replace(/^@/, '').toLowerCase(),
            firstName: cleanStr([u.first_name, u.last_name].filter(Boolean).join(' ') || 'کاربر قهریار', 80),
            verified: false,
            hasInitDataUser: true,
          };
        }
      }
    } catch {}
  }
  const rawId = (query && query.tgId) || (body && body.tgId) || (headers && headers['x-telegram-id']) || '';
  const rawUname = (query && query.tgUsername) || (body && body.tgUsername) || '';
  const rawName = (query && query.firstName) || (body && body.firstName) || '';
  return {
    tgId: rawId ? cleanId(String(rawId), 'u') : '',
    username: cleanStr(rawUname, 64).replace(/^@/, '').toLowerCase(),
    firstName: cleanStr(rawName, 80),
    verified: false,
    hasInitDataUser: false,
  };
}

function isCallerOwner(caller) {
  if (!caller || caller.tgId !== OWNER_TELEGRAM_ID) return false;
  if (process.env.MINIAPP_STRICT_HMAC === '1' && TELEGRAM_BOT_TOKEN) return Boolean(caller.verified);
  return Boolean(caller.hasInitDataUser || caller.verified);
}

// ---------- Short-Lived Live Catalog Loader ----------
async function getCatalogSnapshot() {
  const now = Date.now();
  if (catalogCache.data && catalogCache.expiresAt > now) {
    return catalogCache.data;
  }
  if (catalogCache.inflight) return catalogCache.inflight;
  catalogCache.inflight = (async () => {
    try {
      const [settingsDoc, seriesDocs, episodeDocs, commentDocs] = await Promise.all([
        fsGetDoc('appSettings', 'main'),
        fsListCollection('series'),
        fsListCollection('episodes'),
        fsListCollection('comments'),
      ]);

      const hasBundledPublisherLogo = fs.existsSync(path.join(__dirname, 'assets', '40094.jpg'));
      const settings = {
        ...(settingsDoc && settingsDoc.data ? settingsDoc.data : {}),
        channelUrl: (settingsDoc && settingsDoc.data && settingsDoc.data.channelUrl) || 'http://t.me/Qahryar',
        defaultPublisherLogoUrl: hasBundledPublisherLogo ? '/assets/40094.jpg' : '',
      };
      const covers = new Map();
      const seriesList = [];
      const seriesByShortCode = new Map();
      const usedShortCodes = new Set();
      for (const doc of seriesDocs) {
        const sc = String((doc.data && doc.data.short_code) || '').trim();
        if (sc) usedShortCodes.add(sc.toLowerCase());
      }
      const missingShortCodeUpdates = [];

      for (const doc of seriesDocs) {
        const s = { id: doc.id, ...doc.data };
        const rawCoverVal = normalizeCoverRef(s.customCover || '');
        const safeRawCover = (rawCoverVal && !isSelfCoverRoute(rawCoverVal, s.id)) ? rawCoverVal : '';
        if (safeRawCover) covers.set(s.id, safeRawCover);

        let shortCode = String(s.short_code || '').trim();
        if (!shortCode) {
          shortCode = generateUniqueShortCode(usedShortCodes, s.id);
          missingShortCodeUpdates.push({ id: doc.id, short_code: shortCode });
        }

        const {
          customCover: _omit,
          episodeCount: _omitEpCount,
          totalChapters: _omitTotalCh,
          chaptersCount: _omitChCount,
          chapters_count: _omitChCountSnake,
          epCount: _omitEpCnt,
          ...light
        } = s;
        light.short_code = shortCode;
        light.shortLink = buildSeriesDeepLink(null, light);
        light.shortUrl = light.shortLink;
        light.coverVersion = cleanStr(s.coverVersion || '', 40);
        light.approvalStatus = s.approvalStatus || 'approved';
        light.publisherId = s.publisherId || OWNER_TELEGRAM_ID;
        light.publisherName = normalizePublisherName(s.publisherName);
        light.publisherChannel = normalizePublisherChannel(s.publisherChannel);
        light.publisherUsername = normalizePublisherChannel(s.publisherUsername);
        light.earlyAccessUntil = s.earlyAccessUntil || '';
        light.reactions = normalizeReactions(s.reactions);

        const coverVer = light.coverVersion || s.updatedAt || '1';
        if (safeRawCover.startsWith('http://') || safeRawCover.startsWith('https://') || safeRawCover.startsWith('/')) {
          light.coverUrl = (light.coverVersion && !/([?&])t=/.test(safeRawCover) && safeRawCover.startsWith('/'))
            ? appendTimestampParam(safeRawCover, light.coverVersion)
            : safeRawCover;
        } else if (safeRawCover.startsWith('data:')) {
          light.hasServerCover = true;
          light.coverUrl = `/api/covers/${encodeURIComponent(s.id)}?t=${encodeURIComponent(coverVer)}`;
        }
        seriesList.push(light);
        seriesByShortCode.set(shortCode.toLowerCase(), light);
      }

      if (missingShortCodeUpdates.length) {
        Promise.all(
          missingShortCodeUpdates.map(u => fsUpdateFields('series', u.id, { short_code: u.short_code }).catch(() => {}))
        ).catch(() => {});
      }

      seriesList.sort((a, b) => {
        const at = Date.parse(a.updatedAt || '') || 0;
        const bt = Date.parse(b.updatedAt || '') || 0;
        if (Math.abs(bt - at) > 60000) return bt - at;
        return (Number(b.views) || 0) - (Number(a.views) || 0);
      });

      const epsBySeries = new Map();
      const epMetaById = new Map();
      for (const doc of episodeDocs) {
        const ep = { id: doc.id, ...doc.data };
        const dTitle = ep.display_title ?? ep.batchLabel ?? ep.title ?? '';
        const { rangeStart: rStart, rangeEnd: rEnd } = getEffectiveEpisodeBounds({ ...ep, display_title: dTitle });
        const chCount = getServerEpisodeChapterCount({ ...ep, display_title: dTitle, range_start: rStart, range_end: rEnd });
        const rawEpNum = Number(toEnDigitsServer(ep.num));
        const hasRawNum = ep.num !== undefined && ep.num !== null && String(ep.num).trim() !== '' && Number.isFinite(rawEpNum) && rawEpNum >= 0;
        const normNum = (rEnd > rStart || chCount > 1) ? rStart : (hasRawNum ? rawEpNum : rStart);
        const meta = {
          id: ep.id,
          seriesId: ep.seriesId,
          num: normNum,
          display_title: dTitle,
          entry_type: (rEnd > rStart || chCount > 1) ? 'range' : (ep.entry_type || 'single'),
          range_start: rStart,
          range_end: rEnd,
          chapter_count: chCount,
          chapter_count_explicit: Boolean(ep.chapter_count_explicit),
          title: dTitle,
          date: ep.date || '',
          publishedAt: ep.publishedAt || ep.updatedAt || '',
          earlyAccessUntil: ep.earlyAccessUntil || '',
          updatedAt: ep.updatedAt || '',
          likes: Number(ep.likes) || 0,
          botDownloadUrl: ep.botDownloadUrl || '',
          isBatch: Boolean(ep.isBatch || ep.entry_type === 'range' || rEnd > rStart || chCount > 1),
          batchGroupId: ep.batchGroupId || '',
          batchFrom: ep.batchFrom ?? (rStart ?? null),
          batchTo: ep.batchTo ?? (rEnd ?? null),
          batchLabel: ep.batchLabel || (ep.isBatch ? dTitle : ''),
          isFreeNovel: Boolean(ep.isFreeNovel),
          approvalStatus: ep.approvalStatus || 'approved',
          pagesCount: Number(ep.pagesCount) || 0,
        };
        epMetaById.set(ep.id, meta);
        if (!epsBySeries.has(ep.seriesId)) epsBySeries.set(ep.seriesId, []);
        epsBySeries.get(ep.seriesId).push(meta);
      }
      for (const arr of epsBySeries.values()) {
        arr.sort(compareEpisodesNumericAsc);
      }

      const commentsBySeries = new Map();
      for (const doc of commentDocs) {
        const c = { id: doc.id, ...doc.data };
        if (!commentsBySeries.has(c.seriesId)) commentsBySeries.set(c.seriesId, []);
        commentsBySeries.get(c.seriesId).push({
          id: c.id,
          seriesId: c.seriesId,
          userId: c.userId || '',
          user: c.userName || 'کاربر قهریار',
          userUsername: c.userUsername || '',
          date: c.date || 'امروز',
          text: c.text || '',
          spoiler: Boolean(c.spoiler),
          likes: Number(c.likes) || 0,
          adminReply: c.adminReply || '',
          repliedByName: c.repliedByName || '',
          repliedByRole: c.repliedByRole || '',
          repliedAt: c.repliedAt || '',
        });
      }
      for (const arr of commentsBySeries.values()) {
        arr.sort((a, b) => String(b.id).localeCompare(String(a.id)));
      }

      const data = { settings, seriesList, seriesByShortCode, covers, epsBySeries, epMetaById, commentsBySeries };
      catalogCache.data = data;
      catalogCache.expiresAt = Date.now() + CATALOG_TTL_MS;
      return data;
    } finally {
      catalogCache.inflight = null;
    }
  })();
  return catalogCache.inflight;
}

async function getActiveVipDocs() {
  const now = Date.now();
  if (vipCache.docs && vipCache.expiresAt > now) return vipCache.docs;
  if (vipCache.inflight) return vipCache.inflight;
  vipCache.inflight = (async () => {
    try {
      const docs = await fsQueryEqual('vipUsers', 'active', true);
      vipCache.docs = docs;
      vipCache.expiresAt = Date.now() + 30000;
      return docs;
    } finally {
      vipCache.inflight = null;
    }
  })();
  return vipCache.inflight;
}

async function resolveCallerVip(tgId, username, isOwner = false) {
  if (isOwner || tgId === OWNER_TELEGRAM_ID) {
    return {
      isVip: true,
      vipRecord: {
        id: OWNER_TELEGRAM_ID,
        username: username || 'owner',
        expiresAt: 'دائمی (مالک کل)',
        daysLeft: 9999,
        note: 'مالک و مدیر کل قهریار',
      },
    };
  }
  if (!tgId && !username) return { isVip: false, vipRecord: null };
  const activeDocs = await getActiveVipDocs();
  const now = Date.now();
  for (const doc of activeDocs) {
    const v = doc.data;
    const vUid = String(v.telegramId || doc.id || '').trim();
    const vUname = String(v.username || '').replace(/^@/, '').toLowerCase();
    const matchId = tgId && vUid === String(tgId);
    const matchName = username && vUname && vUname === username;
    if (!matchId && !matchName) continue;
    const expMs = new Date(v.expiresAt || '').getTime();
    if (!Number.isNaN(expMs) && expMs > now) {
      return {
        isVip: true,
        vipRecord: {
          id: vUid,
          username: v.username || '',
          expiresAt: (v.expiresAt || '').slice(0, 10),
          daysLeft: Math.max(1, Math.ceil((expMs - now) / 86400000)),
          note: v.note || '',
        },
      };
    }
  }
  return { isVip: false, vipRecord: null };
}

async function ensureAndFetchUserProfile(caller) {
  if (!caller.tgId) return null;
  const nowIso = new Date().toISOString();
  const existing = await fsGetDoc('userProfiles', caller.tgId);
  if (!existing) {
    const fresh = {
      telegramId: caller.tgId,
      firstName: caller.firstName || 'کاربر قهریار',
      username: caller.username || '',
      bookmarks: {},
      readChapters: {},
      history: [],
      userReactions: {},
      userRatings: {},
      likedComments: {},
      likedChapters: {},
      totalDonationToman: 0,
      banned: false,
      banReason: '',
      joinedAt: nowIso,
      lastSeenAt: nowIso,
      updatedAt: nowIso,
      ownerId: caller.tgId,
    };
    await fsSetDoc('userProfiles', caller.tgId, fresh);
    return fresh;
  }
  const data = existing.data;
  // Async lightweight touch when identity details or lastSeenAt are stale (> 2 min)
  const lastMs = Date.parse(data.lastSeenAt || '') || 0;
  const needsUpdate = Date.now() - lastMs > 120000 ||
    (caller.firstName && caller.firstName !== data.firstName) ||
    (caller.username && caller.username !== data.username);
  if (needsUpdate) {
    const patch = {
      lastSeenAt: nowIso,
      updatedAt: nowIso,
    };
    if (caller.firstName) patch.firstName = caller.firstName;
    if (caller.username) patch.username = caller.username;
    fsUpdateFields('userProfiles', caller.tgId, patch).catch(() => {});
    Object.assign(data, patch);
  }
  return data;
}

async function recalculateUserDonations(userId) {
  if (!userId || userId === 'guest') return 0;
  const docs = await fsQueryEqual('donations', 'userId', userId);
  let sum = 0;
  for (const d of docs) {
    if (d.data && (d.data.status === 'تایید شده' || d.data.status === 'تایید شد')) {
      sum += Math.max(0, Math.floor(Number(d.data.amountToman) || 0));
    }
  }
  const existing = await fsGetDoc('userProfiles', userId);
  const nowIso = new Date().toISOString();
  if (existing) {
    await fsUpdateFields('userProfiles', userId, { totalDonationToman: sum, updatedAt: nowIso });
  } else {
    await fsSetDoc('userProfiles', userId, {
      telegramId: userId,
      firstName: 'کاربر قهریار',
      username: '',
      role: 'user',
      bookmarks: {},
      readChapters: {},
      history: [],
      userReactions: {},
      userRatings: {},
      likedComments: {},
      likedChapters: {},
      totalDonationToman: sum,
      banned: false,
      banReason: '',
      joinedAt: nowIso,
      lastSeenAt: nowIso,
      updatedAt: nowIso,
      ownerId: userId,
    });
  }
  return sum;
}

// ---------- HTTP Compression & Helpers ----------
function maybeCompressAndSend(req, res, status, contentType, buf, extraHeaders = {}) {
  const headers = {
    'Content-Type': contentType,
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, PUT, PATCH, DELETE, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-Telegram-Init-Data, Cache-Control, Pragma',
    'Vary': 'Accept-Encoding',
    ...extraHeaders,
  };
  const acceptEnc = String(req.headers['accept-encoding'] || '');
  if (buf.length >= 1024 && acceptEnc.includes('gzip')) {
    zlib.gzip(buf, (err, gz) => {
      if (err) {
        headers['Content-Length'] = String(buf.length);
        res.writeHead(status, headers);
        res.end(buf);
        return;
      }
      headers['Content-Encoding'] = 'gzip';
      headers['Content-Length'] = String(gz.length);
      res.writeHead(status, headers);
      res.end(gz);
    });
    return;
  }
  headers['Content-Length'] = String(buf.length);
  res.writeHead(status, headers);
  res.end(buf);
}

function sendJson(req, res, status, data) {
  maybeCompressAndSend(req, res, status, 'application/json; charset=utf-8', Buffer.from(JSON.stringify(data)), {
    'Cache-Control': 'no-store, no-cache, must-revalidate, max-age=0',
    'Pragma': 'no-cache',
    'Expires': '0',
  });
}

function sendFile(req, res, filePath, contentType) {
  fs.readFile(filePath, (err, buf) => {
    if (err) {
      sendJson(req, res, 404, { error: 'Not found' });
      return;
    }
    const isHtmlOrCss = String(contentType || '').includes('text/html') || String(contentType || '').includes('text/css');
    const cacheHeaders = isHtmlOrCss
      ? { 'Cache-Control': 'no-store, no-cache, must-revalidate, max-age=0', Pragma: 'no-cache', Expires: '0' }
      : { 'Cache-Control': 'public, max-age=86400' };
    maybeCompressAndSend(req, res, 200, contentType, buf, cacheHeaders);
  });
}

function readJsonBody(req, maxBytes = 4 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on('data', chunk => {
      total += chunk.length;
      if (total > maxBytes) {
        const err = new Error('Payload too large');
        err.status = 413;
        reject(err);
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (!chunks.length) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch {
        const err = new Error('Invalid JSON');
        err.status = 400;
        reject(err);
      }
    });
    req.on('error', reject);
  });
}

function clampMap(obj, maxKeys = 400) {
  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return {};
  return Object.fromEntries(Object.entries(obj).slice(0, maxKeys));
}

function filterVisibleSeries(seriesList, isVip, isOwner) {
  return seriesList.filter(s => {
    const appStatus = s.approvalStatus || 'approved';
    if ((appStatus === 'pending' || appStatus === 'rejected') && !isOwner) return false;
    const vis = s.visibility || 'all';
    if (vis === 'none') return false;
    if (vis === 'admin') return isOwner;
    if (vis === 'vip') return isVip || isOwner;
    return true;
  });
}

async function getNotificationsSnapshot() {
  const now = Date.now();
  if (notificationsCache.items && notificationsCache.expiresAt > now) {
    return notificationsCache.items;
  }
  const docs = await fsListCollection('notifications').catch(() => []);
  const items = docs
    .map(d => ({ id: d.id, ...d.data }))
    .sort((a, b) => String(b.createdAt || b.id).localeCompare(String(a.createdAt || a.id)))
    .slice(0, 120);
  notificationsCache.items = items;
  notificationsCache.expiresAt = now + 15000;
  return items;
}

function filterNotificationsForUser(items, tgId, role = 'user', opts = {}) {
  const uid = String(tgId || '');
  const isOwner = uid === OWNER_TELEGRAM_ID;
  const isChAdmin = role === 'channel_admin' || isOwner;
  const joinedMs = opts.joinedAt ? Date.parse(opts.joinedAt) : 0;
  const cutoffMs = Number.isFinite(joinedMs) && joinedMs > 0 ? (joinedMs - 60000) : 0;
  const dismissed = new Set(Array.isArray(opts.dismissedIds) ? opts.dismissedIds.map(String) : []);
  const subSet = new Set(Array.isArray(opts.subscribedSeries) ? opts.subscribedSeries.map(String) : []);
  return (items || []).filter(n => {
    if (dismissed.has(String(n.id))) return false;
    const t = n.targetType || 'all';
    if (t === 'user') return Boolean(uid && String(n.targetUserId || '') === uid);
    if (t === 'followers') {
      if (!isOwner && (!n.seriesId || !subSet.has(String(n.seriesId)))) return false;
    }
    if (cutoffMs && !isOwner && n.createdAt) {
      const nMs = Date.parse(n.createdAt);
      if (Number.isFinite(nMs) && nMs < cutoffMs) return false;
    }
    if (t === 'all' || t === 'channel' || t === 'followers') return true;
    if (t === 'channel_admins') return isChAdmin;
    return true;
  });
}

function sumChapterCount(eps) {
  return (eps || []).reduce((sum, ep) => sum + getServerEpisodeChapterCount(ep), 0);
}

async function checkEpisodeOverlap(seriesId, rStart, rEnd, excludeId = '') {
  const cat = await getCatalogSnapshot();
  const existing = (cat && cat.epsBySeries && cat.epsBySeries.get(seriesId)) || [];
  for (const ep of existing) {
    if (excludeId && ep.id === excludeId) continue;
    const bounds = getEffectiveEpisodeBounds(ep);
    const es = Number(bounds.rangeStart);
    const ee = Number(bounds.rangeEnd);
    if (Number.isFinite(es) && Number.isFinite(ee) && Math.max(rStart, es) <= Math.min(rEnd, ee)) {
      return ep;
    }
  }
  return null;
}

async function handleTelegramWebhookUpdate(update) {
  if (!update || typeof update !== 'object') return { handled: false };
  const nowIso = new Date().toISOString();
  const msg = update.message || update.edited_message;
  if (msg && msg.chat && msg.chat.type === 'private' && msg.from && !msg.from.is_bot) {
    const chatId = String(msg.chat.id);
    const subDoc = {
      id: chatId,
      chatId,
      userId: String(msg.from.id || chatId),
      username: cleanStr(msg.from.username || '', 64),
      firstName: cleanStr(msg.from.first_name || '', 64),
      lastName: cleanStr(msg.from.last_name || '', 64),
      lastMessage: cleanStr(msg.text || '', 200),
      blocked: false,
      startedAt: nowIso,
      updatedAt: nowIso,
    };
    const old = await fsGetDoc('botSubscribers', chatId).catch(() => null);
    if (old && old.data && old.data.startedAt) subDoc.startedAt = old.data.startedAt;
    await fsSetDoc('botSubscribers', chatId, subDoc);
    if (msg.text && msg.text.startsWith('/start')) {
      const cfg = await getTelegramBotConfig();
      const startMatch = String(msg.text || '').trim().match(/^\/start(?:@[A-Za-z0-9_]+)?(?:\s+([^\s]+))?/i);
      const startPayload = startMatch && startMatch[1] ? String(startMatch[1]).trim() : '';
      if (!startPayload.startsWith('w_')) {
        if (!startPayload && cfg.token) {
          const webAppBase = String(cfg.miniAppUrl || 'https://imherooone-max.github.io/qahryar-miniapp/').trim();
          const homeBtn = /^https:\/\//i.test(webAppBase)
            ? { inline_keyboard: [[{ text: '📖 ورود به مینی‌اپ قهریار', web_app: { url: webAppBase } }]] }
            : undefined;
          await sendTelegramBotMessage({
            chatId,
            title: 'خوش آمدید به استودیو قهریار',
            message: 'حساب شما برای دریافت اعلان قسمت‌های جدید و اطلاعیه‌های مینی‌اپ قهریار ثبت شد ✅',
            replyMarkup: homeBtn,
          }).catch(() => {});
        }
        return { handled: true, type: 'subscriber', chatId, passthrough: Boolean(startPayload) };
      }
      if (cfg.token) {
        const rawCode = startPayload.slice(2).trim();
        const webAppBase = String(cfg.miniAppUrl || 'https://imherooone-max.github.io/qahryar-miniapp/').trim();
        let targetSeries = null;
        if (rawCode) {
          const cat = await getCatalogSnapshot().catch(() => null);
          if (cat) {
            targetSeries = (cat.seriesByShortCode && cat.seriesByShortCode.get(rawCode.toLowerCase()))
              || cat.seriesList.find(s => s.id === rawCode)
              || [...cat.seriesList].filter(s => s.short_code && String(s.short_code).toLowerCase().startsWith(rawCode.toLowerCase())).reduce((acc, item, _, arr) => arr.length === 1 ? item : null, null)
              || null;
          }
        }
        if (targetSeries && targetSeries.approvalStatus !== 'rejected' && targetSeries.visibility !== 'none') {
          const code = targetSeries.short_code || targetSeries.id;
          const workAppUrl = /^https:\/\//i.test(webAppBase)
            ? `${webAppBase}${webAppBase.includes('?') ? '&' : '?'}tgWebAppStartParam=${encodeURIComponent('w_' + code)}&startapp=${encodeURIComponent('w_' + code)}&work=${encodeURIComponent(code)}`
            : '';
          await sendTelegramBotMessage({
            chatId,
            title: targetSeries.titleFa || 'مشاهده اثر در قهریار',
            message: `${targetSeries.type || 'اثر'} • ${targetSeries.status || 'در حال انتشار'}\nبرای باز کردن مستقیم صفحه این اثر در مینی‌اپ روی دکمه زیر کلیک کنید:`,
            seriesId: targetSeries.id,
            shortCode: code,
            replyMarkup: workAppUrl
              ? { inline_keyboard: [[{ text: `📖 مشاهده «${cleanStr(targetSeries.titleFa || 'اثر', 38)}»`, web_app: { url: workAppUrl } }]] }
              : undefined,
          }).catch(() => {});
        } else {
          const fallbackBtn = /^https:\/\//i.test(webAppBase)
            ? { inline_keyboard: [[{ text: '📖 ورود به مینی‌اپ قهریار', web_app: { url: webAppBase } }]] }
            : undefined;
          await sendTelegramBotMessage({
            chatId,
            title: 'استودیو قهریار',
            message: 'اثر مورد نظر یافت نشد یا در دسترس نیست. می‌توانید از دکمه زیر وارد صفحه اصلی مینی‌اپ شوید:',
            replyMarkup: fallbackBtn,
          }).catch(() => {});
        }
      }
    }
    return { handled: true, type: 'subscriber', chatId };
  }
  const memberEvt = update.my_chat_member;
  if (memberEvt && memberEvt.chat && ['channel', 'supergroup'].includes(memberEvt.chat.type)) {
    const ch = memberEvt.chat;
    const chId = String(ch.id);
    const status = memberEvt.new_chat_member && memberEvt.new_chat_member.status;
    const isAdmin = ['administrator', 'creator'].includes(status);
    if (isAdmin) {
      await fsSetDoc('botChannels', chId, {
        id: chId,
        chatId: chId,
        title: cleanStr(ch.title || chId, 160),
        username: cleanStr(ch.username || '', 64),
        isAdmin: true,
        updatedAt: nowIso,
      });
    } else {
      await fsDeleteDoc('botChannels', chId).catch(() => {});
    }
    return { handled: true, type: 'channel_member', chatId: chId, isAdmin };
  }
  return { handled: false };
}

async function createNotificationDoc({
  title,
  message,
  seriesId = '',
  seriesTitle = '',
  episodeNum = 0,
  type = 'general',
  targetType = 'all',
  targetUserId = '',
  targetChannel = '',
}) {
  const id = 'N-' + Date.now().toString(36).toUpperCase() + '-' + crypto.randomBytes(2).toString('hex');
  const nowIso = new Date().toISOString();
  const doc = {
    id,
    title: cleanStr(title, 180),
    message: cleanStr(message, 1200),
    seriesId: seriesId ? cleanId(seriesId, 'work') : '',
    seriesTitle: cleanStr(seriesTitle, 160),
    episodeNum: Number(episodeNum) || 0,
    type: cleanStr(type, 40),
    targetType: ['all', 'user', 'channel', 'channel_admins', 'followers'].includes(targetType) ? targetType : 'all',
    targetUserId: targetUserId ? cleanStr(targetUserId, 64) : '',
    targetChannel: targetChannel ? cleanStr(targetChannel, 80) : '',
    createdAt: nowIso,
    date: 'امروز',
  };
  await fsSetDoc('notifications', id, doc);
  invalidateNotificationsCache();
  return doc;
}

async function sendTelegramBotMessage({ chatId, title, message, seriesId = '', shortCode = '', replyMarkup = null }) {
  const cfg = await getTelegramBotConfig();
  if (!cfg.token || !chatId) {
    return { ok: false, skipped: true, error: 'توکن یا آیدی مقصد مشخص نشده است.' };
  }
  const apiBase = `${TELEGRAM_API_ORIGIN}/bot${cfg.token}`;
  const text = `🔔 <b>${escapeTelegramHtml(title)}</b>\n\n${escapeTelegramHtml(message)}`;
  const payload = {
    chat_id: chatId,
    text,
    parse_mode: 'HTML',
    disable_web_page_preview: false,
  };
  if (replyMarkup) {
    payload.reply_markup = replyMarkup;
  } else {
    const deepLink = buildSeriesDeepLink(cfg, (seriesId || shortCode) ? { id: seriesId, short_code: shortCode } : null);
    if (deepLink) {
      payload.reply_markup = {
        inline_keyboard: [[{ text: '📖 مشاهده در مینی‌اپ قهریار', url: deepLink }]],
      };
    }
  }
  try {
    const resp = await fetchWithTimeout(`${apiBase}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    }, 20000);
    const out = await resp.json().catch(() => ({}));
    return { ok: Boolean(out.ok), errorCode: out.error_code || 0, error: out.description || '' };
  } catch (err) {
    return { ok: false, error: err && err.name === 'TimeoutError' ? 'Timeout در اتصال به تلگرام' : (err.message || 'خطا در اتصال') };
  }
}

function escapeTelegramHtml(str) {
  return String(str || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

async function sendTelegramChannelPost({ seriesId, seriesData, episodesCount = 0, latestEpisode = null, customNote = '' }) {
  const cfg = await getTelegramBotConfig();
  if (!cfg.token) {
    return { ok: false, error: 'توکن ربات تلگرام هنوز تنظیم نشده است.' };
  }
  if (!cfg.channelChatId) {
    return { ok: false, error: 'آیدی عددی یا یوزرنیم کانال تلگرام (مثل @Qahryar یا -100...) تنظیم نشده است.' };
  }
  const s = seriesData || {};
  const titleFa = escapeTelegramHtml(s.titleFa || seriesId);
  const typeLabel = escapeTelegramHtml(s.type || 'مانهوا');
  const statusLabel = escapeTelegramHtml(s.status || 'در حال انتشار');
  const publisherName = escapeTelegramHtml(s.publisherName || 'Qahryar | قَهریار');
  const rawSyn = String(s.synopsis || '').trim();
  const shortSyn = escapeTelegramHtml(rawSyn.length > 260 ? rawSyn.slice(0, 257) + '...' : rawSyn);
  const epLine = latestEpisode
    ? `\n📖 آخرین قسمت: <b>${escapeTelegramHtml(latestEpisode.display_title || latestEpisode.title || ('قسمت ' + latestEpisode.num))}</b>`
    : (episodesCount > 0 ? `\n📚 تعداد قسمت‌ها: <b>${episodesCount}</b>` : '');
  const genresLine = Array.isArray(s.genres) && s.genres.length
    ? `\n🏷 ژانرها: ${escapeTelegramHtml(s.genres.slice(0, 4).join(' • '))}`
    : '';
  const noteLine = customNote ? `\n\n📌 ${escapeTelegramHtml(customNote)}` : '';
  const deepLink = buildSeriesDeepLink(cfg, { ...s, id: seriesId });
  const linkLine = deepLink ? `\n\n🔗 لینک کوتاه اثر: ${escapeTelegramHtml(deepLink)}` : '';
  const caption =
    `🔥 <b>${titleFa}</b>\n` +
    `🎭 نوع: <b>${typeLabel}</b> | 📌 وضعیت: <b>${statusLabel}</b> | ⭐ <b>${s.rating || '4.8'}</b>` +
    genresLine +
    epLine +
    `\n✍️ انتشاردهنده: <b>${publisherName}</b>` +
    (shortSyn ? `\n\n📝 ${shortSyn}` : '') +
    noteLine +
    linkLine +
    `\n\n👇 برای مطالعه یا دانلود از دکمه‌های شیشه‌ای زیر استفاده کنید:`;

  const miniAppUrl = deepLink || 'https://t.me/PhonoFileBot';
  const downloadUrl = (latestEpisode && latestEpisode.botDownloadUrl) || s.uploadBotUrl || '';
  const row1 = [{ text: '📖 مشاهده و مطالعه در مینی‌اپ', url: miniAppUrl }];
  if (/^https?:\/\//i.test(downloadUrl)) {
    row1.push({ text: '📥 دانلود از ربات', url: downloadUrl });
  }
  const inlineKeyboard = [row1];
  const rawCoverStr = normalizeCoverRef(s.customCover || '');
  const publicBackendBase = String(process.env.PUBLIC_BASE_URL || 'https://qahryar-miniapp-11056337461.us-east1.run.app').replace(/\/+$/, '');
  let coverUrl = '';
  if (/^https?:\/\//i.test(rawCoverStr)) {
    coverUrl = rawCoverStr;
  } else if (rawCoverStr.startsWith('/')) {
    coverUrl = `${publicBackendBase}${rawCoverStr}`;
  } else if (rawCoverStr.startsWith('data:')) {
    coverUrl = `${publicBackendBase}/api/covers/${encodeURIComponent(seriesId)}?t=${encodeURIComponent(s.coverVersion || Date.now())}`;
  }
  const hasHttpsCover = /^https?:\/\//i.test(coverUrl);
  const apiBase = `${TELEGRAM_API_ORIGIN}/bot${cfg.token}`;

  const postJson = async (method, payload) => {
    try {
      const resp = await fetchWithTimeout(`${apiBase}/${method}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      }, 20000);
      const out = await resp.json().catch(() => ({}));
      return out;
    } catch (err) {
      return { ok: false, description: err && err.name === 'TimeoutError' ? 'زمان انتظار پاسخ از تلگرام به پایان رسید.' : (err && err.message) || 'خطا در ارتباط با تلگرام' };
    }
  };

  const normalizeChatId = raw => {
    let v = String(raw || '').trim();
    const linkMatch = v.match(/^https?:\/\/t\.me\/([^/?#]+)/i);
    if (linkMatch) v = '@' + linkMatch[1];
    if (v && !v.startsWith('@') && !/^-?\d+$/.test(v)) v = '@' + v;
    return v;
  };
  const targetChatId = normalizeChatId(cfg.channelChatId);
  const translateTgErr = desc => {
    const d = String(desc || '');
    if (/bot is not a member|not enough rights|need administrator rights/i.test(d)) {
      return `ربات در کانال (${targetChatId}) عضو یا ادمین نیست. لطفاً ربات را در کانال تلگرام به عنوان Admin با مجوز ارسال پیام اضافه کنید.`;
    }
    if (/chat not found/i.test(d)) {
      return `کانال (${targetChatId}) یافت نشد. آیدی کانال را دقیقاً به صورت @Username یا آیدی عددی (-100...) وارد کنید و مطمئن شوید ربات در کانال ادمین است.`;
    }
    return d || 'ارسال پیام به کانال تلگرام با خطا مواجه شد.';
  };

  if (hasHttpsCover) {
    const photoRes = await postJson('sendPhoto', {
      chat_id: targetChatId,
      photo: coverUrl,
      caption: caption.slice(0, 1020),
      parse_mode: 'HTML',
      reply_markup: { inline_keyboard: inlineKeyboard },
    });
    if (photoRes && photoRes.ok) {
      return { ok: true, messageId: photoRes.result?.message_id || null, method: 'sendPhoto' };
    }
  }

  const msgRes = await postJson('sendMessage', {
    chat_id: targetChatId,
    text: caption,
    parse_mode: 'HTML',
    disable_web_page_preview: false,
    reply_markup: { inline_keyboard: inlineKeyboard },
  });
  if (!msgRes || !msgRes.ok) {
    return { ok: false, error: translateTgErr(msgRes && msgRes.description) };
  }
  return { ok: true, messageId: msgRes.result?.message_id || null, method: 'sendMessage' };
}

// ---------- Request Router ----------
async function handleRequest(req, res) {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, PUT, PATCH, DELETE, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-Telegram-Init-Data, Cache-Control, Pragma',
      'Access-Control-Max-Age': '86400',
    });
    res.end();
    return;
  }

  const parsedUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const pathname = parsedUrl.pathname;
  const query = Object.fromEntries(parsedUrl.searchParams.entries());

  try {
    // Static routes
    if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
      return sendFile(req, res, path.join(__dirname, 'index.html'), 'text/html; charset=utf-8');
    }
    if (req.method === 'GET' && (pathname === '/admin' || pathname === '/admin.html')) {
      return sendFile(req, res, path.join(__dirname, 'admin.html'), 'text/html; charset=utf-8');
    }
    if (req.method === 'GET' && pathname === '/favicon.ico') {
      res.writeHead(204);
      return res.end();
    }
    if (req.method === 'GET' && pathname.startsWith('/fonts/')) {
      const safeRel = path.normalize(pathname).replace(/^(\.\.[/\\])+/, '');
      const ext = path.extname(safeRel).toLowerCase();
      const mimeMap = { '.woff2': 'font/woff2', '.woff': 'font/woff', '.ttf': 'font/ttf', '.otf': 'font/otf', '.css': 'text/css; charset=utf-8' };
      return sendFile(req, res, path.join(__dirname, safeRel), mimeMap[ext] || 'application/octet-stream');
    }
    if (req.method === 'GET' && pathname.startsWith('/assets/')) {
      const safeRel = path.normalize(pathname).replace(/^(\.\.[/\\])+/, '');
      const ext = path.extname(safeRel).toLowerCase();
      const mimeMap = { '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png', '.webp': 'image/webp', '.gif': 'image/gif', '.svg': 'image/svg+xml' };
      return sendFile(req, res, path.join(__dirname, safeRel), mimeMap[ext] || 'application/octet-stream');
    }
    if (req.method === 'GET' && pathname === '/firebase-applet-config.json') {
      return sendFile(req, res, path.join(__dirname, 'firebase-applet-config.json'), 'application/json; charset=utf-8');
    }
    if (req.method === 'GET' && pathname === '/health') {
      return sendJson(req, res, 200, { ok: true, database: DATABASE_ID });
    }

    if (req.method === 'POST' && pathname === '/api/telegram/webhook') {
      const update = await readJsonBody(req, 1024 * 1024).catch(() => ({}));
      const out = await handleTelegramWebhookUpdate(update);
      return sendJson(req, res, 200, { ok: true, ...out });
    }

    // ---------- Cached Cover Image Endpoint ----------
    const coverMatch = pathname.match(/^\/api\/covers\/([^/]+)$/);
    if (req.method === 'GET' && coverMatch) {
      const sid = cleanId(decodeURIComponent(coverMatch[1]), 's');
      const cat = await getCatalogSnapshot();
      let rawCover = normalizeCoverRef(cat.covers.get(sid) || '');
      if (!rawCover || isSelfCoverRoute(rawCover, sid)) {
        res.writeHead(404);
        res.end();
        return;
      }
      const otherCover = String(rawCover.split('?')[0] || '').match(/^\/api\/covers\/([^/]+)$/);
      if (otherCover) {
        const otherSid = cleanId(decodeURIComponent(otherCover[1]), 's');
        const resolved = normalizeCoverRef(cat.covers.get(otherSid) || '');
        if (!resolved || isSelfCoverRoute(resolved, otherSid) || isSelfCoverRoute(resolved, sid)) {
          res.writeHead(404);
          res.end();
          return;
        }
        rawCover = resolved;
      }
      if (rawCover.startsWith('http://') || rawCover.startsWith('https://')) {
        res.writeHead(302, { Location: rawCover, 'Cache-Control': 'public, max-age=3600', 'Access-Control-Allow-Origin': '*' });
        res.end();
        return;
      }
      if (rawCover.startsWith('/api/page-asset/')) {
        const rawAid = String(rawCover.split('?')[0] || '').replace(/^\/api\/page-asset\//, '');
        const aid = cleanId(decodeURIComponent(rawAid), 'PA');
        const assetDoc = await fsGetDoc('pageAssets', aid).catch(() => null);
        const assetDataUrl = assetDoc && assetDoc.data && assetDoc.data.dataUrl ? String(assetDoc.data.dataUrl) : '';
        const assetMatch = assetDataUrl.match(/^data:([^;]+);base64,(.+)$/);
        if (assetMatch) {
          const buf = Buffer.from(assetMatch[2], 'base64');
          res.writeHead(200, {
            'Content-Type': assetMatch[1],
            'Content-Length': buf.length,
            'Cache-Control': 'public, max-age=86400',
            'Access-Control-Allow-Origin': '*',
          });
          res.end(buf);
          return;
        }
      }
      if (rawCover.startsWith('/') && String(rawCover.split('?')[0]) !== pathname) {
        res.writeHead(302, { Location: rawCover, 'Cache-Control': 'public, max-age=3600', 'Access-Control-Allow-Origin': '*' });
        res.end();
        return;
      }
      const dataMatch = rawCover.match(/^data:([^;]+);base64,(.+)$/);
      if (dataMatch) {
        const buf = Buffer.from(dataMatch[2], 'base64');
        res.writeHead(200, {
          'Content-Type': dataMatch[1],
          'Content-Length': buf.length,
          'Cache-Control': 'public, max-age=3600',
          'Access-Control-Allow-Origin': '*',
        });
        res.end(buf);
        return;
      }
      res.writeHead(404);
      res.end();
      return;
    }

    // ---------- Cached Page Asset Image Endpoint ----------
    const pageAssetMatch = pathname.match(/^\/api\/page-asset\/([^/]+)$/);
    if (req.method === 'GET' && pageAssetMatch) {
      const aid = cleanId(decodeURIComponent(pageAssetMatch[1]), 'PA');
      const assetDoc = await fsGetDoc('pageAssets', aid).catch(() => null);
      const rawUrl = assetDoc && assetDoc.data && assetDoc.data.dataUrl ? String(assetDoc.data.dataUrl) : '';
      const dataMatch = rawUrl.match(/^data:([^;]+);base64,(.+)$/);
      if (!dataMatch) {
        res.writeHead(404);
        res.end();
        return;
      }
      const buf = Buffer.from(dataMatch[2], 'base64');
      res.writeHead(200, {
        'Content-Type': dataMatch[1],
        'Content-Length': buf.length,
        'Cache-Control': 'public, max-age=604800',
        'Access-Control-Allow-Origin': '*',
      });
      res.end(buf);
      return;
    }

    // ---------- Lightweight Home / Bootstrap Endpoint ----------
    if (req.method === 'GET' && (pathname === '/api/home' || pathname === '/api/bootstrap')) {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      const isOwner = isCallerOwner(caller);
      const [cat, vipStatus, profile, allNotifications] = await Promise.all([
        getCatalogSnapshot(),
        resolveCallerVip(caller.tgId, caller.username, isOwner),
        ensureAndFetchUserProfile(caller),
        getNotificationsSnapshot(),
      ]);

      if (!isOwner && profile && profile.banned) {
        return sendJson(req, res, 200, {
          banned: true,
          banReason: profile.banReason || 'حساب شما توسط مدیریت مسدود شده است.',
          settings: cat.settings,
        });
      }

      const role = isOwner
        ? 'owner'
        : ((profile && profile.role === 'channel_admin') ? 'channel_admin' : (vipStatus.isVip ? 'vip' : 'user'));

      let userCommentCount = 0;
      let userUploadCount = 0;
      if (caller.tgId) {
        for (const s of cat.seriesList) {
          if (String(s.publisherId || '') === caller.tgId) userUploadCount++;
        }
        for (const cmts of cat.commentsBySeries.values()) {
          for (const c of cmts) {
            if (String(c.userId) === caller.tgId) userCommentCount++;
          }
        }
      }

      const visible = filterVisibleSeries(cat.seriesList, vipStatus.isVip, isOwner).map(s => {
        const eps = (cat.epsBySeries.get(s.id) || []).filter(ep => isOwner || ep.approvalStatus !== 'pending');
        const latest3 = eps.slice(-3).reverse().map(ep => ({
          id: ep.id,
          num: ep.num,
          display_title: ep.display_title || ep.title,
          title: ep.display_title || ep.title,
          entry_type: ep.entry_type || 'single',
          range_start: ep.range_start ?? ep.batchFrom ?? ep.num,
          range_end: ep.range_end ?? ep.batchTo ?? ep.num,
          chapter_count: getServerEpisodeChapterCount(ep),
          earlyAccessUntil: ep.earlyAccessUntil || '',
          date: ep.date,
          publishedAt: ep.publishedAt || ep.updatedAt || '',
          batchGroupId: ep.batchGroupId || '',
          batchFrom: ep.batchFrom || null,
          batchTo: ep.batchTo || null,
          batchLabel: ep.batchLabel || '',
          botDownloadUrl: ep.botDownloadUrl,
        }));
        const cmts = cat.commentsBySeries.get(s.id) || [];
        return {
          ...s,
          episodeCount: sumChapterCount(eps),
          latestChapters: latest3,
          commentCount: cmts.length,
        };
      });
      const userReactionCount = Object.keys((profile && profile.userReactions) || {}).length;
      const notifications = filterNotificationsForUser(allNotifications, caller.tgId, role, {
        joinedAt: profile && profile.joinedAt,
        dismissedIds: (profile && profile.dismissedNotifIds) || [],
        subscribedSeries: (profile && profile.subscribedSeries) || [],
      });
      const allowedTypes = isOwner
        ? ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']
        : (Array.isArray(profile && profile.allowedTypes) && profile.allowedTypes.length
          ? profile.allowedTypes
          : ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']);

      const levelInfo = calcLevelInfo(profile ? profile.totalDonationToman : 0, {
        commentCount: userCommentCount,
        reactionCount: userReactionCount,
        uploadCount: userUploadCount,
        joinedAt: profile && profile.joinedAt,
      });
      return sendJson(req, res, 200, {
        banned: false,
        isAdmin: isOwner,
        role,
        allowedTypes,
        channelProfile: (profile && profile.channelProfile) || null,
        settings: {
          ...(cat.settings || {}),
          channelUrl: (cat.settings && cat.settings.channelUrl) || 'http://t.me/Qahryar',
          botUsername: botCfg.botUsername || (cat.settings && cat.settings.botUsername) || '',
          miniAppShortName: botCfg.miniAppShortName || (cat.settings && cat.settings.miniAppShortName) || '',
          miniAppUrl: botCfg.miniAppUrl || (cat.settings && cat.settings.miniAppUrl) || 'https://imherooone-max.github.io/qahryar-miniapp/',
        },
        vipStatus,
        epCountsSyncedV2: true,
        series: visible,
        notifications: notifications.slice(0, 30),
        notificationCount: notifications.length,
        profileSummary: {
          bookmarks: (profile && profile.bookmarks) || {},
          readChapters: (profile && profile.readChapters) || {},
          history: (profile && profile.history) || [],
          userReactions: (profile && profile.userReactions) || {},
          userRatings: (profile && profile.userRatings) || {},
          likedComments: (profile && profile.likedComments) || {},
          likedChapters: (profile && profile.likedChapters) || {},
          readNotifIds: (profile && profile.readNotifIds) || [],
          dismissedNotifIds: (profile && profile.dismissedNotifIds) || [],
          followedChannels: (profile && profile.followedChannels) || [],
          subscribedSeries: (profile && profile.subscribedSeries) || [],
          allowedTypes,
          joinedAt: (profile && profile.joinedAt) || new Date().toISOString(),
          ...levelInfo,
        },
      });
    }

    // ---------- Section Endpoint: Public & Targeted Notifications ----------
    if (req.method === 'GET' && pathname === '/api/notifications') {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      const isOwner = isCallerOwner(caller);
      const [allNotifications, profile] = await Promise.all([
        getNotificationsSnapshot(),
        caller.tgId ? ensureAndFetchUserProfile(caller) : Promise.resolve(null),
      ]);
      const role = isOwner ? 'owner' : ((profile && profile.role === 'channel_admin') ? 'channel_admin' : 'user');
      const notifications = filterNotificationsForUser(allNotifications, caller.tgId, role, {
        joinedAt: profile && profile.joinedAt,
        dismissedIds: (profile && profile.dismissedNotifIds) || [],
        subscribedSeries: (profile && profile.subscribedSeries) || [],
      });
      return sendJson(req, res, 200, { notifications: notifications.slice(0, 60) });
    }

    // ---------- Section Endpoint: Collaboration Requests (Apply to become Channel Admin) ----------
    if (req.method === 'GET' && pathname === '/api/collab-requests') {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 200, { request: null });
      const docs = await fsQueryEqual('collabRequests', 'userId', caller.tgId);
      docs.sort((a, b) => String(b.data.createdAt || b.id).localeCompare(String(a.data.createdAt || a.id)));
      return sendJson(req, res, 200, { request: docs[0] ? { id: docs[0].id, ...docs[0].data } : null });
    }

    if (req.method === 'POST' && pathname === '/api/collab-requests') {
      const body = await readJsonBody(req);
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 400, { error: 'ابتدا باید از طریق ربات تلگرام وارد شوید.' });
      const prof = await ensureAndFetchUserProfile(caller);
      if (prof && prof.banned && caller.tgId !== OWNER_TELEGRAM_ID) {
        return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
      }
      const channelName = cleanStr(body.channelName, 120);
      const channelHandle = cleanStr(body.channelHandle, 120).replace(/^@/, '');
      const note = cleanStr(body.note, 1000);
      if (!channelName) return sendJson(req, res, 400, { error: 'نام کانال یا تیم ترجمه الزامی است.' });
      const existing = await fsQueryEqual('collabRequests', 'userId', caller.tgId);
      const pending = existing.find(d => d.data && d.data.status === 'در انتظار تایید');
      if (pending) {
        return sendJson(req, res, 200, { ok: true, request: { id: pending.id, ...pending.data }, alreadyPending: true });
      }
      const id = 'CR-' + Date.now().toString(36).toUpperCase();
      const nowIso = new Date().toISOString();
      const doc = {
        id,
        userId: caller.tgId,
        userName: caller.firstName || 'کاربر قهریار',
        username: caller.username || '',
        channelName,
        channelHandle,
        note,
        status: 'در انتظار تایید',
        adminReply: '',
        createdAt: nowIso,
        reviewedAt: '',
      };
      await fsSetDoc('collabRequests', id, doc);
      return sendJson(req, res, 200, { ok: true, request: doc });
    }

    // ---------- Section Endpoint: Novels Metadata List ----------
    if (req.method === 'GET' && pathname === '/api/novels') {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      const isOwner = isCallerOwner(caller);
      const [cat, vipStatus] = await Promise.all([
        getCatalogSnapshot(),
        resolveCallerVip(caller.tgId, caller.username, isOwner),
      ]);
      const novels = filterVisibleSeries(cat.seriesList, vipStatus.isVip, isOwner)
        .filter(s => s.type === 'وب‌ناول')
        .map(s => {
          const eps = (cat.epsBySeries.get(s.id) || []).filter(ep => isOwner || ep.approvalStatus !== 'pending').map(ep => ({ ...ep }));
          return { ...s, episodeCount: sumChapterCount(eps), chapters: eps };
        });
      return sendJson(req, res, 200, { novels });
    }

    // ---------- Section Endpoint: Single Series Detail + Episodes + Comments ----------
    const seriesDetailMatch = pathname.match(/^\/api\/series\/([^/]+)$/);
    if (req.method === 'GET' && seriesDetailMatch) {
      const sid = cleanId(decodeURIComponent(seriesDetailMatch[1]), 's');
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      const isOwner = isCallerOwner(caller);
      const [cat, vipStatus] = await Promise.all([
        getCatalogSnapshot(),
        resolveCallerVip(caller.tgId, caller.username, isOwner),
      ]);
      const s = cat.seriesList.find(x => x.id === sid);
      if (!s) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
      const canSeeOwn = caller.tgId && s.publisherId === caller.tgId;
      if ((s.visibility === 'admin' || s.approvalStatus === 'pending' || s.approvalStatus === 'rejected') && !isOwner && !canSeeOwn) {
        return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
      }
      if (s.visibility === 'vip' && !vipStatus.isVip && !isOwner && !canSeeOwn) {
        return sendJson(req, res, 403, { error: 'فقط کاربران VIP به این اثر دسترسی دارند.' });
      }
      if (query.noView !== '1' && s.approvalStatus !== 'pending' && s.approvalStatus !== 'rejected') {
        try {
          const viewerRaw = caller.tgId
            ? `tg_${caller.tgId}`
            : `anon_${crypto.createHash('sha256').update(`${req.headers['x-forwarded-for'] || req.socket?.remoteAddress || ''}|${req.headers['user-agent'] || ''}`).digest('hex').slice(0, 16)}`;
          const viewLogId = `${s.id}__${viewerRaw}`.replace(/[^A-Za-z0-9_-]/g, '_').slice(0, 120);
          const nowMs = Date.now();
          const viewLogDoc = await fsGetDoc('seriesViews', viewLogId).catch(() => null);
          const lastViewedMs = viewLogDoc && viewLogDoc.data
            ? Number(viewLogDoc.data.viewedAtMs || Date.parse(viewLogDoc.data.viewedAt || '') || 0)
            : 0;
          if (!lastViewedMs || (nowMs - lastViewedMs) >= 24 * 3600 * 1000) {
            const freshSeriesDoc = await fsGetDoc('series', s.id, { fresh: true }).catch(() => null);
            const baseViews = freshSeriesDoc && freshSeriesDoc.data && Number.isFinite(Number(freshSeriesDoc.data.views))
              ? Math.max(0, Math.floor(Number(freshSeriesDoc.data.views)))
              : Math.max(0, Math.floor(Number(s.views) || 0));
            const nextViews = baseViews + 1;
            await Promise.all([
              fsSetDoc('seriesViews', viewLogId, {
                id: viewLogId,
                seriesId: s.id,
                viewerKey: viewerRaw,
                viewedAtMs: nowMs,
                viewedAt: new Date(nowMs).toISOString(),
              }),
              fsUpdateFields('series', s.id, { views: nextViews }),
            ]);
            s.views = nextViews;
            invalidateCatalogCache();
          }
        } catch {}
      }
      const chapters = (cat.epsBySeries.get(s.id) || [])
        .filter(ep => isOwner || canSeeOwn || ep.approvalStatus !== 'pending')
        .map(ep => ({ ...ep }));
      const comments = (cat.commentsBySeries.get(s.id) || []).map(c => ({ ...c }));
      return sendJson(req, res, 200, { series: { ...s, episodeCount: sumChapterCount(chapters), chapters, comments } });
    }

    // ---------- Section Endpoint: Single Episode Text (Novel) or VIP Pages (Comic) ----------
    const epReadMatch = pathname.match(/^\/api\/episodes\/([^/]+)\/(?:read|pages)$/);
    if (req.method === 'GET' && epReadMatch) {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      const isOwner = isCallerOwner(caller);
      const epId = cleanId(decodeURIComponent(epReadMatch[1]), 'ep');
      const cat = await getCatalogSnapshot();
      const epDoc = await fsGetDoc('episodes', epId);
      if (!epDoc) return sendJson(req, res, 404, { error: 'قسمت یافت نشد.' });
      const s = cat.seriesList.find(x => x.id === epDoc.data.seriesId);
      const canSeeOwn = caller.tgId && s && s.publisherId === caller.tgId;
      if (!s || ((s.visibility === 'admin' || s.approvalStatus === 'pending' || s.approvalStatus === 'rejected') && !isOwner && !canSeeOwn)) {
        return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
      }
      if (epDoc.data.approvalStatus === 'pending' && !isOwner && !canSeeOwn) {
        return sendJson(req, res, 404, { error: 'این قسمت هنوز تایید و منتشر نشده است.' });
      }
      const profile = caller.tgId ? await fsGetDoc('userProfiles', caller.tgId) : null;
      if (!isOwner && profile && profile.data.banned) {
        return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
      }
      const vipStatus = await resolveCallerVip(caller.tgId, caller.username, isOwner);
      const lockUntil = epDoc.data.earlyAccessUntil || s.earlyAccessUntil || '';
      const lockMs = lockUntil ? Date.parse(lockUntil) : 0;
      if (Number.isFinite(lockMs) && lockMs > Date.now() && !vipStatus.isVip && !isOwner && !canSeeOwn) {
        return sendJson(req, res, 403, {
          error: 'این قسمت در قفل انتشار ۴ ساعته (دسترسی زودهنگام VIP) قرار دارد.',
          earlyAccessLocked: true,
          earlyAccessUntil: lockUntil,
        });
      }
      if (s.type === 'وب‌ناول') {
        return sendJson(req, res, 200, {
          id: epDoc.id,
          num: epDoc.data.num,
          display_title: epDoc.data.display_title || epDoc.data.title,
          title: epDoc.data.display_title || epDoc.data.title,
          date: epDoc.data.date,
          pages: [],
          content: epDoc.data.content || '',
        });
      }
      if (!vipStatus.isVip && !isOwner && !canSeeOwn) {
        return sendJson(req, res, 403, { error: 'دسترسی به ریدر آنلاین ویژه کاربران VIP است.' });
      }
      const pgDoc = await fsGetDoc('episodePages', epId);
      const pages = pgDoc && Array.isArray(pgDoc.data.pages) && pgDoc.data.pages.length
        ? pgDoc.data.pages
        : ['svg:1', 'svg:2', 'svg:3', 'svg:4'];
      return sendJson(req, res, 200, { id: epDoc.id, pages, content: '' });
    }

    // ---------- Section Endpoint: User Profile Details (Reads / Comments / Tickets / Donations / Notifications / Collab / Publisher Comments) ----------
    if (req.method === 'GET' && pathname === '/api/profile/details') {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 400, { error: 'شناسه کاربر یافت نشد.' });
      const isOwner = isCallerOwner(caller);
      const [cat, profile, tDocs, dDocs, cDocs, collabDocs, notifications, vipStatus] = await Promise.all([
        getCatalogSnapshot(),
        ensureAndFetchUserProfile(caller),
        fsQueryEqual('tickets', 'userId', caller.tgId),
        fsQueryEqual('donations', 'userId', caller.tgId),
        fsQueryEqual('comments', 'userId', caller.tgId),
        fsQueryEqual('collabRequests', 'userId', caller.tgId),
        getNotificationsSnapshot(),
        resolveCallerVip(caller.tgId, caller.username, isOwner),
      ]);
      const role = isOwner
        ? 'owner'
        : ((profile && profile.role === 'channel_admin') ? 'channel_admin' : (vipStatus.isVip ? 'vip' : 'user'));
      const seriesMap = new Map(cat.seriesList.map(s => [s.id, s]));
      const myComments = cDocs.map(d => {
        const c = d.data;
        const s = seriesMap.get(c.seriesId);
        return {
          id: d.id,
          seriesId: c.seriesId,
          seriesTitle: s ? s.titleFa : c.seriesId,
          userName: c.userName || 'کاربر قهریار',
          userUsername: c.userUsername || '',
          text: c.text,
          date: c.date,
          likes: Number(c.likes) || 0,
          adminReply: c.adminReply || '',
          repliedByName: c.repliedByName || '',
          repliedByRole: c.repliedByRole || '',
          repliedAt: c.repliedAt || '',
        };
      }).sort((a, b) => String(b.id).localeCompare(String(a.id)));

      // Comments on works owned/published by this channel admin (or all works for Owner)
      let channelComments = [];
      if (role === 'channel_admin' || isOwner) {
        const ownSeriesIds = new Set(
          cat.seriesList
            .filter(s => isOwner || s.publisherId === caller.tgId)
            .map(s => s.id)
        );
        for (const sid of ownSeriesIds) {
          const sTitle = seriesMap.get(sid)?.titleFa || sid;
          const list = cat.commentsBySeries.get(sid) || [];
          for (const cm of list) {
            channelComments.push({ ...cm, seriesTitle: sTitle });
          }
        }
        channelComments.sort((a, b) => String(b.id).localeCompare(String(a.id)));
        channelComments = channelComments.slice(0, 60);
      }

      collabDocs.sort((a, b) => String(b.data.createdAt || b.id).localeCompare(String(a.data.createdAt || a.id)));
      const filteredNotifications = filterNotificationsForUser(notifications, caller.tgId, role);
      const userReactionCount = Object.keys((profile && profile.userReactions) || {}).length;
      const levelInfo = calcLevelInfo(profile ? profile.totalDonationToman : 0, {
        commentCount: myComments.length,
        reactionCount: userReactionCount,
        joinedAt: profile && profile.joinedAt,
      });
      const allowedTypes = isOwner
        ? ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']
        : (Array.isArray(profile && profile.allowedTypes) && profile.allowedTypes.length
          ? profile.allowedTypes
          : ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']);
      return sendJson(req, res, 200, {
        ...levelInfo,
        role,
        allowedTypes,
        channelProfile: (profile && profile.channelProfile) || null,
        collabRequest: collabDocs[0] ? { id: collabDocs[0].id, ...collabDocs[0].data } : null,
        notifications: filteredNotifications.slice(0, 40),
        tickets: tDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id))),
        donations: dDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id))),
        comments: myComments,
        channelComments,
      });
    }

    if (req.method === 'GET' && pathname === '/api/tickets') {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 200, { tickets: [] });
      const tDocs = await fsQueryEqual('tickets', 'userId', caller.tgId);
      const tickets = tDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id)));
      return sendJson(req, res, 200, { tickets });
    }

    if (req.method === 'GET' && pathname === '/api/donations') {
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, null, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 200, { donations: [], ...calcLevelInfo(0) });
      const [profile, dDocs] = await Promise.all([
        ensureAndFetchUserProfile(caller),
        fsQueryEqual('donations', 'userId', caller.tgId),
      ]);
      const donations = dDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id)));
      return sendJson(req, res, 200, { donations, ...calcLevelInfo(profile ? profile.totalDonationToman : 0) });
    }

    // ---------- Mutations ----------
    if (req.method === 'POST' && pathname === '/api/profile/sync') {
      const body = await readJsonBody(req);
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 400, { error: 'شناسه کاربر نامعتبر است.' });
      const existing = await fsGetDoc('userProfiles', caller.tgId);
      if (existing && existing.data.banned && caller.tgId !== OWNER_TELEGRAM_ID) {
        return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
      }
      const nowIso = new Date().toISOString();
      const base = existing ? existing.data : {};
      const payload = {
        ...base,
        telegramId: caller.tgId,
        firstName: caller.firstName || base.firstName || 'کاربر قهریار',
        username: caller.username || base.username || '',
        bookmarks: clampMap(body.bookmarks, 400),
        readChapters: clampMap(body.readChapters, 400),
        history: Array.isArray(body.history) ? body.history.slice(0, 60) : (base.history || []),
        userRatings: clampMap(body.userRatings, 400),
        likedComments: clampMap(body.likedComments, 400),
        likedChapters: clampMap(body.likedChapters, 400),
        readNotifIds: Array.isArray(body.readNotifIds) ? body.readNotifIds.slice(0, 200) : (base.readNotifIds || []),
        dismissedNotifIds: Array.isArray(body.dismissedNotifIds) ? body.dismissedNotifIds.slice(0, 200) : (base.dismissedNotifIds || []),
        followedChannels: Array.isArray(body.followedChannels) ? body.followedChannels.slice(0, 100) : (base.followedChannels || []),
        subscribedSeries: body.subscribedSeries !== undefined
          ? (Array.isArray(body.subscribedSeries) ? body.subscribedSeries.map(x => cleanStr(x, 120)).filter(Boolean).slice(0, 300) : [])
          : (Array.isArray(base.subscribedSeries) ? base.subscribedSeries : []),
        joinedAt: base.joinedAt || nowIso,
        lastSeenAt: nowIso,
        updatedAt: nowIso,
        ownerId: caller.tgId,
      };
      await fsSetDoc('userProfiles', caller.tgId, payload);
      return sendJson(req, res, 200, { ok: true });
    }

    if (req.method === 'POST' && pathname === '/api/notifications/state') {
      const body = await readJsonBody(req);
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 400, { error: 'شناسه کاربر مشخص نیست.' });
      const profile = await ensureAndFetchUserProfile(caller);
      const readSet = new Set(Array.isArray(profile.readNotifIds) ? profile.readNotifIds : []);
      const dismissedSet = new Set(Array.isArray(profile.dismissedNotifIds) ? profile.dismissedNotifIds : []);
      if (Array.isArray(body.markReadIds)) body.markReadIds.forEach(id => id && readSet.add(String(id)));
      if (Array.isArray(body.dismissIds)) body.dismissIds.forEach(id => id && dismissedSet.add(String(id)));
      await fsUpdateFields('userProfiles', caller.tgId, {
        readNotifIds: [...readSet].slice(-200),
        dismissedNotifIds: [...dismissedSet].slice(-200),
        updatedAt: new Date().toISOString(),
      });
      return sendJson(req, res, 200, { ok: true, readNotifIds: [...readSet], dismissedNotifIds: [...dismissedSet] });
    }

    if (req.method === 'POST' && pathname === '/api/episode-pages/upload') {
      const { caller, isOwner } = await verifyChannelAdminOrOwnerAuth(req);
      const b = await readJsonBody(req, 6 * 1024 * 1024);
      const dataUrl = cleanStr(b.dataUrl || '', 4 * 1024 * 1024);
      if (!dataUrl.startsWith('data:image/')) {
        return sendJson(req, res, 400, { error: 'فایل تصویر معتبر نیست.' });
      }
      const id = 'PA-' + Date.now().toString(36).toUpperCase() + '-' + crypto.randomBytes(3).toString('hex');
      const nowIso = new Date().toISOString();
      const seriesId = cleanId(b.seriesId || '', 'work');
      const seriesTitle = cleanStr(b.seriesTitle || '', 160);
      const episodeNum = cleanStr(b.episodeNum || '', 24);
      const folderType = ['owner', 'admins', 'users'].includes(b.folderType)
        ? b.folderType
        : (isOwner ? 'owner' : 'admins');
      const folderName = cleanStr(
        b.folderName || (seriesTitle ? `${seriesTitle}${episodeNum ? ' — قسمت ' + episodeNum : ''}` : 'آپلودهای عمومی'),
        180
      );
      const url = `/api/page-asset/${id}`;
      await Promise.all([
        fsSetDoc('pageAssets', id, {
          id,
          uploaderId: caller.tgId,
          dataUrl,
          createdAt: nowIso,
        }),
        fsSetDoc('galleryFiles', id, {
          id,
          url,
          folderType,
          folderName,
          seriesId: b.seriesId ? seriesId : '',
          seriesTitle,
          episodeNum,
          uploaderId: caller.tgId,
          uploaderName: caller.firstName || '',
          createdAt: nowIso,
        }),
      ]);
      return sendJson(req, res, 200, { ok: true, id, url, folderType, folderName });
    }

    // Fast Single-Reaction Toggle/Switch Per User Per Series (Field Patch, No 200KB Rewrites)
    const reactMatch = pathname.match(/^\/api\/series\/([^/]+)\/react$/);
    if (req.method === 'POST' && reactMatch) {
      const seriesId = cleanId(decodeURIComponent(reactMatch[1]), 's');
      const body = await readJsonBody(req);
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 400, { error: 'شناسه کاربر مشخص نیست.' });

      const emoji = cleanStr(body.emoji, 12);
      if (!ALLOWED_EMOJIS.includes(emoji)) {
        return sendJson(req, res, 400, { error: 'واکنش نامعتبر است.' });
      }

      const profileData = await ensureAndFetchUserProfile(caller);
      if (profileData && profileData.banned && caller.tgId !== OWNER_TELEGRAM_ID) {
        return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
      }

      const userReactions = { ...((profileData && profileData.userReactions) || {}) };
      const prevEmoji = ALLOWED_EMOJIS.includes(userReactions[seriesId]) ? userReactions[seriesId] : '';
      let nextEmoji = '';
      if (prevEmoji === emoji) {
        delete userReactions[seriesId];
        nextEmoji = '';
      } else {
        userReactions[seriesId] = emoji;
        nextEmoji = emoji;
      }

      const sDoc = await fsGetDoc('series', seriesId);
      if (!sDoc) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
      const reactions = normalizeReactions(sDoc.data.reactions);
      if (prevEmoji) {
        reactions[prevEmoji] = Math.max(0, reactions[prevEmoji] - 1);
      }
      if (nextEmoji) {
        reactions[nextEmoji] = reactions[nextEmoji] + 1;
      }
      await Promise.all([
        fsUpdateFields('series', seriesId, { reactions }),
        fsUpdateFields('userProfiles', caller.tgId, {
          userReactions,
          updatedAt: new Date().toISOString(),
        }),
      ]);
      if (catalogCache.data && Array.isArray(catalogCache.data.seriesList)) {
        const cachedItem = catalogCache.data.seriesList.find(x => x.id === seriesId);
        if (cachedItem) cachedItem.reactions = reactions;
      } else {
        invalidateCatalogCache();
      }
      return sendJson(req, res, 200, { ok: true, reactions, userReaction: nextEmoji });
    }

    if (req.method === 'POST' && pathname === '/api/comments') {
      const body = await readJsonBody(req);
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (caller.tgId) {
        const p = await ensureAndFetchUserProfile(caller);
        if (p && p.banned && caller.tgId !== OWNER_TELEGRAM_ID) {
          return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
        }
      }
      const seriesId = cleanId(body.seriesId, 's');
      const text = cleanStr(body.text, 1000);
      if (!text) return sendJson(req, res, 400, { error: 'متن دیدگاه خالی است.' });
      const id = 'c-' + Date.now().toString(36) + '-' + crypto.randomBytes(2).toString('hex');
      const tgFullName = cleanStr(caller.firstName || 'کاربر قهریار', 64);
      const tgUname = cleanStr(caller.username || '', 64).replace(/^@/, '');
      const doc = {
        id,
        seriesId,
        userId: caller.tgId || 'guest',
        userName: tgFullName,
        userUsername: tgUname,
        text,
        spoiler: Boolean(body.spoiler),
        date: cleanStr(body.date || 'همین الان', 32),
        likes: 0,
        adminReply: '',
        repliedByName: '',
        repliedByRole: '',
        repliedAt: '',
        ownerId: caller.tgId || 'guest',
        createdAt: new Date().toISOString(),
      };
      await fsSetDoc('comments', id, doc);
      invalidateCatalogCache();
      return sendJson(req, res, 200, { ok: true, comment: doc });
    }

    const cmtMatch = pathname.match(/^\/api\/comments\/([^/]+)$/);
    if ((req.method === 'PUT' || req.method === 'DELETE') && cmtMatch) {
      const cmtId = cleanId(decodeURIComponent(cmtMatch[1]), 'c');
      const existing = await fsGetDoc('comments', cmtId);
      if (!existing || !existing.data) return sendJson(req, res, 404, { error: 'دیدگاه یافت نشد.' });
      const body = req.method === 'PUT' ? await readJsonBody(req) : {};
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (!caller.tgId) return sendJson(req, res, 401, { error: 'احراز هویت الزامی است.' });
      const profile = await ensureAndFetchUserProfile(caller);
      const isOwnerOrAdmin = caller.tgId === OWNER_TELEGRAM_ID || (profile && (profile.role === 'owner' || profile.role === 'admin'));
      const isAuthor = String(existing.data.userId || existing.data.ownerId) === String(caller.tgId);
      if (!isOwnerOrAdmin && !isAuthor) {
        return sendJson(req, res, 403, { error: 'شما اجازه ویرایش یا حذف این دیدگاه را ندارید.' });
      }
      if (req.method === 'DELETE') {
        await fsDeleteDoc('comments', cmtId);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true, id: cmtId });
      }
      const nextText = cleanStr(body.text, 1000);
      if (!nextText) return sendJson(req, res, 400, { error: 'متن دیدگاه خالی است.' });
      const updated = {
        ...existing.data,
        text: nextText,
        spoiler: body.spoiler !== undefined ? Boolean(body.spoiler) : Boolean(existing.data.spoiler),
        editedAt: new Date().toISOString(),
      };
      await fsSetDoc('comments', cmtId, updated);
      invalidateCatalogCache();
      return sendJson(req, res, 200, { ok: true, comment: updated });
    }

    if (req.method === 'POST' && pathname === '/api/tickets') {
      const body = await readJsonBody(req);
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (caller.tgId) {
        const p = await ensureAndFetchUserProfile(caller);
        if (p && p.banned && caller.tgId !== OWNER_TELEGRAM_ID) {
          return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
        }
      }
      const title = cleanStr(body.title, 200);
      if (!title) return sendJson(req, res, 400, { error: 'عنوان درخواست الزامی است.' });
      const id = 'T-' + Date.now().toString(36).toUpperCase();
      const doc = {
        id,
        userId: caller.tgId || 'guest',
        userName: cleanStr(caller.firstName || body.userName || 'کاربر قهریار', 64),
        type: cleanStr(body.type || 'درخواست اثر', 60),
        title,
        note: cleanStr(body.note, 1000),
        status: 'در حال بررسی',
        adminReply: '',
        repliedAt: '',
        date: cleanStr(body.date || 'امروز', 32),
        ownerId: caller.tgId || 'guest',
        createdAt: new Date().toISOString(),
      };
      await fsSetDoc('tickets', id, doc);
      return sendJson(req, res, 200, { ok: true, ticket: doc });
    }

    if (req.method === 'POST' && pathname === '/api/donations') {
      const body = await readJsonBody(req);
      const botCfg = await getTelegramBotConfig();
      const caller = resolveTelegramIdentity(query, body, req.headers, botCfg.token);
      if (caller.tgId) {
        const p = await ensureAndFetchUserProfile(caller);
        if (p && p.banned && caller.tgId !== OWNER_TELEGRAM_ID) {
          return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
        }
      }
      const amountToman = Math.max(0, Math.floor(Number(body.amountToman) || 0));
      const id = 'D-' + Date.now().toString(36).toUpperCase();
      const doc = {
        id,
        userId: caller.tgId || 'guest',
        userName: cleanStr(caller.firstName || body.userName || 'کاربر قهریار', 64),
        amountToman,
        amountLabel: amountToman > 0 ? `${amountToman.toLocaleString('en-US')} تومان` : cleanStr(body.amountLabel || 'درخواست دونیت', 120),
        note: cleanStr(body.note, 400),
        status: 'در انتظار تایید',
        adminReply: '',
        repliedAt: '',
        date: cleanStr(body.date || 'امروز', 32),
        ownerId: caller.tgId || 'guest',
        createdAt: new Date().toISOString(),
      };
      await fsSetDoc('donations', id, doc);
      return sendJson(req, res, 200, { ok: true, donation: doc });
    }

    async function collectGalleryItems() {
      const [galDocs, seriesDocs, _epDocs, setDoc] = await Promise.all([
        fsListCollection('galleryFiles', { fresh: true }),
        fsListCollection('series', { fresh: true }),
        fsListCollection('episodes', { fresh: true }),
        fsGetDoc('appSettings', 'main', { fresh: true }),
      ]);
      const itemsMap = new Map();
      for (const d of galDocs) {
        const it = d.data || {};
        const folderName = it.seriesTitle && it.episodeNum
          ? `${it.seriesTitle} / قسمت ${it.episodeNum}`
          : (it.folderName || 'آپلودهای عمومی');
        itemsMap.set(d.id, {
          id: d.id,
          url: it.url || '',
          fileName: it.fileName || it.url?.split('/').pop() || d.id,
          sizeBytes: Number(it.sizeBytes) || 0,
          mimeType: it.mimeType || 'image/jpeg',
          folderType: it.folderType || 'admins',
          folderName,
          seriesTitle: it.seriesTitle || '',
          episodeNum: it.episodeNum || '',
          uploaderName: normalizePublisherName(it.uploaderName || 'مدیر کل'),
          createdAt: it.createdAt || '',
          source: 'gallery',
        });
      }
      for (const s of seriesDocs) {
        const sd = s.data || {};
        if (!sd.customCover) continue;
        const url = (sd.customCover.startsWith('http://') || sd.customCover.startsWith('https://') || sd.customCover.startsWith('/'))
          ? sd.customCover
          : `/api/covers/${s.id}`;
        const gid = `cover-${s.id}`;
        if (!itemsMap.has(gid)) {
          itemsMap.set(gid, {
            id: gid,
            seriesId: s.id,
            url,
            fileName: `cover-${s.id}.jpg`,
            sizeBytes: sd.customCover.startsWith('data:') ? Math.round(sd.customCover.length * 0.75) : 0,
            mimeType: 'image/jpeg',
            folderType: sd.publisherId && sd.publisherId !== OWNER_TELEGRAM_ID ? 'admins' : 'owner',
            folderName: `${sd.titleFa || s.id} / کاور اثر`,
            seriesTitle: sd.titleFa || s.id,
            episodeNum: '',
            uploaderName: normalizePublisherName(sd.publisherName || 'مدیر کل'),
            createdAt: sd.updatedAt || sd.publishedAt || '',
            source: 'cover',
          });
        }
      }
      const banners = (setDoc && setDoc.data && Array.isArray(setDoc.data.heroBanners)) ? setDoc.data.heroBanners : [];
      banners.forEach((b, idx) => {
        if (!b || !b.imageUrl) return;
        const gid = `banner-${b.id || idx}`;
        if (!itemsMap.has(gid)) {
          itemsMap.set(gid, {
            id: gid,
            url: b.imageUrl,
            fileName: `banner-${idx + 1}.jpg`,
            sizeBytes: b.imageUrl.startsWith('data:') ? Math.round(b.imageUrl.length * 0.75) : 0,
            mimeType: 'image/jpeg',
            folderType: 'owner',
            folderName: 'بنرهای صفحه اصلی / اسلایدر',
            seriesTitle: b.title || 'بنر صفحه اصلی',
            episodeNum: '',
            uploaderName: 'مدیر کل',
            createdAt: setDoc.data.updatedAt || '',
            source: 'banner',
          });
        }
      });
      if (setDoc && setDoc.data && setDoc.data.vipBanner && setDoc.data.vipBanner.imageUrl) {
        const vbImg = setDoc.data.vipBanner.imageUrl;
        if (!itemsMap.has('vip-banner-img')) {
          itemsMap.set('vip-banner-img', {
            id: 'vip-banner-img',
            url: vbImg,
            fileName: 'vip-banner.jpg',
            sizeBytes: vbImg.startsWith('data:') ? Math.round(vbImg.length * 0.75) : 0,
            mimeType: 'image/jpeg',
            folderType: 'owner',
            folderName: 'بنرهای صفحه اصلی / اشتراک ویژه',
            seriesTitle: 'بنر VIP صفحه اصلی',
            episodeNum: '',
            uploaderName: 'مدیر کل',
            createdAt: setDoc.data.updatedAt || '',
            source: 'banner',
          });
        }
      }
      return Array.from(itemsMap.values())
        .sort((a, b) => String(b.createdAt || '').localeCompare(String(a.createdAt || '')));
    }

    // ---------- Channel Admin API (Publisher Workflow Requiring Owner Approval) ----------
    if (pathname.startsWith('/api/channel-admin/')) {
      const { caller, isOwner, profile } = await verifyChannelAdminOrOwnerAuth(req);

      if (req.method === 'GET' && pathname === '/api/channel-admin/gallery') {
        const items = await collectGalleryItems();
        return sendJson(req, res, 200, { ok: true, items });
      }

      if (req.method === 'GET' && pathname === '/api/channel-admin/overview') {
        const [seriesDocs, epDocs, commDocs, botCfg] = await Promise.all([
          fsListCollection('series', { fresh: true }),
          fsListCollection('episodes', { fresh: true }),
          fsListCollection('comments', { fresh: true }),
          getTelegramBotConfig(),
        ]);
        const usedSc = new Set(seriesDocs.map(d => String((d.data && d.data.short_code) || '').trim().toLowerCase()).filter(Boolean));
        const ownSeries = seriesDocs
          .filter(d => isOwner || String(d.data.publisherId || '') === caller.tgId)
          .map(d => {
            const { customCover, ...rest } = d.data;
            const safeRaw = normalizeCoverRef(customCover || '');
            const validRaw = (safeRaw && !isSelfCoverRoute(safeRaw, d.id)) ? safeRaw : '';
            const cVer = d.data.coverVersion || d.data.updatedAt || '1';
            const sc = d.data.short_code || generateUniqueShortCode(usedSc, d.id);
            if (!d.data.short_code) fsUpdateFields('series', d.id, { short_code: sc }).catch(() => {});
            const sUrl = buildSeriesDeepLink(null, { id: d.id, short_code: sc });
            return {
              ...rest,
              id: d.id,
              short_code: sc,
              shortLink: sUrl,
              shortUrl: sUrl,
              coverVersion: d.data.coverVersion || '',
              approvalStatus: d.data.approvalStatus || 'approved',
              publisherName: normalizePublisherName(d.data.publisherName),
              publisherChannel: normalizePublisherChannel(d.data.publisherChannel),
              publisherUsername: normalizePublisherChannel(d.data.publisherUsername),
              reactions: normalizeReactions(d.data.reactions),
              hasCustomCover: Boolean(validRaw),
              coverUrl: validRaw.startsWith('http://') || validRaw.startsWith('https://') || validRaw.startsWith('/')
                ? ((d.data.coverVersion && validRaw.startsWith('/') && !/([?&])t=/.test(validRaw)) ? appendTimestampParam(validRaw, d.data.coverVersion) : validRaw)
                : (validRaw ? `/api/covers/${encodeURIComponent(d.id)}?t=${encodeURIComponent(cVer)}` : ''),
            };
          });
        const ownIds = new Set(ownSeries.map(s => s.id));
        const episodesBySeries = {};
        for (const doc of epDocs) {
          if (!ownIds.has(doc.data.seriesId)) continue;
          const raw = doc.data || {};
          const dTitle = raw.display_title ?? raw.batchLabel ?? raw.title ?? '';
          const { rangeStart: rStart, rangeEnd: rEnd } = getEffectiveEpisodeBounds({ ...raw, display_title: dTitle });
          const chCount = getServerEpisodeChapterCount({ ...raw, display_title: dTitle, range_start: rStart, range_end: rEnd });
          const rawEpNum = Number(toEnDigitsServer(raw.num));
          const hasRawNum = raw.num !== undefined && raw.num !== null && String(raw.num).trim() !== '' && Number.isFinite(rawEpNum) && rawEpNum >= 0;
          const normNum = (rEnd > rStart || chCount > 1) ? rStart : (hasRawNum ? rawEpNum : rStart);
          const ep = {
            id: doc.id,
            approvalStatus: raw.approvalStatus || 'approved',
            ...raw,
            num: normNum,
            display_title: dTitle,
            title: dTitle,
            entry_type: (rEnd > rStart || chCount > 1) ? 'range' : (raw.entry_type || 'single'),
            range_start: rStart,
            range_end: rEnd,
            chapter_count: chCount,
          };
          delete ep.content;
          if (!episodesBySeries[ep.seriesId]) episodesBySeries[ep.seriesId] = [];
          episodesBySeries[ep.seriesId].push(ep);
        }
        for (const arr of Object.values(episodesBySeries)) {
          arr.sort(compareEpisodesNumericAsc);
        }
        const seriesMap = new Map(ownSeries.map(s => [s.id, s]));
        const comments = commDocs
          .filter(d => ownIds.has(d.data.seriesId))
          .map(d => ({ id: d.id, ...d.data, seriesTitle: seriesMap.get(d.data.seriesId)?.titleFa || d.data.seriesId }))
          .sort((a, b) => String(b.id).localeCompare(String(a.id)));
        const allowedTypes = isOwner
          ? ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']
          : (Array.isArray(profile && profile.allowedTypes) && profile.allowedTypes.length
            ? profile.allowedTypes
            : ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']);
        return sendJson(req, res, 200, {
          allowedTypes,
          channelProfile: (profile && profile.channelProfile) || {
            channelName: caller.firstName || 'کانال همکار',
            channelHandle: caller.username || '',
            bio: '',
          },
          botConfigSummary: {
            hasBotToken: Boolean(botCfg.token),
            botUsername: botCfg.botUsername || '',
            miniAppShortName: botCfg.miniAppShortName || '',
            miniAppUrl: botCfg.miniAppUrl || '',
          },
          series: ownSeries,
          episodesBySeries,
          comments,
        });
      }

      if (req.method === 'PUT' && pathname === '/api/channel-admin/profile') {
        const b = await readJsonBody(req);
        const prevChProf = (profile && profile.channelProfile) || {};
        const channelProfile = {
          channelName: cleanStr(b.channelName || (profile && profile.firstName) || 'ناشر همکار', 100),
          channelHandle: cleanStr(b.channelHandle || '', 80).replace(/^@/, ''),
          bio: cleanStr(b.bio || '', 300),
          avatarUrl: cleanStr(b.avatarUrl !== undefined ? b.avatarUrl : (prevChProf.avatarUrl || ''), 500000),
        };
        const nowIso = new Date().toISOString();
        await fsUpdateFields('userProfiles', caller.tgId, { channelProfile, updatedAt: nowIso });
        return sendJson(req, res, 200, { ok: true, channelProfile });
      }

      if (req.method === 'POST' && pathname === '/api/channel-admin/series') {
        const b = await readJsonBody(req);
        const titleFa = cleanStr(b.titleFa, 160);
        if (!titleFa) return sendJson(req, res, 400, { error: 'عنوان فارسی الزامی است.' });
        const validTypes = ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول'];
        const allowedTypes = isOwner
          ? validTypes
          : (Array.isArray(profile && profile.allowedTypes) && profile.allowedTypes.length
            ? profile.allowedTypes
            : validTypes);
        const reqType = validTypes.includes(b.type) ? b.type : allowedTypes[0];
        if (!isOwner && !allowedTypes.includes(reqType)) {
          return sendJson(req, res, 403, { error: `شما فقط مجاز به ثبت آثار از نوع (${allowedTypes.join('، ')}) هستید.` });
        }
        const id = b.id ? cleanId(b.id, 'work') : cleanId((b.titleEn || titleFa).toLowerCase() + '-' + caller.tgId.slice(-4), 'work');
        const oldDoc = await fsGetDoc('series', id);
        if (oldDoc && !isOwner && String(oldDoc.data.publisherId || '') !== caller.tgId) {
          return sendJson(req, res, 403, { error: 'فقط می‌توانید آثار خودتان را ویرایش کنید.' });
        }
        if (!isOwner && !oldDoc) {
          const allSeries = await fsListCollection('series');
          const hasPending = allSeries.some(d => d.data && String(d.data.publisherId || '') === caller.tgId && d.data.approvalStatus === 'pending');
          if (hasPending) {
            return sendJson(req, res, 400, { error: 'شما یک اثر در انتظار تایید دارید؛ تا زمان تایید یا رد آن امکان ثبت اثر جدید وجود ندارد.' });
          }
        }
        const oldData = oldDoc ? oldDoc.data : {};
        const chProf = (profile && profile.channelProfile) || {};
        const { customCover, coverVersion } = await resolveSeriesCoverUpdate(b, oldData, id);
        let shortCode = String(oldData.short_code || '').trim();
        if (!shortCode) {
          const allSeriesDocs = await fsListCollection('series');
          const used = new Set(allSeriesDocs.map(d => String((d.data && d.data.short_code) || '').trim().toLowerCase()).filter(Boolean));
          shortCode = generateUniqueShortCode(used, id);
        }
        const rating = Number.isFinite(Number(b.rating)) ? Math.round(Math.max(0, Math.min(5, Number(b.rating))) * 10) / 10 : (Number(oldData.rating) || 4.8);
        const views = oldDoc && Number.isFinite(Number(oldData.views)) ? Math.max(0, Math.floor(Number(oldData.views))) : 0;
        const nowIso = new Date().toISOString();
        const data = {
          id,
          short_code: shortCode,
          titleFa,
          titleEn: cleanStr(b.titleEn, 160),
          type: reqType,
          status: cleanStr(b.status || 'در حال انتشار', 40),
          visibility: isOwner ? (['all', 'vip', 'admin'].includes(b.visibility) ? b.visibility : 'all') : 'admin',
          approvalStatus: isOwner ? 'approved' : 'pending',
          onlineReaderEnabled: b.onlineReaderEnabled !== false,
          uploadBotUrl: cleanStr(b.uploadBotUrl, 500),
          year: b.year !== undefined && String(b.year).trim() !== '' ? (Number(b.year) || '') : (oldData.year ?? ''),
          author: b.author !== undefined ? cleanStr(b.author, 100) : cleanStr(oldData.author || '', 100),
          artist: b.artist !== undefined ? cleanStr(b.artist, 100) : cleanStr(oldData.artist || '', 100),
          rating,
          ratingCount: Number(oldData.ratingCount) || 1,
          views,
          paletteIndex: Number.isFinite(Number(oldData.paletteIndex)) ? Number(oldData.paletteIndex) : Math.floor(Math.random() * 5),
          customCover,
          coverVersion,
          genres: Array.isArray(b.genres) ? b.genres.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          hashtags: Array.isArray(b.hashtags) ? b.hashtags.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          reactions: normalizeReactions(oldData.reactions),
          synopsis: cleanStr(b.synopsis, 3000),
          publisherId: oldData.publisherId || caller.tgId,
          publisherName: cleanStr(b.publisherName || chProf.channelName || caller.firstName || 'ناشر همکار', 100),
          publisherChannel: cleanStr(b.publisherChannel || chProf.channelHandle || caller.username || '', 120).replace(/^@/, ''),
          publisherUsername: cleanStr(caller.username || oldData.publisherUsername || '', 64).replace(/^@/, ''),
          publisherAvatar: cleanStr(chProf.avatarUrl || oldData.publisherAvatar || '', 500000),
          publishedAt: cleanStr(b.publishedAt || oldData.publishedAt || nowIso, 40),
          updatedAt: nowIso,
        };
        await fsSetDoc('series', id, data);
        invalidateCatalogCache();
        if (!isOwner) {
          await Promise.all([
            createNotificationDoc({
              title: `ثبت اثر در صف تایید: ${titleFa}`,
              message: `اثر «${titleFa}» ثبت شد و پس از تایید مدیر کل منتشر می‌شود.`,
              seriesId: id,
              seriesTitle: titleFa,
              type: 'work_pending',
              targetType: 'user',
              targetUserId: caller.tgId,
            }).catch(() => {}),
            createNotificationDoc({
              title: `درخواست تایید اثر جدید: ${titleFa}`,
              message: `ادمین کانال «${data.publisherName}» (${caller.tgId}) اثر «${titleFa}» را برای بررسی و انتشار ارسال کرد.`,
              seriesId: id,
              seriesTitle: titleFa,
              type: 'work_pending_owner',
              targetType: 'user',
              targetUserId: OWNER_TELEGRAM_ID,
            }).catch(() => {}),
          ]);
        }
        const dl = buildSeriesDeepLink(null, data);
        return sendJson(req, res, 200, { ok: true, series: { ...data, shortLink: dl, shortUrl: dl } });
      }

      if (req.method === 'POST' && pathname === '/api/channel-admin/episodes/batch') {
        const b = await readJsonBody(req);
        const seriesId = cleanId(b.seriesId, 'work');
        const sDoc = await fsGetDoc('series', seriesId);
        if (!sDoc) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
        if (!isOwner && String(sDoc.data.publisherId || '') !== caller.tgId) {
          return sendJson(req, res, 403, { error: 'اجازه ویرایش این اثر را ندارید.' });
        }
        const rawBtnText = cleanStr(b.display_title || b.buttonText || b.batchLabel || '', 160);
        const inferred = inferEpisodeRangeFromTitle(rawBtnText);
        const rsRaw = b.range_start ?? b.fromNum;
        const reRaw = b.range_end ?? b.toNum;
        const numRaw = b.num;
        const rawRS = (rsRaw !== undefined && rsRaw !== null && String(rsRaw).trim() !== '') ? Number(rsRaw) : NaN;
        const rawRE = (reRaw !== undefined && reRaw !== null && String(reRaw).trim() !== '') ? Number(reRaw) : NaN;
        const parsedBNum = (numRaw !== undefined && numRaw !== null && String(numRaw).trim() !== '') ? Number(numRaw) : NaN;
        const hasExplicitRange = Number.isFinite(rawRS) && Number.isFinite(rawRE) && rawRS >= 0 && (rawRE > rawRS || !inferred);
        const fromNum = hasExplicitRange ? Math.floor(rawRS) : (inferred ? inferred.start : (Number.isFinite(parsedBNum) && parsedBNum >= 0 ? Math.floor(parsedBNum) : 1));
        const toNum = hasExplicitRange ? Math.floor(rawRE) : (inferred ? inferred.end : fromNum);
        if (fromNum > toNum || (toNum - fromNum + 1) > 2000) {
          return sendJson(req, res, 400, { error: 'شماره قسمت شروع نمی‌تواند بزرگ‌تر از پایان باشد.' });
        }
        const botDownloadUrl = cleanStr(b.botDownloadUrl, 500);
        if (!botDownloadUrl) return sendJson(req, res, 400, { error: 'لینک ربات آپلودر الزامی است.' });
        const id = b.id ? cleanId(b.id, 'ep') : `${seriesId}-btn-${fromNum}-${toNum}-${crypto.randomBytes(2).toString('hex')}`;
        const overlap = await checkEpisodeOverlap(seriesId, fromNum, toNum, b.id ? id : '');
        if (overlap) {
          return sendJson(req, res, 409, { error: `این قسمت یا بازه با «${overlap.display_title || overlap.title}» هم‌پوشانی دارد و قبلاً ثبت شده است.` });
        }
        const dateLabel = cleanStr(b.date || 'امروز', 40);
        const isFreeNovel = sDoc.data.type === 'وب‌ناول';
        const nowIso = new Date().toISOString();
        const publishedAt = cleanStr(b.publishedAt || nowIso, 40);
        const earlyAccessUntil = b.earlyAccess ? new Date(Date.now() + 4 * 3600 * 1000).toISOString() : cleanStr(b.earlyAccessUntil || '', 40);
        const batchGroupId = `batch-${fromNum}-${toNum}-${crypto.randomBytes(3).toString('hex')}`;
        const batchLabel = rawBtnText || (fromNum === toNum ? `قسمت ${fromNum}` : `از قسمت ${fromNum} تا ${toNum}`);
        const entryType = fromNum === toNum ? 'single' : 'range';
        const spanCount = toNum - fromNum + 1;
        const explicitCC = Number(b.chapter_count);
        const hasManualCC = Number.isFinite(explicitCC) && explicitCC > 0 && Math.floor(explicitCC) !== 1 && Math.floor(explicitCC) !== spanCount;
        const chapterCount = (Number.isFinite(explicitCC) && explicitCC > 1) ? Math.floor(explicitCC) : spanCount;
        const epDoc = {
          id,
          seriesId,
          num: fromNum,
          isBatch: true,
          display_title: batchLabel,
          entry_type: entryType,
          range_start: fromNum,
          range_end: toNum,
          chapter_count: chapterCount,
          chapter_count_explicit: hasManualCC,
          title: batchLabel,
          date: dateLabel,
          publishedAt,
          earlyAccessUntil,
          likes: 0,
          botDownloadUrl,
          batchGroupId,
          batchFrom: fromNum,
          batchTo: toNum,
          batchLabel,
          isFreeNovel,
          approvalStatus: isOwner ? 'approved' : 'pending',
          pagesCount: 0,
          content: '',
          updatedAt: nowIso,
        };
        await fsSetDoc('episodes', id, epDoc);
        await fsUpdateFields('series', seriesId, { updatedAt: nowIso, publishedAt });
        invalidateCatalogCache();
        if (isOwner && b.sendNotification) {
          await createNotificationDoc({
            title: `انتشار ${batchLabel} — ${sDoc.data.titleFa || seriesId}`,
            message: `${batchLabel} از اثر «${sDoc.data.titleFa || seriesId}» منتشر شد.`,
            seriesId,
            seriesTitle: sDoc.data.titleFa || '',
            episodeNum: toNum,
            type: 'chapter',
            targetType: 'all',
          });
        }
        return sendJson(req, res, 200, { ok: true, count: 1, episode: epDoc });
      }

      if (req.method === 'POST' && pathname === '/api/channel-admin/episodes') {
        const b = await readJsonBody(req);
        const seriesId = cleanId(b.seriesId, 'work');
        const sDoc = await fsGetDoc('series', seriesId);
        if (!sDoc) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
        if (!isOwner && String(sDoc.data.publisherId || '') !== caller.tgId) {
          return sendJson(req, res, 403, { error: 'اجازه افزودن قسمت به این اثر را ندارید.' });
        }
        const rawDisplayTitle = b.display_title !== undefined ? b.display_title : (b.title !== undefined ? b.title : '');
        const displayTitle = cleanStr(rawDisplayTitle, 160);
        const inferred = inferEpisodeRangeFromTitle(displayTitle);
        const rawNum = (b.num !== undefined && b.num !== null && String(b.num).trim() !== '') ? Number(b.num) : NaN;
        const num = Number.isFinite(rawNum) && rawNum >= 0 ? rawNum : (inferred ? inferred.start : 1);
        const rawRS = (b.range_start !== undefined && b.range_start !== null && String(b.range_start).trim() !== '') ? Number(b.range_start) : NaN;
        const rawRE = (b.range_end !== undefined && b.range_end !== null && String(b.range_end).trim() !== '') ? Number(b.range_end) : NaN;
        const hasExplicitRange = Number.isFinite(rawRS) && Number.isFinite(rawRE) && rawRE > rawRS;
        const rangeStart = hasExplicitRange ? rawRS : (inferred && (!Number.isFinite(rawRS) || rawRS === rawRE) ? inferred.start : (Number.isFinite(rawRS) ? rawRS : num));
        const rangeEnd = hasExplicitRange ? rawRE : (inferred && (!Number.isFinite(rawRE) || rawRS === rawRE) ? inferred.end : rangeStart);
        if (rangeStart > rangeEnd) {
          return sendJson(req, res, 400, { error: 'شماره قسمت شروع نمی‌تواند بزرگ‌تر از پایان باشد.' });
        }
        const id = b.id ? cleanId(b.id, 'ep') : `${seriesId}-ch-${String(num).replace('.', '_')}-${crypto.randomBytes(2).toString('hex')}`;
        const overlap = await checkEpisodeOverlap(seriesId, rangeStart, rangeEnd, b.id ? id : '');
        if (overlap) {
          return sendJson(req, res, 409, { error: `این قسمت یا بازه با «${overlap.display_title || overlap.title}» هم‌پوشانی دارد و قبلاً ثبت شده است.` });
        }
        const entryType = b.entry_type === 'range' || rangeEnd > rangeStart ? 'range' : 'single';
        const spanCount = rangeEnd >= rangeStart ? (Math.floor(rangeEnd) - Math.floor(rangeStart) + 1) : 1;
        const explicitCC = Number(b.chapter_count);
        const hasManualCC = Number.isFinite(explicitCC) && explicitCC > 0 && Math.floor(explicitCC) !== 1 && Math.floor(explicitCC) !== spanCount;
        const chapterCount = (Number.isFinite(explicitCC) && explicitCC > 1) ? Math.floor(explicitCC) : spanCount;
        const isFreeNovel = sDoc.data.type === 'وب‌ناول' || Boolean(b.isFreeNovel);
        const pages = isFreeNovel ? [] : (Array.isArray(b.pages) ? b.pages.map(x => cleanStr(x, 2000)).filter(Boolean) : []);
        const nowIso = new Date().toISOString();
        const publishedAt = cleanStr(b.publishedAt || nowIso, 40);
        const earlyAccessUntil = b.earlyAccess ? new Date(Date.now() + 4 * 3600 * 1000).toISOString() : cleanStr(b.earlyAccessUntil || '', 40);
        const epDoc = {
          id,
          seriesId,
          num,
          display_title: displayTitle,
          entry_type: entryType,
          range_start: rangeStart,
          range_end: rangeEnd,
          chapter_count: chapterCount,
          chapter_count_explicit: hasManualCC,
          title: displayTitle,
          date: cleanStr(b.date || 'امروز', 40),
          publishedAt,
          earlyAccessUntil,
          likes: Number(b.likes) || 0,
          botDownloadUrl: cleanStr(b.botDownloadUrl, 500),
          isFreeNovel,
          approvalStatus: isOwner ? 'approved' : 'pending',
          pagesCount: pages.length,
          content: isFreeNovel ? cleanStr(b.content, 400000) : '',
          updatedAt: nowIso,
        };
        await fsSetDoc('episodes', id, epDoc);
        if (!isFreeNovel) {
          await fsSetDoc('episodePages', id, { episodeId: id, seriesId, pages, updatedAt: nowIso });
        }
        await fsUpdateFields('series', seriesId, { updatedAt: nowIso, publishedAt });
        invalidateCatalogCache();
        if (isOwner && b.sendNotification) {
          const notifEpLabel = formatServerEpisodeTitle({ num, display_title: displayTitle, title: displayTitle, entry_type: entryType });
          await createNotificationDoc({
            title: `${notifEpLabel} منتشر شد — ${sDoc.data.titleFa || seriesId}`,
            message: `${notifEpLabel} از اثر «${sDoc.data.titleFa || seriesId}» منتشر شد.`,
            seriesId,
            seriesTitle: sDoc.data.titleFa || '',
            episodeNum: num,
            type: 'chapter',
            targetType: 'all',
          });
        }
        return sendJson(req, res, 200, { ok: true, episode: epDoc });
      }

      const replyCommentMatch = pathname.match(/^\/api\/channel-admin\/comments\/([^/]+)\/reply$/);
      if (req.method === 'POST' && replyCommentMatch) {
        const cid = cleanId(decodeURIComponent(replyCommentMatch[1]), 'c');
        const b = await readJsonBody(req);
        const cDoc = await fsGetDoc('comments', cid);
        if (!cDoc) return sendJson(req, res, 404, { error: 'دیدگاه یافت نشد.' });
        const sDoc = await fsGetDoc('series', cDoc.data.seriesId);
        if (!isOwner && (!sDoc || String(sDoc.data.publisherId || '') !== caller.tgId)) {
          return sendJson(req, res, 403, { error: 'فقط می‌توانید به دیدگاه‌های آثار خودتان پاسخ دهید.' });
        }
        const replyText = cleanStr(b.reply || b.adminReply, 1000);
        if (!replyText) return sendJson(req, res, 400, { error: 'متن پاسخ خالی است.' });
        const chProf = (profile && profile.channelProfile) || {};
        const repliedByName = cleanStr(isOwner ? 'مدیریت کل قهریار' : (chProf.channelName || caller.firstName || 'ادمین کانال'), 80);
        const repliedByRole = isOwner ? 'مدیریت کل' : 'ادمین کانال / ناشر';
        const repliedAt = new Date().toISOString();
        await fsUpdateFields('comments', cid, {
          adminReply: replyText,
          repliedByName,
          repliedByRole,
          repliedAt,
        });
        invalidateCatalogCache();
        if (cDoc.data.userId && String(cDoc.data.userId) !== 'guest') {
          await createNotificationDoc({
            title: `پاسخ به دیدگاه شما در «${(sDoc && sDoc.data.titleFa) || cDoc.data.seriesId}»`,
            message: `${repliedByName}: ${replyText}`,
            seriesId: cDoc.data.seriesId,
            seriesTitle: (sDoc && sDoc.data.titleFa) || '',
            type: 'comment_reply',
            targetType: 'user',
            targetUserId: String(cDoc.data.userId),
          }).catch(() => {});
        }
        return sendJson(req, res, 200, { ok: true, adminReply: replyText, repliedByName, repliedByRole, repliedAt });
      }

      return sendJson(req, res, 404, { error: 'Not found' });
    }

    // ---------- Admin API (Google Auth Bearer Token OR Owner Telegram InitData 5414578437) ----------
    if (pathname.startsWith('/api/admin/')) {
      await verifyAdminAuth(req);

      if (req.method === 'GET' && pathname === '/api/admin/overview') {
        const [seriesDocs, epDocs, vipDocs, ticketDocs, donDocs, commDocs, profileDocs, setDoc, collabDocs, notifDocs, botCfg, botChannelDocs, botSubDocs] = await Promise.all([
          fsListCollection('series', { fresh: true }),
          fsListCollection('episodes', { fresh: true }),
          fsListCollection('vipUsers', { fresh: true }),
          fsListCollection('tickets', { fresh: true }),
          fsListCollection('donations', { fresh: true }),
          fsListCollection('comments', { fresh: true }),
          fsListCollection('userProfiles', { fresh: true }),
          fsGetDoc('appSettings', 'main', { fresh: true }),
          fsListCollection('collabRequests', { fresh: true }),
          fsListCollection('notifications', { fresh: true }),
          getTelegramBotConfig(),
          fsListCollection('botChannels', { fresh: true }).catch(() => []),
          fsListCollection('botSubscribers', { fresh: true }).catch(() => []),
        ]);
        const usedSc = new Set(seriesDocs.map(d => String((d.data && d.data.short_code) || '').trim().toLowerCase()).filter(Boolean));
        const series = seriesDocs.map(d => {
          const { customCover, ...rest } = d.data;
          const safeRaw = normalizeCoverRef(customCover || '');
          const validRaw = (safeRaw && !isSelfCoverRoute(safeRaw, d.id)) ? safeRaw : '';
          const cVer = d.data.coverVersion || d.data.updatedAt || '1';
          const sc = d.data.short_code || generateUniqueShortCode(usedSc, d.id);
          if (!d.data.short_code) fsUpdateFields('series', d.id, { short_code: sc }).catch(() => {});
          const sUrl = buildSeriesDeepLink(null, { id: d.id, short_code: sc });
          return {
            ...rest,
            id: d.id,
            short_code: sc,
            shortLink: sUrl,
            shortUrl: sUrl,
            coverVersion: d.data.coverVersion || '',
            approvalStatus: d.data.approvalStatus || 'approved',
            publisherId: d.data.publisherId || OWNER_TELEGRAM_ID,
            publisherName: normalizePublisherName(d.data.publisherName),
            publisherChannel: normalizePublisherChannel(d.data.publisherChannel),
            publisherUsername: normalizePublisherChannel(d.data.publisherUsername),
            reactions: normalizeReactions(d.data.reactions),
            hasCustomCover: Boolean(validRaw),
            coverUrl: validRaw.startsWith('http://') || validRaw.startsWith('https://') || validRaw.startsWith('/')
              ? ((d.data.coverVersion && validRaw.startsWith('/') && !/([?&])t=/.test(validRaw)) ? appendTimestampParam(validRaw, d.data.coverVersion) : validRaw)
              : (validRaw ? `/api/covers/${encodeURIComponent(d.id)}?t=${encodeURIComponent(cVer)}` : ''),
          };
        });
        const episodesBySeries = {};
        for (const doc of epDocs) {
          const raw = doc.data || {};
          const dTitle = raw.display_title ?? raw.batchLabel ?? raw.title ?? '';
          const { rangeStart: rStart, rangeEnd: rEnd } = getEffectiveEpisodeBounds({ ...raw, display_title: dTitle });
          const chCount = getServerEpisodeChapterCount({ ...raw, display_title: dTitle, range_start: rStart, range_end: rEnd });
          const rawEpNum = Number(toEnDigitsServer(raw.num));
          const hasRawNum = raw.num !== undefined && raw.num !== null && String(raw.num).trim() !== '' && Number.isFinite(rawEpNum) && rawEpNum >= 0;
          const normNum = (rEnd > rStart || chCount > 1) ? rStart : (hasRawNum ? rawEpNum : rStart);
          const ep = {
            id: doc.id,
            approvalStatus: raw.approvalStatus || 'approved',
            ...raw,
            num: normNum,
            display_title: dTitle,
            title: dTitle,
            entry_type: (rEnd > rStart || chCount > 1) ? 'range' : (raw.entry_type || 'single'),
            range_start: rStart,
            range_end: rEnd,
            chapter_count: chCount,
          };
          delete ep.content;
          if (!episodesBySeries[ep.seriesId]) episodesBySeries[ep.seriesId] = [];
          episodesBySeries[ep.seriesId].push(ep);
        }
        for (const arr of Object.values(episodesBySeries)) {
          arr.sort(compareEpisodesNumericAsc);
        }
        const vipMap = new Map(vipDocs.map(d => [String(d.data.telegramId || d.id), d.data]));
        const now = Date.now();
        const members = profileDocs.map(d => {
          const m = d.data;
          const uid = String(m.telegramId || d.id);
          const v = vipMap.get(uid);
          const vipActive = uid === OWNER_TELEGRAM_ID || Boolean(v && v.active && new Date(v.expiresAt || '').getTime() > now);
          const role = uid === OWNER_TELEGRAM_ID ? 'owner' : (m.role === 'channel_admin' ? 'channel_admin' : (vipActive ? 'vip' : 'user'));
          const cCount = commDocs.filter(c => String(c.data && c.data.userId) === uid).length;
          const rCount = Object.keys(m.userReactions || {}).length;
          const lvl = calcLevelInfo(m.totalDonationToman, { commentCount: cCount, reactionCount: rCount, joinedAt: m.joinedAt });
          const allowedTypes = uid === OWNER_TELEGRAM_ID
            ? ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']
            : (Array.isArray(m.allowedTypes) && m.allowedTypes.length ? m.allowedTypes : ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول']);
          return {
            id: uid,
            telegramId: uid,
            firstName: m.firstName || 'کاربر قهریار',
            username: m.username || '',
            role,
            allowedTypes,
            channelProfile: m.channelProfile || null,
            banned: Boolean(m.banned),
            banReason: m.banReason || '',
            joinedAt: m.joinedAt || '',
            lastSeenAt: m.lastSeenAt || m.updatedAt || '',
            isOwner: uid === OWNER_TELEGRAM_ID,
            vipActive,
            ...lvl,
          };
        }).sort((a, b) => String(b.lastSeenAt).localeCompare(String(a.lastSeenAt)));

        return sendJson(req, res, 200, {
          series,
          episodesBySeries,
          vipUsers: vipDocs.map(d => ({ id: d.id, ...d.data })),
          members,
          tickets: ticketDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id))),
          donations: donDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id))),
          comments: commDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id))),
          collabRequests: collabDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.createdAt || b.id).localeCompare(String(a.createdAt || a.id))),
          notifications: notifDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.createdAt || b.id).localeCompare(String(a.createdAt || a.id))).slice(0, 50),
          settings: setDoc ? { ...setDoc.data, channelUrl: (setDoc.data && setDoc.data.channelUrl) || 'http://t.me/Qahryar' } : { channelUrl: 'http://t.me/Qahryar' },
          botChannels: botChannelDocs.map(d => d.data),
          botSubscribersCount: botSubDocs.filter(d => !d.data?.blocked).length,
          botConfigSummary: {
            hasBotToken: Boolean(botCfg.token),
            botUsername: botCfg.botUsername || '',
            miniAppShortName: botCfg.miniAppShortName || '',
            miniAppUrl: botCfg.miniAppUrl || 'https://imherooone-max.github.io/qahryar-miniapp/',
            channelChatId: botCfg.channelChatId || '',
          },
        });
      }

      if (req.method === 'POST' && pathname === '/api/admin/series') {
        const b = await readJsonBody(req);
        const titleFa = cleanStr(b.titleFa, 160);
        if (!titleFa) return sendJson(req, res, 400, { error: 'عنوان فارسی الزامی است.' });
        const id = b.id ? cleanId(b.id, 'work') : cleanId((b.titleEn || titleFa).toLowerCase(), 'work');
        const oldDoc = await fsGetDoc('series', id);
        const oldData = oldDoc ? oldDoc.data : {};

        let rating = Number(b.rating);
        if (!Number.isFinite(rating)) rating = Number(oldData.rating) || 4.8;
        rating = Math.round(Math.max(0, Math.min(5, rating)) * 10) / 10;

        const views = oldDoc && Number.isFinite(Number(oldData.views)) ? Math.max(0, Math.floor(Number(oldData.views))) : 0;

        const { customCover, coverVersion } = await resolveSeriesCoverUpdate(b, oldData, id);
        let shortCode = String(oldData.short_code || '').trim();
        if (!shortCode) {
          const allSeriesDocs = await fsListCollection('series');
          const used = new Set(allSeriesDocs.map(d => String((d.data && d.data.short_code) || '').trim().toLowerCase()).filter(Boolean));
          shortCode = generateUniqueShortCode(used, id);
        }

        const data = {
          id,
          short_code: shortCode,
          titleFa,
          titleEn: cleanStr(b.titleEn, 160),
          type: ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول'].includes(b.type) ? b.type : 'مانهوا',
          status: cleanStr(b.status || 'در حال انتشار', 40),
          visibility: ['all', 'vip', 'admin', 'none'].includes(b.visibility) ? b.visibility : 'all',
          approvalStatus: ['approved', 'pending', 'rejected'].includes(b.approvalStatus) ? b.approvalStatus : (oldData.approvalStatus || 'approved'),
          onlineReaderEnabled: b.onlineReaderEnabled !== false,
          uploadBotUrl: cleanStr(b.uploadBotUrl, 500),
          year: b.year !== undefined && String(b.year).trim() !== '' ? (Number(b.year) || '') : (oldData.year ?? ''),
          author: b.author !== undefined ? cleanStr(b.author, 100) : cleanStr(oldData.author || '', 100),
          artist: b.artist !== undefined ? cleanStr(b.artist, 100) : cleanStr(oldData.artist || '', 100),
          rating,
          ratingCount: Number(b.ratingCount) || Number(oldData.ratingCount) || 1,
          views: Math.floor(views),
          paletteIndex: Number.isFinite(Number(oldData.paletteIndex)) ? Number(oldData.paletteIndex) : Math.floor(Math.random() * 5),
          customCover,
          coverVersion,
          genres: Array.isArray(b.genres) ? b.genres.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          hashtags: Array.isArray(b.hashtags) ? b.hashtags.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          reactions: normalizeReactions(oldData.reactions),
          synopsis: cleanStr(b.synopsis, 3000),
          publisherId: cleanStr(b.publisherId || oldData.publisherId || OWNER_TELEGRAM_ID, 80),
          publisherName: normalizePublisherName(cleanStr(b.publisherName || oldData.publisherName || 'Qahryar | قَهریار', 100)),
          publisherChannel: normalizePublisherChannel(cleanStr(b.publisherChannel ?? oldData.publisherChannel ?? 'Qahryar', 120)),
          publisherUsername: normalizePublisherChannel(cleanStr(b.publisherUsername ?? oldData.publisherUsername ?? 'Qahryar', 64)),
          publishedAt: cleanStr(b.publishedAt || oldData.publishedAt || new Date().toISOString(), 40),
          earlyAccessUntil: b.earlyAccess === true
            ? new Date(Date.now() + 4 * 3600 * 1000).toISOString()
            : (b.earlyAccess === false ? '' : cleanStr(b.earlyAccessUntil ?? oldData.earlyAccessUntil ?? '', 40)),
          updatedAt: new Date().toISOString(),
        };
        await fsSetDoc('series', id, data);
        invalidateCatalogCache();
        const dl = buildSeriesDeepLink(null, data);
        return sendJson(req, res, 200, { ok: true, series: { ...data, shortLink: dl, shortUrl: dl } });
      }

      const approveSeriesMatch = pathname.match(/^\/api\/admin\/series\/([^/]+)\/approve$/);
      if (req.method === 'PATCH' && approveSeriesMatch) {
        const id = cleanId(decodeURIComponent(approveSeriesMatch[1]), 'work');
        const b = await readJsonBody(req);
        const sDoc = await fsGetDoc('series', id);
        if (!sDoc) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
        const approved = b.approved !== false;
        const nextVis = approved ? (['all', 'vip', 'admin'].includes(b.visibility) ? b.visibility : 'all') : 'admin';
        const approvalStatus = approved ? 'approved' : 'rejected';
        const reviewNote = cleanStr(b.note || b.reviewNote || '', 400);
        await fsUpdateFields('series', id, {
          approvalStatus,
          visibility: nextVis,
          reviewNote,
          updatedAt: new Date().toISOString(),
        });
        if (approved) {
          const epDocs = await fsQueryEqual('episodes', 'seriesId', id);
          const writes = epDocs
            .filter(ep => ep.data && ep.data.approvalStatus !== 'approved')
            .map(ep => ({ type: 'set', col: 'episodes', id: ep.id, data: { ...ep.data, approvalStatus: 'approved' } }));
          if (writes.length) await fsBatchWrite(writes);
          await createNotificationDoc({
            title: `انتشار اثر جدید: ${sDoc.data.titleFa || id}`,
            message: `اثر «${sDoc.data.titleFa || id}» پس از تایید مدیریت منتشر شد.`,
            seriesId: id,
            seriesTitle: sDoc.data.titleFa || '',
            type: 'work',
            targetType: 'all',
          });
        }
        if (sDoc.data.publisherId && String(sDoc.data.publisherId) !== OWNER_TELEGRAM_ID) {
          await createNotificationDoc({
            title: approved ? `تایید انتشار: ${sDoc.data.titleFa || id}` : `عدم تایید اثر: ${sDoc.data.titleFa || id}`,
            message: approved
              ? `اثر «${sDoc.data.titleFa || id}» توسط مدیر کل تایید و منتشر شد.`
              : `اثر «${sDoc.data.titleFa || id}» تایید نشد.${reviewNote ? ' دلیل: ' + reviewNote : ''}`,
            seriesId: id,
            seriesTitle: sDoc.data.titleFa || '',
            type: 'work_review',
            targetType: 'user',
            targetUserId: String(sDoc.data.publisherId),
          }).catch(() => {});
        }
        invalidateCatalogCache();
        let channelResult = null;
        if (approved && b.sendToChannel) {
          const epDocs = await fsQueryEqual('episodes', 'seriesId', id);
          const epMetas = epDocs.map(d => d.data).sort(compareEpisodesNumericDesc);
          channelResult = await sendTelegramChannelPost({
            seriesId: id,
            seriesData: { ...sDoc.data, visibility: nextVis },
            episodesCount: sumChapterCount(epMetas),
            latestEpisode: epMetas[0] || null,
            customNote: reviewNote,
          });
        }
        return sendJson(req, res, 200, { ok: true, approvalStatus, visibility: nextVis, channelResult });
      }

      const delSeriesMatch = pathname.match(/^\/api\/admin\/series\/([^/]+)$/);
      if (req.method === 'DELETE' && delSeriesMatch) {
        const id = cleanId(decodeURIComponent(delSeriesMatch[1]), 'work');
        const [epsDocs, pgDocs, commDocs] = await Promise.all([
          fsQueryEqual('episodes', 'seriesId', id),
          fsQueryEqual('episodePages', 'seriesId', id),
          fsQueryEqual('comments', 'seriesId', id),
        ]);
        const writes = [
          { type: 'delete', col: 'series', id },
          ...epsDocs.map(d => ({ type: 'delete', col: 'episodes', id: d.id })),
          ...pgDocs.map(d => ({ type: 'delete', col: 'episodePages', id: d.id })),
          ...commDocs.map(d => ({ type: 'delete', col: 'comments', id: d.id })),
        ];
        await fsBatchWrite(writes);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true });
      }

      const adminEpMatch = pathname.match(/^\/api\/admin\/episodes\/([^/]+)$/);
      if (req.method === 'GET' && adminEpMatch) {
        const id = cleanId(decodeURIComponent(adminEpMatch[1]), 'ep');
        const [epDoc, pgDoc] = await Promise.all([
          fsGetDoc('episodes', id),
          fsGetDoc('episodePages', id),
        ]);
        if (!epDoc) return sendJson(req, res, 404, { error: 'قسمت یافت نشد.' });
        const raw = epDoc.data || {};
        const dTitle = raw.display_title ?? raw.batchLabel ?? raw.title ?? '';
        const { rangeStart: rStart, rangeEnd: rEnd } = getEffectiveEpisodeBounds({ ...raw, display_title: dTitle });
        const chCount = getServerEpisodeChapterCount({ ...raw, display_title: dTitle, range_start: rStart, range_end: rEnd });
        return sendJson(req, res, 200, {
          id: epDoc.id,
          ...raw,
          display_title: dTitle,
          title: dTitle,
          entry_type: (rEnd > rStart || chCount > 1) ? 'range' : (raw.entry_type || 'single'),
          range_start: rStart,
          range_end: rEnd,
          chapter_count: chCount,
          pages: pgDoc && Array.isArray(pgDoc.data.pages) ? pgDoc.data.pages : [],
        });
      }

      if (req.method === 'DELETE' && adminEpMatch) {
        const id = cleanId(decodeURIComponent(adminEpMatch[1]), 'ep');
        await Promise.all([fsDeleteDoc('episodes', id), fsDeleteDoc('episodePages', id)]);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'POST' && pathname === '/api/admin/episodes/batch') {
        const b = await readJsonBody(req);
        const seriesId = cleanId(b.seriesId, 'work');
        const sDoc = await fsGetDoc('series', seriesId);
        if (!sDoc) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
        const botDownloadUrl = cleanStr(b.botDownloadUrl, 500);
        if (!botDownloadUrl) {
          return sendJson(req, res, 400, { error: 'لینک دانلود / ربات الزامی است.' });
        }
        const rawBtnText = cleanStr(b.display_title || b.buttonText || b.batchLabel || '', 160);
        const inferred = inferEpisodeRangeFromTitle(rawBtnText);
        const rsRaw = b.range_start ?? b.fromNum;
        const reRaw = b.range_end ?? b.toNum;
        const numRaw = b.num;
        const rawRS = (rsRaw !== undefined && rsRaw !== null && String(rsRaw).trim() !== '') ? Number(rsRaw) : NaN;
        const rawRE = (reRaw !== undefined && reRaw !== null && String(reRaw).trim() !== '') ? Number(reRaw) : NaN;
        const parsedBNum = (numRaw !== undefined && numRaw !== null && String(numRaw).trim() !== '') ? Number(numRaw) : NaN;
        const hasExplicitRange = Number.isFinite(rawRS) && Number.isFinite(rawRE) && rawRS >= 0 && (rawRE > rawRS || !inferred);
        const fromNum = hasExplicitRange ? Math.floor(rawRS) : (inferred ? inferred.start : (Number.isFinite(parsedBNum) && parsedBNum >= 0 ? Math.floor(parsedBNum) : 1));
        const toNum = hasExplicitRange ? Math.floor(rawRE) : (inferred ? inferred.end : fromNum);
        if (fromNum > toNum) {
          return sendJson(req, res, 400, { error: 'شماره قسمت شروع نمی‌تواند بزرگ‌تر از پایان باشد.' });
        }
        const id = b.id ? cleanId(b.id, 'ep') : `${seriesId}-btn-${Date.now().toString(36)}-${crypto.randomBytes(2).toString('hex')}`;
        const overlap = await checkEpisodeOverlap(seriesId, fromNum, toNum, b.id ? id : '');
        if (overlap) {
          return sendJson(req, res, 409, { error: `این قسمت یا بازه با «${overlap.display_title || overlap.title}» هم‌پوشانی دارد و قبلاً ثبت شده است.` });
        }
        const batchLabel = rawBtnText || (fromNum === toNum ? `قسمت ${fromNum}` : `از قسمت ${fromNum} تا ${toNum}`);
        const entryType = fromNum === toNum ? 'single' : 'range';
        const spanCount = toNum - fromNum + 1;
        const explicitCC = Number(b.chapter_count);
        const hasManualCC = Number.isFinite(explicitCC) && explicitCC > 0 && Math.floor(explicitCC) !== 1 && Math.floor(explicitCC) !== spanCount;
        const chapterCount = (Number.isFinite(explicitCC) && explicitCC > 1) ? Math.floor(explicitCC) : spanCount;
        const dateLabel = cleanStr(b.date || 'امروز', 40);
        const isFreeNovel = sDoc.data.type === 'وب‌ناول';
        const nowIso = new Date().toISOString();
        const publishedAt = cleanStr(b.publishedAt || nowIso, 40);
        const earlyAccessUntil = b.earlyAccess ? new Date(Date.now() + 4 * 3600 * 1000).toISOString() : cleanStr(b.earlyAccessUntil || '', 40);
        const batchGroupId = `BG-${Date.now().toString(36)}-${crypto.randomBytes(2).toString('hex')}`;
        const epDoc = {
          id,
          seriesId,
          num: fromNum,
          isBatch: true,
          display_title: batchLabel,
          entry_type: entryType,
          range_start: fromNum,
          range_end: toNum,
          chapter_count: chapterCount,
          chapter_count_explicit: hasManualCC,
          title: batchLabel,
          date: dateLabel,
          publishedAt,
          earlyAccessUntil,
          batchGroupId,
          batchFrom: fromNum,
          batchTo: toNum,
          batchLabel,
          likes: 0,
          botDownloadUrl,
          isFreeNovel,
          approvalStatus: 'approved',
          pagesCount: 0,
          content: '',
          updatedAt: nowIso,
        };
        await fsSetDoc('episodes', id, epDoc);
        await fsUpdateFields('series', seriesId, { updatedAt: nowIso, publishedAt });
        invalidateCatalogCache();
        if (b.sendNotification) {
          await createNotificationDoc({
            title: `انتشار ${batchLabel} — ${sDoc.data.titleFa || seriesId}`,
            message: `${batchLabel} از اثر «${sDoc.data.titleFa || seriesId}» منتشر و آماده دانلود شد.`,
            seriesId,
            seriesTitle: sDoc.data.titleFa || '',
            episodeNum: toNum,
            type: 'chapter',
          });
        }
        return sendJson(req, res, 200, { ok: true, count: 1, episodes: [{ id, num: fromNum, title: batchLabel, display_title: batchLabel, chapter_count: chapterCount }] });
      }

      if (req.method === 'POST' && pathname === '/api/admin/episodes') {
        const b = await readJsonBody(req);
        const seriesId = cleanId(b.seriesId, 'work');
        const displayTitle = cleanStr(b.display_title ?? b.title ?? '', 160);
        const inferred = inferEpisodeRangeFromTitle(displayTitle);
        const rawNum = (b.num !== undefined && b.num !== null && String(b.num).trim() !== '') ? Number(b.num) : NaN;
        const num = Number.isFinite(rawNum) && rawNum >= 0 ? rawNum : (inferred ? inferred.start : 1);
        const rawRS = (b.range_start !== undefined && b.range_start !== null && String(b.range_start).trim() !== '') ? Number(b.range_start) : NaN;
        const rawRE = (b.range_end !== undefined && b.range_end !== null && String(b.range_end).trim() !== '') ? Number(b.range_end) : NaN;
        const hasExplicitRange = Number.isFinite(rawRS) && Number.isFinite(rawRE) && rawRE > rawRS;
        const rangeStart = hasExplicitRange ? rawRS : (inferred && (!Number.isFinite(rawRS) || rawRS === rawRE) ? inferred.start : (Number.isFinite(rawRS) ? rawRS : num));
        const rangeEnd = hasExplicitRange ? rawRE : (inferred && (!Number.isFinite(rawRE) || rawRS === rawRE) ? inferred.end : rangeStart);
        if (rangeStart > rangeEnd) {
          return sendJson(req, res, 400, { error: 'شماره قسمت شروع نمی‌تواند بزرگ‌تر از پایان باشد.' });
        }
        const id = b.id ? cleanId(b.id, 'ep') : `${seriesId}-ch-${String(num).replace('.', '_')}-${crypto.randomBytes(2).toString('hex')}`;
        const overlap = await checkEpisodeOverlap(seriesId, rangeStart, rangeEnd, b.id ? id : '');
        if (overlap) {
          return sendJson(req, res, 409, { error: `این قسمت یا بازه با «${overlap.display_title || overlap.title}» هم‌پوشانی دارد و قبلاً ثبت شده است.` });
        }
        const entryType = b.entry_type === 'range' || rangeEnd > rangeStart ? 'range' : 'single';
        const spanCount = rangeEnd >= rangeStart ? (Math.floor(rangeEnd) - Math.floor(rangeStart) + 1) : 1;
        const explicitCC = Number(b.chapter_count);
        const hasManualCC = Number.isFinite(explicitCC) && explicitCC > 0 && Math.floor(explicitCC) !== 1 && Math.floor(explicitCC) !== spanCount;
        const chapterCount = (Number.isFinite(explicitCC) && explicitCC > 1) ? Math.floor(explicitCC) : spanCount;
        const isFreeNovel = Boolean(b.isFreeNovel);
        const pages = isFreeNovel ? [] : (Array.isArray(b.pages) ? b.pages.map(x => cleanStr(x, 2000)).filter(Boolean) : []);
        const nowIso = new Date().toISOString();
        const publishedAt = cleanStr(b.publishedAt || nowIso, 40);
        const earlyAccessUntil = b.earlyAccess ? new Date(Date.now() + 4 * 3600 * 1000).toISOString() : cleanStr(b.earlyAccessUntil || '', 40);
        const epDoc = {
          id,
          seriesId,
          num,
          display_title: displayTitle,
          entry_type: entryType,
          range_start: rangeStart,
          range_end: rangeEnd,
          chapter_count: chapterCount,
          chapter_count_explicit: hasManualCC,
          title: displayTitle,
          date: cleanStr(b.date || 'امروز', 40),
          publishedAt,
          earlyAccessUntil,
          likes: Number(b.likes) || 0,
          botDownloadUrl: cleanStr(b.botDownloadUrl, 500),
          isFreeNovel,
          approvalStatus: 'approved',
          pagesCount: pages.length,
          content: isFreeNovel ? cleanStr(b.content, 400000) : '',
          updatedAt: nowIso,
        };
        await fsSetDoc('episodes', id, epDoc);
        if (!isFreeNovel) {
          await fsSetDoc('episodePages', id, { episodeId: id, seriesId, pages, updatedAt: nowIso });
        }
        await fsUpdateFields('series', seriesId, { updatedAt: nowIso, publishedAt }).catch(() => {});
        invalidateCatalogCache();
        if (b.sendNotification) {
          const sDoc = await fsGetDoc('series', seriesId).catch(() => null);
          const sTitle = (sDoc && sDoc.data && sDoc.data.titleFa) || seriesId;
          const notifEpTitle = formatServerEpisodeTitle({ num, display_title: displayTitle, title: displayTitle, entry_type: entryType });
          await createNotificationDoc({
            title: `${notifEpTitle} منتشر شد — ${sTitle}`,
            message: `${notifEpTitle} از اثر «${sTitle}» در دسترس قرار گرفت.`,
            seriesId,
            seriesTitle: sTitle,
            episodeNum: num,
            type: 'chapter',
            targetType: 'all',
          });
        }
        return sendJson(req, res, 200, { ok: true, episode: epDoc });
      }

      if (req.method === 'POST' && pathname === '/api/admin/vip') {
        const b = await readJsonBody(req);
        const telegramId = cleanId(b.telegramId, 'vip');
        const doc = {
          id: telegramId,
          telegramId,
          username: cleanStr(b.username, 64).replace(/^@/, ''),
          expiresAt: cleanStr(b.expiresAt || new Date(Date.now() + 30 * 86400000).toISOString(), 40),
          note: cleanStr(b.note, 200),
          active: b.active !== false,
          updatedAt: new Date().toISOString(),
        };
        await fsSetDoc('vipUsers', telegramId, doc);
        invalidateVipCache();
        return sendJson(req, res, 200, { ok: true, vipUser: doc });
      }

      const delVipMatch = pathname.match(/^\/api\/admin\/vip\/([^/]+)$/);
      if (req.method === 'DELETE' && delVipMatch) {
        const id = cleanId(decodeURIComponent(delVipMatch[1]), 'vip');
        await fsDeleteDoc('vipUsers', id);
        invalidateVipCache();
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'POST' && pathname === '/api/admin/channel-admins') {
        const b = await readJsonBody(req);
        const id = cleanId(b.telegramId || b.userId, 'u');
        if (!id || !/^\d+$/.test(id)) {
          return sendJson(req, res, 400, { error: 'آیدی عددی تلگرام معتبر وارد کنید.' });
        }
        const validTypes = ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول'];
        const allowedTypes = Array.isArray(b.allowedTypes)
          ? b.allowedTypes.filter(t => validTypes.includes(t))
          : validTypes;
        if (!allowedTypes.length) {
          return sendJson(req, res, 400, { error: 'حداقل یک نوع اثر (مانهوا، مانها، مانگا یا وب‌ناول) را انتخاب کنید.' });
        }
        const nowIso = new Date().toISOString();
        const existing = await fsGetDoc('userProfiles', id);
        const prev = (existing && existing.data) || {};
        const channelProfile = {
          channelName: cleanStr(b.channelName || prev.channelProfile?.channelName || prev.firstName || `کانال ${id}`, 100),
          channelHandle: cleanStr(b.channelHandle || prev.channelProfile?.channelHandle || prev.username || '', 80).replace(/^@/, ''),
          bio: cleanStr(b.bio ?? prev.channelProfile?.bio ?? '', 300),
        };
        if (existing) {
          await fsUpdateFields('userProfiles', id, {
            role: id === OWNER_TELEGRAM_ID ? 'owner' : 'channel_admin',
            allowedTypes,
            channelProfile,
            updatedAt: nowIso,
          });
        } else {
          await fsSetDoc('userProfiles', id, {
            telegramId: id,
            firstName: channelProfile.channelName,
            username: channelProfile.channelHandle,
            role: 'channel_admin',
            allowedTypes,
            channelProfile,
            bookmarks: {},
            readChapters: {},
            history: [],
            userReactions: {},
            userRatings: {},
            likedComments: {},
            likedChapters: {},
            totalDonationToman: 0,
            banned: false,
            banReason: '',
            joinedAt: nowIso,
            lastSeenAt: nowIso,
            updatedAt: nowIso,
            ownerId: id,
          });
        }
        await createNotificationDoc({
          title: 'تنظیم دسترسی ادمین کانال',
          message: `دسترسی ادمین کانال برای شما با مجوز بارگذاری: ${allowedTypes.join('، ')} ثبت شد.`,
          type: 'channel_admin_access',
          targetType: 'user',
          targetUserId: id,
        }).catch(() => {});
        return sendJson(req, res, 200, { ok: true, telegramId: id, role: 'channel_admin', allowedTypes, channelProfile });
      }

      const roleLevelMatch = pathname.match(/^\/api\/admin\/members\/([^/]+)\/role-level$/);
      if (req.method === 'POST' && roleLevelMatch) {
        const id = cleanId(decodeURIComponent(roleLevelMatch[1]), 'u');
        const b = await readJsonBody(req);
        if (id === OWNER_TELEGRAM_ID && b.role && b.role !== 'owner') {
          return sendJson(req, res, 400, { error: 'نقش مالک کل قابل تغییر نیست.' });
        }
        const nowIso = new Date().toISOString();
        let existing = await fsGetDoc('userProfiles', id);
        if (!existing) {
          await fsSetDoc('userProfiles', id, {
            telegramId: id,
            firstName: cleanStr(b.firstName || `کاربر ${id}`, 80),
            username: cleanStr(b.username || '', 64).replace(/^@/, '').toLowerCase(),
            role: 'user',
            allowedTypes: ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول'],
            bookmarks: {},
            readChapters: {},
            history: [],
            userReactions: {},
            userRatings: {},
            likedComments: {},
            likedChapters: {},
            totalDonationToman: 0,
            banned: false,
            banReason: '',
            joinedAt: nowIso,
            lastSeenAt: nowIso,
            updatedAt: nowIso,
            ownerId: id,
          });
          existing = await fsGetDoc('userProfiles', id);
        }
        const prevData = (existing && existing.data) || {};
        const patch = { updatedAt: nowIso };
        const validTypes = ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول'];
        if (Array.isArray(b.allowedTypes)) {
          const filtered = b.allowedTypes.filter(t => validTypes.includes(t));
          if (filtered.length) patch.allowedTypes = filtered;
        }
        if (['user', 'vip', 'channel_admin'].includes(b.role) && id !== OWNER_TELEGRAM_ID) {
          patch.role = b.role;
          if (b.role === 'vip') {
            await fsSetDoc('vipUsers', id, {
              id,
              telegramId: id,
              username: prevData.username || cleanStr(b.username, 64),
              expiresAt: new Date(Date.now() + 30 * 86400000).toISOString(),
              note: 'ارتقا از بخش اعضای ربات',
              active: true,
              updatedAt: nowIso,
            });
            invalidateVipCache();
          } else if (b.role === 'user') {
            await fsDeleteDoc('vipUsers', id).catch(() => {});
            invalidateVipCache();
          } else if (b.role === 'channel_admin') {
            patch.channelProfile = {
              channelName: cleanStr(b.channelName || prevData.channelProfile?.channelName || prevData.firstName || 'کانال همکار قهریار', 100),
              channelHandle: cleanStr(b.channelHandle || prevData.channelProfile?.channelHandle || prevData.username || '', 80).replace(/^@/, ''),
              bio: cleanStr(b.bio || prevData.channelProfile?.bio || '', 300),
            };
          }
          await fsUpdateFields('userProfiles', id, patch);
        } else if (patch.allowedTypes) {
          await fsUpdateFields('userProfiles', id, patch);
        }
        const deltaLevel = Number(b.deltaLevel || 0);
        let newLevelInfo = calcLevelInfo(prevData.totalDonationToman);
        if (Number.isFinite(deltaLevel) && deltaLevel > 0) {
          const bonusToman = Math.min(20, Math.floor(deltaLevel)) * 1000000;
          const donId = 'D-' + Date.now().toString(36).toUpperCase() + '-LVL';
          await fsSetDoc('donations', donId, {
            id: donId,
            userId: id,
            userName: prevData.firstName || `کاربر ${id}`,
            amountToman: bonusToman,
            amountLabel: `${bonusToman.toLocaleString('en-US')} تومان`,
            note: `افزایش مستقیم سطح کاربر (+${Math.floor(deltaLevel)}) توسط مدیریت`,
            status: 'تایید شده',
            adminReply: 'سطح کاربری شما توسط مدیریت ارتقا یافت.',
            repliedAt: nowIso,
            date: 'امروز',
            ownerId: id,
            createdAt: nowIso,
          });
          const total = await recalculateUserDonations(id);
          newLevelInfo = calcLevelInfo(total);
        }
        return sendJson(req, res, 200, { ok: true, role: patch.role || prevData.role || 'user', ...newLevelInfo });
      }

      const banMemberMatch = pathname.match(/^\/api\/admin\/members\/([^/]+)\/ban$/);
      if (req.method === 'POST' && banMemberMatch) {
        const id = cleanId(decodeURIComponent(banMemberMatch[1]), 'u');
        if (id === OWNER_TELEGRAM_ID) {
          return sendJson(req, res, 400, { error: 'امکان مسدود کردن مالک کل وجود ندارد.' });
        }
        const body = await readJsonBody(req);
        const banned = Boolean(body.banned);
        const reason = cleanStr(body.reason || (banned ? 'تخطی از قوانین ربات و مینی‌اپ' : ''), 300);
        const existing = await fsGetDoc('userProfiles', id);
        const nowIso = new Date().toISOString();
        if (existing) {
          await fsUpdateFields('userProfiles', id, { banned, banReason: banned ? reason : '', updatedAt: nowIso });
        } else {
          await fsSetDoc('userProfiles', id, {
            telegramId: id,
            firstName: 'کاربر',
            username: '',
            role: 'user',
            bookmarks: {},
            readChapters: {},
            history: [],
            userReactions: {},
            userRatings: {},
            likedComments: {},
            likedChapters: {},
            totalDonationToman: 0,
            banned,
            banReason: banned ? reason : '',
            joinedAt: nowIso,
            lastSeenAt: nowIso,
            updatedAt: nowIso,
            ownerId: id,
          });
        }
        return sendJson(req, res, 200, { ok: true, banned });
      }

      const patchTicketMatch = pathname.match(/^\/api\/admin\/tickets\/([^/]+)$/);
      if (req.method === 'PATCH' && patchTicketMatch) {
        const id = cleanId(decodeURIComponent(patchTicketMatch[1]), 'T');
        const body = await readJsonBody(req);
        const existing = await fsGetDoc('tickets', id);
        const patch = {};
        if (body.status !== undefined) patch.status = cleanStr(body.status, 40) || 'پاسخ داده شده';
        if (body.adminReply !== undefined) {
          patch.adminReply = cleanStr(body.adminReply, 2000);
          patch.repliedAt = new Date().toISOString();
        }
        await fsUpdateFields('tickets', id, patch);
        if (existing && existing.data && existing.data.userId && body.adminReply) {
          await createNotificationDoc({
            title: `پاسخ به تیکت: ${existing.data.title || id}`,
            message: patch.adminReply,
            type: 'ticket_reply',
            targetType: 'user',
            targetUserId: String(existing.data.userId),
          }).catch(() => {});
        }
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'POST' && pathname === '/api/admin/donations') {
        const b = await readJsonBody(req);
        const userId = cleanId(b.telegramId, 'u');
        const amountToman = Math.max(0, Math.floor(Number(b.amountToman) || 0));
        if (!userId || amountToman <= 0) {
          return sendJson(req, res, 400, { error: 'آیدی عددی و مبلغ معتبر به تومان الزامی است.' });
        }
        const prof = await fsGetDoc('userProfiles', userId);
        const id = 'D-' + Date.now().toString(36).toUpperCase();
        const doc = {
          id,
          userId,
          userName: cleanStr(b.userName || (prof && prof.data.firstName) || `کاربر ${userId}`, 64),
          amountToman,
          amountLabel: `${amountToman.toLocaleString('en-US')} تومان`,
          note: cleanStr(b.note || 'ثبت توسط مدیریت', 400),
          status: 'تایید شده',
          adminReply: cleanStr(b.adminReply || '', 1000),
          repliedAt: b.adminReply ? new Date().toISOString() : '',
          date: 'امروز',
          ownerId: userId,
          createdAt: new Date().toISOString(),
        };
        await fsSetDoc('donations', id, doc);
        const total = await recalculateUserDonations(userId);
        return sendJson(req, res, 200, { ok: true, donation: doc, ...calcLevelInfo(total) });
      }

      const donMatch = pathname.match(/^\/api\/admin\/donations\/([^/]+)$/);
      if (req.method === 'PATCH' && donMatch) {
        const id = cleanId(decodeURIComponent(donMatch[1]), 'D');
        const body = await readJsonBody(req);
        const existing = await fsGetDoc('donations', id);
        if (!existing) return sendJson(req, res, 404, { error: 'رکورد دونیت یافت نشد.' });
        const patch = {};
        if (body.status !== undefined) patch.status = cleanStr(body.status, 40);
        if (body.adminReply !== undefined) {
          patch.adminReply = cleanStr(body.adminReply, 2000);
          patch.repliedAt = new Date().toISOString();
        }
        if (body.amountToman !== undefined) {
          const amt = Math.max(0, Math.floor(Number(body.amountToman) || 0));
          patch.amountToman = amt;
          patch.amountLabel = `${amt.toLocaleString('en-US')} تومان`;
        }
        await fsUpdateFields('donations', id, patch);
        const total = await recalculateUserDonations(existing.data.userId);
        return sendJson(req, res, 200, { ok: true, donation: { id, ...existing.data, ...patch }, ...calcLevelInfo(total) });
      }

      if (req.method === 'DELETE' && donMatch) {
        const id = cleanId(decodeURIComponent(donMatch[1]), 'D');
        const existing = await fsGetDoc('donations', id);
        await fsDeleteDoc('donations', id);
        if (existing) await recalculateUserDonations(existing.data.userId);
        return sendJson(req, res, 200, { ok: true });
      }

      const collabPatchMatch = pathname.match(/^\/api\/admin\/collab-requests\/([^/]+)$/);
      if (req.method === 'PATCH' && collabPatchMatch) {
        const id = cleanId(decodeURIComponent(collabPatchMatch[1]), 'CR');
        const b = await readJsonBody(req);
        const existing = await fsGetDoc('collabRequests', id);
        if (!existing) return sendJson(req, res, 404, { error: 'درخواست همکاری یافت نشد.' });
        const approved = b.approved === true || b.status === 'تایید شده';
        const status = approved ? 'تایید شده' : 'رد شده';
        const adminReply = cleanStr(b.adminReply || (approved ? 'درخواست شما تایید شد و به عنوان ادمین کانال ارتقا یافتید.' : 'درخواست همکاری رد شد.'), 500);
        const nowIso = new Date().toISOString();
        await fsUpdateFields('collabRequests', id, { status, adminReply, reviewedAt: nowIso });
        const uid = String(existing.data.userId || '');
        if (uid && uid !== OWNER_TELEGRAM_ID) {
          const prof = await fsGetDoc('userProfiles', uid);
          const channelProfile = {
            channelName: cleanStr(existing.data.channelName || existing.data.userName || 'ناشر همکار', 100),
            channelHandle: cleanStr(existing.data.channelHandle || '', 80).replace(/^@/, ''),
            bio: cleanStr(existing.data.note || '', 300),
          };
          if (prof) {
            await fsUpdateFields('userProfiles', uid, {
              role: approved ? 'channel_admin' : (prof.data.role === 'channel_admin' ? 'user' : (prof.data.role || 'user')),
              channelProfile: approved ? channelProfile : (prof.data.channelProfile || null),
              updatedAt: nowIso,
            });
          } else if (approved) {
            await fsSetDoc('userProfiles', uid, {
              telegramId: uid,
              firstName: existing.data.userName || `ناشر ${uid}`,
              username: existing.data.username || '',
              role: 'channel_admin',
              channelProfile,
              bookmarks: {},
              readChapters: {},
              history: [],
              userReactions: {},
              userRatings: {},
              likedComments: {},
              likedChapters: {},
              totalDonationToman: 0,
              banned: false,
              banReason: '',
              joinedAt: nowIso,
              lastSeenAt: nowIso,
              updatedAt: nowIso,
              ownerId: uid,
            });
          }
        }
        return sendJson(req, res, 200, { ok: true, status });
      }

      if (req.method === 'POST' && pathname === '/api/admin/notifications') {
        const b = await readJsonBody(req);
        const title = cleanStr(b.title, 180);
        const message = cleanStr(b.message, 1200);
        if (!title) return sendJson(req, res, 400, { error: 'عنوان اعلان الزامی است.' });
        const targetType = ['all', 'user', 'channel', 'channel_admins', 'followers'].includes(b.targetType) ? b.targetType : 'all';
        const targetUserId = cleanStr(b.targetUserId || '', 64);
        const targetChannel = cleanStr(b.targetChannel || '', 80);
        if (targetType === 'user' && !targetUserId) {
          return sendJson(req, res, 400, { error: 'آیدی عددی کاربر هدف برای ارسال پی‌وی الزامی است.' });
        }
        const seriesId = b.seriesId ? cleanId(b.seriesId, 'work') : '';
        if (targetType === 'followers' && !seriesId) {
          return sendJson(req, res, 400, { error: 'برای ارسال به دنبال‌کنندگان، انتخاب اثر الزامی است.' });
        }
        const doc = await createNotificationDoc({
          title,
          message,
          seriesId,
          seriesTitle: cleanStr(b.seriesTitle || '', 160),
          episodeNum: Number(b.episodeNum) || 0,
          type: cleanStr(b.type || 'general', 40),
          targetType,
          targetUserId,
          targetChannel,
        });
        let telegramDelivery = null;
        if (b.sendTelegram) {
          const cfg = await getTelegramBotConfig();
          const seriesShortCode = seriesId ? ((await fsGetDoc('series', seriesId).catch(() => null))?.data?.short_code || seriesId) : '';
          if (!cfg.token) {
            telegramDelivery = { ok: false, error: 'توکن ربات تنظیم نشده است.' };
          } else if (targetType === 'user' || targetType === 'channel') {
            const chatId = targetType === 'user' ? targetUserId : (targetChannel || cfg.channelChatId);
            if (!chatId) {
              telegramDelivery = { ok: false, error: 'آیدی مقصد مشخص نیست.' };
            } else {
              telegramDelivery = await sendTelegramBotMessage({ chatId, title, message, seriesId, shortCode: seriesShortCode });
            }
          } else {
            const [subDocs, profDocs] = await Promise.all([
              fsListCollection('botSubscribers').catch(() => []),
              fsListCollection('userProfiles').catch(() => []),
            ]);
            let targets = [];
            if (targetType === 'followers') {
              const followerIds = new Set(
                profDocs
                  .filter(p => Array.isArray(p.data?.subscribedSeries) && p.data.subscribedSeries.includes(seriesId))
                  .map(p => String(p.data.telegramId || p.id))
              );
              const subSet = new Set(subDocs.filter(d => !d.data?.blocked).map(d => String(d.data.chatId || d.id)));
              targets = [...followerIds].filter(id => subSet.has(id) || true);
            } else if (targetType === 'channel_admins') {
              targets = profDocs
                .filter(p => p.data?.role === 'channel_admin' || String(p.id) === OWNER_TELEGRAM_ID)
                .map(p => String(p.data.telegramId || p.id));
            } else {
              targets = subDocs.filter(d => !d.data?.blocked).map(d => String(d.data.chatId || d.id));
            }
            targets = [...new Set(targets)].slice(0, 200);
            let sent = 0;
            let failed = 0;
            let blocked = 0;
            let lastErr = '';
            for (let i = 0; i < targets.length; i++) {
              const cid = targets[i];
              const r = await sendTelegramBotMessage({ chatId: cid, title, message, seriesId, shortCode: seriesShortCode });
              if (r.ok) sent++;
              else {
                failed++;
                lastErr = r.error || lastErr;
                if (Number(r.errorCode) === 403 || /blocked|deactivated|chat not found/i.test(String(r.error || ''))) {
                  blocked++;
                  await fsUpdateFields('botSubscribers', cid, { blocked: true }).catch(() => {});
                }
              }
              if (i < targets.length - 1) await new Promise(res => setTimeout(res, 38));
            }
            telegramDelivery = {
              ok: sent > 0 || targets.length === 0,
              total: targets.length,
              sent,
              failed,
              blocked,
              error: targets.length === 0 ? 'هنوز کاربری ربات را /start نکرده است.' : (sent === 0 ? lastErr : ''),
            };
          }
        }
        return sendJson(req, res, 200, { ok: true, notification: doc, telegramDelivery });
      }

      const delNotifMatch = pathname.match(/^\/api\/admin\/notifications\/([^/]+)$/);
      if (req.method === 'DELETE' && delNotifMatch) {
        const id = cleanId(decodeURIComponent(delNotifMatch[1]), 'N');
        await fsDeleteDoc('notifications', id);
        invalidateNotificationsCache();
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'DELETE' && pathname === '/api/admin/notifications') {
        const allN = await fsListCollection('notifications');
        await Promise.all(allN.map(n => fsDeleteDoc('notifications', n.id)));
        invalidateNotificationsCache();
        return sendJson(req, res, 200, { ok: true, deleted: allN.length });
      }

      if (req.method === 'POST' && pathname === '/api/admin/bot/test') {
        const cfg = await getTelegramBotConfig();
        if (!cfg.token) return sendJson(req, res, 400, { error: 'توکن ربات تنظیم نشده است.' });
        const result = await sendTelegramBotMessage({
          chatId: OWNER_TELEGRAM_ID,
          title: 'پیام تستی ربات قهریار',
          message: 'اتصال ربات تلگرام به سرور و پنل مدیریت با موفقیت برقرار است ✅',
        });
        return sendJson(req, res, result.ok ? 200 : 502, result);
      }

      if (req.method === 'POST' && pathname === '/api/admin/bot/check-channel') {
        const b = await readJsonBody(req);
        const rawTarget = cleanStr(b.channel || '', 120);
        if (!rawTarget) return sendJson(req, res, 400, { error: 'یوزرنیم یا آیدی کانال الزامی است.' });
        const cfg = await getTelegramBotConfig();
        if (!cfg.token) return sendJson(req, res, 400, { error: 'توکن ربات تنظیم نشده است.' });
        const chatTarget = rawTarget.startsWith('@') || /^-?\d+$/.test(rawTarget) ? rawTarget : `@${rawTarget}`;
        try {
          const chatRes = await fetchWithTimeout(`${TELEGRAM_API_ORIGIN}/bot${cfg.token}/getChat?chat_id=${encodeURIComponent(chatTarget)}`, {}, 20000);
          const chatData = await chatRes.json();
          if (!chatData.ok) return sendJson(req, res, 400, { error: chatData.description || 'کانال یافت نشد.' });
          const meRes = await fetchWithTimeout(`${TELEGRAM_API_ORIGIN}/bot${cfg.token}/getMe`, {}, 20000);
          const meData = await meRes.json();
          const botId = meData.ok && meData.result ? meData.result.id : null;
          let isAdmin = false;
          if (botId) {
            const memRes = await fetchWithTimeout(`${TELEGRAM_API_ORIGIN}/bot${cfg.token}/getChatMember?chat_id=${encodeURIComponent(chatData.result.id)}&user_id=${botId}`, {}, 20000);
            const memData = await memRes.json();
            isAdmin = memData.ok && memData.result && ['administrator', 'creator'].includes(memData.result.status);
          }
          const chDoc = {
            id: String(chatData.result.id),
            chatId: String(chatData.result.id),
            title: chatData.result.title || chatTarget,
            username: chatData.result.username || '',
            isAdmin,
            updatedAt: new Date().toISOString(),
          };
          if (isAdmin) await fsSetDoc('botChannels', chDoc.id, chDoc);
          const list = await fsListCollection('botChannels').catch(() => []);
          return sendJson(req, res, 200, { ok: true, channel: chDoc, channels: list.map(d => d.data) });
        } catch (err) {
          return sendJson(req, res, 502, { error: err.message || 'خطا در ارتباط با تلگرام' });
        }
      }

      if (req.method === 'POST' && pathname === '/api/admin/bot/sync-updates') {
        const cfg = await getTelegramBotConfig();
        if (!cfg.token) return sendJson(req, res, 400, { error: 'توکن ربات تنظیم نشده است.' });
        try {
          const updRes = await fetchWithTimeout(`${TELEGRAM_API_ORIGIN}/bot${cfg.token}/getUpdates?limit=100&allowed_updates=${encodeURIComponent(JSON.stringify(['message', 'my_chat_member']))}`, {}, 20000);
          const updData = await updRes.json();
          let imported = 0;
          if (updData.ok && Array.isArray(updData.result)) {
            for (const u of updData.result) {
              const r = await handleTelegramWebhookUpdate(u);
              if (r.handled) imported++;
            }
          }
          const [chDocs, subDocs] = await Promise.all([
            fsListCollection('botChannels').catch(() => []),
            fsListCollection('botSubscribers').catch(() => []),
          ]);
          return sendJson(req, res, 200, {
            ok: true,
            imported,
            webhookActive: !updData.ok && /webhook/i.test(String(updData.description || '')),
            note: updData.ok ? `${imported} رویداد جدید همگام‌سازی شد.` : (updData.description || ''),
            channels: chDocs.map(d => d.data),
            subscribersCount: subDocs.filter(d => !d.data?.blocked).length,
          });
        } catch (err) {
          return sendJson(req, res, 502, { error: err.message || 'خطا در همگام‌سازی تلگرام' });
        }
      }

      if (req.method === 'GET' && pathname === '/api/admin/bot/channels') {
        const list = await fsListCollection('botChannels');
        return sendJson(req, res, 200, { ok: true, channels: list.map(d => d.data) });
      }

      if (req.method === 'PUT' && pathname === '/api/admin/bot-config') {
        const b = await readJsonBody(req);
        const oldPriv = await fsGetDoc('privateConfig', 'telegram').catch(() => null);
        const prev = (oldPriv && oldPriv.data) || {};
        const nextToken = b.botToken && String(b.botToken).trim() ? cleanStr(b.botToken, 200) : (prev.botToken || '');
        const effectiveToken = nextToken || process.env.TELEGRAM_BOT_TOKEN || '';
        let botUsername = cleanStr(b.botUsername !== undefined ? b.botUsername : (prev.botUsername || ''), 64).replace(/^@/, '').trim();
        if (!botUsername && effectiveToken) {
          botUsername = await fetchTelegramBotUsername(effectiveToken);
        }
        const miniAppShortName = cleanStr(
          b.miniAppShortName !== undefined ? b.miniAppShortName : (prev.miniAppShortName || prev.short_name || ''),
          64
        ).replace(/^\/+|\/+$/g, '').trim();
        const miniAppUrl = cleanStr(
          b.miniAppUrl !== undefined ? b.miniAppUrl : (prev.miniAppUrl || 'https://imherooone-max.github.io/qahryar-miniapp/'),
          500
        );
        const channelChatId = cleanStr(b.channelChatId ?? prev.channelChatId ?? '', 80);
        const nowIso = new Date().toISOString();
        await fsSetDoc('privateConfig', 'telegram', {
          botToken: nextToken,
          botUsername,
          miniAppShortName,
          miniAppUrl,
          channelChatId,
          updatedAt: nowIso,
        });
        invalidateBotConfigCache();
        invalidateCatalogCache();
        let webhookStatus = null;
        const publicBase = process.env.PUBLIC_BASE_URL || (req.headers['x-forwarded-proto'] === 'https' && req.headers.host ? `https://${req.headers.host}` : '');
        if (effectiveToken && /^https:\/\//i.test(publicBase) && !publicBase.includes('127.0.0.1') && !publicBase.includes('localhost')) {
          try {
            const whUrl = `${publicBase.replace(/\/$/, '')}/api/telegram/webhook`;
            const whRes = await fetchWithTimeout(`${TELEGRAM_API_ORIGIN}/bot${effectiveToken}/setWebhook`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ url: whUrl, allowed_updates: ['message', 'my_chat_member', 'edited_message'] }),
            }, 20000);
            const whJson = await whRes.json().catch(() => ({}));
            webhookStatus = { ok: Boolean(whJson.ok), url: whUrl, description: whJson.description || '' };
          } catch (e) {
            webhookStatus = { ok: false, description: e.message };
          }
        }
        const chDocs = await fsListCollection('botChannels').catch(() => []);
        return sendJson(req, res, 200, {
          ok: true,
          webhookStatus,
          botChannels: chDocs.map(d => d.data),
          botConfigSummary: {
            hasBotToken: Boolean(effectiveToken),
            botUsername,
            miniAppShortName,
            miniAppUrl,
            channelChatId,
          },
        });
      }

      if (req.method === 'POST' && pathname === '/api/admin/channel-post') {
        const b = await readJsonBody(req);
        const seriesId = cleanId(b.seriesId, 'work');
        const sDoc = await fsGetDoc('series', seriesId);
        if (!sDoc) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
        const epDocs = await fsQueryEqual('episodes', 'seriesId', seriesId);
        const epMetas = epDocs.map(d => d.data).sort(compareEpisodesNumericDesc);
        const resPost = await sendTelegramChannelPost({
          seriesId,
          seriesData: sDoc.data,
          episodesCount: sumChapterCount(epMetas),
          latestEpisode: epMetas[0] || null,
          customNote: cleanStr(b.customNote || '', 600),
        });
        if (!resPost.ok) {
          return sendJson(req, res, 400, { error: resPost.error || 'ارسال پست به کانال ناموفق بود.' });
        }
        return sendJson(req, res, 200, resPost);
      }

      const delCommMatch = pathname.match(/^\/api\/admin\/comments\/([^/]+)$/);
      if (req.method === 'DELETE' && delCommMatch) {
        const id = cleanId(decodeURIComponent(delCommMatch[1]), 'c');
        await fsDeleteDoc('comments', id);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'PUT' && pathname === '/api/admin/hero-banners') {
        const b = await readJsonBody(req);
        const rawList = Array.isArray(b.heroBanners) ? b.heroBanners : [];
        const heroBanners = rawList.slice(0, 12).map((item, idx) => ({
          id: cleanId(item.id || `banner-${idx + 1}`, 'banner'),
          seriesId: item.seriesId ? cleanId(item.seriesId, 'work') : '',
          title: cleanStr(item.title, 160),
          subtitle: cleanStr(item.subtitle, 400),
          badgeText: cleanStr(item.badgeText, 80),
          buttonText: cleanStr(item.buttonText || 'مطالعه کنید', 60),
          titleFont: cleanStr(item.titleFont || 'Yekan Bakh', 60),
          titleWeight: cleanStr(item.titleWeight || '900', 10),
          buttonWeight: cleanStr(item.buttonWeight || '900', 10),
          imageUrl: cleanStr(item.imageUrl, 500000),
        })).filter(x => x.title || x.seriesId);
        const prevDoc = await fsGetDoc('appSettings', 'main', { fresh: true });
        const prev = (prevDoc && prevDoc.data) || {};
        const doc = { ...prev, heroBanners, updatedAt: new Date().toISOString() };
        await fsSetDoc('appSettings', 'main', doc);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true, heroBanners, settings: doc });
      }

      if (req.method === 'GET' && pathname === '/api/admin/gallery') {
        const items = await collectGalleryItems();
        return sendJson(req, res, 200, { ok: true, items });
      }

      if (req.method === 'POST' && pathname === '/api/admin/gallery') {
        const b = await readJsonBody(req, 12 * 1024 * 1024);
        const folderType = ['owner', 'admins', 'users'].includes(b.folderType) ? b.folderType : 'owner';
        const folderName = cleanStr(b.folderName || 'آپلود دستی', 180);
        const seriesTitle = cleanStr(b.seriesTitle || '', 160);
        const episodeNum = cleanStr(b.episodeNum || '', 24);
        const nowIso = new Date().toISOString();
        const inputFiles = Array.isArray(b.files) && b.files.length ? b.files : [b];
        const created = [];
        for (const f of inputFiles.slice(0, 30)) {
          const id = 'GAL-' + Date.now().toString(36).toUpperCase() + '-' + crypto.randomBytes(3).toString('hex');
          let fileUrl = cleanStr(f.url || '', 2000);
          let sizeBytes = Number(f.sizeBytes) || 0;
          const fileName = cleanStr(f.fileName || '', 160) || `${id}.jpg`;
          const mimeType = cleanStr(f.mimeType || 'image/jpeg', 80);
          if (f.dataUrl && String(f.dataUrl).startsWith('data:')) {
            if (!sizeBytes) sizeBytes = Math.round(String(f.dataUrl).length * 0.75);
            await fsSetDoc('pageAssets', id, {
              id,
              uploaderId: 'owner',
              dataUrl: cleanStr(f.dataUrl, 6 * 1024 * 1024),
              createdAt: nowIso,
            });
            fileUrl = `/api/page-asset/${id}`;
          }
          if (!fileUrl) continue;
          const item = {
            id,
            url: fileUrl,
            fileName,
            sizeBytes,
            mimeType,
            folderType,
            folderName: seriesTitle && episodeNum ? `${seriesTitle} / قسمت ${episodeNum}` : folderName,
            seriesTitle,
            episodeNum,
            uploaderId: 'owner',
            uploaderName: 'مالک کل',
            createdAt: nowIso,
          };
          await fsSetDoc('galleryFiles', id, item);
          created.push({ ...item, source: 'gallery' });
        }
        if (!created.length) return sendJson(req, res, 400, { error: 'لینک یا فایل معتبر الزامی است.' });
        return sendJson(req, res, 200, { ok: true, item: created[0], items: created });
      }

      if (req.method === 'POST' && pathname === '/api/admin/gallery/bulk-delete') {
        const b = await readJsonBody(req);
        const ids = Array.isArray(b.ids) ? b.ids.map(x => cleanId(x, 'gal')).filter(Boolean) : [];
        for (const gid of ids) {
          if (gid.startsWith('cover-')) {
            const sid = gid.replace(/^cover-/, '');
            await fsUpdateFields('series', sid, { customCover: '' }).catch(() => {});
            invalidateCatalogCache();
          } else {
            await Promise.all([
              fsDeleteDoc('galleryFiles', gid).catch(() => {}),
              fsDeleteDoc('pageAssets', gid).catch(() => {}),
            ]);
          }
        }
        return sendJson(req, res, 200, { ok: true, deleted: ids.length });
      }

      const galDeleteMatch = pathname.match(/^\/api\/admin\/gallery\/([^/]+)$/);
      if (req.method === 'DELETE' && galDeleteMatch) {
        const gid = cleanId(decodeURIComponent(galDeleteMatch[1]), 'gal');
        if (gid.startsWith('cover-')) {
          const sid = gid.replace(/^cover-/, '');
          await fsUpdateFields('series', sid, { customCover: '' }).catch(() => {});
          invalidateCatalogCache();
        } else {
          await Promise.all([
            fsDeleteDoc('galleryFiles', gid).catch(() => {}),
            fsDeleteDoc('pageAssets', gid).catch(() => {}),
          ]);
        }
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'PUT' && pathname === '/api/admin/settings') {
        const b = await readJsonBody(req);
        const prevDoc = await fsGetDoc('appSettings', 'main', { fresh: true });
        const prev = (prevDoc && prevDoc.data) || {};
        const doc = {
          ...prev,
          mainBotUrl: b.mainBotUrl !== undefined ? cleanStr(b.mainBotUrl, 500) : (prev.mainBotUrl || ''),
          uploadBotUrl: b.uploadBotUrl !== undefined ? cleanStr(b.uploadBotUrl, 500) : (prev.uploadBotUrl || ''),
          adminTelegramId: b.adminTelegramId !== undefined ? cleanStr(b.adminTelegramId, 64) : (prev.adminTelegramId || ''),
          channelUrl: b.channelUrl !== undefined ? cleanStr(b.channelUrl, 500) : (prev.channelUrl || ''),
          vipNotice: b.vipNotice !== undefined ? cleanStr(b.vipNotice, 1000) : (prev.vipNotice || ''),
          heroBanners: Array.isArray(b.heroBanners) ? b.heroBanners : (prev.heroBanners || []),
          quickGenres: Array.isArray(b.quickGenres) ? b.quickGenres : (prev.quickGenres || null),
          sectionTitleWeight: b.sectionTitleWeight !== undefined ? cleanStr(b.sectionTitleWeight, 10) : (prev.sectionTitleWeight || '950'),
          vipBanner: b.vipBanner && typeof b.vipBanner === 'object' ? b.vipBanner : (prev.vipBanner || null),
          homeButtons: b.homeButtons && typeof b.homeButtons === 'object' ? b.homeButtons : (prev.homeButtons || null),
          reactionsResetV2: true,
          viewsNormalizedV3: true,
          updatedAt: new Date().toISOString(),
        };
        await fsSetDoc('appSettings', 'main', doc);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true, settings: doc });
      }

      return sendJson(req, res, 404, { error: 'Not found' });
    }

    sendJson(req, res, 404, { error: 'Not found' });
  } catch (err) {
    console.error('HTTP handler error:', err);
    sendJson(req, res, err.status || 500, { error: err.message || 'خطای داخلی سرور' });
  }
}

const PORT = parseInt(process.env.PORT || '8080', 10);
const HOST = process.env.K_SERVICE ? '0.0.0.0' : '127.0.0.1';

const server = http.createServer(handleRequest);
server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;
server.requestTimeout = 60000;
server.listen(PORT, HOST, () => {
  console.log(`Qahryar server listening on http://${HOST}:${PORT}`);
});
