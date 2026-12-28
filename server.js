const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const firebaseConfig = JSON.parse(
  fs.readFileSync(path.join(__dirname, 'firebase-applet-config.json'), 'utf8')
);

const PROJECT_ID = firebaseConfig.projectId;
const DATABASE_ID = firebaseConfig.firestoreDatabaseId || '(default)';
const FS_DOC_BASE = `https://firestore.googleapis.com/v1/projects/${encodeURIComponent(PROJECT_ID)}/databases/${encodeURIComponent(DATABASE_ID)}/documents`;
const FS_DOC_NAME_PREFIX = `projects/${PROJECT_ID}/databases/${DATABASE_ID}/documents`;
const CERTS_URL = 'https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com';

const ADMIN_EMAIL = (process.env.ADMIN_EMAIL || 'im.heroo.one@gmail.com').toLowerCase();
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN || '';

// ---------- Memory fallback only when LOCAL_TEST_STORE=1 outside Cloud Run ----------
const USE_LOCAL_STORE = !process.env.K_SERVICE && process.env.LOCAL_TEST_STORE === '1';
const localStore = {
  appSettings: new Map(),
  series: new Map(),
  episodes: new Map(),
  episodePages: new Map(),
  vipUsers: new Map(),
  comments: new Map(),
  tickets: new Map(),
  donations: new Map(),
  userProfiles: new Map(),
};

// ---------- GCP Service Account Access Token (Cloud Run Metadata Server) ----------
let cachedSaToken = { token: '', expiresAt: 0 };

async function getGcpAccessToken() {
  if (process.env.FIRESTORE_ACCESS_TOKEN) return process.env.FIRESTORE_ACCESS_TOKEN;
  const now = Date.now();
  if (cachedSaToken.token && cachedSaToken.expiresAt - 60000 > now) {
    return cachedSaToken.token;
  }
  const res = await fetch(
    'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token',
    { headers: { 'Metadata-Flavor': 'Google' } }
  );
  if (!res.ok) {
    throw new Error(`Metadata token error HTTP ${res.status}`);
  }
  const data = await res.json();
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
  const token = await getGcpAccessToken();
  const res = await fetch(url, {
    ...options,
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      ...(options.headers || {}),
    },
  });
  return res;
}

async function fsGetDoc(col, docId) {
  if (USE_LOCAL_STORE) {
    const item = localStore[col]?.get(docId);
    return item ? { id: docId, data: structuredClone(item), updateTime: 'local' } : null;
  }
  const res = await fsRequest(`${FS_DOC_BASE}/${encodeURIComponent(col)}/${encodeURIComponent(docId)}`);
  if (res.status === 404) return null;
  if (!res.ok) throw new Error(`Firestore GET ${col}/${docId} failed (${res.status}): ${await res.text()}`);
  const doc = await res.json();
  return { id: extractDocId(doc.name), data: fromFsFields(doc.fields), updateTime: doc.updateTime };
}

async function fsListCollection(col) {
  if (USE_LOCAL_STORE) {
    return Array.from(localStore[col]?.entries() || []).map(([id, data]) => ({
      id,
      data: structuredClone(data),
    }));
  }
  const items = [];
  let pageToken = '';
  do {
    const url = `${FS_DOC_BASE}/${encodeURIComponent(col)}?pageSize=1000${pageToken ? `&pageToken=${encodeURIComponent(pageToken)}` : ''}`;
    const res = await fsRequest(url);
    if (!res.ok) throw new Error(`Firestore LIST ${col} failed (${res.status}): ${await res.text()}`);
    const body = await res.json();
    for (const doc of body.documents || []) {
      items.push({ id: extractDocId(doc.name), data: fromFsFields(doc.fields) });
    }
    pageToken = body.nextPageToken || '';
  } while (pageToken);
  return items;
}

async function fsQueryEqual(col, field, value) {
  if (USE_LOCAL_STORE) {
    return Array.from(localStore[col]?.entries() || [])
      .filter(([, d]) => d && d[field] === value)
      .map(([id, data]) => ({ id, data: structuredClone(data) }));
  }
  const res = await fsRequest(`${FS_DOC_BASE}:runQuery`, {
    method: 'POST',
    body: JSON.stringify({
      structuredQuery: {
        from: [{ collectionId: col }],
        where: {
          fieldFilter: {
            field: { fieldPath: field },
            op: 'EQUAL',
            value: toFsValue(value),
          },
        },
      },
    }),
  });
  if (!res.ok) throw new Error(`Firestore QUERY ${col} failed (${res.status}): ${await res.text()}`);
  const rows = await res.json();
  const out = [];
  for (const r of rows) {
    if (r.document) {
      out.push({ id: extractDocId(r.document.name), data: fromFsFields(r.document.fields) });
    }
  }
  return out;
}

async function fsSetDoc(col, docId, data, updateTimePrecondition = null) {
  if (USE_LOCAL_STORE) {
    localStore[col].set(docId, structuredClone(data));
    return;
  }
  const qs = updateTimePrecondition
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
    err.status = res.status;
    throw err;
  }
}

async function fsUpdateFields(col, docId, partialData) {
  if (USE_LOCAL_STORE) {
    const old = localStore[col].get(docId) || {};
    localStore[col].set(docId, { ...old, ...structuredClone(partialData) });
    return;
  }
  const mask = Object.keys(partialData)
    .filter(k => partialData[k] !== undefined)
    .map(k => `updateMask.fieldPaths=${encodeURIComponent(k)}`)
    .join('&');
  const res = await fsRequest(
    `${FS_DOC_BASE}/${encodeURIComponent(col)}/${encodeURIComponent(docId)}?${mask}`,
    {
      method: 'PATCH',
      body: JSON.stringify({ fields: toFsFields(partialData) }),
    }
  );
  if (!res.ok) throw new Error(`Firestore UPDATE ${col}/${docId} failed (${res.status}): ${await res.text()}`);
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
    throw new Error(`Firestore DELETE ${col}/${docId} failed (${res.status}): ${await res.text()}`);
  }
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
    if (!res.ok) throw new Error(`Firestore COMMIT failed (${res.status}): ${await res.text()}`);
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
  if (!header.startsWith('Bearer ')) {
    const err = new Error('توکن احراز هویت ارسال نشده است.');
    err.status = 401;
    throw err;
  }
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

// ---------- Sanitizers & Telegram Identity ----------
function cleanId(raw, fallbackPrefix = 'id') {
  const s = String(raw || '').trim().replace(/[^a-zA-Z0-9_-]/g, '-').slice(0, 80);
  return s || `${fallbackPrefix}-${Date.now().toString(36)}-${crypto.randomBytes(3).toString('hex')}`;
}

function cleanStr(val, maxLen = 4000) {
  return String(val ?? '').trim().slice(0, maxLen);
}

function verifyTelegramInitData(initData) {
  if (!TELEGRAM_BOT_TOKEN || !initData) return null;
  try {
    const params = new URLSearchParams(initData);
    const hash = params.get('hash');
    if (!hash || !/^[0-9a-f]{64}$/i.test(hash)) return null;
    const authDate = Number(params.get('auth_date') || 0);
    if (!Number.isFinite(authDate) || Math.abs(Date.now() / 1000 - authDate) > 86400) {
      return null;
    }
    params.delete('hash');
    const pairs = [];
    for (const [k, v] of params.entries()) {
      pairs.push(`${k}=${v}`);
    }
    pairs.sort();
    const dataCheckString = pairs.join('\n');
    const secretKey = crypto.createHmac('sha256', 'WebAppData').update(TELEGRAM_BOT_TOKEN).digest();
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

function resolveTelegramIdentity(query, body, headers) {
  const initData = (headers && headers['x-telegram-init-data']) || (body && body.initData) || (query && query.initData) || '';
  if (TELEGRAM_BOT_TOKEN) {
    const verified = verifyTelegramInitData(initData);
    if (verified && verified.id) {
      return {
        tgId: cleanId(String(verified.id), 'tg'),
        username: cleanStr(verified.username || '', 64).replace(/^@/, '').toLowerCase(),
        firstName: cleanStr(verified.first_name || 'کاربر قهریار', 80),
        verified: true,
      };
    }
    return { tgId: '', username: '', firstName: '', verified: false };
  }
  if (initData) {
    try {
      const userJson = new URLSearchParams(initData).get('user');
      if (userJson) {
        const u = JSON.parse(userJson);
        if (u && u.id) {
          return {
            tgId: cleanId(String(u.id), 'tg'),
            username: cleanStr(u.username || '', 64).replace(/^@/, '').toLowerCase(),
            firstName: cleanStr(u.first_name || 'کاربر قهریار', 80),
            verified: false,
          };
        }
      }
    } catch {}
  }
  const rawId = (query && query.tgId) || (body && body.tgId) || '';
  const rawUname = (query && query.tgUsername) || (body && body.tgUsername) || '';
  const rawName = (body && body.firstName) || '';
  return {
    tgId: rawId ? cleanId(String(rawId), 'u') : '',
    username: cleanStr(rawUname, 64).replace(/^@/, '').toLowerCase(),
    firstName: cleanStr(rawName, 80),
    verified: false,
  };
}

let seedPromise = null;
async function ensureSeeded() {
  if (seedPromise) return seedPromise;
  seedPromise = (async () => {
    try {
      const existingSeries = await fsListCollection('series');
      const stSnap = await fsGetDoc('appSettings', 'main');
      if (existingSeries.length > 0 && stSnap) return;

      const seedPath = path.join(__dirname, 'seed-data.json');
      if (!fs.existsSync(seedPath)) return;
      const seed = JSON.parse(fs.readFileSync(seedPath, 'utf8'));
      const writes = [];
      if (!stSnap && seed.settings) {
        writes.push({ type: 'set', col: 'appSettings', id: 'main', data: seed.settings });
      }
      if (existingSeries.length === 0) {
        for (const s of seed.series || []) writes.push({ type: 'set', col: 'series', id: s.id, data: s });
        for (const ep of seed.episodes || []) writes.push({ type: 'set', col: 'episodes', id: ep.id, data: ep });
        for (const pg of seed.episodePages || []) writes.push({ type: 'set', col: 'episodePages', id: pg.episodeId, data: pg });
        for (const v of seed.vipUsers || []) writes.push({ type: 'set', col: 'vipUsers', id: v.id, data: v });
        for (const c of seed.comments || []) writes.push({ type: 'set', col: 'comments', id: c.id, data: c });
        for (const t of seed.tickets || []) writes.push({ type: 'set', col: 'tickets', id: t.id, data: t });
      }
      await fsBatchWrite(writes);
    } catch (err) {
      seedPromise = null;
      throw err;
    }
  })();
  return seedPromise;
}

async function resolveCallerVip(tgId, username) {
  if (!tgId && !username) return { isVip: false, vipRecord: null };
  const activeDocs = await fsQueryEqual('vipUsers', 'active', true);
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

// ---------- HTTP Helpers ----------
function sendJson(res, status, data) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, PUT, PATCH, DELETE, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-Telegram-Init-Data',
  });
  res.end(JSON.stringify(data));
}

function sendFile(res, filePath, contentType) {
  fs.readFile(filePath, (err, buf) => {
    if (err) {
      sendJson(res, 404, { error: 'Not found' });
      return;
    }
    res.writeHead(200, {
      'Content-Type': contentType,
      'Access-Control-Allow-Origin': '*',
      'Cache-Control': 'no-cache',
    });
    res.end(buf);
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
  const entries = Object.entries(obj).slice(0, maxKeys);
  return Object.fromEntries(entries);
}

// ---------- Request Router ----------
async function handleRequest(req, res) {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, PUT, PATCH, DELETE, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-Telegram-Init-Data',
    });
    res.end();
    return;
  }

  const parsedUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const pathname = parsedUrl.pathname;
  const query = Object.fromEntries(parsedUrl.searchParams.entries());

  try {
    // Static routes (strict allow-list)
    if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
      return sendFile(res, path.join(__dirname, 'index.html'), 'text/html; charset=utf-8');
    }
    if (req.method === 'GET' && (pathname === '/admin' || pathname === '/admin.html')) {
      return sendFile(res, path.join(__dirname, 'admin.html'), 'text/html; charset=utf-8');
    }
    if (req.method === 'GET' && pathname === '/firebase-applet-config.json') {
      return sendFile(res, path.join(__dirname, 'firebase-applet-config.json'), 'application/json; charset=utf-8');
    }
    if (req.method === 'GET' && pathname === '/health') {
      return sendJson(res, 200, { ok: true, database: DATABASE_ID });
    }

    // ---------- Public Mini App API ----------
    if (req.method === 'GET' && pathname === '/api/bootstrap') {
      await ensureSeeded();
      const caller = resolveTelegramIdentity(query, null, req.headers);
      const vipStatus = await resolveCallerVip(caller.tgId, caller.username);

      const [settingsDoc, seriesDocs, episodeDocs, commentDocs] = await Promise.all([
        fsGetDoc('appSettings', 'main'),
        fsListCollection('series'),
        fsListCollection('episodes'),
        fsListCollection('comments'),
      ]);

      const settings = settingsDoc ? settingsDoc.data : {};
      const visibleSeries = [];
      const visibleIds = new Set();

      for (const doc of seriesDocs) {
        const s = { id: doc.id, ...doc.data };
        const vis = s.visibility || 'all';
        if (vis === 'admin') continue;
        if (vis === 'vip' && !vipStatus.isVip) continue;
        visibleIds.add(s.id);
        visibleSeries.push(s);
      }

      let pagesMap = {};
      if (vipStatus.isVip) {
        const pageDocs = await fsListCollection('episodePages');
        for (const doc of pageDocs) {
          if (visibleIds.has(doc.data.seriesId)) {
            pagesMap[doc.id] = Array.isArray(doc.data.pages) ? doc.data.pages : [];
          }
        }
      }

      const epsBySeries = {};
      for (const doc of episodeDocs) {
        const ep = { id: doc.id, ...doc.data };
        if (!visibleIds.has(ep.seriesId)) continue;
        if (!epsBySeries[ep.seriesId]) epsBySeries[ep.seriesId] = [];
        const isNovel = Boolean(ep.isFreeNovel);
        epsBySeries[ep.seriesId].push({
          id: ep.id,
          num: Number(ep.num) || 1,
          title: ep.title || '',
          date: ep.date || '',
          likes: Number(ep.likes) || 0,
          botDownloadUrl: ep.botDownloadUrl || '',
          pagesCount: Number(ep.pagesCount) || 0,
          pages: isNovel ? [] : (vipStatus.isVip ? (pagesMap[ep.id] || ['svg:1', 'svg:2', 'svg:3', 'svg:4']) : []),
          content: isNovel ? (ep.content || '') : '',
        });
      }

      const commentsBySeries = {};
      for (const doc of commentDocs) {
        const c = { id: doc.id, ...doc.data };
        if (!visibleIds.has(c.seriesId)) continue;
        if (!commentsBySeries[c.seriesId]) commentsBySeries[c.seriesId] = [];
        commentsBySeries[c.seriesId].push({
          id: c.id,
          user: c.userName || 'کاربر قهریار',
          date: c.date || 'امروز',
          text: c.text || '',
          spoiler: Boolean(c.spoiler),
          likes: Number(c.likes) || 0,
        });
      }

      for (const s of visibleSeries) {
        s.chapters = (epsBySeries[s.id] || []).sort((a, b) => a.num - b.num);
        s.comments = (commentsBySeries[s.id] || []).sort((a, b) => String(b.id).localeCompare(String(a.id)));
      }
      visibleSeries.sort((a, b) => {
        const at = Date.parse(a.updatedAt || '') || 0;
        const bt = Date.parse(b.updatedAt || '') || 0;
        if (Math.abs(bt - at) > 60000) return bt - at;
        return (Number(b.views) || 0) - (Number(a.views) || 0);
      });

      let profile = null;
      let tickets = [];
      let donations = [];
      if (caller.tgId) {
        const [pDoc, tDocs, dDocs] = await Promise.all([
          fsGetDoc('userProfiles', caller.tgId),
          fsQueryEqual('tickets', 'userId', caller.tgId),
          fsQueryEqual('donations', 'userId', caller.tgId),
        ]);
        profile = pDoc ? pDoc.data : null;
        tickets = tDocs.map(d => ({ id: d.id, ...d.data }));
        donations = dDocs.map(d => ({ id: d.id, ...d.data }));
      }

      return sendJson(res, 200, { settings, vipStatus, series: visibleSeries, profile, tickets, donations });
    }

    const epPagesMatch = pathname.match(/^\/api\/episodes\/([^/]+)\/pages$/);
    if (req.method === 'GET' && epPagesMatch) {
      await ensureSeeded();
      const epId = cleanId(decodeURIComponent(epPagesMatch[1]), 'ep');
      const epDoc = await fsGetDoc('episodes', epId);
      if (!epDoc) return sendJson(res, 404, { error: 'قسمت یافت نشد.' });
      const sDoc = await fsGetDoc('series', epDoc.data.seriesId);
      if (!sDoc || sDoc.data.visibility === 'admin') return sendJson(res, 404, { error: 'اثر یافت نشد.' });
      if (sDoc.data.type === 'وب‌ناول') {
        return sendJson(res, 200, { pages: [], content: epDoc.data.content || '' });
      }
      const caller = resolveTelegramIdentity(query, null, req.headers);
      const vipStatus = await resolveCallerVip(caller.tgId, caller.username);
      if (!vipStatus.isVip) {
        return sendJson(res, 403, { error: 'دسترسی به ریدر آنلاین ویژه کاربران VIP است.' });
      }
      const pgDoc = await fsGetDoc('episodePages', epId);
      const pages = pgDoc && Array.isArray(pgDoc.data.pages) && pgDoc.data.pages.length
        ? pgDoc.data.pages
        : ['svg:1', 'svg:2', 'svg:3', 'svg:4'];
      return sendJson(res, 200, { pages, content: '' });
    }

    if (req.method === 'POST' && pathname === '/api/profile/sync') {
      const body = await readJsonBody(req);
      const caller = resolveTelegramIdentity(query, body, req.headers);
      if (!caller.tgId) return sendJson(res, 400, { error: 'شناسه کاربر نامعتبر است.' });
      const existing = await fsGetDoc('userProfiles', caller.tgId);
      const nowIso = new Date().toISOString();
      const payload = {
        telegramId: caller.tgId,
        firstName: caller.firstName || (existing ? existing.data.firstName : 'کاربر قهریار'),
        username: caller.username || (existing ? existing.data.username : ''),
        bookmarks: clampMap(body.bookmarks, 400),
        readChapters: clampMap(body.readChapters, 400),
        history: Array.isArray(body.history) ? body.history.slice(0, 60) : [],
        userReactions: clampMap(body.userReactions, 400),
        userRatings: clampMap(body.userRatings, 400),
        likedComments: clampMap(body.likedComments, 400),
        likedChapters: clampMap(body.likedChapters, 400),
        joinedAt: existing && existing.data.joinedAt ? existing.data.joinedAt : nowIso,
        updatedAt: nowIso,
        ownerId: caller.tgId,
      };
      await fsSetDoc('userProfiles', caller.tgId, payload);
      return sendJson(res, 200, { ok: true });
    }

    const reactMatch = pathname.match(/^\/api\/series\/([^/]+)\/react$/);
    if (req.method === 'POST' && reactMatch) {
      const seriesId = cleanId(decodeURIComponent(reactMatch[1]), 's');
      const body = await readJsonBody(req);
      const emoji = cleanStr(body.emoji, 12);
      const delta = body.action === 'remove' ? -1 : 1;
      if (!['❤️', '🔥', '🤩', '👍', '😂', '😭'].includes(emoji)) {
        return sendJson(res, 400, { error: 'واکنش نامعتبر است.' });
      }
      for (let attempt = 0; attempt < 3; attempt++) {
        const sDoc = await fsGetDoc('series', seriesId);
        if (!sDoc) return sendJson(res, 404, { error: 'اثر یافت نشد.' });
        const reactions = { ...(sDoc.data.reactions || {}) };
        reactions[emoji] = Math.max(0, (Number(reactions[emoji]) || 0) + delta);
        try {
          await fsSetDoc('series', seriesId, { ...sDoc.data, reactions }, sDoc.updateTime);
          return sendJson(res, 200, { ok: true, reactions });
        } catch (err) {
          if (err.status !== 409 && err.status !== 412) throw err;
        }
      }
      return sendJson(res, 409, { error: 'تداخل موقت، دوباره تلاش کنید.' });
    }

    if (req.method === 'POST' && pathname === '/api/comments') {
      const body = await readJsonBody(req);
      const caller = resolveTelegramIdentity(query, body, req.headers);
      const seriesId = cleanId(body.seriesId, 's');
      const text = cleanStr(body.text, 1000);
      if (!text) return sendJson(res, 400, { error: 'متن دیدگاه خالی است.' });
      const id = 'c-' + Date.now().toString(36) + '-' + crypto.randomBytes(2).toString('hex');
      const doc = {
        id,
        seriesId,
        userId: caller.tgId || 'guest',
        userName: cleanStr(body.userName || caller.firstName || 'کاربر قهریار', 64),
        text,
        spoiler: Boolean(body.spoiler),
        date: cleanStr(body.date || 'همین الان', 32),
        likes: 0,
        ownerId: caller.tgId || 'guest',
        createdAt: new Date().toISOString(),
      };
      await fsSetDoc('comments', id, doc);
      return sendJson(res, 200, { ok: true, comment: doc });
    }

    if (req.method === 'POST' && pathname === '/api/tickets') {
      const body = await readJsonBody(req);
      const caller = resolveTelegramIdentity(query, body, req.headers);
      const title = cleanStr(body.title, 200);
      if (!title) return sendJson(res, 400, { error: 'عنوان درخواست الزامی است.' });
      const id = 'T-' + Date.now().toString(36).toUpperCase();
      const doc = {
        id,
        userId: caller.tgId || 'guest',
        userName: cleanStr(body.userName || caller.firstName || 'کاربر قهریار', 64),
        type: cleanStr(body.type || 'درخواست اثر', 60),
        title,
        note: cleanStr(body.note, 1000),
        status: 'در حال بررسی',
        date: cleanStr(body.date || 'امروز', 32),
        ownerId: caller.tgId || 'guest',
        createdAt: new Date().toISOString(),
      };
      await fsSetDoc('tickets', id, doc);
      return sendJson(res, 200, { ok: true, ticket: doc });
    }

    if (req.method === 'POST' && pathname === '/api/donations') {
      const body = await readJsonBody(req);
      const caller = resolveTelegramIdentity(query, body, req.headers);
      const id = 'D-' + Date.now().toString(36).toUpperCase();
      const doc = {
        id,
        userId: caller.tgId || 'guest',
        userName: cleanStr(body.userName || caller.firstName || 'کاربر قهریار', 64),
        amountLabel: cleanStr(body.amountLabel || 'حمایت مالی', 120),
        note: cleanStr(body.note, 400),
        date: cleanStr(body.date || 'امروز', 32),
        ownerId: caller.tgId || 'guest',
        createdAt: new Date().toISOString(),
      };
      await fsSetDoc('donations', id, doc);
      return sendJson(res, 200, { ok: true, donation: doc });
    }

    // ---------- Admin API (Firebase Auth ID Token Required) ----------
    if (pathname.startsWith('/api/admin/')) {
      await verifyAdminAuth(req);
      await ensureSeeded();

      if (req.method === 'GET' && pathname === '/api/admin/overview') {
        const [seriesDocs, epDocs, vipDocs, ticketDocs, donDocs, commDocs, setDoc] = await Promise.all([
          fsListCollection('series'),
          fsListCollection('episodes'),
          fsListCollection('vipUsers'),
          fsListCollection('tickets'),
          fsListCollection('donations'),
          fsListCollection('comments'),
          fsGetDoc('appSettings', 'main'),
        ]);
        const episodesBySeries = {};
        for (const doc of epDocs) {
          const ep = { id: doc.id, ...doc.data };
          if (!episodesBySeries[ep.seriesId]) episodesBySeries[ep.seriesId] = [];
          episodesBySeries[ep.seriesId].push(ep);
        }
        return sendJson(res, 200, {
          series: seriesDocs.map(d => ({ id: d.id, ...d.data })),
          episodesBySeries,
          vipUsers: vipDocs.map(d => ({ id: d.id, ...d.data })),
          tickets: ticketDocs.map(d => ({ id: d.id, ...d.data })),
          donations: donDocs.map(d => ({ id: d.id, ...d.data })),
          comments: commDocs.map(d => ({ id: d.id, ...d.data })),
          settings: setDoc ? setDoc.data : {},
        });
      }

      if (req.method === 'POST' && pathname === '/api/admin/series') {
        const b = await readJsonBody(req);
        const titleFa = cleanStr(b.titleFa, 160);
        if (!titleFa) return sendJson(res, 400, { error: 'عنوان فارسی الزامی است.' });
        const id = b.id ? cleanId(b.id, 'work') : cleanId((b.titleEn || titleFa).toLowerCase(), 'work');
        const oldDoc = await fsGetDoc('series', id);
        const oldData = oldDoc ? oldDoc.data : {};
        const data = {
          id,
          titleFa,
          titleEn: cleanStr(b.titleEn, 160),
          type: ['مانهوا', 'مانها', 'مانگا', 'وب‌ناول'].includes(b.type) ? b.type : 'مانهوا',
          status: cleanStr(b.status || 'در حال انتشار', 40),
          visibility: ['all', 'vip', 'admin'].includes(b.visibility) ? b.visibility : 'all',
          onlineReaderEnabled: b.onlineReaderEnabled !== false,
          uploadBotUrl: cleanStr(b.uploadBotUrl, 500),
          year: Number(b.year) || 2025,
          author: cleanStr(b.author, 100),
          artist: cleanStr(b.artist, 100),
          rating: Number(oldData.rating) || 4.8,
          ratingCount: Number(oldData.ratingCount) || 1,
          views: Number(oldData.views) || 100,
          paletteIndex: Number.isFinite(Number(oldData.paletteIndex)) ? Number(oldData.paletteIndex) : Math.floor(Math.random() * 5),
          customCover: cleanStr(b.customCover, 500000),
          genres: Array.isArray(b.genres) ? b.genres.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          hashtags: Array.isArray(b.hashtags) ? b.hashtags.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          reactions: oldData.reactions || { '❤️': 0, '🔥': 0, '🤩': 0, '👍': 0 },
          synopsis: cleanStr(b.synopsis, 3000),
          updatedAt: new Date().toISOString(),
        };
        await fsSetDoc('series', id, data);
        return sendJson(res, 200, { ok: true, series: data });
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
        return sendJson(res, 200, { ok: true });
      }

      const adminEpMatch = pathname.match(/^\/api\/admin\/episodes\/([^/]+)$/);
      if (req.method === 'GET' && adminEpMatch) {
        const id = cleanId(decodeURIComponent(adminEpMatch[1]), 'ep');
        const [epDoc, pgDoc] = await Promise.all([
          fsGetDoc('episodes', id),
          fsGetDoc('episodePages', id),
        ]);
        if (!epDoc) return sendJson(res, 404, { error: 'قسمت یافت نشد.' });
        return sendJson(res, 200, {
          id: epDoc.id,
          ...epDoc.data,
          pages: pgDoc && Array.isArray(pgDoc.data.pages) ? pgDoc.data.pages : [],
        });
      }

      if (req.method === 'DELETE' && adminEpMatch) {
        const id = cleanId(decodeURIComponent(adminEpMatch[1]), 'ep');
        await Promise.all([fsDeleteDoc('episodes', id), fsDeleteDoc('episodePages', id)]);
        return sendJson(res, 200, { ok: true });
      }

      if (req.method === 'POST' && pathname === '/api/admin/episodes') {
        const b = await readJsonBody(req);
        const seriesId = cleanId(b.seriesId, 'work');
        const num = Number(b.num) || 1;
        const id = b.id ? cleanId(b.id, 'ep') : `${seriesId}-ch-${String(num).replace('.', '_')}-${crypto.randomBytes(2).toString('hex')}`;
        const isFreeNovel = Boolean(b.isFreeNovel);
        const pages = isFreeNovel ? [] : (Array.isArray(b.pages) ? b.pages.map(x => cleanStr(x, 2000)).filter(Boolean) : []);
        const nowIso = new Date().toISOString();
        const epDoc = {
          id,
          seriesId,
          num,
          title: cleanStr(b.title || `قسمت ${num}`, 160),
          date: cleanStr(b.date || 'امروز', 40),
          likes: Number(b.likes) || 0,
          botDownloadUrl: cleanStr(b.botDownloadUrl, 500),
          isFreeNovel,
          pagesCount: pages.length,
          content: isFreeNovel ? cleanStr(b.content, 400000) : '',
          updatedAt: nowIso,
        };
        await fsSetDoc('episodes', id, epDoc);
        if (!isFreeNovel) {
          await fsSetDoc('episodePages', id, { episodeId: id, seriesId, pages, updatedAt: nowIso });
        }
        return sendJson(res, 200, { ok: true, episode: epDoc });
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
        return sendJson(res, 200, { ok: true, vipUser: doc });
      }

      const delVipMatch = pathname.match(/^\/api\/admin\/vip\/([^/]+)$/);
      if (req.method === 'DELETE' && delVipMatch) {
        const id = cleanId(decodeURIComponent(delVipMatch[1]), 'vip');
        await fsDeleteDoc('vipUsers', id);
        return sendJson(res, 200, { ok: true });
      }

      const patchTicketMatch = pathname.match(/^\/api\/admin\/tickets\/([^/]+)$/);
      if (req.method === 'PATCH' && patchTicketMatch) {
        const id = cleanId(decodeURIComponent(patchTicketMatch[1]), 'T');
        const body = await readJsonBody(req);
        await fsUpdateFields('tickets', id, { status: cleanStr(body.status, 40) || 'انجام شد' });
        return sendJson(res, 200, { ok: true });
      }

      const delCommMatch = pathname.match(/^\/api\/admin\/comments\/([^/]+)$/);
      if (req.method === 'DELETE' && delCommMatch) {
        const id = cleanId(decodeURIComponent(delCommMatch[1]), 'c');
        await fsDeleteDoc('comments', id);
        return sendJson(res, 200, { ok: true });
      }

      if (req.method === 'PUT' && pathname === '/api/admin/settings') {
        const b = await readJsonBody(req);
        const doc = {
          mainBotUrl: cleanStr(b.mainBotUrl, 500),
          uploadBotUrl: cleanStr(b.uploadBotUrl, 500),
          adminTelegramId: cleanStr(b.adminTelegramId, 64),
          channelUrl: cleanStr(b.channelUrl, 500),
          vipNotice: cleanStr(b.vipNotice, 1000),
          updatedAt: new Date().toISOString(),
        };
        await fsSetDoc('appSettings', 'main', doc);
        return sendJson(res, 200, { ok: true, settings: doc });
      }

      return sendJson(res, 404, { error: 'Not found' });
    }

    sendJson(res, 404, { error: 'Not found' });
  } catch (err) {
    console.error('HTTP handler error:', err);
    sendJson(res, err.status || 500, { error: err.message || 'خطای داخلی سرور' });
  }
}

const PORT = parseInt(process.env.PORT || '8080', 10);
const HOST = process.env.K_SERVICE ? '0.0.0.0' : '127.0.0.1';

const server = http.createServer(handleRequest);
server.listen(PORT, HOST, () => {
  console.log(`Qahryar server listening on http://${HOST}:${PORT}`);
});
