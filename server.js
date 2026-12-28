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

// ---------- In-Memory Catalog Cache (Eliminates Repeated Firestore Latency) ----------
const CATALOG_TTL_MS = 45000;
let catalogCache = { data: null, expiresAt: 0, inflight: null };
let vipCache = { docs: null, expiresAt: 0, inflight: null };

function invalidateCatalogCache() {
  catalogCache.data = null;
  catalogCache.expiresAt = 0;
}

function invalidateVipCache() {
  vipCache.docs = null;
  vipCache.expiresAt = 0;
}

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
  if (!res.ok) throw new Error(`Metadata token error HTTP ${res.status}`);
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
  return fetch(url, {
    ...options,
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      ...(options.headers || {}),
    },
  });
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
  const keys = Object.keys(partialData).filter(k => partialData[k] !== undefined);
  const mask = keys.map(k => `updateMask.fieldPaths=${encodeURIComponent(k)}`).join('&');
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
    const caller = resolveTelegramIdentity(null, null, req.headers);
    const isOwner = caller.tgId === OWNER_TELEGRAM_ID && (TELEGRAM_BOT_TOKEN ? caller.verified : caller.hasInitDataUser);
    if (isOwner) {
      return { sub: `tg:${caller.tgId}`, email: ADMIN_EMAIL, ownerTelegramId: caller.tgId };
    }
  }
  const err = new Error('توکن احراز هویت ارسال نشده است.');
  err.status = 401;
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

function calcLevelInfo(totalToman) {
  const total = Math.max(0, Math.floor(Number(totalToman) || 0));
  const level = Math.floor(total / 1000000);
  const remainder = total % 1000000;
  const progressPct = Math.min(100, Math.round((remainder / 1000000) * 100));
  const remainingToNext = 1000000 - remainder;
  return { totalDonationToman: total, level, progressPct, remainingToNext };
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
        firstName: cleanStr([verified.first_name, verified.last_name].filter(Boolean).join(' ') || 'کاربر قهریار', 80),
        verified: true,
        hasInitDataUser: true,
      };
    }
    return { tgId: '', username: '', firstName: '', verified: false, hasInitDataUser: false };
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
            firstName: cleanStr([u.first_name, u.last_name].filter(Boolean).join(' ') || 'کاربر قهریار', 80),
            verified: false,
            hasInitDataUser: true,
          };
        }
      }
    } catch {}
  }
  const rawId = (query && query.tgId) || (body && body.tgId) || '';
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
  return Boolean(caller.tgId === OWNER_TELEGRAM_ID && (TELEGRAM_BOT_TOKEN ? caller.verified : caller.hasInitDataUser));
}

// ---------- Seeding & One-Time Reaction Reset Migration ----------
let seedPromise = null;
async function ensureSeeded() {
  if (seedPromise) return seedPromise;
  seedPromise = (async () => {
    try {
      const existingSeries = await fsListCollection('series');
      const stSnap = await fsGetDoc('appSettings', 'main');
      const seedPath = path.join(__dirname, 'seed-data.json');
      const seed = fs.existsSync(seedPath) ? JSON.parse(fs.readFileSync(seedPath, 'utf8')) : {};

      const writes = [];
      if (existingSeries.length === 0) {
        if (seed.settings) {
          writes.push({ type: 'set', col: 'appSettings', id: 'main', data: { ...seed.settings, reactionsResetV2: true } });
        }
        for (const s of seed.series || []) {
          writes.push({ type: 'set', col: 'series', id: s.id, data: { ...s, reactions: { ...ZERO_REACTIONS } } });
        }
        for (const ep of seed.episodes || []) writes.push({ type: 'set', col: 'episodes', id: ep.id, data: ep });
        for (const pg of seed.episodePages || []) writes.push({ type: 'set', col: 'episodePages', id: pg.episodeId, data: pg });
        for (const c of seed.comments || []) writes.push({ type: 'set', col: 'comments', id: c.id, data: c });
        for (const t of seed.tickets || []) writes.push({ type: 'set', col: 'tickets', id: t.id, data: t });
        await fsBatchWrite(writes);
      } else {
        if (!stSnap && seed.settings) {
          writes.push({ type: 'set', col: 'appSettings', id: 'main', data: { ...seed.settings, reactionsResetV2: true } });
        }
        if (!stSnap || stSnap.data.reactionsResetV2 !== true) {
          for (const doc of existingSeries) {
            writes.push({ type: 'set', col: 'series', id: doc.id, data: { ...doc.data, reactions: { ...ZERO_REACTIONS } } });
          }
          const profDocs = await fsListCollection('userProfiles');
          for (const p of profDocs) {
            if (p.data && p.data.userReactions && Object.keys(p.data.userReactions).length) {
              writes.push({ type: 'set', col: 'userProfiles', id: p.id, data: { ...p.data, userReactions: {} } });
            }
          }
          if (stSnap) {
            writes.push({ type: 'set', col: 'appSettings', id: 'main', data: { ...stSnap.data, reactionsResetV2: true } });
          }
          await fsBatchWrite(writes);
        }
      }
      invalidateCatalogCache();
    } catch (err) {
      seedPromise = null;
      throw err;
    }
  })();
  return seedPromise;
}

// ---------- Fast Cached Catalog Loader ----------
async function getCatalogSnapshot() {
  const now = Date.now();
  if (catalogCache.data && catalogCache.expiresAt > now) {
    return catalogCache.data;
  }
  if (catalogCache.inflight) return catalogCache.inflight;
  catalogCache.inflight = (async () => {
    try {
      await ensureSeeded();
      const [settingsDoc, seriesDocs, episodeDocs, commentDocs] = await Promise.all([
        fsGetDoc('appSettings', 'main'),
        fsListCollection('series'),
        fsListCollection('episodes'),
        fsListCollection('comments'),
      ]);

      const settings = settingsDoc ? settingsDoc.data : {};
      const covers = new Map();
      const seriesList = [];

      for (const doc of seriesDocs) {
        const s = { id: doc.id, ...doc.data };
        const rawCover = s.customCover || '';
        if (rawCover) covers.set(s.id, rawCover);
        const { customCover: _omit, ...light } = s;
        light.reactions = normalizeReactions(s.reactions);
        if (rawCover.startsWith('http://') || rawCover.startsWith('https://')) {
          light.coverUrl = rawCover;
        } else if (rawCover.startsWith('data:')) {
          light.hasServerCover = true;
        }
        seriesList.push(light);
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
        const meta = {
          id: ep.id,
          seriesId: ep.seriesId,
          num: Number(ep.num) || 1,
          title: ep.title || '',
          date: ep.date || '',
          likes: Number(ep.likes) || 0,
          botDownloadUrl: ep.botDownloadUrl || '',
          isFreeNovel: Boolean(ep.isFreeNovel),
          pagesCount: Number(ep.pagesCount) || 0,
        };
        epMetaById.set(ep.id, meta);
        if (!epsBySeries.has(ep.seriesId)) epsBySeries.set(ep.seriesId, []);
        epsBySeries.get(ep.seriesId).push(meta);
      }
      for (const arr of epsBySeries.values()) {
        arr.sort((a, b) => a.num - b.num);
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
          date: c.date || 'امروز',
          text: c.text || '',
          spoiler: Boolean(c.spoiler),
          likes: Number(c.likes) || 0,
        });
      }
      for (const arr of commentsBySeries.values()) {
        arr.sort((a, b) => String(b.id).localeCompare(String(a.id)));
      }

      const data = { settings, seriesList, covers, epsBySeries, epMetaById, commentsBySeries };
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
    if (d.data.status === 'تایید شده') {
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
    'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-Telegram-Init-Data',
    'Vary': 'Accept-Encoding',
    ...extraHeaders,
  };
  const acceptEnc = String(req.headers['accept-encoding'] || '');
  if (buf.length >= 1024 && acceptEnc.includes('gzip')) {
    zlib.gzip(buf, (err, gz) => {
      if (err) {
        res.writeHead(status, headers);
        res.end(buf);
        return;
      }
      headers['Content-Encoding'] = 'gzip';
      res.writeHead(status, headers);
      res.end(gz);
    });
    return;
  }
  res.writeHead(status, headers);
  res.end(buf);
}

function sendJson(req, res, status, data) {
  maybeCompressAndSend(req, res, status, 'application/json; charset=utf-8', Buffer.from(JSON.stringify(data)));
}

function sendFile(req, res, filePath, contentType) {
  fs.readFile(filePath, (err, buf) => {
    if (err) {
      sendJson(req, res, 404, { error: 'Not found' });
      return;
    }
    maybeCompressAndSend(req, res, 200, contentType, buf, { 'Cache-Control': 'no-cache' });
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
    const vis = s.visibility || 'all';
    if (vis === 'admin') return isOwner;
    if (vis === 'vip') return isVip || isOwner;
    return true;
  });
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
    // Static routes
    if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
      return sendFile(req, res, path.join(__dirname, 'index.html'), 'text/html; charset=utf-8');
    }
    if (req.method === 'GET' && (pathname === '/admin' || pathname === '/admin.html')) {
      return sendFile(req, res, path.join(__dirname, 'admin.html'), 'text/html; charset=utf-8');
    }
    if (req.method === 'GET' && pathname === '/firebase-applet-config.json') {
      return sendFile(req, res, path.join(__dirname, 'firebase-applet-config.json'), 'application/json; charset=utf-8');
    }
    if (req.method === 'GET' && pathname === '/health') {
      return sendJson(req, res, 200, { ok: true, database: DATABASE_ID });
    }

    // ---------- Cached Cover Image Endpoint ----------
    const coverMatch = pathname.match(/^\/api\/covers\/([^/]+)$/);
    if (req.method === 'GET' && coverMatch) {
      const sid = cleanId(decodeURIComponent(coverMatch[1]), 's');
      const cat = await getCatalogSnapshot();
      const rawCover = cat.covers.get(sid) || '';
      if (!rawCover) {
        res.writeHead(404);
        res.end();
        return;
      }
      if (rawCover.startsWith('http://') || rawCover.startsWith('https://')) {
        res.writeHead(302, { Location: rawCover, 'Cache-Control': 'public, max-age=3600' });
        res.end();
        return;
      }
      const dataMatch = rawCover.match(/^data:([^;]+);base64,(.+)$/);
      if (dataMatch) {
        const buf = Buffer.from(dataMatch[2], 'base64');
        res.writeHead(200, {
          'Content-Type': dataMatch[1],
          'Content-Length': buf.length,
          'Cache-Control': 'public, max-age=86400',
          'Access-Control-Allow-Origin': '*',
        });
        res.end(buf);
        return;
      }
      res.writeHead(404);
      res.end();
      return;
    }

    // ---------- Lightweight Home / Bootstrap Endpoint ----------
    if (req.method === 'GET' && (pathname === '/api/home' || pathname === '/api/bootstrap')) {
      const caller = resolveTelegramIdentity(query, null, req.headers);
      const isOwner = isCallerOwner(caller);
      const [cat, vipStatus, profile] = await Promise.all([
        getCatalogSnapshot(),
        resolveCallerVip(caller.tgId, caller.username, isOwner),
        ensureAndFetchUserProfile(caller),
      ]);

      if (!isOwner && profile && profile.banned) {
        return sendJson(req, res, 200, {
          banned: true,
          banReason: profile.banReason || 'حساب شما توسط مدیریت مسدود شده است.',
          settings: cat.settings,
        });
      }

      const visible = filterVisibleSeries(cat.seriesList, vipStatus.isVip, isOwner).map(s => {
        const eps = cat.epsBySeries.get(s.id) || [];
        const latest3 = eps.slice(-3).reverse().map(ep => ({
          id: ep.id,
          num: ep.num,
          title: ep.title,
          date: ep.date,
          botDownloadUrl: ep.botDownloadUrl,
        }));
        const cmts = cat.commentsBySeries.get(s.id) || [];
        return {
          ...s,
          episodeCount: eps.length,
          latestChapters: latest3,
          commentCount: cmts.length,
        };
      });

      const levelInfo = calcLevelInfo(profile ? profile.totalDonationToman : 0);
      return sendJson(req, res, 200, {
        banned: false,
        isAdmin: isOwner,
        settings: cat.settings,
        vipStatus,
        series: visible,
        profileSummary: {
          bookmarks: (profile && profile.bookmarks) || {},
          readChapters: (profile && profile.readChapters) || {},
          history: (profile && profile.history) || [],
          userReactions: (profile && profile.userReactions) || {},
          userRatings: (profile && profile.userRatings) || {},
          likedComments: (profile && profile.likedComments) || {},
          likedChapters: (profile && profile.likedChapters) || {},
          joinedAt: (profile && profile.joinedAt) || new Date().toISOString(),
          ...levelInfo,
        },
      });
    }

    // ---------- Section Endpoint: Novels Metadata List ----------
    if (req.method === 'GET' && pathname === '/api/novels') {
      const caller = resolveTelegramIdentity(query, null, req.headers);
      const isOwner = isCallerOwner(caller);
      const [cat, vipStatus] = await Promise.all([
        getCatalogSnapshot(),
        resolveCallerVip(caller.tgId, caller.username, isOwner),
      ]);
      const novels = filterVisibleSeries(cat.seriesList, vipStatus.isVip, isOwner)
        .filter(s => s.type === 'وب‌ناول')
        .map(s => ({
          ...s,
          chapters: (cat.epsBySeries.get(s.id) || []).map(ep => ({ ...ep })),
        }));
      return sendJson(req, res, 200, { novels });
    }

    // ---------- Section Endpoint: Single Series Detail + Episodes + Comments ----------
    const seriesDetailMatch = pathname.match(/^\/api\/series\/([^/]+)$/);
    if (req.method === 'GET' && seriesDetailMatch) {
      const sid = cleanId(decodeURIComponent(seriesDetailMatch[1]), 's');
      const caller = resolveTelegramIdentity(query, null, req.headers);
      const isOwner = isCallerOwner(caller);
      const [cat, vipStatus] = await Promise.all([
        getCatalogSnapshot(),
        resolveCallerVip(caller.tgId, caller.username, isOwner),
      ]);
      const s = cat.seriesList.find(x => x.id === sid);
      if (!s) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
      if (s.visibility === 'admin' && !isOwner) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
      if (s.visibility === 'vip' && !vipStatus.isVip && !isOwner) return sendJson(req, res, 403, { error: 'فقط کاربران VIP به این اثر دسترسی دارند.' });
      const chapters = (cat.epsBySeries.get(s.id) || []).map(ep => ({ ...ep }));
      const comments = (cat.commentsBySeries.get(s.id) || []).map(c => ({ ...c }));
      return sendJson(req, res, 200, { series: { ...s, chapters, comments } });
    }

    // ---------- Section Endpoint: Single Episode Text (Novel) or VIP Pages (Comic) ----------
    const epReadMatch = pathname.match(/^\/api\/episodes\/([^/]+)\/(?:read|pages)$/);
    if (req.method === 'GET' && epReadMatch) {
      const caller = resolveTelegramIdentity(query, null, req.headers);
      const isOwner = isCallerOwner(caller);
      const epId = cleanId(decodeURIComponent(epReadMatch[1]), 'ep');
      const [epDoc, cat] = await Promise.all([fsGetDoc('episodes', epId), getCatalogSnapshot()]);
      if (!epDoc) return sendJson(req, res, 404, { error: 'قسمت یافت نشد.' });
      const s = cat.seriesList.find(x => x.id === epDoc.data.seriesId);
      if (!s || (s.visibility === 'admin' && !isOwner)) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
      const profile = caller.tgId ? await fsGetDoc('userProfiles', caller.tgId) : null;
      if (!isOwner && profile && profile.data.banned) {
        return sendJson(req, res, 403, { error: 'حساب شما مسدود شده است.' });
      }
      if (s.type === 'وب‌ناول') {
        return sendJson(req, res, 200, {
          id: epDoc.id,
          num: epDoc.data.num,
          title: epDoc.data.title,
          date: epDoc.data.date,
          pages: [],
          content: epDoc.data.content || '',
        });
      }
      const vipStatus = await resolveCallerVip(caller.tgId, caller.username, isOwner);
      if (!vipStatus.isVip && !isOwner) {
        return sendJson(req, res, 403, { error: 'دسترسی به ریدر آنلاین ویژه کاربران VIP است.' });
      }
      const pgDoc = await fsGetDoc('episodePages', epId);
      const pages = pgDoc && Array.isArray(pgDoc.data.pages) && pgDoc.data.pages.length
        ? pgDoc.data.pages
        : ['svg:1', 'svg:2', 'svg:3', 'svg:4'];
      return sendJson(req, res, 200, { id: epDoc.id, pages, content: '' });
    }

    // ---------- Section Endpoint: User Profile Details (Reads / Comments / Tickets / Donations) ----------
    if (req.method === 'GET' && pathname === '/api/profile/details') {
      const caller = resolveTelegramIdentity(query, null, req.headers);
      if (!caller.tgId) return sendJson(req, res, 400, { error: 'شناسه کاربر یافت نشد.' });
      const [cat, profile, tDocs, dDocs, cDocs] = await Promise.all([
        getCatalogSnapshot(),
        ensureAndFetchUserProfile(caller),
        fsQueryEqual('tickets', 'userId', caller.tgId),
        fsQueryEqual('donations', 'userId', caller.tgId),
        fsQueryEqual('comments', 'userId', caller.tgId),
      ]);
      const seriesMap = new Map(cat.seriesList.map(s => [s.id, s]));
      const myComments = cDocs.map(d => {
        const c = d.data;
        const s = seriesMap.get(c.seriesId);
        return {
          id: d.id,
          seriesId: c.seriesId,
          seriesTitle: s ? s.titleFa : c.seriesId,
          text: c.text,
          date: c.date,
          likes: Number(c.likes) || 0,
        };
      }).sort((a, b) => String(b.id).localeCompare(String(a.id)));

      const levelInfo = calcLevelInfo(profile ? profile.totalDonationToman : 0);
      return sendJson(req, res, 200, {
        ...levelInfo,
        tickets: tDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id))),
        donations: dDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id))),
        comments: myComments,
      });
    }

    if (req.method === 'GET' && pathname === '/api/tickets') {
      const caller = resolveTelegramIdentity(query, null, req.headers);
      if (!caller.tgId) return sendJson(req, res, 200, { tickets: [] });
      const tDocs = await fsQueryEqual('tickets', 'userId', caller.tgId);
      const tickets = tDocs.map(d => ({ id: d.id, ...d.data })).sort((a, b) => String(b.id).localeCompare(String(a.id)));
      return sendJson(req, res, 200, { tickets });
    }

    if (req.method === 'GET' && pathname === '/api/donations') {
      const caller = resolveTelegramIdentity(query, null, req.headers);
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
      const caller = resolveTelegramIdentity(query, body, req.headers);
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
        joinedAt: base.joinedAt || nowIso,
        lastSeenAt: nowIso,
        updatedAt: nowIso,
        ownerId: caller.tgId,
      };
      await fsSetDoc('userProfiles', caller.tgId, payload);
      return sendJson(req, res, 200, { ok: true });
    }

    // Strict Single-Reaction Toggle/Switch Per User Per Series
    const reactMatch = pathname.match(/^\/api\/series\/([^/]+)\/react$/);
    if (req.method === 'POST' && reactMatch) {
      const seriesId = cleanId(decodeURIComponent(reactMatch[1]), 's');
      const body = await readJsonBody(req);
      const caller = resolveTelegramIdentity(query, body, req.headers);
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

      for (let attempt = 0; attempt < 3; attempt++) {
        const sDoc = await fsGetDoc('series', seriesId);
        if (!sDoc) return sendJson(req, res, 404, { error: 'اثر یافت نشد.' });
        const reactions = normalizeReactions(sDoc.data.reactions);
        if (prevEmoji) {
          reactions[prevEmoji] = Math.max(0, reactions[prevEmoji] - 1);
        }
        if (nextEmoji) {
          reactions[nextEmoji] = reactions[nextEmoji] + 1;
        }
        try {
          await fsSetDoc('series', seriesId, { ...sDoc.data, reactions }, sDoc.updateTime);
          await fsUpdateFields('userProfiles', caller.tgId, {
            userReactions,
            updatedAt: new Date().toISOString(),
          });
          invalidateCatalogCache();
          return sendJson(req, res, 200, { ok: true, reactions, userReaction: nextEmoji });
        } catch (err) {
          if (err.status !== 409 && err.status !== 412) throw err;
        }
      }
      return sendJson(req, res, 409, { error: 'تداخل موقت، دوباره تلاش کنید.' });
    }

    if (req.method === 'POST' && pathname === '/api/comments') {
      const body = await readJsonBody(req);
      const caller = resolveTelegramIdentity(query, body, req.headers);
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
      invalidateCatalogCache();
      return sendJson(req, res, 200, { ok: true, comment: doc });
    }

    if (req.method === 'POST' && pathname === '/api/tickets') {
      const body = await readJsonBody(req);
      const caller = resolveTelegramIdentity(query, body, req.headers);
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
        userName: cleanStr(body.userName || caller.firstName || 'کاربر قهریار', 64),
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
      const caller = resolveTelegramIdentity(query, body, req.headers);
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
        userName: cleanStr(body.userName || caller.firstName || 'کاربر قهریار', 64),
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

    // ---------- Admin API (Google Auth Bearer Token OR Owner Telegram InitData 5414578437) ----------
    if (pathname.startsWith('/api/admin/')) {
      await verifyAdminAuth(req);
      await ensureSeeded();

      if (req.method === 'GET' && pathname === '/api/admin/overview') {
        const [seriesDocs, epDocs, vipDocs, ticketDocs, donDocs, commDocs, profileDocs, setDoc] = await Promise.all([
          fsListCollection('series'),
          fsListCollection('episodes'),
          fsListCollection('vipUsers'),
          fsListCollection('tickets'),
          fsListCollection('donations'),
          fsListCollection('comments'),
          fsListCollection('userProfiles'),
          fsGetDoc('appSettings', 'main'),
        ]);
        const series = seriesDocs.map(d => {
          const { customCover, ...rest } = d.data;
          return {
            id: d.id,
            ...rest,
            reactions: normalizeReactions(d.data.reactions),
            hasCustomCover: Boolean(customCover),
            coverUrl: customCover && (customCover.startsWith('http://') || customCover.startsWith('https://'))
              ? customCover
              : (customCover ? `/api/covers/${d.id}` : ''),
          };
        });
        const episodesBySeries = {};
        for (const doc of epDocs) {
          const ep = { id: doc.id, ...doc.data };
          delete ep.content; // Keep admin overview snappy; single episode fetched on edit!
          if (!episodesBySeries[ep.seriesId]) episodesBySeries[ep.seriesId] = [];
          episodesBySeries[ep.seriesId].push(ep);
        }
        const vipMap = new Map(vipDocs.map(d => [String(d.data.telegramId || d.id), d.data]));
        const now = Date.now();
        const members = profileDocs.map(d => {
          const m = d.data;
          const uid = String(m.telegramId || d.id);
          const v = vipMap.get(uid);
          const vipActive = uid === OWNER_TELEGRAM_ID || Boolean(v && v.active && new Date(v.expiresAt || '').getTime() > now);
          const lvl = calcLevelInfo(m.totalDonationToman);
          return {
            id: uid,
            telegramId: uid,
            firstName: m.firstName || 'کاربر قهریار',
            username: m.username || '',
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

        let rating = Number(b.rating);
        if (!Number.isFinite(rating)) rating = Number(oldData.rating) || 4.8;
        rating = Math.round(Math.max(0, Math.min(5, rating)) * 10) / 10;

        let views = Number(b.views);
        if (!Number.isFinite(views) || views < 0) views = Number(oldData.views) || 100;

        const customCover = b.customCover !== undefined
          ? cleanStr(b.customCover, 500000)
          : (oldData.customCover || '');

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
          rating,
          ratingCount: Number(b.ratingCount) || Number(oldData.ratingCount) || 1,
          views: Math.floor(views),
          paletteIndex: Number.isFinite(Number(oldData.paletteIndex)) ? Number(oldData.paletteIndex) : Math.floor(Math.random() * 5),
          customCover,
          genres: Array.isArray(b.genres) ? b.genres.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          hashtags: Array.isArray(b.hashtags) ? b.hashtags.map(x => cleanStr(x, 40)).filter(Boolean) : [],
          reactions: normalizeReactions(oldData.reactions),
          synopsis: cleanStr(b.synopsis, 3000),
          updatedAt: new Date().toISOString(),
        };
        await fsSetDoc('series', id, data);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true, series: data });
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
        return sendJson(req, res, 200, {
          id: epDoc.id,
          ...epDoc.data,
          pages: pgDoc && Array.isArray(pgDoc.data.pages) ? pgDoc.data.pages : [],
        });
      }

      if (req.method === 'DELETE' && adminEpMatch) {
        const id = cleanId(decodeURIComponent(adminEpMatch[1]), 'ep');
        await Promise.all([fsDeleteDoc('episodes', id), fsDeleteDoc('episodePages', id)]);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true });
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
        invalidateCatalogCache();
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
        const patch = {};
        if (body.status !== undefined) patch.status = cleanStr(body.status, 40) || 'پاسخ داده شده';
        if (body.adminReply !== undefined) {
          patch.adminReply = cleanStr(body.adminReply, 2000);
          patch.repliedAt = new Date().toISOString();
        }
        await fsUpdateFields('tickets', id, patch);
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
        await recalculateUserDonations(existing.data.userId);
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'DELETE' && donMatch) {
        const id = cleanId(decodeURIComponent(donMatch[1]), 'D');
        const existing = await fsGetDoc('donations', id);
        await fsDeleteDoc('donations', id);
        if (existing) await recalculateUserDonations(existing.data.userId);
        return sendJson(req, res, 200, { ok: true });
      }

      const delCommMatch = pathname.match(/^\/api\/admin\/comments\/([^/]+)$/);
      if (req.method === 'DELETE' && delCommMatch) {
        const id = cleanId(decodeURIComponent(delCommMatch[1]), 'c');
        await fsDeleteDoc('comments', id);
        invalidateCatalogCache();
        return sendJson(req, res, 200, { ok: true });
      }

      if (req.method === 'PUT' && pathname === '/api/admin/settings') {
        const b = await readJsonBody(req);
        const doc = {
          mainBotUrl: cleanStr(b.mainBotUrl, 500),
          uploadBotUrl: cleanStr(b.uploadBotUrl, 500),
          adminTelegramId: cleanStr(b.adminTelegramId, 64),
          channelUrl: cleanStr(b.channelUrl, 500),
          vipNotice: cleanStr(b.vipNotice, 1000),
          reactionsResetV2: true,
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
server.listen(PORT, HOST, () => {
  console.log(`Qahryar server listening on http://${HOST}:${PORT}`);
});
