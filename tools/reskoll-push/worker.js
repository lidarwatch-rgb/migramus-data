// reskoll-push — standalone Cloudflare Worker hosting Reskoll's
// server-side watch alarms (Web Push).
//
// WHY THIS EXISTS: the app's watches (Mina bevakningar) could only
// alert while the app was open — the check ran on a setInterval in
// the page and notified through the page's own Notification API
// (app.js refreshWatches/notify). Close the app and the watch died
// with it. This Worker moves the watching server-side: devices
// register an anonymous Web Push subscription plus watch specs that
// mirror the client's own watch objects, a 5-minute cron re-checks
// each due watch against the app's OWN production endpoints
// (https://reskoll.app/api/departures — the same boards the client
// polls), applies the client's change rules plus a per-watch delay
// threshold, and sends a Web Push when something significant
// happens. The app being closed no longer matters.
//
// DESIGN / QUOTA DISCIPLINE (the Waltti lesson, applied):
// - ONE Durable Object (SQLite) holds everything: subscriptions,
//   watches, snapshots, the self-provisioned VAPID keypair and
//   counters. Single-writer, so the cron and the API never race.
//   KV was rejected: its free tier allows only 1,000 writes/day and
//   every check updates a snapshot. SQLite DO storage on the free
//   tier allows ~5M rows read and ~100k rows written per day.
// - NO per-second anything. Cron every 5 min (288 runs/day). A
//   watch is checked every 30 min while its departure is >3 h out
//   and every 5 min inside 3 h. Watches watching the same board
//   share ONE fetch of that board per run.
// - Per run caps (free-tier subrequest limit is 50 per invocation):
//   at most 18 board fetches and 24 push sends per run; anything
//   beyond that stays due and is picked up by the next run.
// - VAPID keys are generated INSIDE the Durable Object on first
//   use (WebCrypto) and never leave it; only the public key is
//   served. No dashboard secrets, no env vars, nothing to paste.
// - No accounts, no email addresses. A subscription is an anonymous
//   push endpoint plus a random bearer token the device keeps.
//
// The push payload is keys+data (change codes, snapshot, watch
// identity) so the app's service worker renders the notification
// text in the user's own language; a plain fallback title/body in
// the watch's language (sv/fi/nb/da/en, else English) rides along
// for renderers that cannot localise.
//
// This file is the source (not generated). Tests: test/push.test.mjs
// (node --test). Deploy: Workers Builds from tools/reskoll-push in
// the migramus-data repo — see README.md.

const APP_ORIGIN = 'https://reskoll.app';
const CHECKER_UA = 'Reskoll push checker (+https://reskoll.app)';
const CRON_INTERVAL_MS = 5 * 60 * 1000;
const FAR_INTERVAL_MS = 30 * 60 * 1000;      // departure > 3 h out
const NEAR_INTERVAL_MS = 5 * 60 * 1000;      // departure <= 3 h out
const NEAR_WINDOW_MS = 3 * 60 * 60 * 1000;
const EXPIRY_GRACE_MS = 45 * 60 * 1000;      // after effective time
const EXPIRY_HARD_CAP_MS = 12 * 60 * 60 * 1000; // after scheduled time
const PRUNE_SUB_AFTER_MS = 7 * 24 * 60 * 60 * 1000; // watchless subs
const MAX_BOARDS_PER_RUN = 18;
const MAX_PUSHES_PER_RUN = 24;
const MAX_DUE_PER_RUN = 400;
const DEFAULT_THRESHOLD_MIN = 10;
const LIVE_COUNTRIES = ['se', 'fi', 'no'];

// ----------------------------------------------------------------
// base64url + byte helpers

const textEnc = new TextEncoder();
const textDec = new TextDecoder();

export function b64urlEncode(bytes) {
  let bin = '';
  const b = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  for (let i = 0; i < b.length; i++) bin += String.fromCharCode(b[i]);
  return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export function b64urlDecode(str) {
  const s = String(str).replace(/-/g, '+').replace(/_/g, '/');
  const padded = s + '='.repeat((4 - (s.length % 4)) % 4);
  const bin = atob(padded);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

function concatBytes(...parts) {
  let len = 0;
  for (const p of parts) len += p.length;
  const out = new Uint8Array(len);
  let off = 0;
  for (const p of parts) { out.set(p, off); off += p.length; }
  return out;
}

function randomToken() {
  const b = new Uint8Array(32);
  crypto.getRandomValues(b);
  return Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
}

// ----------------------------------------------------------------
// HKDF pieces (RFC 5869, single expand block — all uses here are
// <= 32 bytes) built on HMAC-SHA-256 from WebCrypto.

async function hmacSha256(keyBytes, dataBytes) {
  const key = await crypto.subtle.importKey('raw', keyBytes, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  return new Uint8Array(await crypto.subtle.sign('HMAC', key, dataBytes));
}

async function hkdfExpand(prk, info, length) {
  const block = await hmacSha256(prk, concatBytes(info, new Uint8Array([1])));
  return block.slice(0, length);
}

// ----------------------------------------------------------------
// VAPID (RFC 8292). The keypair is generated inside the Durable
// Object on first use and persisted in its storage; the private key
// never leaves the DO. Only the public key is exposed.

export async function getOrCreateVapid(db) {
  const stored = await db.getMeta('vapid');
  if (stored) {
    try {
      const parsed = JSON.parse(stored);
      if (parsed && parsed.jwk && parsed.pub) return parsed;
    } catch (e) { /* regenerate below */ }
  }
  const pair = await crypto.subtle.generateKey(
    { name: 'ECDSA', namedCurve: 'P-256' }, true, ['sign', 'verify']);
  const pubRaw = new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey));
  const jwk = await crypto.subtle.exportKey('jwk', pair.privateKey);
  const vapid = {
    // Keep only what signing needs; d stays inside the DO storage.
    jwk: { kty: jwk.kty, crv: jwk.crv, x: jwk.x, y: jwk.y, d: jwk.d },
    pub: b64urlEncode(pubRaw),
  };
  await db.setMeta('vapid', JSON.stringify(vapid));
  return vapid;
}

export async function createVapidJwt(vapid, audience, nowMs) {
  const header = { typ: 'JWT', alg: 'ES256' };
  const payload = {
    aud: audience,
    exp: Math.floor((nowMs || Date.now()) / 1000) + 12 * 3600,
    // RFC 8292 allows an https: contact URI; the app publishes no
    // email address anywhere, so the site itself is the contact.
    sub: APP_ORIGIN + '/',
  };
  const signingInput =
    b64urlEncode(textEnc.encode(JSON.stringify(header))) + '.' +
    b64urlEncode(textEnc.encode(JSON.stringify(payload)));
  const key = await crypto.subtle.importKey(
    'jwk', vapid.jwk, { name: 'ECDSA', namedCurve: 'P-256' }, false, ['sign']);
  // WebCrypto ECDSA signatures are already IEEE P1363 (r || s),
  // exactly the JWS ES256 format.
  const sig = await crypto.subtle.sign(
    { name: 'ECDSA', hash: 'SHA-256' }, key, textEnc.encode(signingInput));
  return signingInput + '.' + b64urlEncode(new Uint8Array(sig));
}

// ----------------------------------------------------------------
// Web Push payload encryption (RFC 8291, aes128gcm content coding).

export async function encryptPushPayload(p256dhB64, authB64, payloadBytes) {
  const uaPublic = b64urlDecode(p256dhB64);
  const authSecret = b64urlDecode(authB64);
  if (uaPublic.length !== 65 || uaPublic[0] !== 0x04) throw new Error('bad p256dh key');
  if (authSecret.length < 16) throw new Error('bad auth secret');

  const uaKey = await crypto.subtle.importKey(
    'raw', uaPublic, { name: 'ECDH', namedCurve: 'P-256' }, false, []);
  const ephemeral = await crypto.subtle.generateKey(
    { name: 'ECDH', namedCurve: 'P-256' }, true, ['deriveBits']);
  const asPublic = new Uint8Array(await crypto.subtle.exportKey('raw', ephemeral.publicKey));
  const ecdhSecret = new Uint8Array(await crypto.subtle.deriveBits(
    { name: 'ECDH', public: uaKey }, ephemeral.privateKey, 256));

  const prkKey = await hmacSha256(authSecret, ecdhSecret);
  const keyInfo = concatBytes(textEnc.encode('WebPush: info\0'), uaPublic, asPublic);
  const ikm = await hkdfExpand(prkKey, keyInfo, 32);

  const salt = new Uint8Array(16);
  crypto.getRandomValues(salt);
  const prk = await hmacSha256(salt, ikm);
  const cek = await hkdfExpand(prk, textEnc.encode('Content-Encoding: aes128gcm\0'), 16);
  const nonce = await hkdfExpand(prk, textEnc.encode('Content-Encoding: nonce\0'), 12);

  const aesKey = await crypto.subtle.importKey('raw', cek, { name: 'AES-GCM' }, false, ['encrypt']);
  // Single record: payload followed by the 0x02 final-record delimiter.
  const record = concatBytes(payloadBytes, new Uint8Array([0x02]));
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt(
    { name: 'AES-GCM', iv: nonce, tagLength: 128 }, aesKey, record));

  const header = new Uint8Array(16 + 4 + 1 + 65);
  header.set(salt, 0);
  new DataView(header.buffer).setUint32(16, 4096, false); // record size, big-endian
  header[20] = 65;
  header.set(asPublic, 21);
  return concatBytes(header, ciphertext);
}

// Sends one push. Returns the HTTP status (0 on network error).
export async function sendPush(fetchImpl, sub, payloadObj, vapid, topic, nowMs) {
  const body = await encryptPushPayload(
    sub.p256dh, sub.auth, textEnc.encode(JSON.stringify(payloadObj)));
  const audience = new URL(sub.endpoint).origin;
  const jwt = await createVapidJwt(vapid, audience, nowMs);
  const headers = {
    'Authorization': 'vapid t=' + jwt + ', k=' + vapid.pub,
    'Content-Encoding': 'aes128gcm',
    'Content-Type': 'application/octet-stream',
    'TTL': '3600',
    'Urgency': 'high',
  };
  if (topic) headers['Topic'] = topic;
  try {
    const resp = await fetchImpl(sub.endpoint, { method: 'POST', headers, body });
    return resp.status;
  } catch (e) {
    return 0;
  }
}

async function topicForWatchKey(watchKey) {
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', textEnc.encode(watchKey)));
  return b64urlEncode(digest).slice(0, 32);
}

// ----------------------------------------------------------------
// Fallback notification text. The push payload's primary content is
// keys+data (change codes + snapshot) for the app's service worker
// to localise; these strings are only a fallback for renderers that
// show the payload's title/body directly. Written for the languages
// the project maintains by hand (sv/fi/nb/da/en); any other watch
// language falls back to English. Keep them short and plain.

export const FALLBACK_STRINGS = {
  sv: { cancelled: 'Inställt', delay: (n) => 'Försenat +' + n + ' min', track: (to) => 'Spår ' + to, test: 'Testlarm från Reskoll — push fungerar.' },
  fi: { cancelled: 'Peruttu', delay: (n) => 'Myöhässä +' + n + ' min', track: (to) => 'Raide ' + to, test: 'Testihälytys Reskollista — push toimii.' },
  nb: { cancelled: 'Innstilt', delay: (n) => 'Forsinket +' + n + ' min', track: (to) => 'Spor ' + to, test: 'Testvarsel fra Reskoll — push fungerer.' },
  da: { cancelled: 'Aflyst', delay: (n) => 'Forsinket +' + n + ' min', track: (to) => 'Spor ' + to, test: 'Testvarsel fra Reskoll — push virker.' },
  en: { cancelled: 'Cancelled', delay: (n) => 'Delayed +' + n + ' min', track: (to) => 'Track ' + to, test: 'Test alert from Reskoll — push works.' },
};

function fallbackStrings(lang) {
  return FALLBACK_STRINGS[lang] || FALLBACK_STRINGS.en;
}

export function buildFallbackText(lang, watch, changes) {
  const s = fallbackStrings(lang);
  const title = 'Reskoll: ' + (watch.line || watch.mode || '') + ' → ' + (watch.destination || '');
  const parts = changes.map((c) => {
    if (c.code === 'cancelled') return s.cancelled;
    if (c.code === 'delay') return s.delay(c.delayMin);
    if (c.code === 'track') return s.track(c.to || '—');
    return c.code;
  });
  return { title, body: parts.join(' · ') };
}

// ----------------------------------------------------------------
// Change rules — the client's own semantics (app.js diffWatch +
// isSignificant) with the delay floor replaced by the watch's
// threshold (default 10 min, owner decision 2026-12-18):
//   - a departure that BECOMES cancelled always alerts;
//   - a track/platform change always alerts;
//   - a delay alerts when it reaches the threshold AND has grown
//     since the last snapshot (a standing 15 min delay alerts once,
//     then again only if it grows further).
// Everything else (small time shifts, status wording) updates the
// snapshot silently, exactly like the client.

export function snapshotOfDep(dep) {
  return {
    time: dep.time || null,
    track: dep.track || null,
    status: dep.status || null,
    delayMin: dep.delayMin || 0,
    cancelled: !!dep.cancelled,
  };
}

export function evaluateAlert(prev, next, thresholdMin) {
  const changes = [];
  if (!prev || !next) return changes;
  const th = typeof thresholdMin === 'number' ? thresholdMin : DEFAULT_THRESHOLD_MIN;
  if (!prev.cancelled && next.cancelled) changes.push({ code: 'cancelled' });
  if ((prev.track || '') !== (next.track || '')) {
    changes.push({ code: 'track', from: prev.track || null, to: next.track || null });
  }
  if (next.delayMin >= th && next.delayMin > (prev.delayMin || 0)) {
    changes.push({ code: 'delay', delayMin: next.delayMin, thresholdMin: th });
  }
  return changes;
}

export function buildAlertPayload(watch, changes, next) {
  const fb = buildFallbackText(watch.lang, watch, changes);
  return {
    type: 'watch_alert',
    v: 1,
    lang: watch.lang || 'sv',
    watchKey: watch.watchKey,
    watch: {
      line: watch.line || null,
      destination: watch.destination || null,
      stopName: watch.stopName || null,
      country: watch.country,
      mode: watch.mode,
    },
    changes,
    snapshot: {
      time: next.time,
      scheduledTime: watch.schedIso,
      track: next.track,
      status: next.status,
      delayMin: next.delayMin,
      cancelled: next.cancelled,
    },
    title: fb.title,
    body: fb.body,
  };
}

// ----------------------------------------------------------------
// Board fetching — byte-for-byte the URLs the client builds
// (app.js MODES endpoints + refreshWatches' boardByStopId choice),
// plus the departure's own date, which the backend answers with
// that whole day's timetable; without it a watch for a departure
// hours ahead would not be on the rolling board yet. If an adapter
// ignores the date, the departure is simply "not on the board",
// which the checker treats as no news — never as a change.

export function boardUrlFor(watch) {
  const date = '&date=' + encodeURIComponent(String(watch.schedIso).slice(0, 10));
  const country = encodeURIComponent(watch.country);
  if (watch.mode === 'buses' && watch.stopId) {
    return APP_ORIGIN + '/api/departures?country=' + country + '&mode=buses&stopId=' +
      encodeURIComponent(watch.stopId) + '&stop=' + encodeURIComponent(watch.stopName || watch.query) + date;
  }
  if (watch.mode === 'trains') {
    return APP_ORIGIN + '/api/departures?country=' + country + '&mode=trains&station=' +
      encodeURIComponent(watch.query) + date;
  }
  return APP_ORIGIN + '/api/departures?country=' + country + '&mode=buses&stop=' +
    encodeURIComponent(watch.query) + date;
}

export function boardGroupKey(watch) {
  return watch.country + '|' + watch.mode + '|' +
    (watch.mode === 'buses' && watch.stopId ? 'id:' + watch.stopId : 'q:' + String(watch.query).toLowerCase());
}

function checkIntervalMs(watch, nowMs) {
  return (watch.schedMs - nowMs > NEAR_WINDOW_MS) ? FAR_INTERVAL_MS : NEAR_INTERVAL_MS;
}

function effectiveMs(watch, snap) {
  const t = snap && snap.time ? Date.parse(snap.time) : NaN;
  return isFinite(t) ? t : watch.schedMs;
}

// ----------------------------------------------------------------
// The checker. Storage-agnostic: `db` is the small interface the
// Durable Object implements over SQLite (and the tests implement in
// memory):
//   getMeta(k) / setMeta(k, v)
//   dueWatches(nowMs, limit) -> watch rows joined with their
//     subscription's {endpoint, p256dh, auth, lang, subFailCount}
//   saveWatchState(id, {snap, nextCheckMs, expiresMs})
//   deleteWatch(id)
//   deleteSubscription(token)                 (and its watches)
//   setSubFailCount(token, n)
//   pruneWatchlessSubscriptions(cutoffMs) -> n
//   addToCounter(name, n)
//
// One cycle: expire finished watches, group due watches by board,
// fetch each board once, diff every watch on it, push on
// significance. Returns a summary of counts only.

export async function runCheckCycle(db, fetchImpl, nowMs, vapid) {
  const summary = { due: 0, boards: 0, checked: 0, alerts: 0, pushes: 0, expired: 0, deadSubs: 0, deferred: 0, errors: 0 };
  const due = await db.dueWatches(nowMs, MAX_DUE_PER_RUN);
  summary.due = due.length;

  const alive = [];
  for (const w of due) {
    if (nowMs > w.expiresMs) {
      await db.deleteWatch(w.id);
      summary.expired++;
    } else {
      alive.push(w);
    }
  }

  const groups = new Map();
  for (const w of alive) {
    const gk = boardGroupKey(w);
    if (!groups.has(gk)) groups.set(gk, []);
    groups.get(gk).push(w);
  }

  const deadTokens = new Set();
  let pushesSent = 0;

  const groupList = Array.from(groups.values());
  for (let gi = 0; gi < groupList.length; gi++) {
    const watches = groupList[gi];
    if (gi >= MAX_BOARDS_PER_RUN) { summary.deferred += watches.length; continue; }
    const first = watches[0];
    let depsById = null;
    try {
      const resp = await fetchImpl(boardUrlFor(first), {
        headers: { 'User-Agent': CHECKER_UA, 'Accept': 'application/json' },
      });
      if (resp && resp.status === 200) {
        const data = await resp.json();
        if (data && data.configured !== false && Array.isArray(data.departures)) {
          depsById = new Map();
          for (const dep of data.departures) depsById.set(dep.id, dep);
        }
      }
    } catch (e) { /* board unreachable: no news, reschedule below */ }
    summary.boards++;

    for (const w of watches) {
      if (deadTokens.has(w.token)) continue;
      const prev = {
        time: w.snapTime, track: w.snapTrack, status: w.snapStatus,
        delayMin: w.snapDelay, cancelled: !!w.snapCancelled,
      };
      let next = prev;
      let seen = false;
      if (depsById && depsById.has(w.depId)) {
        seen = true;
        next = snapshotOfDep(depsById.get(w.depId));
      }
      summary.checked++;

      // Departure gone from the board AND its time has passed plus
      // the grace period: it departed (or the day ended) — retire
      // the watch quietly, exactly like the client's board does.
      if (!seen && nowMs > effectiveMs(w, prev) + EXPIRY_GRACE_MS) {
        await db.deleteWatch(w.id);
        summary.expired++;
        continue;
      }

      const changes = seen ? evaluateAlert(prev, next, w.thresholdMin) : [];
      if (changes.length) {
        summary.alerts++;
        if (pushesSent < MAX_PUSHES_PER_RUN) {
          const payload = buildAlertPayload(w, changes, next);
          const topic = await topicForWatchKey(w.watchKey);
          const status = await sendPush(fetchImpl, w, payload, vapid, topic, nowMs);
          pushesSent++;
          if (status === 404 || status === 410) {
            deadTokens.add(w.token);
            await db.deleteSubscription(w.token);
            summary.deadSubs++;
            continue; // subscription (and this watch) is gone
          }
          if (status >= 200 && status < 300) {
            summary.pushes++;
            if (w.subFailCount) await db.setSubFailCount(w.token, 0);
          } else {
            summary.errors++;
            await db.setSubFailCount(w.token, (w.subFailCount || 0) + 1);
          }
        } else {
          summary.deferred++;
        }
      }
      await db.saveWatchState(w.id, {
        snap: next,
        nextCheckMs: nowMs + checkIntervalMs(w, nowMs),
        // A departure that keeps slipping keeps its watch: expiry
        // follows the latest known effective time (+ grace), hard
        // capped at scheduled + 12 h against bad data.
        expiresMs: Math.min(
          Math.max(w.expiresMs, effectiveMs(w, next) + EXPIRY_GRACE_MS),
          w.schedMs + EXPIRY_HARD_CAP_MS),
      });
    }
  }

  const pruned = await db.pruneWatchlessSubscriptions(nowMs - PRUNE_SUB_AFTER_MS);
  summary.prunedSubs = pruned || 0;
  if (summary.pushes) await db.addToCounter('pushesSent', summary.pushes);
  await db.setMeta('lastRun', JSON.stringify({ at: new Date(nowMs).toISOString(), ...summary }));
  return summary;
}

// ----------------------------------------------------------------
// Storage: one SQLite-backed Durable Object ("global" instance).
// SQLite over KV because the free tier's KV write budget (1,000/day)
// cannot carry per-check snapshot updates, while SQLite DO storage
// allows ~100k rows written/day. All access is single-writer inside
// the DO, so the cron and the API can never race.

const SQL_SCHEMA = `
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS subscriptions (
  token TEXT PRIMARY KEY,
  endpoint TEXT UNIQUE NOT NULL,
  p256dh TEXT NOT NULL,
  auth TEXT NOT NULL,
  lang TEXT NOT NULL DEFAULT 'sv',
  created_ms INTEGER NOT NULL,
  updated_ms INTEGER NOT NULL,
  fail_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS watches (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  token TEXT NOT NULL,
  watch_key TEXT NOT NULL,
  country TEXT NOT NULL,
  mode TEXT NOT NULL,
  query TEXT NOT NULL,
  stop_id TEXT,
  stop_name TEXT,
  dep_id TEXT NOT NULL,
  line TEXT,
  destination TEXT,
  sched_ms INTEGER NOT NULL,
  sched_iso TEXT NOT NULL,
  threshold_min INTEGER NOT NULL DEFAULT 10,
  snap_time TEXT,
  snap_track TEXT,
  snap_status TEXT,
  snap_delay INTEGER NOT NULL DEFAULT 0,
  snap_cancelled INTEGER NOT NULL DEFAULT 0,
  next_check_ms INTEGER NOT NULL,
  expires_ms INTEGER NOT NULL,
  created_ms INTEGER NOT NULL,
  UNIQUE(token, watch_key)
);
CREATE INDEX IF NOT EXISTS idx_watches_due ON watches(next_check_ms, expires_ms);
`;

class SqlDb {
  constructor(sql) { this.sql = sql; }
  async getMeta(k) {
    const rows = this.sql.exec('SELECT v FROM meta WHERE k = ?', k).toArray();
    return rows.length ? rows[0].v : null;
  }
  async setMeta(k, v) {
    this.sql.exec('INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v', k, String(v));
  }
  async addToCounter(name, n) {
    const cur = parseInt((await this.getMeta('counter:' + name)) || '0', 10) || 0;
    await this.setMeta('counter:' + name, String(cur + n));
  }
  async getCounter(name) {
    return parseInt((await this.getMeta('counter:' + name)) || '0', 10) || 0;
  }
  subByToken(token) {
    const rows = this.sql.exec('SELECT * FROM subscriptions WHERE token = ?', token).toArray();
    return rows.length ? rows[0] : null;
  }
  subByEndpoint(endpoint) {
    const rows = this.sql.exec('SELECT * FROM subscriptions WHERE endpoint = ?', endpoint).toArray();
    return rows.length ? rows[0] : null;
  }
  insertSubscription(rec) {
    this.sql.exec(
      'INSERT INTO subscriptions (token, endpoint, p256dh, auth, lang, created_ms, updated_ms, fail_count) VALUES (?, ?, ?, ?, ?, ?, ?, 0)',
      rec.token, rec.endpoint, rec.p256dh, rec.auth, rec.lang, rec.nowMs, rec.nowMs);
  }
  updateSubscription(token, patch, nowMs) {
    const sets = [];
    const vals = [];
    for (const k of ['p256dh', 'auth', 'lang']) {
      if (patch[k] !== undefined) { sets.push(k + ' = ?'); vals.push(patch[k]); }
    }
    sets.push('updated_ms = ?'); vals.push(nowMs);
    vals.push(token);
    this.sql.exec('UPDATE subscriptions SET ' + sets.join(', ') + ' WHERE token = ?', ...vals);
  }
  async deleteSubscription(token) {
    this.sql.exec('DELETE FROM watches WHERE token = ?', token);
    this.sql.exec('DELETE FROM subscriptions WHERE token = ?', token);
  }
  async setSubFailCount(token, n) {
    this.sql.exec('UPDATE subscriptions SET fail_count = ? WHERE token = ?', n, token);
  }
  upsertWatch(token, w) {
    this.sql.exec(
      `INSERT INTO watches (token, watch_key, country, mode, query, stop_id, stop_name, dep_id, line, destination,
         sched_ms, sched_iso, threshold_min, snap_time, snap_track, snap_status, snap_delay, snap_cancelled,
         next_check_ms, expires_ms, created_ms)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(token, watch_key) DO UPDATE SET
         country = excluded.country, mode = excluded.mode, query = excluded.query,
         stop_id = excluded.stop_id, stop_name = excluded.stop_name, dep_id = excluded.dep_id,
         line = excluded.line, destination = excluded.destination,
         sched_ms = excluded.sched_ms, sched_iso = excluded.sched_iso, threshold_min = excluded.threshold_min,
         snap_time = excluded.snap_time, snap_track = excluded.snap_track, snap_status = excluded.snap_status,
         snap_delay = excluded.snap_delay, snap_cancelled = excluded.snap_cancelled,
         next_check_ms = excluded.next_check_ms, expires_ms = excluded.expires_ms`,
      token, w.watchKey, w.country, w.mode, w.query, w.stopId, w.stopName, w.depId, w.line, w.destination,
      w.schedMs, w.schedIso, w.thresholdMin, w.snap.time, w.snap.track, w.snap.status, w.snap.delayMin,
      w.snap.cancelled ? 1 : 0, w.nextCheckMs, w.expiresMs, w.nowMs);
  }
  listWatches(token) {
    return this.sql.exec('SELECT * FROM watches WHERE token = ? ORDER BY sched_ms', token).toArray();
  }
  deleteWatchByKey(token, watchKey) {
    const cur = this.sql.exec('DELETE FROM watches WHERE token = ? AND watch_key = ?', token, watchKey);
    return cur.rowsWritten || 0;
  }
  async dueWatches(nowMs, limit) {
    return this.sql.exec(
      `SELECT w.id AS id, w.token AS token, w.watch_key AS watchKey, w.country AS country, w.mode AS mode,
              w.query AS query, w.stop_id AS stopId, w.stop_name AS stopName, w.dep_id AS depId,
              w.line AS line, w.destination AS destination, w.sched_ms AS schedMs, w.sched_iso AS schedIso,
              w.threshold_min AS thresholdMin, w.snap_time AS snapTime, w.snap_track AS snapTrack,
              w.snap_status AS snapStatus, w.snap_delay AS snapDelay, w.snap_cancelled AS snapCancelled,
              w.expires_ms AS expiresMs,
              s.endpoint AS endpoint, s.p256dh AS p256dh, s.auth AS auth, s.lang AS lang,
              s.fail_count AS subFailCount
       FROM watches w JOIN subscriptions s ON s.token = w.token
       WHERE w.next_check_ms <= ? ORDER BY w.next_check_ms LIMIT ?`, nowMs, limit).toArray();
  }
  async saveWatchState(id, state) {
    this.sql.exec(
      'UPDATE watches SET snap_time = ?, snap_track = ?, snap_status = ?, snap_delay = ?, snap_cancelled = ?, next_check_ms = ?, expires_ms = ? WHERE id = ?',
      state.snap.time, state.snap.track, state.snap.status, state.snap.delayMin,
      state.snap.cancelled ? 1 : 0, state.nextCheckMs, state.expiresMs, id);
  }
  async deleteWatch(id) {
    this.sql.exec('DELETE FROM watches WHERE id = ?', id);
  }
  async pruneWatchlessSubscriptions(cutoffMs) {
    const cur = this.sql.exec(
      `DELETE FROM subscriptions WHERE updated_ms < ? AND token NOT IN (SELECT DISTINCT token FROM watches)`,
      cutoffMs);
    return cur.rowsWritten || 0;
  }
  counts() {
    const subs = this.sql.exec('SELECT COUNT(*) AS n FROM subscriptions').toArray()[0].n;
    const watches = this.sql.exec('SELECT COUNT(*) AS n FROM watches').toArray()[0].n;
    return { subscriptions: subs, watches };
  }
}

function watchView(row) {
  return {
    key: row.watch_key,
    country: row.country, mode: row.mode, query: row.query,
    stopId: row.stop_id, stopName: row.stop_name, id: row.dep_id,
    line: row.line, destination: row.destination,
    scheduledTime: row.sched_iso,
    time: row.snap_time, track: row.snap_track, status: row.snap_status,
    delayMin: row.snap_delay, cancelled: !!row.snap_cancelled,
    thresholdMin: row.threshold_min,
    expiresAt: new Date(row.expires_ms).toISOString(),
  };
}

const CORS_ORIGINS = [APP_ORIGIN, 'https://migramus.pages.dev'];

function corsHeaders(request) {
  const origin = request.headers.get('Origin') || '';
  if (!CORS_ORIGINS.includes(origin)) return {};
  return {
    'Access-Control-Allow-Origin': origin,
    'Access-Control-Allow-Methods': 'GET, POST, PATCH, DELETE, OPTIONS',
    'Access-Control-Allow-Headers': 'Authorization, Content-Type',
    'Access-Control-Max-Age': '86400',
    'Vary': 'Origin',
  };
}

function jsonResponse(request, obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { 'Content-Type': 'application/json', ...corsHeaders(request) },
  });
}

function bearerToken(request) {
  const h = request.headers.get('Authorization') || '';
  const m = /^Bearer\s+(.+)$/i.exec(h);
  return m ? m[1].trim() : null;
}

export function validatePushSubscription(ps) {
  if (!ps || typeof ps.endpoint !== 'string' || !ps.keys) return 'subscription.endpoint and subscription.keys are required';
  let url;
  try { url = new URL(ps.endpoint); } catch (e) { return 'subscription.endpoint is not a URL'; }
  if (url.protocol !== 'https:') return 'subscription.endpoint must be https';
  try {
    const pub = b64urlDecode(ps.keys.p256dh || '');
    if (pub.length !== 65 || pub[0] !== 0x04) return 'keys.p256dh must be a 65-byte uncompressed P-256 point';
    const auth = b64urlDecode(ps.keys.auth || '');
    if (auth.length < 16) return 'keys.auth must be at least 16 bytes';
  } catch (e) { return 'keys are not valid base64url'; }
  return null;
}

export function validateWatchSpec(body, nowMs) {
  if (!body || typeof body !== 'object') return 'watch object required';
  for (const f of ['key', 'country', 'mode', 'query', 'id', 'scheduledTime']) {
    if (body[f] === undefined || body[f] === null || body[f] === '') return 'missing field: ' + f;
  }
  if (!LIVE_COUNTRIES.includes(body.country)) return 'country must be one of ' + LIVE_COUNTRIES.join(', ');
  if (!['trains', 'buses'].includes(body.mode)) return 'mode must be trains or buses';
  const schedMs = Date.parse(body.scheduledTime);
  if (!isFinite(schedMs)) return 'scheduledTime is not a valid ISO time';
  if (schedMs < nowMs - 3600 * 1000) return 'scheduledTime is in the past';
  if (body.thresholdMin !== undefined &&
      (!Number.isFinite(body.thresholdMin) || body.thresholdMin < 0 || body.thresholdMin > 120)) {
    return 'thresholdMin must be 0..120';
  }
  return null;
}

export class PushStoreDO {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.db = new SqlDb(ctx.storage.sql);
    ctx.storage.sql.exec(SQL_SCHEMA);
  }

  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname;
    const nowMs = Date.now();
    try {
      if (request.method === 'OPTIONS') {
        return new Response(null, { status: 204, headers: corsHeaders(request) });
      }
      if (path === '/__check' && request.method === 'POST') {
        const vapid = await getOrCreateVapid(this.db);
        const summary = await runCheckCycle(this.db, fetch, nowMs, vapid);
        return jsonResponse(request, { ok: true, ...summary });
      }
      if (path === '/vapid-public-key' && request.method === 'GET') {
        const vapid = await getOrCreateVapid(this.db);
        return jsonResponse(request, { publicKey: vapid.pub });
      }
      if (path === '/status' && request.method === 'GET') {
        const counts = this.db.counts();
        const lastRunRaw = await this.db.getMeta('lastRun');
        return jsonResponse(request, {
          ok: true,
          subscriptions: counts.subscriptions,
          watches: counts.watches,
          pushesSentTotal: await this.db.getCounter('pushesSent'),
          lastRun: lastRunRaw ? JSON.parse(lastRunRaw) : null,
        });
      }
      if (path === '/subscriptions' && request.method === 'POST') {
        const body = await request.json().catch(() => null);
        const err = validatePushSubscription(body && body.subscription);
        if (err) return jsonResponse(request, { error: err }, 400);
        const ps = body.subscription;
        const lang = typeof body.lang === 'string' && body.lang.length <= 8 ? body.lang : 'sv';
        // Same device endpoint re-subscribing: rotate its token and
        // keep its watches reachable only under the new token.
        const existing = this.db.subByEndpoint(ps.endpoint);
        if (existing) {
          await this.db.deleteSubscription(existing.token);
        }
        const token = randomToken();
        this.db.insertSubscription({
          token, endpoint: ps.endpoint, p256dh: ps.keys.p256dh, auth: ps.keys.auth, lang, nowMs,
        });
        return jsonResponse(request, { token }, 201);
      }

      // Everything below needs the subscription's bearer token.
      const meMatch = /^\/subscriptions\/me(\/.*)?$/.exec(path);
      if (meMatch) {
        const token = bearerToken(request);
        const sub = token ? this.db.subByToken(token) : null;
        if (!sub) return jsonResponse(request, { error: 'unknown subscription token' }, 401);
        const rest = meMatch[1] || '';

        if (rest === '' && request.method === 'GET') {
          return jsonResponse(request, {
            lang: sub.lang,
            createdAt: new Date(sub.created_ms).toISOString(),
            watches: this.db.listWatches(token).map(watchView),
          });
        }
        if (rest === '' && request.method === 'PATCH') {
          const body = await request.json().catch(() => null);
          if (!body || typeof body.lang !== 'string' || body.lang.length > 8) {
            return jsonResponse(request, { error: 'lang required' }, 400);
          }
          this.db.updateSubscription(token, { lang: body.lang }, nowMs);
          return jsonResponse(request, { ok: true, lang: body.lang });
        }
        if (rest === '' && request.method === 'DELETE') {
          await this.db.deleteSubscription(token);
          return jsonResponse(request, { ok: true });
        }
        if (rest === '/watches' && request.method === 'POST') {
          const body = await request.json().catch(() => null);
          const err = validateWatchSpec(body, nowMs);
          if (err) return jsonResponse(request, { error: err }, 400);
          const schedMs = Date.parse(body.scheduledTime);
          const effMs = Date.parse(body.time || body.scheduledTime);
          const base = isFinite(effMs) ? effMs : schedMs;
          const w = {
            watchKey: String(body.key),
            country: body.country, mode: body.mode, query: String(body.query),
            stopId: body.stopId || null, stopName: body.stopName || null,
            depId: String(body.id), line: body.line || null, destination: body.destination || null,
            schedMs, schedIso: new Date(schedMs).toISOString(),
            thresholdMin: body.thresholdMin === undefined ? DEFAULT_THRESHOLD_MIN : Math.round(body.thresholdMin),
            snap: {
              time: body.time || body.scheduledTime, track: body.track || null,
              status: body.status || null, delayMin: body.delayMin || 0, cancelled: !!body.cancelled,
            },
            nextCheckMs: nowMs, // picked up by the next cron run
            expiresMs: Math.min(base + EXPIRY_GRACE_MS + 3 * 3600 * 1000, schedMs + EXPIRY_HARD_CAP_MS),
            nowMs,
          };
          // Expiry is "effective time + grace", but the effective
          // time moves with delays; the stored expiry is a first
          // bound and the checker retires a watch once its (possibly
          // delayed) time has passed by the same grace. The +3 h
          // slack above keeps a heavily delayed departure watchable.
          if (w.expiresMs <= nowMs) return jsonResponse(request, { error: 'departure already passed' }, 400);
          this.db.upsertWatch(token, w);
          const stored = this.db.listWatches(token).find((r) => r.watch_key === w.watchKey);
          return jsonResponse(request, { watch: watchView(stored) }, 201);
        }
        if (rest.startsWith('/watches/') && request.method === 'DELETE') {
          const key = decodeURIComponent(rest.slice('/watches/'.length));
          const n = this.db.deleteWatchByKey(token, key);
          return jsonResponse(request, { ok: true, removed: n });
        }
        if (rest === '/test-push' && request.method === 'POST') {
          const vapid = await getOrCreateVapid(this.db);
          const s = fallbackStrings(sub.lang);
          const payload = {
            type: 'test', v: 1, lang: sub.lang,
            title: 'Reskoll', body: s.test,
          };
          const status = await sendPush(fetch, sub, payload, vapid, null, nowMs);
          if (status === 404 || status === 410) {
            await this.db.deleteSubscription(token);
            return jsonResponse(request, { error: 'push subscription is gone at the push service; re-subscribe', pushStatus: status }, 410);
          }
          return jsonResponse(request, { ok: status >= 200 && status < 300, pushStatus: status });
        }
        return jsonResponse(request, { error: 'not found' }, 404);
      }
      return jsonResponse(request, { error: 'not found' }, 404);
    } catch (e) {
      return jsonResponse(request, { error: 'internal: ' + (e && e.message ? e.message : String(e)) }, 500);
    }
  }
}

// ----------------------------------------------------------------
// Worker entry points. Everything routes to the single DO instance
// (API calls are rare; the cron does the heavy lifting inside the
// DO, where the data lives).

export default {
  async fetch(request, env) {
    const stub = env.PUSH_STORE.get(env.PUSH_STORE.idFromName('reskoll-push-global'));
    return stub.fetch(request);
  },
  async scheduled(event, env, ctx) {
    const stub = env.PUSH_STORE.get(env.PUSH_STORE.idFromName('reskoll-push-global'));
    ctx.waitUntil(stub.fetch('https://reskoll-push.internal/__check', { method: 'POST' }));
  },
};
