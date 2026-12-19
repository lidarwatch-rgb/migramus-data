// larmkoll-push — standalone Cloudflare Worker that sends a
// Web Push the minute Polisen publishes a new event in a city a user
// follows. This is the "faster than the newspapers" core: newspapers
// watch the same register and add editorial delay; this worker polls
// the register every minute and pushes on publication.
//
// Cloned pattern: Reskoll's reskoll-push worker (same VAPID
// self-provisioning, same SQLite Durable Object storage design, same
// RFC 8291/8292 crypto on WebCrypto, no dependencies). What differs is
// the watched thing: not departures but police-register events, and
// the subscription shape (cities + optional types instead of watches).
//
// DESIGN / QUOTA DISCIPLINE:
// - ONE Durable Object (SQLite) holds subscriptions, per-subscription
//   event watermarks, the VAPID keypair and counters. Single-writer:
//   the cron and the API can never race. KV rejected for the same
//   reason as in Reskoll (1,000 writes/day free tier).
// - Cron every 1 minute (1,440 runs/day). Each run = 1 Worker
//   invocation + 1 DO request + 1 fetch of polisen.se/api/events +
//   at most MAX_PUSHES_PER_RUN push sends. DO requests: 1,440/day
//   = 1.4% of the 100k free budget. SQLite writes: a watermark row
//   only for subscriptions that actually had new candidate events,
//   plus one meta row per run — a few thousand/day worst case,
//   far under the 100k rows/day budget.
// - Why 1 minute and not 2 or 5: freshness IS the product. The cost
//   of */1 over */2 is 720 extra DO requests/day (0.7% of budget).
// - Diffs are by register id (ids grow monotonically with
//   publication): a subscription is notified about events with
//   id > its watermark whose parsed city folded-matches one of its
//   cities and whose type passes its type filter. A fresh
//   subscription's watermark starts at the current feed maximum —
//   nobody gets a backlog flood.
// - Subscriptions that answer 404/410 at the push service are
//   deleted. Facts in pushes are Polisen's own (type, city, summary
//   snippet) — the worker adds no claims of its own.
// - Morning digest: a follow entry may carry digest:true. Once a
//   day after 07:00 Europe/Stockholm the same cron also runs
//   runDigestCycle, which sends one summary push per digest city
//   about the night (22:00–07:00 publications) — or nothing at all
//   on a quiet night. Exactly-once per day via last_digest_date.
// - VAPID keys are generated INSIDE the Durable Object on first use;
//   the private key never leaves it. No dashboard secrets.
// - No accounts, no email addresses: an anonymous push endpoint plus
//   a random bearer token the device keeps.
//
// Deploy: Workers Builds git-connect (Petri-gated) — see README.md.

const APP_ORIGINS = [
  'https://larmkoll.pages.dev', // the Pages project, once created
  'http://localhost:8788',            // local prototype serving
  'http://127.0.0.1:8788',
];
const CONTACT_URI = 'https://larmkoll-push.lidarwatch.workers.dev/';
const CHECKER_UA = 'Larmkoll push checker (+https://polisen.se/aktuellt/handelser/)';
const POLICE_API_URL = 'https://polisen.se/api/events';
const MAX_PUSHES_PER_RUN = 40;
const MAX_PUSHES_PER_SUB_PER_RUN = 5;
const MAX_SUBS_PER_RUN = 500;
const MAX_CITIES_PER_SUB = 20;
const MAX_TYPES_PER_SUB = 40;
const SUMMARY_SNIPPET = 140;

// ----------------------------------------------------------------
// base64url + byte helpers (verbatim from reskoll-push)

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
// HKDF pieces (RFC 5869, single expand block) on HMAC-SHA-256.

async function hmacSha256(keyBytes, dataBytes) {
  const key = await crypto.subtle.importKey('raw', keyBytes, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  return new Uint8Array(await crypto.subtle.sign('HMAC', key, dataBytes));
}

async function hkdfExpand(prk, info, length) {
  const block = await hmacSha256(prk, concatBytes(info, new Uint8Array([1])));
  return block.slice(0, length);
}

// ----------------------------------------------------------------
// VAPID (RFC 8292) — keypair generated inside the DO, private key
// never leaves it; only the public key is served.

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
    // RFC 8292 contact: an https URI, never an email address.
    sub: CONTACT_URI,
  };
  const signingInput =
    b64urlEncode(textEnc.encode(JSON.stringify(header))) + '.' +
    b64urlEncode(textEnc.encode(JSON.stringify(payload)));
  const key = await crypto.subtle.importKey(
    'jwk', vapid.jwk, { name: 'ECDSA', namedCurve: 'P-256' }, false, ['sign']);
  const sig = await crypto.subtle.sign(
    { name: 'ECDSA', hash: 'SHA-256' }, key, textEnc.encode(signingInput));
  return signingInput + '.' + b64urlEncode(new Uint8Array(sig));
}

// ----------------------------------------------------------------
// Web Push payload encryption (RFC 8291, aes128gcm).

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
  const record = concatBytes(payloadBytes, new Uint8Array([0x02]));
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt(
    { name: 'AES-GCM', iv: nonce, tagLength: 128 }, aesKey, record));

  const header = new Uint8Array(16 + 4 + 1 + 65);
  header.set(salt, 0);
  new DataView(header.buffer).setUint32(16, 4096, false);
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

// ----------------------------------------------------------------
// Police register parsing — a compact mirror of the app's canonical
// parser (functions/_lib/events-core.js). Only what the diff needs:
// the event's city and type. A title that does not match the pattern
// yields city=null and can never match a city follow (no guessing).
// The test suite cross-checks this parser against the canonical one
// on the same recorded fixtures.

export function foldName(s) {
  return String(s || '')
    .toLowerCase()
    .replace(/[åä]/g, 'a')
    .replace(/ö/g, 'o')
    .replace(/[éèê]/g, 'e')
    .replace(/ü/g, 'u')
    .replace(/\s+/g, ' ')
    .trim();
}

const NAME_RE = /^(\d{1,2})\s+([a-zåäö]+)\s+(\d{1,2})\.(\d{2}),\s+(.+),\s*([^,]+)$/i;

// "2026-12-18 8:36:12 +01:00" -> epoch ms. The register does NOT
// zero-pad the hour, so the fields accept 1–2 digits and are padded
// before Date.parse (same handling as the canonical parser).
const DATETIME_RE = /^(\d{4})-(\d{2})-(\d{2})[ ](\d{1,2}):(\d{1,2}):(\d{1,2})\s*([+-]\d{2}:\d{2})?$/;

export function parsePublishedMs(raw) {
  if (typeof raw !== 'string') return null;
  const m = DATETIME_RE.exec(raw.trim());
  if (!m) return null;
  const p2 = (x) => String(parseInt(x, 10)).padStart(2, '0');
  const t = Date.parse(`${m[1]}-${m[2]}-${m[3]}T${p2(m[4])}:${p2(m[5])}:${p2(m[6])}${m[7] || '+01:00'}`);
  return isFinite(t) ? t : null;
}

export function parseRegisterEvent(raw) {
  if (!raw || !Number.isFinite(raw.id) || typeof raw.name !== 'string') return null;
  const m = NAME_RE.exec(raw.name.trim());
  const city = m ? m[6].trim() : null;
  const type = (typeof raw.type === 'string' && raw.type) || (m ? m[5].trim() : null);
  if (!type) return null;
  return {
    id: raw.id,
    city,
    // The register's location.name is the COUNTY (same field the
    // canonical parser exposes as `county` in events-core.js).
    county: raw.location && typeof raw.location.name === 'string' ? raw.location.name : null,
    type,
    summary: typeof raw.summary === 'string' ? raw.summary : '',
    publishedMs: parsePublishedMs(raw.datetime),
  };
}

// ----------------------------------------------------------------
// Filter groups — an EXACT mirror of the app's feed-utils.js
// groupForType (same GROUP_RULES, same order, same folded substring
// matching), so a follow entry's `groups` filter means precisely
// what the app's filter chips mean. Order matters and is deliberate:
// - Brand before Brott, because "brand" itself contains the rån
//   keyword "ran" (b-RAN-d) — "Brand" and "Mordbrand" are fires,
//   never robberies.
// - Trafik before Brott, because "Rattfylleri" (drunk driving,
//   caught in traffic) also contains the Brott keyword "fylleri"
//   (plain "Fylleri" — public drunkenness — IS a Brott).
// 'vag' is a valid group id in follow entries (reserved for road
// traffic data in the app) but no police-register type maps to it,
// so groupForType never returns it.

export const GROUP_IDS = ['brott', 'brand', 'trafik', 'ovrigt', 'vag'];

const GROUP_RULES = [
  ['brand', ['brand', 'raddningsinsats']],
  ['trafik', ['trafik', 'rattfylleri']],
  ['brott', [
    'misshandel', 'ran', 'stold', 'inbrott', 'narkotika', 'vapen',
    'mord', 'drap', 'bedrageri', 'haleri', 'skadegorelse', 'olaga',
    'hets', 'ofredande', 'brak', 'vald', 'farligt foremal',
    'overfall', 'antraffat', 'fylleri',
  ]],
];

export function groupForType(type) {
  const t = foldName(type);
  if (!t) return 'ovrigt';
  for (const [groupId, keywords] of GROUP_RULES) {
    for (const kw of keywords) if (t.includes(kw)) return groupId;
  }
  return 'ovrigt';
}

export function eventMatchesSub(ev, citiesFolded, types) {
  if (!ev.city) return false;
  if (!citiesFolded.has(foldName(ev.city))) return false;
  if (types && types.length && !types.includes(ev.type)) return false;
  return true;
}

// ----------------------------------------------------------------
// Follow entries v3. An entry is { name, kind?, groups?, quiet?,
// digest?, county? }:
// - kind 'city' (the default) matches on the folded parsed city, as
//   always; kind 'county' matches when the event's county (the
//   register's location.name) equals the entry name exactly.
// - groups, when present and non-empty, restricts THIS entry to
//   events whose groupForType(type) is listed. Absent/empty = all.
// - quiet:true marks the entry for quiet hours (see below).
// The legacy per-subscription `types` filter still applies globally,
// on top of every entry.

export function entryKind(entry) {
  return entry && entry.kind === 'county' ? 'county' : 'city';
}

export function entryMatchesEvent(entry, ev) {
  if (!entry || typeof entry.name !== 'string' || !entry.name) return false;
  if (entryKind(entry) === 'county') {
    if (!ev.county || ev.county !== entry.name) return false;
  } else {
    if (!ev.city || foldName(ev.city) !== foldName(entry.name)) return false;
  }
  if (Array.isArray(entry.groups) && entry.groups.length) {
    if (!entry.groups.includes(groupForType(ev.type))) return false;
  }
  return true;
}

// ----------------------------------------------------------------
// Quiet hours: 23:00–06:00 Europe/Stockholm. During them, an event
// that matches a subscription ONLY through quiet:true entries is
// held (no push) unless it is major. Held events are deliberately
// processed — the watermark advances past them exactly as for
// non-matching events; they are not retried when quiet hours end.
// Note: held events published 22:00–07:00 still surface in the
// morning digest (the digest reads the register window itself), so
// a quiet+digest user loses nothing.
//
// "Major" is deliberately conservative — a short, explicit list:
// any fire (group 'brand'), or a folded type mentioning murder,
// manslaughter, an explosion or a shooting. Anything not clearly
// major is treated as minor and held.

const MAJOR_TYPE_KEYWORDS = ['mord', 'drap', 'explosion', 'skottlossning'];

export function isMajorEvent(ev) {
  if (!ev) return false;
  if (groupForType(ev.type) === 'brand') return true;
  const t = foldName(ev.type);
  return MAJOR_TYPE_KEYWORDS.some((kw) => t.includes(kw));
}

export function isQuietHour(nowMs) {
  const hour = stockholmParts(nowMs).hour;
  return hour >= 23 || hour < 6;
}

export function buildEventPayload(ev, entry) {
  const snippet = ev.summary.length > SUMMARY_SNIPPET
    ? ev.summary.slice(0, SUMMARY_SNIPPET - 1).trimEnd() + '…'
    : ev.summary;
  const isCounty = entryKind(entry) === 'county';
  const place = ev.city || (isCounty ? entry.name : ev.city);
  return {
    type: 'police_event',
    v: 1,
    eventId: ev.id,
    city: ev.city,
    eventType: ev.type,
    title: ev.type + ' i ' + place,
    body: snippet,
    url: isCounty
      ? '/?county=' + encodeURIComponent(entry.name)
      : '/?city=' + encodeURIComponent(ev.city),
  };
}

// ----------------------------------------------------------------
// The checker. One run: fetch the register once, diff per
// subscription by id watermark, push what is new and matching.
// A subscription's watermark advances only past events that were
// fully processed for it (sent, or not matching) — a capped run
// defers the rest to the next minute instead of dropping them.

export async function runCheckCycle(db, fetchImpl, nowMs, vapid) {
  const summary = { subs: 0, candidates: 0, matched: 0, held: 0, pushes: 0, deadSubs: 0, deferred: 0, errors: 0, feedEvents: 0 };
  const quietNow = isQuietHour(nowMs);

  let rawFeed = null;
  try {
    const resp = await fetchImpl(POLICE_API_URL, {
      headers: { 'User-Agent': CHECKER_UA, 'Accept': 'application/json' },
    });
    if (resp && resp.status === 200) {
      const data = await resp.json();
      if (Array.isArray(data)) rawFeed = data;
    }
  } catch (e) { /* register unreachable: no news this minute */ }
  if (!rawFeed) {
    summary.errors++;
    await db.setMeta('lastRun', JSON.stringify({ at: new Date(nowMs).toISOString(), ...summary }));
    return summary;
  }

  const events = [];
  for (const raw of rawFeed) {
    const ev = parseRegisterEvent(raw);
    if (ev) events.push(ev);
  }
  events.sort((a, b) => a.id - b.id); // oldest first: pushes arrive in order
  summary.feedEvents = events.length;
  const feedMaxId = events.length ? events[events.length - 1].id : 0;
  if (feedMaxId) await db.setMeta('feedMaxId', String(feedMaxId));

  const subs = await db.listSubscriptions(MAX_SUBS_PER_RUN);
  summary.subs = subs.length;
  let pushesSent = 0;

  for (const sub of subs) {
    // First-ever run for this subscription: start at the feed's
    // current maximum. Nobody is flooded with the backlog.
    if (!sub.watermark) {
      if (feedMaxId) await db.setWatermark(sub.token, feedMaxId);
      continue;
    }
    const entries = sub.cities || [];
    const types = sub.types || [];
    let watermark = sub.watermark;
    let subPushes = 0;
    let subGone = false;

    for (const ev of events) {
      if (ev.id <= sub.watermark) continue;
      if (ev.id <= watermark) continue;
      summary.candidates++;
      // Entry-based matching: at least one follow entry must match
      // (place + the entry's groups), and the legacy per-sub types
      // filter must pass.
      if (types.length && !types.includes(ev.type)) { watermark = ev.id; continue; }
      const matching = entries.filter((e) => entryMatchesEvent(e, ev));
      if (!matching.length) { watermark = ev.id; continue; }
      summary.matched++;
      // Quiet hours: if every matching entry is quiet and the event
      // is not major, it is held — processed (watermark advances)
      // but never pushed. A single non-quiet matching entry, or a
      // major event, pushes normally.
      const pushable = (quietNow && !isMajorEvent(ev))
        ? matching.filter((e) => e.quiet !== true)
        : matching;
      if (!pushable.length) { summary.held++; watermark = ev.id; continue; }
      if (pushesSent >= MAX_PUSHES_PER_RUN || subPushes >= MAX_PUSHES_PER_SUB_PER_RUN) {
        summary.deferred++;
        break; // watermark stays before this event; retried next minute
      }
      const status = await sendPush(fetchImpl, sub, buildEventPayload(ev, pushable[0]), vapid, 'ev' + ev.id, nowMs);
      pushesSent++;
      subPushes++;
      if (status === 404 || status === 410) {
        await db.deleteSubscription(sub.token);
        summary.deadSubs++;
        subGone = true;
        break;
      }
      if (status >= 200 && status < 300) {
        summary.pushes++;
        watermark = ev.id;
      } else {
        summary.errors++;
        break; // transient failure: keep the watermark, retry next minute
      }
    }
    if (!subGone && watermark !== sub.watermark) {
      await db.setWatermark(sub.token, watermark);
    }
  }

  if (summary.pushes) await db.addToCounter('pushesSent', summary.pushes);
  await db.setMeta('lastRun', JSON.stringify({ at: new Date(nowMs).toISOString(), ...summary }));
  return summary;
}

// ----------------------------------------------------------------
// The morning digest ("Morgonsammanfattning 07:00"). A follow entry
// may carry digest:true for a city; once a day, when Europe/Stockholm
// passes 07:00, each such subscription gets ONE push per digest city
// summarising the night — events Polisen published 22:00–07:00 local:
// "I natt i {stad}: N händelser" + the up-to-3 most frequent types.
// A quiet night sends NOTHING (no spam) but still counts as done.
// Exactly-once per subscription per day is guarded by the
// last_digest_date column: it is written only after every digest
// city of the subscription was processed without failure, so a
// transient error defers the digest to the next minute instead of
// dropping or duplicating it. The per-city register query
// (?locationName=) is used rather than the national feed because the
// national 500 may not reach back over a whole busy night; results
// are still fold-matched locally on the parsed city, so county
// summaries never leak into a city digest. The subscription's type
// filter applies to digests exactly as it does to alarms.

const MAX_DIGEST_PUSHES_PER_RUN = 40;
const MAX_DIGEST_FETCHES_PER_RUN = 60;
const DIGEST_HOUR = 7;       // 07:00 Europe/Stockholm
const NIGHT_START_HOUR = 22; // night window opens 22:00 the day before

export function stockholmParts(nowMs) {
  const dtf = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Europe/Stockholm', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
  });
  const out = {};
  for (const p of dtf.formatToParts(new Date(nowMs))) out[p.type] = p.value;
  return {
    year: parseInt(out.year, 10), month: parseInt(out.month, 10), day: parseInt(out.day, 10),
    hour: parseInt(out.hour, 10), minute: parseInt(out.minute, 10),
  };
}

function stockholmOffsetMs(atMs) {
  const d = new Date(atMs);
  const asLocal = new Date(d.toLocaleString('en-US', { timeZone: 'Europe/Stockholm' }));
  const asUtc = new Date(d.toLocaleString('en-US', { timeZone: 'UTC' }));
  return asLocal.getTime() - asUtc.getTime();
}

// Epoch ms for a Stockholm wall-clock time (the offset iteration
// keeps it right across DST changes).
export function stockholmWallToUtcMs(year, month, day, hour, minute) {
  let guess = Date.UTC(year, month - 1, day, hour, minute || 0);
  for (let i = 0; i < 2; i++) {
    guess = Date.UTC(year, month - 1, day, hour, minute || 0) - stockholmOffsetMs(guess);
  }
  return guess;
}

function dateStrOf(year, month, day) {
  return year + '-' + String(month).padStart(2, '0') + '-' + String(day).padStart(2, '0');
}

// The digest for Stockholm-date (year, month, day): its night window
// and whether `nowMs` is at/after the 07:00 send time.
export function digestWindow(nowMs) {
  const p = stockholmParts(nowMs);
  const digestDate = dateStrOf(p.year, p.month, p.day);
  const prev = new Date(Date.UTC(p.year, p.month - 1, p.day) - 86400000);
  const startMs = stockholmWallToUtcMs(prev.getUTCFullYear(), prev.getUTCMonth() + 1, prev.getUTCDate(), NIGHT_START_HOUR, 0);
  const endMs = stockholmWallToUtcMs(p.year, p.month, p.day, DIGEST_HOUR, 0);
  return { digestDate, startMs, endMs, due: nowMs >= endMs };
}

export function buildDigestPayload(cityName, nightEvents, digestDate, kind) {
  const counts = new Map();
  for (const ev of nightEvents) counts.set(ev.type, (counts.get(ev.type) || 0) + 1);
  const top = [...counts.entries()].sort((a, b) => b[1] - a[1]).slice(0, 3);
  const examples = top.map(([type, n]) => (n > 1 ? n + '× ' + type : type)).join(' · ');
  const n = nightEvents.length;
  return {
    type: 'morning_digest',
    v: 1,
    city: cityName,
    title: `I natt i ${cityName}: ${n} händelse${n === 1 ? '' : 'r'}`,
    body: examples,
    url: (kind === 'county' ? '/?county=' : '/?city=') + encodeURIComponent(cityName),
    digestDate,
  };
}

export async function runDigestCycle(db, fetchImpl, nowMs, vapid) {
  const summary = { due: false, subs: 0, cities: 0, pushes: 0, quiet: 0, deadSubs: 0, deferred: 0, errors: 0 };
  const win = digestWindow(nowMs);
  summary.due = win.due;
  if (!win.due) return summary;

  const subs = await db.listSubscriptions(MAX_SUBS_PER_RUN);
  let pushesSent = 0;
  let fetchesUsed = 0;

  for (const sub of subs) {
    const digestCities = (sub.cities || []).filter((c) => c && c.digest === true && typeof c.name === 'string');
    if (!digestCities.length) continue;
    if (sub.lastDigestDate === win.digestDate) continue; // exactly-once guard
    summary.subs++;
    if (pushesSent >= MAX_DIGEST_PUSHES_PER_RUN || fetchesUsed >= MAX_DIGEST_FETCHES_PER_RUN) {
      summary.deferred++; // unmarked: a later minute picks it up
      continue;
    }
    const types = sub.types || [];
    let subFailed = false;
    let subGone = false;

    for (const city of digestCities) {
      if (fetchesUsed >= MAX_DIGEST_FETCHES_PER_RUN) { subFailed = true; break; }
      fetchesUsed++;
      summary.cities++;
      let nightEvents = null;
      try {
        const resp = await fetchImpl(POLICE_API_URL + '?locationName=' + encodeURIComponent(city.name), {
          headers: { 'User-Agent': CHECKER_UA, 'Accept': 'application/json' },
        });
        if (resp && resp.status === 200) {
          const data = await resp.json();
          if (Array.isArray(data)) {
            // City entries fold-match on the parsed city, as always;
            // county entries match on the parsed county exactly.
            // The entry's groups filter applies on top of the
            // subscription's legacy types filter. (Quiet does not
            // affect the digest: it sends at 07:00, outside quiet
            // hours.)
            const folded = foldName(city.name);
            const isCounty = entryKind(city) === 'county';
            nightEvents = [];
            for (const raw of data) {
              const ev = parseRegisterEvent(raw);
              if (!ev) continue;
              if (isCounty ? ev.county !== city.name : (!ev.city || foldName(ev.city) !== folded)) continue;
              if (ev.publishedMs === null || ev.publishedMs < win.startMs || ev.publishedMs >= win.endMs) continue;
              if (types.length && !types.includes(ev.type)) continue;
              if (Array.isArray(city.groups) && city.groups.length && !city.groups.includes(groupForType(ev.type))) continue;
              nightEvents.push(ev);
            }
          }
        }
      } catch (e) { /* register unreachable for this city */ }
      if (!nightEvents) { summary.errors++; subFailed = true; break; }
      if (!nightEvents.length) { summary.quiet++; continue; } // quiet night: no spam
      if (pushesSent >= MAX_DIGEST_PUSHES_PER_RUN) { subFailed = true; break; }
      const payload = buildDigestPayload(city.name, nightEvents, win.digestDate, entryKind(city));
      const status = await sendPush(fetchImpl, sub, payload, vapid,
        'digest-' + win.digestDate + '-' + foldName(city.name), nowMs);
      pushesSent++;
      if (status === 404 || status === 410) {
        await db.deleteSubscription(sub.token);
        summary.deadSubs++;
        subGone = true;
        break;
      }
      if (status >= 200 && status < 300) {
        summary.pushes++;
      } else {
        summary.errors++;
        subFailed = true; // transient: keep the date unmarked, retry next minute
        break;
      }
    }
    if (!subGone && !subFailed) {
      await db.setLastDigestDate(sub.token, win.digestDate);
    }
  }

  if (summary.pushes) await db.addToCounter('digestsSent', summary.pushes);
  return summary;
}

// ----------------------------------------------------------------
// Storage: one SQLite-backed Durable Object ("global" instance) —
// the reskoll-push design. SQLite over KV: the free tier's KV write
// budget cannot carry watermark updates; SQLite DO storage can.

const SQL_SCHEMA = `
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS subscriptions (
  token TEXT PRIMARY KEY,
  endpoint TEXT UNIQUE NOT NULL,
  p256dh TEXT NOT NULL,
  auth TEXT NOT NULL,
  cities TEXT NOT NULL DEFAULT '[]',
  types TEXT NOT NULL DEFAULT '[]',
  watermark INTEGER NOT NULL DEFAULT 0,
  last_digest_date TEXT,
  created_ms INTEGER NOT NULL,
  updated_ms INTEGER NOT NULL,
  fail_count INTEGER NOT NULL DEFAULT 0
);
`;

function parseJsonArray(text) {
  try {
    const v = JSON.parse(text || '[]');
    return Array.isArray(v) ? v : [];
  } catch (e) { return []; }
}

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
    return rows.length ? subRow(rows[0]) : null;
  }
  subByEndpoint(endpoint) {
    const rows = this.sql.exec('SELECT * FROM subscriptions WHERE endpoint = ?', endpoint).toArray();
    return rows.length ? subRow(rows[0]) : null;
  }
  insertSubscription(rec) {
    this.sql.exec(
      'INSERT INTO subscriptions (token, endpoint, p256dh, auth, cities, types, watermark, created_ms, updated_ms, fail_count) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)',
      rec.token, rec.endpoint, rec.p256dh, rec.auth,
      JSON.stringify(rec.cities || []), JSON.stringify(rec.types || []),
      rec.watermark || 0, rec.nowMs, rec.nowMs);
  }
  updateFollows(token, cities, types, nowMs) {
    this.sql.exec(
      'UPDATE subscriptions SET cities = ?, types = ?, updated_ms = ? WHERE token = ?',
      JSON.stringify(cities || []), JSON.stringify(types || []), nowMs, token);
  }
  async deleteSubscription(token) {
    this.sql.exec('DELETE FROM subscriptions WHERE token = ?', token);
  }
  async setWatermark(token, watermark) {
    this.sql.exec('UPDATE subscriptions SET watermark = ? WHERE token = ?', watermark, token);
  }
  async setLastDigestDate(token, dateStr) {
    this.sql.exec('UPDATE subscriptions SET last_digest_date = ? WHERE token = ?', dateStr, token);
  }
  async listSubscriptions(limit) {
    return this.sql.exec('SELECT * FROM subscriptions ORDER BY updated_ms ASC LIMIT ?', limit)
      .toArray().map(subRow);
  }
  counts() {
    const subs = this.sql.exec('SELECT COUNT(*) AS n FROM subscriptions').toArray()[0].n;
    return { subscriptions: subs };
  }
}

function subRow(row) {
  return {
    token: row.token,
    endpoint: row.endpoint,
    p256dh: row.p256dh,
    auth: row.auth,
    cities: parseJsonArray(row.cities),
    types: parseJsonArray(row.types),
    watermark: row.watermark || 0,
    lastDigestDate: row.last_digest_date || null,
    createdMs: row.created_ms,
    updatedMs: row.updated_ms,
    failCount: row.fail_count || 0,
  };
}

function subView(sub) {
  return {
    cities: sub.cities,
    types: sub.types,
    createdAt: new Date(sub.createdMs).toISOString(),
  };
}

// ----------------------------------------------------------------
// HTTP surface (all inside the DO, like reskoll-push)

function corsHeaders(request) {
  const origin = request.headers.get('Origin') || '';
  if (!APP_ORIGINS.includes(origin)) return {};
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

export function validateFollows(body) {
  if (!body || typeof body !== 'object') return 'body required';
  const cities = body.cities === undefined ? [] : body.cities;
  const types = body.types === undefined ? [] : body.types;
  if (!Array.isArray(cities) || cities.length > MAX_CITIES_PER_SUB) {
    return 'cities must be an array of at most ' + MAX_CITIES_PER_SUB;
  }
  for (const c of cities) {
    if (!c || typeof c.name !== 'string' || !c.name || c.name.length > 60) return 'each city needs a name (<= 60 chars)';
    if (c.county !== undefined && (typeof c.county !== 'string' || c.county.length > 60)) return 'city.county must be a string (<= 60 chars)';
    if (c.digest !== undefined && typeof c.digest !== 'boolean') return 'city.digest must be a boolean when present';
    if (c.kind !== undefined && c.kind !== 'city' && c.kind !== 'county') return 'city.kind must be "city" or "county" when present';
    if (c.groups !== undefined) {
      if (!Array.isArray(c.groups) || c.groups.length > 5) return 'city.groups must be an array of at most 5 group ids';
      for (const g of c.groups) {
        if (typeof g !== 'string' || !GROUP_IDS.includes(g)) return 'city.groups entries must be group ids (brott, brand, trafik, ovrigt, vag)';
      }
    }
    if (c.quiet !== undefined && typeof c.quiet !== 'boolean') return 'city.quiet must be a boolean when present';
  }
  if (!Array.isArray(types) || types.length > MAX_TYPES_PER_SUB) {
    return 'types must be an array of at most ' + MAX_TYPES_PER_SUB;
  }
  for (const t of types) {
    if (typeof t !== 'string' || !t || t.length > 60) return 'each type must be a string (<= 60 chars)';
  }
  return null;
}

export class HandelsePushDO {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.db = new SqlDb(ctx.storage.sql);
    ctx.storage.sql.exec(SQL_SCHEMA);
    // Migration for Durable Objects created before the morning
    // digest existed: CREATE TABLE IF NOT EXISTS does not add
    // columns to an existing table. On a fresh database the column
    // is already there and the ALTER fails — that failure is the
    // "already migrated" signal and is ignored.
    try {
      ctx.storage.sql.exec('ALTER TABLE subscriptions ADD COLUMN last_digest_date TEXT');
    } catch (e) { /* column already present */ }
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
        const digest = await runDigestCycle(this.db, fetch, nowMs, vapid);
        return jsonResponse(request, { ok: true, ...summary, digest });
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
          pushesSentTotal: await this.db.getCounter('pushesSent'),
          digestsSentTotal: await this.db.getCounter('digestsSent'),
          feedMaxId: parseInt((await this.db.getMeta('feedMaxId')) || '0', 10) || 0,
          lastRun: lastRunRaw ? JSON.parse(lastRunRaw) : null,
        });
      }
      if (path === '/subscriptions' && request.method === 'POST') {
        const body = await request.json().catch(() => null);
        const err = validatePushSubscription(body && body.subscription) || validateFollows(body || {});
        if (err) return jsonResponse(request, { error: err }, 400);
        const ps = body.subscription;
        // Same device endpoint re-subscribing: rotate its token.
        const existing = this.db.subByEndpoint(ps.endpoint);
        if (existing) await this.db.deleteSubscription(existing.token);
        const feedMaxId = parseInt((await this.db.getMeta('feedMaxId')) || '0', 10) || 0;
        const token = randomToken();
        this.db.insertSubscription({
          token, endpoint: ps.endpoint, p256dh: ps.keys.p256dh, auth: ps.keys.auth,
          cities: body.cities || [], types: body.types || [],
          watermark: feedMaxId, // start at "now": no backlog flood
          nowMs,
        });
        return jsonResponse(request, { token }, 201);
      }

      const meMatch = /^\/subscriptions\/me(\/.*)?$/.exec(path);
      if (meMatch) {
        const token = bearerToken(request);
        const sub = token ? this.db.subByToken(token) : null;
        if (!sub) return jsonResponse(request, { error: 'unknown subscription token' }, 401);
        const rest = meMatch[1] || '';

        if (rest === '' && request.method === 'GET') {
          return jsonResponse(request, subView(sub));
        }
        if (rest === '' && request.method === 'PATCH') {
          const body = await request.json().catch(() => null);
          const err = validateFollows(body || {});
          if (err) return jsonResponse(request, { error: err }, 400);
          this.db.updateFollows(token,
            body.cities === undefined ? sub.cities : body.cities,
            body.types === undefined ? sub.types : body.types,
            nowMs);
          return jsonResponse(request, { ok: true, ...subView(this.db.subByToken(token)) });
        }
        if (rest === '' && request.method === 'DELETE') {
          await this.db.deleteSubscription(token);
          return jsonResponse(request, { ok: true });
        }
        if (rest === '/test-push' && request.method === 'POST') {
          const vapid = await getOrCreateVapid(this.db);
          const payload = {
            type: 'test', v: 1,
            title: 'Larmkoll',
            body: 'Testlarm — push fungerar. Du får nu larm när Polisen publicerar händelser i städerna du följer.',
            url: '/',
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
// (API calls are rare; the cron does the heavy lifting inside the DO,
// where the data lives).

export default {
  async fetch(request, env) {
    const stub = env.PUSH_STORE.get(env.PUSH_STORE.idFromName('larmkoll-push-global'));
    return stub.fetch(request);
  },
  async scheduled(event, env, ctx) {
    const stub = env.PUSH_STORE.get(env.PUSH_STORE.idFromName('larmkoll-push-global'));
    ctx.waitUntil(stub.fetch('https://larmkoll-push.internal/__check', { method: 'POST' }));
  },
};
