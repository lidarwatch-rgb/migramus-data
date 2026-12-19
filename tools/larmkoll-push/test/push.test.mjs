// Local tests for larmkoll-push (node --test test/).
// The push service is mocked, but the cryptography is real end to end:
// the worker encrypts with subscription keys generated here, and this
// file decrypts with an INDEPENDENT implementation of RFC 8291
// (node:crypto HMAC instead of WebCrypto) to cross-check. The diff
// logic runs against recorded real register data plus synthetic
// follow-up events.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createHmac } from 'node:crypto';
import {
  b64urlEncode, b64urlDecode, getOrCreateVapid, createVapidJwt,
  encryptPushPayload, parseRegisterEvent, parsePublishedMs, eventMatchesSub,
  buildEventPayload, runCheckCycle, validatePushSubscription, validateFollows,
  runDigestCycle, digestWindow, buildDigestPayload,
  groupForType, isMajorEvent, isQuietHour, entryMatchesEvent,
} from '../worker.js';
import { normaliseEvent } from '../../functions/_lib/events-core.js';

const subtle = crypto.subtle;
const enc = new TextEncoder();
const feedFixture = JSON.parse(readFileSync(new URL('../../test/fixtures/feed-2026-12-18.json', import.meta.url), 'utf8'));

// ---------- helpers ----------

class MemDb {
  constructor() { this.meta = new Map(); this.subs = new Map(); this.counters = new Map(); }
  async getMeta(k) { return this.meta.has(k) ? this.meta.get(k) : null; }
  async setMeta(k, v) { this.meta.set(k, String(v)); }
  async addToCounter(n, x) { this.counters.set(n, (this.counters.get(n) || 0) + x); }
  async getCounter(n) { return this.counters.get(n) || 0; }
  addSub(rec) { this.subs.set(rec.token, { failCount: 0, types: [], lastDigestDate: null, ...rec }); }
  async listSubscriptions(limit) { return [...this.subs.values()].slice(0, limit); }
  async setWatermark(token, wm) { const s = this.subs.get(token); if (s) s.watermark = wm; }
  async setLastDigestDate(token, d) { const s = this.subs.get(token); if (s) s.lastDigestDate = d; }
  async deleteSubscription(token) { this.subs.delete(token); }
}

async function makeSubscriptionKeys() {
  const pair = await subtle.generateKey({ name: 'ECDH', namedCurve: 'P-256' }, true, ['deriveBits']);
  const pubRaw = new Uint8Array(await subtle.exportKey('raw', pair.publicKey));
  const auth = new Uint8Array(16); crypto.getRandomValues(auth);
  return { privateKey: pair.privateKey, publicBytes: pubRaw, p256dh: b64urlEncode(pubRaw), auth: b64urlEncode(auth), authBytes: auth };
}

function hmac(key, data) { return new Uint8Array(createHmac('sha256', key).update(data).digest()); }
function hkdfExpand(prk, info, len) { return hmac(prk, Buffer.concat([Buffer.from(info), Buffer.from([1])])).slice(0, len); }

// Receiver-side RFC 8291 decryption, independent of worker.js code.
async function decryptPush(uaPrivateKey, uaPublicBytes, authBytes, body) {
  const salt = body.slice(0, 16);
  const idLen = body[20];
  const asPublic = body.slice(21, 21 + idLen);
  const ciphertext = body.slice(21 + idLen);
  const asKey = await subtle.importKey('raw', asPublic, { name: 'ECDH', namedCurve: 'P-256' }, false, []);
  const secret = new Uint8Array(await subtle.deriveBits({ name: 'ECDH', public: asKey }, uaPrivateKey, 256));
  const prkKey = hmac(authBytes, secret);
  const keyInfo = Buffer.concat([Buffer.from('WebPush: info\0'), Buffer.from(uaPublicBytes), Buffer.from(asPublic)]);
  const ikm = hkdfExpand(prkKey, keyInfo, 32);
  const prk = hmac(salt, ikm);
  const cek = hkdfExpand(prk, Buffer.from('Content-Encoding: aes128gcm\0'), 16);
  const nonce = hkdfExpand(prk, Buffer.from('Content-Encoding: nonce\0'), 12);
  const aesKey = await subtle.importKey('raw', cek, { name: 'AES-GCM' }, false, ['decrypt']);
  const plain = new Uint8Array(await subtle.decrypt({ name: 'AES-GCM', iv: nonce }, aesKey, ciphertext));
  assert.equal(plain[plain.length - 1], 0x02, 'final record delimiter');
  return plain.slice(0, plain.length - 1);
}

function rawEvent(id, time, type, city, summary, county) {
  return {
    id, datetime: '2026-12-18 ' + time + ' +01:00',
    name: `18 december ${time.slice(0, 5).replace(':', '.')}, ${type}, ${city}`,
    summary: summary || 'Sammanfattning från Polisen.',
    url: '/aktuellt/handelser/x/', type,
    location: { name: county || 'Västerbottens län', gps: '64.0,20.0' },
  };
}

// A fake fetch: serves the (mutable) register feed and records pushes.
function makeFetch(feedRef, pushes, pushStatus) {
  return async (url, opts = {}) => {
    const u = String(url);
    if (u.startsWith('https://polisen.se/api/events')) {
      return new Response(JSON.stringify(feedRef.feed), { status: 200, headers: { 'Content-Type': 'application/json' } });
    }
    pushes.push({ url: u, opts });
    return new Response('', { status: pushStatus ? pushStatus(u) : 201 });
  };
}

// ---------- VAPID + crypto ----------

test('VAPID self-provisions once and the JWT verifies against the public key', async () => {
  const db = new MemDb();
  const v1 = await getOrCreateVapid(db);
  const v2 = await getOrCreateVapid(db);
  assert.equal(v1.pub, v2.pub);
  assert.equal(b64urlDecode(v1.pub).length, 65);
  const jwt = await createVapidJwt(v1, 'https://fcm.googleapis.com', Date.parse('2026-12-18T19:00:00Z'));
  const [h, p, s] = jwt.split('.');
  const claims = JSON.parse(new TextDecoder().decode(b64urlDecode(p)));
  assert.equal(claims.aud, 'https://fcm.googleapis.com');
  assert.equal(claims.sub, 'https://larmkoll-push.lidarwatch.workers.dev/');
  const pubKey = await subtle.importKey('jwk',
    { kty: 'EC', crv: 'P-256', x: v1.jwk.x, y: v1.jwk.y },
    { name: 'ECDSA', namedCurve: 'P-256' }, false, ['verify']);
  assert.equal(await subtle.verify({ name: 'ECDSA', hash: 'SHA-256' }, pubKey, b64urlDecode(s), enc.encode(h + '.' + p)), true);
});

test('push payload encrypts and decrypts back (RFC 8291 aes128gcm)', async () => {
  const keys = await makeSubscriptionKeys();
  const payload = enc.encode(JSON.stringify({ type: 'police_event', title: 'Brand i Umeå' }));
  const body = await encryptPushPayload(keys.p256dh, keys.auth, payload);
  assert.equal(new DataView(body.buffer, body.byteOffset).getUint32(16), 4096);
  assert.equal(body[20], 65);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, body);
  assert.equal(new TextDecoder().decode(plain), new TextDecoder().decode(payload));
});

// ---------- parsing + matching ----------

test('parser reads city/type from recorded real events', () => {
  const raw = feedFixture.find((e) => e.id === 663837);
  const ev = parseRegisterEvent(raw);
  assert.equal(ev.city, 'Skellefteå');
  assert.equal(ev.type, 'Narkotikabrott');
});

test('parser exposes county from location.name, cross-checked against the canonical parser', () => {
  const raw = feedFixture.find((e) => e.id === 663837);
  const ev = parseRegisterEvent(raw);
  assert.equal(ev.county, 'Västerbottens län');
  // Cross-check city/type/county against events-core's normaliseEvent
  // on every recorded fixture event both parsers accept.
  for (const r of feedFixture) {
    const mine = parseRegisterEvent(r);
    const canon = normaliseEvent(r);
    if (!mine || !canon) continue;
    assert.equal(mine.city, canon.city, 'city, id ' + r.id);
    assert.equal(mine.type, canon.type, 'type, id ' + r.id);
    assert.equal(mine.county, canon.county, 'county, id ' + r.id);
  }
  const noLoc = parseRegisterEvent({ id: 1, name: '18 december 10.00, Brand, Umeå', type: 'Brand', datetime: '2026-12-18 10:00:00 +01:00' });
  assert.equal(noLoc.county, null, 'a missing location yields county null, never a guess');
});

// ---------- filter groups (mirror of feed-utils.js) ----------

test('groupForType mirrors feed-utils, ordering traps included', () => {
  assert.equal(groupForType('Brand'), 'brand');
  assert.equal(groupForType('Mordbrand'), 'brand', 'brand wins over the brott keyword "ran" inside it');
  assert.equal(groupForType('Räddningsinsats'), 'brand');
  assert.equal(groupForType('Rattfylleri'), 'trafik', 'trafik wins over the brott keyword "fylleri"');
  assert.equal(groupForType('Fylleri'), 'brott');
  assert.equal(groupForType('Trafikolycka, singel'), 'trafik');
  assert.equal(groupForType('Rån'), 'brott');
  assert.equal(groupForType('Misshandel'), 'brott');
  assert.equal(groupForType('Narkotikabrott'), 'brott');
  assert.equal(groupForType('Sammanfattning natt'), 'ovrigt');
  assert.equal(groupForType('Försvunnen person'), 'ovrigt');
  assert.equal(groupForType(''), 'ovrigt');
  assert.equal(groupForType(null), 'ovrigt');
  for (const t of ['Brand', 'Rån', 'Trafikolycka', 'Övrigt', 'Information', 'Mord/dråp, försök']) {
    assert.notEqual(groupForType(t), 'vag', "'vag' is reserved: no police type maps to it");
  }
});

test('matching folds diacritics, honours the type filter, never matches city-less events', () => {
  const cities = new Set(['skelleftea']);
  assert.equal(eventMatchesSub({ city: 'Skellefteå', type: 'Brand' }, cities, []), true);
  assert.equal(eventMatchesSub({ city: 'Skellefteå', type: 'Brand' }, cities, ['Brand']), true);
  assert.equal(eventMatchesSub({ city: 'Skellefteå', type: 'Brand' }, cities, ['Rån']), false);
  assert.equal(eventMatchesSub({ city: null, type: 'Brand' }, cities, []), false);
  assert.equal(eventMatchesSub({ city: 'Umeå', type: 'Brand' }, cities, []), false);
});

test('payload is Polisen\'s own facts: "{type} i {city}" + summary snippet', () => {
  const p = buildEventPayload({ id: 42, city: 'Skellefteå', type: 'Narkotikabrott', summary: 'Kort text.' });
  assert.equal(p.title, 'Narkotikabrott i Skellefteå');
  assert.equal(p.body, 'Kort text.');
  assert.equal(p.url, '/?city=Skellefte%C3%A5');
  const long = buildEventPayload({ id: 43, city: 'Umeå', type: 'Brand', summary: 'x'.repeat(300) });
  assert.ok(long.body.length <= 140 && long.body.endsWith('…'));
});

// ---------- the diff ----------

test('first run initialises the watermark — no backlog flood', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  db.addSub({ token: 't1', endpoint: 'https://push.example/t1', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå' }], watermark: 0 });
  const feedRef = { feed: feedFixture };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const summary = await runCheckCycle(db, makeFetch(feedRef, pushes), Date.now(), vapid);
  assert.equal(pushes.length, 0);
  assert.equal(summary.pushes, 0);
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  assert.equal(db.subs.get('t1').watermark, maxId);
});

test('a new Skellefteå event pushes exactly once; other cities do not; a re-run pushes nothing', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 't1', endpoint: 'https://push.example/t1', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå' }], watermark: maxId });
  const feedRef = { feed: [...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const fetchImpl = makeFetch(feedRef, pushes);

  // Nothing new yet.
  await runCheckCycle(db, fetchImpl, Date.now(), vapid);
  assert.equal(pushes.length, 0);

  // Polisen publishes a Skellefteå event and a Stockholm event.
  feedRef.feed = [rawEvent(maxId + 2, '19:40:00', 'Brand', 'Stockholm'), rawEvent(maxId + 1, '19:39:00', 'Narkotikabrott', 'Skellefteå', 'Polispatrull i centrala Skellefteå.'), ...feedFixture];
  const s2 = await runCheckCycle(db, fetchImpl, Date.now(), vapid);
  assert.equal(s2.pushes, 1);
  assert.equal(pushes.length, 1);
  assert.equal(db.subs.get('t1').watermark, maxId + 2, 'watermark advances past non-matching events too');
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, pushes[0].opts.body);
  const payload = JSON.parse(new TextDecoder().decode(plain));
  assert.equal(payload.title, 'Narkotikabrott i Skellefteå');
  assert.equal(payload.eventId, maxId + 1);
  assert.equal(payload.url, '/?city=Skellefte%C3%A5');

  // Same feed again: silence.
  const s3 = await runCheckCycle(db, fetchImpl, Date.now(), vapid);
  assert.equal(s3.pushes, 0);
  assert.equal(pushes.length, 1);
});

test('type filter: a Brand-only follower is not woken by Narkotikabrott, watermark still advances', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 't1', endpoint: 'https://push.example/t1', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå' }], types: ['Brand'], watermark: maxId });
  const feedRef = { feed: [rawEvent(maxId + 1, '19:39:00', 'Narkotikabrott', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), Date.now(), vapid);
  assert.equal(s.pushes, 0);
  assert.equal(db.subs.get('t1').watermark, maxId + 1);
});

test('per-subscription cap defers overflow to the next run instead of dropping it', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 't1', endpoint: 'https://push.example/t1', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå' }], watermark: maxId });
  const extra = [];
  for (let i = 1; i <= 7; i++) extra.push(rawEvent(maxId + i, '19:4' + i + ':00', 'Brand', 'Skellefteå'));
  const feedRef = { feed: [...extra.reverse(), ...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const fetchImpl = makeFetch(feedRef, pushes);
  const s1 = await runCheckCycle(db, fetchImpl, Date.now(), vapid);
  assert.equal(s1.pushes, 5, 'cap is 5 per subscription per run');
  assert.equal(db.subs.get('t1').watermark, maxId + 5);
  const s2 = await runCheckCycle(db, fetchImpl, Date.now(), vapid);
  assert.equal(s2.pushes, 2, 'the deferred two arrive on the next run');
  assert.equal(db.subs.get('t1').watermark, maxId + 7);
});

test('a subscription gone at the push service (410) is deleted', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 'dead', endpoint: 'https://push.example/dead', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå' }], watermark: maxId });
  const feedRef = { feed: [rawEvent(maxId + 1, '19:39:00', 'Brand', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes, () => 410), Date.now(), vapid);
  assert.equal(s.deadSubs, 1);
  assert.equal(db.subs.has('dead'), false);
});

test('register unreachable: the run reports an error and sends nothing', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  db.addSub({ token: 't1', endpoint: 'https://push.example/t1', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå' }], watermark: 123 });
  const vapid = await getOrCreateVapid(db);
  const s = await runCheckCycle(db, async () => { throw new Error('down'); }, Date.now(), vapid);
  assert.equal(s.errors, 1);
  assert.equal(s.pushes, 0);
  assert.equal(db.subs.get('t1').watermark, 123);
});

// ---------- validation ----------

test('validation rejects bad subscriptions and bad follow lists', async () => {
  const keys = await makeSubscriptionKeys();
  assert.ok(validatePushSubscription({ endpoint: 'http://insecure.example/x', keys: { p256dh: keys.p256dh, auth: keys.auth } }));
  assert.equal(validatePushSubscription({ endpoint: 'https://push.example/x', keys: { p256dh: keys.p256dh, auth: keys.auth } }), null);
  assert.ok(validateFollows({ cities: [{ name: '' }] }));
  assert.ok(validateFollows({ cities: Array.from({ length: 21 }, (_, i) => ({ name: 'Stad' + i })) }));
  assert.equal(validateFollows({ cities: [{ name: 'Skellefteå', county: 'Västerbottens län' }], types: ['Brand'] }), null);
  assert.equal(validateFollows({ cities: [{ name: 'Skellefteå', digest: true }] }), null, 'a boolean digest flag is a valid follow entry');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', digest: 'yes' }] }), 'a non-boolean digest flag is rejected');
});

// ---------- follow entries v3: county, groups, quiet ----------

const DAYTIME = Date.parse('2026-12-18T11:00:00Z');  // 12:00 Stockholm
const NIGHT_0100 = Date.parse('2026-12-18T00:00:00Z'); // 01:00 Stockholm

async function v3Setup(cities, extra = {}) {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({
    token: 'v3', endpoint: 'https://push.example/v3', p256dh: keys.p256dh, auth: keys.auth,
    cities, watermark: maxId, ...extra,
  });
  const vapid = await getOrCreateVapid(db);
  return { db, keys, vapid, maxId };
}

test('v3 validation: kind/groups/quiet accepted when valid, rejected when not', () => {
  assert.equal(validateFollows({ cities: [{ name: 'Västerbottens län', kind: 'county' }] }), null);
  assert.equal(validateFollows({ cities: [{ name: 'Skellefteå', kind: 'city', groups: ['brand', 'vag'], quiet: true }] }), null);
  assert.equal(validateFollows({ cities: [{ name: 'Skellefteå', groups: [] }] }), null, 'an empty groups list is valid (all groups)');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', kind: 'region' }] }), 'bad kind rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', groups: 'brand' }] }), 'non-array groups rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', groups: ['brand', 'nope'] }] }), 'unknown group id rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', groups: ['a', 'b', 'c', 'd', 'e', 'f'] }] }), 'more than 5 groups rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', groups: [42] }] }), 'non-string group rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', quiet: 'yes' }] }), 'non-boolean quiet rejected');
  assert.equal(validateFollows({ cities: [{ name: 'Skellefteå', quiet: false }] }), null);
});

test('county entry matches on the event county, wherever the city is, and links to /?county=', async () => {
  const { db, keys, vapid, maxId } = await v3Setup([{ name: 'Västerbottens län', kind: 'county' }]);
  const feedRef = { feed: [
    rawEvent(maxId + 2, '19:41:00', 'Brand', 'Göteborg', 'x', 'Västra Götalands län'), // other county: no
    rawEvent(maxId + 1, '19:40:00', 'Brand', 'Lycksele'),                              // Västerbotten: yes
    ...feedFixture,
  ] };
  const pushes = [];
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), DAYTIME, vapid);
  assert.equal(s.pushes, 1);
  assert.equal(db.subs.get('v3').watermark, maxId + 2);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, pushes[0].opts.body);
  const payload = JSON.parse(new TextDecoder().decode(plain));
  assert.equal(payload.eventId, maxId + 1);
  assert.equal(payload.url, '/?county=' + encodeURIComponent('Västerbottens län'));
});

test('entryMatchesEvent: county is exact, city is folded, groups gate per entry', () => {
  const ev = { city: 'Skellefteå', county: 'Västerbottens län', type: 'Brand' };
  assert.equal(entryMatchesEvent({ name: 'Västerbottens län', kind: 'county' }, ev), true);
  assert.equal(entryMatchesEvent({ name: 'västerbottens län', kind: 'county' }, ev), false, 'county matching is exact, not folded');
  assert.equal(entryMatchesEvent({ name: 'skelleftea' }, ev), true, 'city matching stays folded');
  assert.equal(entryMatchesEvent({ name: 'Skellefteå', groups: ['brott'] }, ev), false);
  assert.equal(entryMatchesEvent({ name: 'Skellefteå', groups: ['brand'] }, ev), true);
});

test('per-entry groups: a brand-only Skellefteå entry is not woken by Narkotikabrott', async () => {
  const { db, vapid, maxId } = await v3Setup([{ name: 'Skellefteå', groups: ['brand'] }]);
  const feedRef = { feed: [
    rawEvent(maxId + 2, '19:41:00', 'Brand', 'Skellefteå'),
    rawEvent(maxId + 1, '19:40:00', 'Narkotikabrott', 'Skellefteå'),
    ...feedFixture,
  ] };
  const pushes = [];
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), DAYTIME, vapid);
  assert.equal(s.pushes, 1, 'only the Brand event pushes');
  assert.equal(db.subs.get('v3').watermark, maxId + 2, 'the filtered-out event is still processed');
});

test('per-entry groups: the rattfylleri trap — a trafik entry catches it, a brott entry does not', async () => {
  const trafik = await v3Setup([{ name: 'Skellefteå', groups: ['trafik'] }]);
  const brott = await v3Setup([{ name: 'Skellefteå', groups: ['brott'] }]);
  const feedRef = { feed: [rawEvent(trafik.maxId + 1, '19:40:00', 'Rattfylleri', 'Skellefteå'), ...feedFixture] };
  const p1 = []; const p2 = [];
  const s1 = await runCheckCycle(trafik.db, makeFetch(feedRef, p1), DAYTIME, trafik.vapid);
  const s2 = await runCheckCycle(brott.db, makeFetch(feedRef, p2), DAYTIME, brott.vapid);
  assert.equal(s1.pushes, 1);
  assert.equal(s2.pushes, 0);
});

test('isQuietHour / isMajorEvent: Stockholm window and the conservative major list', () => {
  assert.equal(isQuietHour(NIGHT_0100), true, '01:00 is quiet');
  assert.equal(isQuietHour(Date.parse('2026-12-18T22:00:00Z')), true, '23:00 Stockholm is quiet');
  assert.equal(isQuietHour(Date.parse('2026-12-18T04:59:00Z')), true, '05:59 Stockholm is quiet');
  assert.equal(isQuietHour(Date.parse('2026-12-18T05:00:00Z')), false, '06:00 Stockholm is not quiet');
  assert.equal(isQuietHour(DAYTIME), false, '12:00 is not quiet');
  assert.equal(isMajorEvent({ type: 'Brand' }), true);
  assert.equal(isMajorEvent({ type: 'Mord/dråp, försök' }), true);
  assert.equal(isMajorEvent({ type: 'Explosion' }), true);
  assert.equal(isMajorEvent({ type: 'Skottlossning' }), true);
  assert.equal(isMajorEvent({ type: 'Narkotikabrott' }), false);
  assert.equal(isMajorEvent({ type: 'Trafikolycka, singel' }), false);
});

test('quiet: a minor event at 01:00 is held and the watermark still advances past it', async () => {
  const { db, vapid, maxId } = await v3Setup([{ name: 'Skellefteå', quiet: true }]);
  const feedRef = { feed: [rawEvent(maxId + 1, '01:10:00', 'Narkotikabrott', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), NIGHT_0100, vapid);
  assert.equal(s.pushes, 0);
  assert.equal(s.held, 1);
  assert.equal(pushes.length, 0);
  assert.equal(db.subs.get('v3').watermark, maxId + 1, 'held events are processed, not retried later');
});

test('quiet: a Brand event at 01:00 is major and pushes anyway', async () => {
  const { db, vapid, maxId } = await v3Setup([{ name: 'Skellefteå', quiet: true }]);
  const feedRef = { feed: [rawEvent(maxId + 1, '01:10:00', 'Brand', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), NIGHT_0100, vapid);
  assert.equal(s.pushes, 1);
  assert.equal(s.held, 0);
  assert.equal(pushes.length, 1);
});

test('quiet: at 12:00 nothing is held', async () => {
  const { db, vapid, maxId } = await v3Setup([{ name: 'Skellefteå', quiet: true }]);
  const feedRef = { feed: [rawEvent(maxId + 1, '12:10:00', 'Narkotikabrott', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), DAYTIME, vapid);
  assert.equal(s.pushes, 1);
  assert.equal(s.held, 0);
});

test('quiet: a non-quiet entry matching the same event overrides the hold', async () => {
  const { db, vapid, maxId } = await v3Setup([
    { name: 'Skellefteå', quiet: true },
    { name: 'Västerbottens län', kind: 'county' },
  ]);
  const feedRef = { feed: [rawEvent(maxId + 1, '01:10:00', 'Narkotikabrott', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), NIGHT_0100, vapid);
  assert.equal(s.pushes, 1);
  assert.equal(s.held, 0);
  assert.equal(pushes.length, 1);
});

// ---------- the morning digest ----------

// December in Sweden is CET (UTC+1): the 07:00 digest moment is
// 06:00Z, and the night window 22:00–07:00 local is 21:00Z–06:00Z.
const DIGEST_NOW = Date.parse('2026-12-18T06:05:00Z');   // 07:05 Stockholm
const DIGEST_EARLY = Date.parse('2026-12-18T05:55:00Z'); // 06:55 Stockholm

function nightEvent(id, date, time, type, city) {
  const day = date.slice(8, 10).replace(/^0/, '');
  return {
    id, datetime: `${date} ${time} +01:00`,
    name: `${day} december ${time.slice(0, 5).replace(':', '.')}, ${type}, ${city}`,
    summary: 'Sammanfattning från Polisen.',
    url: '/aktuellt/handelser/x/', type,
    location: { name: 'Västerbottens län', gps: '64.0,20.0' },
  };
}

// The night of 17→18 Dec for Skellefteå, plus the boundary cases.
const NIGHT_FEED = [
  nightEvent(9001, '2026-12-17', '22:30:00', 'Trafikolycka', 'Skellefteå'), // in
  nightEvent(9002, '2026-12-18', '02:15:00', 'Brand', 'Skellefteå'),        // in
  nightEvent(9003, '2026-12-18', '06:59:00', 'Trafikolycka', 'Skellefteå'), // in
  nightEvent(9004, '2026-12-18', '07:00:00', 'Brand', 'Skellefteå'),        // out: published AT 07:00
  nightEvent(9005, '2026-12-17', '21:59:00', 'Brand', 'Skellefteå'),        // out: before 22:00
  nightEvent(9006, '2026-12-18', '03:00:00', 'Brand', 'Umeå'),              // other city
];

test('parsePublishedMs handles the register\'s non-padded hour', () => {
  assert.equal(parsePublishedMs('2026-12-18 8:36:12 +01:00'), Date.parse('2026-12-18T07:36:12Z'));
  assert.equal(parsePublishedMs('2026-12-18 17:46:03 +01:00'), Date.parse('2026-12-18T16:46:03Z'));
  assert.equal(parsePublishedMs('inte ett datum'), null);
  assert.equal(parsePublishedMs(null), null);
});

test('digestWindow: Stockholm 07:00 gate and the 22:00–07:00 night, DST included', () => {
  const w = digestWindow(DIGEST_NOW);
  assert.equal(w.digestDate, '2026-12-18');
  assert.equal(w.due, true);
  assert.equal(w.startMs, Date.parse('2026-12-17T21:00:00Z'));
  assert.equal(w.endMs, Date.parse('2026-12-18T06:00:00Z'));
  assert.equal(digestWindow(DIGEST_EARLY).due, false);
  const summer = digestWindow(Date.parse('2026-07-15T05:05:00Z')); // 07:05 CEST
  assert.equal(summer.digestDate, '2026-07-15');
  assert.equal(summer.due, true);
  assert.equal(summer.startMs, Date.parse('2026-07-14T20:00:00Z'), '22:00 CEST = 20:00Z');
  assert.equal(summer.endMs, Date.parse('2026-07-15T05:00:00Z'), '07:00 CEST = 05:00Z');
});

test('buildDigestPayload: count, singular form, top-3 type examples', () => {
  const one = buildDigestPayload('Umeå', [{ type: 'Brand' }], '2026-12-18');
  assert.equal(one.title, 'I natt i Umeå: 1 händelse');
  assert.equal(one.body, 'Brand');
  assert.equal(one.url, '/?city=Ume%C3%A5');
  const many = buildDigestPayload('Umeå', [
    { type: 'A' }, { type: 'B' }, { type: 'B' }, { type: 'B' },
    { type: 'C' }, { type: 'C' }, { type: 'D' },
  ], '2026-12-18');
  assert.equal(many.title, 'I natt i Umeå: 7 händelser');
  assert.equal(many.body, '3× B · 2× C · A');
});

test('buildDigestPayload: county entries deep-link with /?county=, cities keep /?city=', () => {
  const county = buildDigestPayload('Västerbottens län', [{ type: 'Brand' }], '2026-12-18', 'county');
  assert.equal(county.url, '/?county=' + encodeURIComponent('Västerbottens län'));
  const city = buildDigestPayload('Umeå', [{ type: 'Brand' }], '2026-12-18', 'city');
  assert.equal(city.url, '/?city=Ume%C3%A5');
  const defaulted = buildDigestPayload('Umeå', [{ type: 'Brand' }], '2026-12-18');
  assert.equal(defaulted.url, '/?city=Ume%C3%A5');
});

async function digestSetup(cities, extra = {}) {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  db.addSub({
    token: 'd1', endpoint: 'https://push.example/d1', p256dh: keys.p256dh, auth: keys.auth,
    cities, watermark: 999999, ...extra,
  });
  const vapid = await getOrCreateVapid(db);
  return { db, keys, vapid };
}

test('digest: one summary push for the night, exactly once per day', async () => {
  const { db, keys, vapid } = await digestSetup([{ name: 'Skellefteå', digest: true }]);
  const feedRef = { feed: NIGHT_FEED };
  const pushes = [];
  const fetchImpl = makeFetch(feedRef, pushes);

  const s1 = await runDigestCycle(db, fetchImpl, DIGEST_NOW, vapid);
  assert.equal(s1.due, true);
  assert.equal(s1.pushes, 1);
  assert.equal(pushes.length, 1);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, pushes[0].opts.body);
  const payload = JSON.parse(new TextDecoder().decode(plain));
  assert.equal(payload.type, 'morning_digest');
  assert.equal(payload.title, 'I natt i Skellefteå: 3 händelser');
  assert.equal(payload.body, '2× Trafikolycka · Brand');
  assert.equal(payload.url, '/?city=Skellefte%C3%A5');
  assert.equal(db.subs.get('d1').lastDigestDate, '2026-12-18');
  assert.equal(await db.getCounter('digestsSent'), 1);

  // A minute later, and an hour later: the guard holds — no repeat.
  const s2 = await runDigestCycle(db, fetchImpl, DIGEST_NOW + 60000, vapid);
  assert.equal(s2.pushes, 0);
  const s3 = await runDigestCycle(db, fetchImpl, DIGEST_NOW + 3600000, vapid);
  assert.equal(s3.pushes, 0);
  assert.equal(pushes.length, 1);
});

test('digest: before 07:00 Stockholm nothing is due', async () => {
  const { db, vapid } = await digestSetup([{ name: 'Skellefteå', digest: true }]);
  const pushes = [];
  const s = await runDigestCycle(db, makeFetch({ feed: NIGHT_FEED }, pushes), DIGEST_EARLY, vapid);
  assert.equal(s.due, false);
  assert.equal(s.pushes, 0);
  assert.equal(pushes.length, 0);
  assert.equal(db.subs.get('d1').lastDigestDate, null);
});

test('digest: a quiet night sends nothing but still counts as done', async () => {
  const { db, vapid } = await digestSetup([{ name: 'Kiruna', digest: true }]);
  const pushes = [];
  const s = await runDigestCycle(db, makeFetch({ feed: NIGHT_FEED }, pushes), DIGEST_NOW, vapid);
  assert.equal(s.pushes, 0);
  assert.equal(s.quiet, 1);
  assert.equal(pushes.length, 0, 'no spam on a quiet night');
  assert.equal(db.subs.get('d1').lastDigestDate, '2026-12-18');
});

test('digest: a city followed without the digest flag is left alone', async () => {
  const { db, vapid } = await digestSetup([{ name: 'Skellefteå' }]);
  const pushes = [];
  const s = await runDigestCycle(db, makeFetch({ feed: NIGHT_FEED }, pushes), DIGEST_NOW, vapid);
  assert.equal(s.pushes, 0);
  assert.equal(s.subs, 0);
  assert.equal(pushes.length, 0);
  assert.equal(db.subs.get('d1').lastDigestDate, null);
});

test('digest: the subscription type filter applies to the night summary too', async () => {
  const { db, keys, vapid } = await digestSetup([{ name: 'Skellefteå', digest: true }], { types: ['Brand'] });
  const pushes = [];
  const s = await runDigestCycle(db, makeFetch({ feed: NIGHT_FEED }, pushes), DIGEST_NOW, vapid);
  assert.equal(s.pushes, 1);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, pushes[0].opts.body);
  const payload = JSON.parse(new TextDecoder().decode(plain));
  assert.equal(payload.title, 'I natt i Skellefteå: 1 händelse');
  assert.equal(payload.body, 'Brand');
});

test('digest: a gone subscription (410) is deleted, as with alarms', async () => {
  const { db, vapid } = await digestSetup([{ name: 'Skellefteå', digest: true }]);
  const pushes = [];
  const s = await runDigestCycle(db, makeFetch({ feed: NIGHT_FEED }, pushes, () => 410), DIGEST_NOW, vapid);
  assert.equal(s.deadSubs, 1);
  assert.equal(db.subs.has('d1'), false);
});

test('digest: a county entry summarises the whole county, not just one city', async () => {
  const { db, keys, vapid } = await digestSetup([{ name: 'Västerbottens län', kind: 'county', digest: true }]);
  const pushes = [];
  const s = await runDigestCycle(db, makeFetch({ feed: NIGHT_FEED }, pushes), DIGEST_NOW, vapid);
  assert.equal(s.pushes, 1);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, pushes[0].opts.body);
  const payload = JSON.parse(new TextDecoder().decode(plain));
  // In-window Västerbotten events: Skellefteå ×3 + the Umeå Brand —
  // the county digest includes the other city's event.
  assert.equal(payload.title, 'I natt i Västerbottens län: 4 händelser');
  assert.equal(payload.body, '2× Trafikolycka · 2× Brand');
  assert.equal(db.subs.get('d1').lastDigestDate, '2026-12-18');
});

test('digest: the per-entry groups filter applies to the night summary', async () => {
  const { db, keys, vapid } = await digestSetup([{ name: 'Skellefteå', digest: true, groups: ['brand'] }]);
  const pushes = [];
  const s = await runDigestCycle(db, makeFetch({ feed: NIGHT_FEED }, pushes), DIGEST_NOW, vapid);
  assert.equal(s.pushes, 1);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, pushes[0].opts.body);
  const payload = JSON.parse(new TextDecoder().decode(plain));
  assert.equal(payload.title, 'I natt i Skellefteå: 1 händelse');
  assert.equal(payload.body, 'Brand');
});

test('digest: register failure leaves the day unmarked so the next minute retries', async () => {
  const { db, vapid } = await digestSetup([{ name: 'Skellefteå', digest: true }]);
  const pushes = [];
  const failing = async (url, opts = {}) => {
    if (String(url).startsWith('https://polisen.se/api/events')) throw new Error('down');
    pushes.push({ url: String(url), opts });
    return new Response('', { status: 201 });
  };
  const s = await runDigestCycle(db, failing, DIGEST_NOW, vapid);
  assert.equal(s.pushes, 0);
  assert.equal(s.errors, 1);
  assert.equal(db.subs.get('d1').lastDigestDate, null, 'not marked: the digest is deferred, not dropped');
});

// ---------- v3: county follows, group filters, quiet hours ----------

test('v3: isQuietHour follows Europe/Stockholm 23:00–06:00, DST included', () => {
  assert.equal(isQuietHour(Date.parse('2026-12-18T22:30:00Z')), true, '23:30 CET is quiet');
  assert.equal(isQuietHour(Date.parse('2026-12-18T21:30:00Z')), false, '22:30 CET is not');
  assert.equal(isQuietHour(Date.parse('2026-12-19T04:30:00Z')), true, '05:30 CET is quiet');
  assert.equal(isQuietHour(Date.parse('2026-12-19T05:30:00Z')), false, '06:30 CET is not');
  assert.equal(isQuietHour(Date.parse('2026-07-01T21:30:00Z')), true, '23:30 CEST is quiet');
  assert.equal(isQuietHour(Date.parse('2026-07-01T20:30:00Z')), false, '22:30 CEST is not');
});

test('v3: isMajorEvent — fire and the explicit major list only', () => {
  assert.equal(isMajorEvent({ type: 'Brand' }), true);
  assert.equal(isMajorEvent({ type: 'Brand i byggnad' }), true);
  assert.equal(isMajorEvent({ type: 'Mord/dråp, försök' }), true);
  assert.equal(isMajorEvent({ type: 'Explosion' }), true);
  assert.equal(isMajorEvent({ type: 'Skottlossning' }), true);
  assert.equal(isMajorEvent({ type: 'Stöld' }), false);
  assert.equal(isMajorEvent({ type: 'Trafikolycka' }), false);
  assert.equal(isMajorEvent({ type: 'Narkotikabrott' }), false);
  assert.equal(isMajorEvent(null), false);
});

test('v3: entryMatchesEvent — county kind, group restriction, folded city', () => {
  const ev = { city: 'Umeå', county: 'Västerbottens län', type: 'Stöld' };
  assert.equal(entryMatchesEvent({ name: 'Västerbottens län', kind: 'county' }, ev), true);
  assert.equal(entryMatchesEvent({ name: 'Norrbottens län', kind: 'county' }, ev), false);
  assert.equal(entryMatchesEvent({ name: 'Umeå' }, ev), true);
  assert.equal(entryMatchesEvent({ name: 'umea' }, ev), true, 'city matching folds diacritics and case');
  assert.equal(entryMatchesEvent({ name: 'Umeå', groups: ['brand'] }, ev), false, 'Stöld is brott, not brand');
  assert.equal(entryMatchesEvent({ name: 'Umeå', groups: ['brott'] }, ev), true);
  assert.equal(entryMatchesEvent({ name: 'Umeå', groups: [] }, ev), true, 'empty groups = all groups');
  assert.equal(entryMatchesEvent({ name: 'Umeå', groups: ['vag'] }, ev), false, 'the reserved vag group matches nothing the register sends');
});

test('v3: validateFollows accepts the v3 fields and rejects bad ones', () => {
  assert.equal(validateFollows({ cities: [{ name: 'Västerbottens län', kind: 'county' }] }), null);
  assert.equal(validateFollows({ cities: [{ name: 'Skellefteå', groups: ['brand', 'brott'], quiet: true }] }), null);
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', kind: 'region' }] }), 'unknown kind rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', groups: ['fel-grupp'] }] }), 'unknown group id rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', groups: ['brand', 'brott', 'trafik', 'ovrigt', 'vag', 'brand'] }] }), 'more than 5 groups rejected');
  assert.ok(validateFollows({ cities: [{ name: 'Skellefteå', quiet: 'yes' }] }), 'non-boolean quiet rejected');
});

test('v3: quiet hours hold a minor event (watermark advances, no push); a fire still pushes', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 'tq', endpoint: 'https://push.example/tq', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå', quiet: true }], watermark: maxId });
  const feedRef = { feed: [rawEvent(maxId + 1, '23:39:00', 'Narkotikabrott', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const fetchImpl = makeFetch(feedRef, pushes);
  const nightMs = Date.parse('2026-12-18T22:30:00Z'); // 23:30 Stockholm

  const s1 = await runCheckCycle(db, fetchImpl, nightMs, vapid);
  assert.equal(s1.pushes, 0, 'a minor event is held during quiet hours');
  assert.equal(s1.held, 1);
  assert.equal(pushes.length, 0);
  assert.equal(db.subs.get('tq').watermark, maxId + 1, 'held events are processed, not retried after 06:00');

  feedRef.feed = [rawEvent(maxId + 2, '23:44:00', 'Brand', 'Skellefteå'), ...feedRef.feed];
  const s2 = await runCheckCycle(db, fetchImpl, nightMs, vapid);
  assert.equal(s2.pushes, 1, 'Brand is major and pushes even in quiet hours');
  assert.equal(pushes.length, 1);
});

test('v3: a non-quiet entry on the same subscription still pushes at night', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 'tm', endpoint: 'https://push.example/tm', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå', quiet: true }, { name: 'Skellefteå' }], watermark: maxId });
  const feedRef = { feed: [rawEvent(maxId + 1, '23:39:00', 'Narkotikabrott', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), Date.parse('2026-12-18T22:30:00Z'), vapid);
  assert.equal(s.pushes, 1, 'one non-quiet matching entry is enough to push');
});

test('v3: a county follow pushes for any city in the county, with a county deep link', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 'tc', endpoint: 'https://push.example/tc', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Västerbottens län', kind: 'county' }], watermark: maxId });
  const feedRef = { feed: [rawEvent(maxId + 1, '19:39:00', 'Stöld', 'Umeå'), ...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const s = await runCheckCycle(db, makeFetch(feedRef, pushes), Date.now(), vapid);
  assert.equal(s.pushes, 1);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, pushes[0].opts.body);
  const payload = JSON.parse(new TextDecoder().decode(plain));
  assert.equal(payload.url, '/?county=' + encodeURIComponent('Västerbottens län'));
});

test('v3: a group-restricted follow is only woken by its groups', async () => {
  const db = new MemDb();
  const keys = await makeSubscriptionKeys();
  const maxId = Math.max(...feedFixture.map((e) => e.id));
  db.addSub({ token: 'tg', endpoint: 'https://push.example/tg', p256dh: keys.p256dh, auth: keys.auth, cities: [{ name: 'Skellefteå', groups: ['brand'] }], watermark: maxId });
  const feedRef = { feed: [rawEvent(maxId + 1, '19:39:00', 'Narkotikabrott', 'Skellefteå'), ...feedFixture] };
  const pushes = [];
  const vapid = await getOrCreateVapid(db);
  const fetchImpl = makeFetch(feedRef, pushes);
  const s1 = await runCheckCycle(db, fetchImpl, Date.now(), vapid);
  assert.equal(s1.pushes, 0, 'Narkotikabrott is brott — outside the brand-only restriction');
  feedRef.feed = [rawEvent(maxId + 2, '19:44:00', 'Brand', 'Skellefteå'), ...feedRef.feed];
  const s2 = await runCheckCycle(db, fetchImpl, Date.now(), vapid);
  assert.equal(s2.pushes, 1, 'Brand is inside the restriction');
});
