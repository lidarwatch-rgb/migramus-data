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
  encryptPushPayload, parseRegisterEvent, eventMatchesSub,
  buildEventPayload, runCheckCycle, validatePushSubscription, validateFollows,
} from '../worker.js';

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
  addSub(rec) { this.subs.set(rec.token, { failCount: 0, types: [], ...rec }); }
  async listSubscriptions(limit) { return [...this.subs.values()].slice(0, limit); }
  async setWatermark(token, wm) { const s = this.subs.get(token); if (s) s.watermark = wm; }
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

function rawEvent(id, time, type, city, summary) {
  return {
    id, datetime: '2026-12-18 ' + time + ' +01:00',
    name: `18 december ${time.slice(0, 5).replace(':', '.')}, ${type}, ${city}`,
    summary: summary || 'Sammanfattning från Polisen.',
    url: '/aktuellt/handelser/x/', type,
    location: { name: 'Västerbottens län', gps: '64.0,20.0' },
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
});
