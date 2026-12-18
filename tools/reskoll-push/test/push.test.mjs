// Local tests for reskoll-push (node --test test/).
// No live push is possible yet (there is no client), so the push
// service is mocked — but the cryptography is real end to end: the
// worker encrypts with the subscription keys generated here, and
// this file decrypts with an INDEPENDENT implementation of
// RFC 8291 (node:crypto HMAC instead of WebCrypto) to cross-check.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import {
  b64urlEncode, b64urlDecode, getOrCreateVapid, createVapidJwt,
  encryptPushPayload, evaluateAlert, snapshotOfDep, boardUrlFor,
  runCheckCycle, validatePushSubscription, validateWatchSpec,
} from '../worker.js';

const subtle = crypto.subtle;
const enc = new TextEncoder();

// ---------- helpers ----------

class MemDb {
  constructor() {
    this.meta = new Map(); this.subs = new Map(); this.watches = new Map();
    this.nextId = 1; this.counters = new Map();
  }
  async getMeta(k) { return this.meta.has(k) ? this.meta.get(k) : null; }
  async setMeta(k, v) { this.meta.set(k, String(v)); }
  async addToCounter(n, x) { this.counters.set(n, (this.counters.get(n) || 0) + x); }
  addSub(rec) { this.subs.set(rec.token, { fail_count: 0, updated_ms: rec.nowMs || 0, ...rec }); }
  addWatch(w) { const id = this.nextId++; this.watches.set(id, { id, ...w }); return id; }
  async dueWatches(nowMs, limit) {
    return [...this.watches.values()]
      .filter((w) => w.nextCheckMs <= nowMs)
      .sort((a, b) => a.nextCheckMs - b.nextCheckMs)
      .slice(0, limit)
      .map((w) => {
        const s = this.subs.get(w.token);
        return { ...w, endpoint: s.endpoint, p256dh: s.p256dh, auth: s.auth, lang: s.lang, subFailCount: s.fail_count };
      });
  }
  async saveWatchState(id, st) {
    const w = this.watches.get(id); if (!w) return;
    w.snapTime = st.snap.time; w.snapTrack = st.snap.track; w.snapStatus = st.snap.status;
    w.snapDelay = st.snap.delayMin; w.snapCancelled = st.snap.cancelled ? 1 : 0;
    w.nextCheckMs = st.nextCheckMs; w.expiresMs = st.expiresMs;
  }
  async deleteWatch(id) { this.watches.delete(id); }
  async deleteSubscription(token) {
    this.subs.delete(token);
    for (const [id, w] of this.watches) if (w.token === token) this.watches.delete(id);
  }
  async setSubFailCount(token, n) { const s = this.subs.get(token); if (s) s.fail_count = n; }
  async pruneWatchlessSubscriptions(cutoff) {
    let n = 0;
    for (const [t, s] of this.subs) {
      const has = [...this.watches.values()].some((w) => w.token === t);
      if (!has && s.updated_ms < cutoff) { this.subs.delete(t); n++; }
    }
    return n;
  }
}

async function makeSubscriptionKeys() {
  const pair = await subtle.generateKey({ name: 'ECDH', namedCurve: 'P-256' }, true, ['deriveBits']);
  const pubRaw = new Uint8Array(await subtle.exportKey('raw', pair.publicKey));
  const auth = new Uint8Array(16); crypto.getRandomValues(auth);
  return {
    privateKey: pair.privateKey,
    publicBytes: pubRaw,
    p256dh: b64urlEncode(pubRaw),
    auth: b64urlEncode(auth),
    authBytes: auth,
  };
}

function hmac(key, data) {
  return new Uint8Array(createHmac('sha256', key).update(data).digest());
}
function hkdfExpand(prk, info, len) {
  return hmac(prk, Buffer.concat([Buffer.from(info), Buffer.from([1])])).slice(0, len);
}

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

// ---------- VAPID ----------

test('VAPID self-provisions once and the JWT verifies against the public key', async () => {
  const db = new MemDb();
  const v1 = await getOrCreateVapid(db);
  const v2 = await getOrCreateVapid(db);
  assert.equal(v1.pub, v2.pub, 'second call must reuse the stored keypair');
  assert.equal(b64urlDecode(v1.pub).length, 65);
  assert.equal(b64urlDecode(v1.pub)[0], 0x04);

  const jwt = await createVapidJwt(v1, 'https://fcm.googleapis.com', Date.parse('2026-12-18T10:00:00Z'));
  const [h, p, s] = jwt.split('.');
  const header = JSON.parse(new TextDecoder().decode(b64urlDecode(h)));
  const claims = JSON.parse(new TextDecoder().decode(b64urlDecode(p)));
  assert.equal(header.alg, 'ES256');
  assert.equal(claims.aud, 'https://fcm.googleapis.com');
  assert.equal(claims.sub, 'https://reskoll.app/');
  assert.ok(claims.exp > Date.parse('2026-12-18T10:00:00Z') / 1000);

  const pubKey = await subtle.importKey('jwk',
    { kty: 'EC', crv: 'P-256', x: v1.jwk.x, y: v1.jwk.y },
    { name: 'ECDSA', namedCurve: 'P-256' }, false, ['verify']);
  const ok = await subtle.verify({ name: 'ECDSA', hash: 'SHA-256' }, pubKey,
    b64urlDecode(s), enc.encode(h + '.' + p));
  assert.equal(ok, true);
});

// ---------- RFC 8291 encryption round-trip ----------

test('push payload encrypts and decrypts back (RFC 8291 aes128gcm)', async () => {
  const keys = await makeSubscriptionKeys();
  const payload = enc.encode(JSON.stringify({ type: 'watch_alert', hello: 'världen' }));
  const body = await encryptPushPayload(keys.p256dh, keys.auth, payload);
  // header: salt(16) || rs(4)=4096 || idlen(1)=65 || sender public(65)
  assert.equal(new DataView(body.buffer, body.byteOffset).getUint32(16), 4096);
  assert.equal(body[20], 65);
  const plain = await decryptPush(keys.privateKey, keys.publicBytes, keys.authBytes, body);
  assert.equal(new TextDecoder().decode(plain), new TextDecoder().decode(payload));
});

// ---------- change rules ----------

test('evaluateAlert mirrors the client rules with a per-watch threshold', () => {
  const prev = { time: '2026-12-18T10:30:00Z', track: '3', status: 'On time', delayMin: 0, cancelled: false };
  // cancellation always alerts
  assert.deepEqual(evaluateAlert(prev, { ...prev, cancelled: true, status: 'Cancelled' }, 10).map((c) => c.code), ['cancelled']);
  // track change always alerts
  assert.deepEqual(evaluateAlert(prev, { ...prev, track: '5' }, 10).map((c) => c.code), ['track']);
  // delay below threshold: silent
  assert.deepEqual(evaluateAlert(prev, { ...prev, delayMin: 9 }, 10), []);
  // delay reaching threshold and growing: alerts
  assert.deepEqual(evaluateAlert(prev, { ...prev, delayMin: 10 }, 10).map((c) => c.code), ['delay']);
  // standing delay, no growth: silent (alerted when it crossed)
  assert.deepEqual(evaluateAlert({ ...prev, delayMin: 15 }, { ...prev, delayMin: 15 }, 10), []);
  // standing delay grows further: alerts again
  assert.deepEqual(evaluateAlert({ ...prev, delayMin: 15 }, { ...prev, delayMin: 25 }, 10).map((c) => c.code), ['delay']);
  // small time shift only: silent
  assert.deepEqual(evaluateAlert(prev, { ...prev, time: '2026-12-18T10:33:00Z', delayMin: 3 }, 10), []);
  // custom threshold honoured
  assert.deepEqual(evaluateAlert(prev, { ...prev, delayMin: 6 }, 5).map((c) => c.code), ['delay']);
  // snapshotOfDep normalises the adapter shape
  assert.deepEqual(snapshotOfDep({ time: 't', track: null, status: 'Delayed +5 min', delayMin: 5, cancelled: 0 }),
    { time: 't', track: null, status: 'Delayed +5 min', delayMin: 5, cancelled: false });
});

// ---------- validators + board URLs ----------

test('validators and board URLs follow the client contract', async () => {
  const keys = await makeSubscriptionKeys();
  assert.equal(validatePushSubscription({ endpoint: 'https://push.example/x', keys: { p256dh: keys.p256dh, auth: keys.auth } }), null);
  assert.match(validatePushSubscription({ endpoint: 'http://push.example/x', keys: { p256dh: keys.p256dh, auth: keys.auth } }), /https/);
  assert.match(validatePushSubscription({ endpoint: 'https://push.example/x', keys: { p256dh: 'AA', auth: keys.auth } }), /p256dh/);

  const now = Date.parse('2026-12-18T10:00:00Z');
  const good = { key: 'se|buses|centralen|D1', country: 'se', mode: 'buses', query: 'Centralen', id: 'D1', scheduledTime: '2026-12-18T12:00:00Z' };
  assert.equal(validateWatchSpec(good, now), null);
  assert.match(validateWatchSpec({ ...good, country: 'dk' }, now), /country/);
  assert.match(validateWatchSpec({ ...good, scheduledTime: '2026-12-17T12:00:00Z' }, now), /past/);

  assert.equal(
    boardUrlFor({ country: 'se', mode: 'buses', stopId: 'S1', stopName: 'Centralen', query: 'Centralen', schedIso: '2026-12-18T10:30:00.000Z' }),
    'https://reskoll.app/api/departures?country=se&mode=buses&stopId=S1&stop=Centralen&date=2026-12-18');
  assert.equal(
    boardUrlFor({ country: 'no', mode: 'trains', query: 'Oslo S', schedIso: '2026-12-18T10:30:00.000Z' }),
    'https://reskoll.app/api/departures?country=no&mode=trains&station=Oslo%20S&date=2026-12-18');
});

// ---------- the checker, end to end against mocks ----------

test('check cycle: grouped boards, threshold alerts, dead-sub cleanup, expiry', async () => {
  const now = Date.parse('2026-12-18T10:00:00.000Z');
  const db = new MemDb();
  const vapid = await getOrCreateVapid(db);

  const keysA = await makeSubscriptionKeys();
  const keysB = await makeSubscriptionKeys();
  db.addSub({ token: 'tokA', endpoint: 'https://push.example/a', p256dh: keysA.p256dh, auth: keysA.auth, lang: 'sv', nowMs: now });
  db.addSub({ token: 'tokB', endpoint: 'https://push.example/dead', p256dh: keysB.p256dh, auth: keysB.auth, lang: 'fi', nowMs: now });

  const base = {
    snapTime: null, snapTrack: null, snapStatus: 'On time', snapDelay: 0, snapCancelled: 0,
    thresholdMin: 10, nextCheckMs: now - 1000,
  };
  // W1+W2 share one board (same stop): delay crossing + cancellation.
  const w1 = db.addWatch({ ...base, token: 'tokA', watchKey: 'se|buses|centralen|D1', country: 'se', mode: 'buses', query: 'Centralen', stopId: 'S1', stopName: 'Centralen', depId: 'D1', line: '401', destination: 'Centrum', schedMs: now + 30 * 60000, schedIso: '2026-12-18T10:30:00.000Z', snapTime: '2026-12-18T10:30:00.000Z', expiresMs: now + 5 * 3600000 });
  const w2 = db.addWatch({ ...base, token: 'tokA', watchKey: 'se|buses|centralen|D2', country: 'se', mode: 'buses', query: 'Centralen', stopId: 'S1', stopName: 'Centralen', depId: 'D2', line: '402', destination: 'Norr', schedMs: now + 60 * 60000, schedIso: '2026-12-18T11:00:00.000Z', snapTime: '2026-12-18T11:00:00.000Z', expiresMs: now + 5 * 3600000 });
  // W3 on the dead subscription: track change -> push -> 410 -> sub deleted.
  db.addWatch({ ...base, token: 'tokB', watchKey: 'se|trains|stockholm|T1', country: 'se', mode: 'trains', query: 'Stockholm', stopId: null, stopName: null, depId: 'T1', line: 'SJ', destination: 'Göteborg', schedMs: now + 45 * 60000, schedIso: '2026-12-18T10:45:00.000Z', snapTime: '2026-12-18T10:45:00.000Z', snapTrack: '3', expiresMs: now + 5 * 3600000 });
  // W4 already expired: must be swept without any board fetch.
  db.addWatch({ ...base, token: 'tokA', watchKey: 'se|buses|oldtown|D0', country: 'se', mode: 'buses', query: 'Oldtown', stopId: 'S0', stopName: 'Oldtown', depId: 'D0', line: '1', destination: 'X', schedMs: now - 3600000, schedIso: '2026-12-18T09:00:00.000Z', expiresMs: now - 1000 });
  // W5 far-out watch, no change: 30-minute cadence, no push.
  const w5 = db.addWatch({ ...base, token: 'tokA', watchKey: 'se|buses|far|D9', country: 'se', mode: 'buses', query: 'Far', stopId: 'S9', stopName: 'Far', depId: 'D9', line: '9', destination: 'Y', schedMs: now + 6 * 3600000, schedIso: '2026-12-18T16:00:00.000Z', snapTime: '2026-12-18T16:00:00.000Z', expiresMs: now + 10 * 3600000 });

  const boardCalls = [];
  const pushCalls = [];
  const fetchImpl = async (url, opts = {}) => {
    const u = String(url);
    if (u.startsWith('https://reskoll.app/api/departures')) {
      boardCalls.push(u);
      if (u.includes('stopId=S1')) return { status: 200, json: async () => ({ configured: true, departures: [
        { id: 'D1', line: '401', destination: 'Centrum', time: '2026-12-18T10:45:00.000Z', scheduledTime: '2026-12-18T10:30:00.000Z', track: null, status: 'Delayed +15 min', delayMin: 15, cancelled: false },
        { id: 'D2', line: '402', destination: 'Norr', time: '2026-12-18T11:00:00.000Z', scheduledTime: '2026-12-18T11:00:00.000Z', track: null, status: 'Cancelled', delayMin: 0, cancelled: true },
      ] }) };
      if (u.includes('mode=trains')) return { status: 200, json: async () => ({ configured: true, departures: [
        { id: 'T1', line: 'SJ', destination: 'Göteborg', time: '2026-12-18T10:45:00.000Z', scheduledTime: '2026-12-18T10:45:00.000Z', track: '5', status: 'On time', delayMin: 0, cancelled: false },
      ] }) };
      if (u.includes('stopId=S9')) return { status: 200, json: async () => ({ configured: true, departures: [
        { id: 'D9', line: '9', destination: 'Y', time: '2026-12-18T16:00:00.000Z', scheduledTime: '2026-12-18T16:00:00.000Z', track: null, status: 'On time', delayMin: 0, cancelled: false },
      ] }) };
      return { status: 500, json: async () => ({}) };
    }
    pushCalls.push({ url: u, opts });
    return { status: u.includes('/dead') ? 410 : 201, json: async () => ({}) };
  };

  const summary = await runCheckCycle(db, fetchImpl, now, vapid);

  // Boards: S1 fetched ONCE for two watches; trains once; S9 once; S0 never.
  assert.equal(boardCalls.filter((u) => u.includes('stopId=S1')).length, 1);
  assert.equal(boardCalls.filter((u) => u.includes('mode=trains')).length, 1);
  assert.equal(boardCalls.filter((u) => u.includes('stopId=S9')).length, 1);
  assert.equal(boardCalls.filter((u) => u.includes('stopId=S0')).length, 0);
  assert.equal(summary.boards, 3);

  // Pushes: two to A (delay, cancelled), one to the dead endpoint.
  const toA = pushCalls.filter((c) => c.url === 'https://push.example/a');
  const toB = pushCalls.filter((c) => c.url === 'https://push.example/dead');
  assert.equal(toA.length, 2);
  assert.equal(toB.length, 1);
  assert.match(toA[0].opts.headers['Authorization'], /^vapid t=.+, k=.+$/);
  assert.equal(toA[0].opts.headers['Content-Encoding'], 'aes128gcm');

  // The pushed payloads decrypt and carry keys+data, not just text.
  const p1 = JSON.parse(new TextDecoder().decode(await decryptPush(keysA.privateKey, keysA.publicBytes, keysA.authBytes, toA[0].opts.body)));
  assert.equal(p1.type, 'watch_alert');
  assert.deepEqual(p1.changes, [{ code: 'delay', delayMin: 15, thresholdMin: 10 }]);
  assert.equal(p1.snapshot.delayMin, 15);
  assert.equal(p1.lang, 'sv');
  const p2 = JSON.parse(new TextDecoder().decode(await decryptPush(keysA.privateKey, keysA.publicBytes, keysA.authBytes, toA[1].opts.body)));
  assert.deepEqual(p2.changes, [{ code: 'cancelled' }]);
  assert.equal(p2.snapshot.cancelled, true);

  // State after the run.
  assert.equal(summary.alerts, 3);
  assert.equal(summary.pushes, 2, 'only delivered pushes count');
  assert.equal(summary.deadSubs, 1);
  assert.equal(summary.expired, 1);
  assert.equal(db.subs.has('tokB'), false, 'dead subscription removed');
  assert.equal([...db.watches.values()].some((w) => w.token === 'tokB'), false, 'its watches removed too');
  assert.equal(db.watches.get(w1).snapDelay, 15, 'snapshot updated');
  assert.equal(db.watches.get(w2).snapCancelled, 1);
  assert.ok(Math.abs(db.watches.get(w1).nextCheckMs - (now + 5 * 60000)) < 1000, 'near watch: 5 min cadence');
  assert.ok(Math.abs(db.watches.get(w5).nextCheckMs - (now + 30 * 60000)) < 1000, 'far watch: 30 min cadence');
  assert.equal(db.counters.get('pushesSent'), 2);
});
