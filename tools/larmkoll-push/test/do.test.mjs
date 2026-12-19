// End-to-end smoke test of the HandelsePushDO HTTP API against a real
// SQLite database (node:sqlite standing in for the Durable Object's
// SQL storage, adapted to the same exec()/toArray()/rowsWritten
// surface). The push service and polisen.se are mocked via global
// fetch; the cryptography is real.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { HandelsePushDO, b64urlEncode } from '../worker.js';

const feedFixture = JSON.parse(readFileSync(new URL('../../test/fixtures/feed-2026-12-18.json', import.meta.url), 'utf8'));
const maxId = Math.max(...feedFixture.map((e) => e.id));

function makeCtx() {
  const db = new DatabaseSync(':memory:');
  const sql = {
    exec(query, ...params) {
      if (params.length === 0 && query.split(';').filter((s) => s.trim()).length > 1) {
        db.exec(query);
        return { toArray: () => [], rowsWritten: 0 };
      }
      const stmt = db.prepare(query);
      if (/^\s*(SELECT|WITH)/i.test(query)) {
        const rows = stmt.all(...params);
        return { toArray: () => rows, rowsWritten: 0 };
      }
      const res = stmt.run(...params);
      return { toArray: () => [], rowsWritten: Number(res.changes) };
    },
  };
  return { storage: { sql } };
}

async function makeKeys() {
  const pair = await crypto.subtle.generateKey({ name: 'ECDH', namedCurve: 'P-256' }, true, ['deriveBits']);
  const pubRaw = new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey));
  const auth = new Uint8Array(16); crypto.getRandomValues(auth);
  return { p256dh: b64urlEncode(pubRaw), auth: b64urlEncode(auth) };
}

test('DO API: subscribe -> check -> push on new event -> patch -> test-push -> delete', async () => {
  const pushes = [];
  const feedRef = { feed: [...feedFixture] };
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts = {}) => {
    const u = String(url);
    if (u.startsWith('https://polisen.se/api/events')) {
      return new Response(JSON.stringify(feedRef.feed), { status: 200, headers: { 'Content-Type': 'application/json' } });
    }
    pushes.push({ url: u, opts });
    return new Response('', { status: 201 });
  };
  try {
    const inst = new HandelsePushDO(makeCtx(), {});
    const call = (path, method, body, token) => inst.fetch(new Request('https://larmkoll-push.internal' + path, {
      method,
      headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: 'Bearer ' + token } : {}) },
      body: body ? JSON.stringify(body) : undefined,
    }));

    // VAPID key is served and self-provisioned.
    const keyResp = await call('/vapid-public-key', 'GET');
    assert.equal(keyResp.status, 200);
    const { publicKey } = await keyResp.json();
    assert.equal(atob(publicKey.replace(/-/g, '+').replace(/_/g, '/')).length, 65);

    // Subscribe a device following Skellefteå.
    const keys = await makeKeys();
    const subResp = await call('/subscriptions', 'POST', {
      subscription: { endpoint: 'https://push.example/device1', keys },
      cities: [{ name: 'Skellefteå', county: 'Västerbottens län' }],
    });
    assert.equal(subResp.status, 201);
    const { token } = await subResp.json();
    assert.match(token, /^[0-9a-f]{64}$/);

    const me = await (await call('/subscriptions/me', 'GET', null, token)).json();
    assert.deepEqual(me.cities, [{ name: 'Skellefteå', county: 'Västerbottens län' }]);

    // First check: establishes the watermark (feedMaxId was 0 at
    // subscribe time, so the check initialises it) — no pushes.
    const check1 = await (await call('/__check', 'POST')).json();
    assert.equal(check1.pushes, 0);
    assert.equal(pushes.length, 0);
    const status1 = await (await call('/status', 'GET')).json();
    assert.equal(status1.subscriptions, 1);
    assert.equal(status1.feedMaxId, maxId);

    // Polisen publishes a new Skellefteå event: exactly one push.
    feedRef.feed = [{
      id: maxId + 1, datetime: '2026-12-18 19:55:00 +01:00',
      name: '18 december 19.50, Brand, Skellefteå', summary: 'Brand i container.',
      url: '/aktuellt/handelser/x/', type: 'Brand',
      location: { name: 'Västerbottens län', gps: '64.75,20.95' },
    }, ...feedFixture];
    const check2 = await (await call('/__check', 'POST')).json();
    assert.equal(check2.pushes, 1);
    assert.equal(pushes.length, 1);
    assert.equal(pushes[0].url, 'https://push.example/device1');

    // And no repeat on the next check.
    const check3 = await (await call('/__check', 'POST')).json();
    assert.equal(check3.pushes, 0);
    assert.equal(pushes.length, 1);

    // PATCH the follow list.
    const patched = await (await call('/subscriptions/me', 'PATCH', { cities: [{ name: 'Umeå' }] }, token)).json();
    assert.deepEqual(patched.cities, [{ name: 'Umeå' }]);

    // Test push goes to the device.
    const tp = await (await call('/subscriptions/me/test-push', 'POST', null, token)).json();
    assert.equal(tp.ok, true);
    assert.equal(pushes.length, 2);

    // Delete: afterwards the token is unknown.
    const del = await (await call('/subscriptions/me', 'DELETE', null, token)).json();
    assert.equal(del.ok, true);
    const meAfter = await call('/subscriptions/me', 'GET', null, token);
    assert.equal(meAfter.status, 401);
  } finally {
    globalThis.fetch = realFetch;
  }
});

test('DO API: bad subscription is a 400, unknown token a 401', async () => {
  const inst = new HandelsePushDO(makeCtx(), {});
  const bad = await inst.fetch(new Request('https://larmkoll-push.internal/subscriptions', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ subscription: { endpoint: 'not-a-url', keys: {} } }),
  }));
  assert.equal(bad.status, 400);
  const noAuth = await inst.fetch(new Request('https://larmkoll-push.internal/subscriptions/me', { method: 'GET' }));
  assert.equal(noAuth.status, 401);
});

test('DO API: the digest flag round-trips through subscribe, GET and PATCH', async () => {
  const inst = new HandelsePushDO(makeCtx(), {});
  const call = (path, method, body, token) => inst.fetch(new Request('https://larmkoll-push.internal' + path, {
    method,
    headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: 'Bearer ' + token } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  }));
  const keys = await makeKeys();
  const subResp = await call('/subscriptions', 'POST', {
    subscription: { endpoint: 'https://push.example/digest1', keys },
    cities: [{ name: 'Skellefteå', county: 'Västerbottens län', digest: true }],
  });
  assert.equal(subResp.status, 201);
  const { token } = await subResp.json();

  const me = await (await call('/subscriptions/me', 'GET', null, token)).json();
  assert.deepEqual(me.cities, [{ name: 'Skellefteå', county: 'Västerbottens län', digest: true }]);

  const patched = await (await call('/subscriptions/me', 'PATCH', {
    cities: [{ name: 'Skellefteå', county: 'Västerbottens län', digest: false }, { name: 'Umeå', digest: true }],
  }, token)).json();
  assert.deepEqual(patched.cities, [
    { name: 'Skellefteå', county: 'Västerbottens län', digest: false },
    { name: 'Umeå', digest: true },
  ]);

  const badFlag = await call('/subscriptions/me', 'PATCH', { cities: [{ name: 'Umeå', digest: 'yes' }] }, token);
  assert.equal(badFlag.status, 400, 'a non-boolean digest flag is a client error');
});

test('DO API: v3 follow entries (kind/groups/quiet) round-trip; bad v3 values are a 400', async () => {
  const inst = new HandelsePushDO(makeCtx(), {});
  const call = (path, method, body, token) => inst.fetch(new Request('https://larmkoll-push.internal' + path, {
    method,
    headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: 'Bearer ' + token } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  }));
  const keys = await makeKeys();
  const entry = { name: 'Västerbottens län', kind: 'county', groups: ['brand', 'brott'], quiet: true, digest: true };
  const subResp = await call('/subscriptions', 'POST', {
    subscription: { endpoint: 'https://push.example/v3', keys },
    cities: [entry],
  });
  assert.equal(subResp.status, 201);
  const { token } = await subResp.json();

  const me = await (await call('/subscriptions/me', 'GET', null, token)).json();
  assert.deepEqual(me.cities, [entry]);

  const badKind = await call('/subscriptions/me', 'PATCH', { cities: [{ name: 'Umeå', kind: 'region' }] }, token);
  assert.equal(badKind.status, 400, 'an unknown kind is a client error');
  const badGroups = await call('/subscriptions/me', 'PATCH', { cities: [{ name: 'Umeå', groups: ['nope'] }] }, token);
  assert.equal(badGroups.status, 400, 'an unknown group id is a client error');
  const badQuiet = await call('/subscriptions/me', 'PATCH', { cities: [{ name: 'Umeå', quiet: 'yes' }] }, token);
  assert.equal(badQuiet.status, 400, 'a non-boolean quiet flag is a client error');
});

test('DO storage: a pre-digest database gains last_digest_date on construction', async () => {
  const ctx = makeCtx();
  // The v1 schema, exactly as deployed before the digest existed.
  ctx.storage.sql.exec(`CREATE TABLE subscriptions (
    token TEXT PRIMARY KEY, endpoint TEXT UNIQUE NOT NULL, p256dh TEXT NOT NULL,
    auth TEXT NOT NULL, cities TEXT NOT NULL DEFAULT '[]', types TEXT NOT NULL DEFAULT '[]',
    watermark INTEGER NOT NULL DEFAULT 0, created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL, fail_count INTEGER NOT NULL DEFAULT 0)`);
  const keys = await makeKeys();
  ctx.storage.sql.exec(
    'INSERT INTO subscriptions (token, endpoint, p256dh, auth, cities, types, watermark, created_ms, updated_ms, fail_count) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
    'a'.repeat(64), 'https://push.example/old', keys.p256dh, keys.auth,
    JSON.stringify([{ name: 'Umeå' }]), '[]', 5, 1000, 1000, 0);

  const inst = new HandelsePushDO(ctx, {}); // constructor must migrate, not crash

  const col = ctx.storage.sql.exec('SELECT last_digest_date FROM subscriptions WHERE token = ?', 'a'.repeat(64)).toArray();
  assert.equal(col.length, 1);
  assert.equal(col[0].last_digest_date, null, 'existing rows start un-digested');

  const me = await inst.fetch(new Request('https://larmkoll-push.internal/subscriptions/me', {
    method: 'GET', headers: { Authorization: 'Bearer ' + 'a'.repeat(64) },
  }));
  assert.equal(me.status, 200);
  assert.deepEqual((await me.json()).cities, [{ name: 'Umeå' }]);
});
