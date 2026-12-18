// End-to-end smoke test of the PushStoreDO HTTP API against a real
// SQLite database (node:sqlite standing in for the Durable Object's
// SQL storage, adapted to the same exec()/toArray()/rowsWritten
// surface). The push service and reskoll.app boards are mocked via
// global fetch; the cryptography is real.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { PushStoreDO, b64urlEncode } from '../worker.js';

function makeCtx() {
  const db = new DatabaseSync(':memory:');
  const sql = {
    exec(query, ...params) {
      // Multi-statement SQL (the schema) goes through db.exec;
      // prepare() would only run its first statement.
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

test('DO API: subscribe -> watch -> status -> test-push -> __check -> unsubscribe', async () => {
  const pushes = [];
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, opts = {}) => {
    const u = String(url);
    if (u.startsWith('https://reskoll.app/api/departures')) {
      return new Response(JSON.stringify({ configured: true, departures: [
        { id: 'D1', line: '401', destination: 'Centrum', time: '2026-12-18T10:50:00.000Z', scheduledTime: '2026-12-18T10:30:00.000Z', track: null, status: 'Delayed +20 min', delayMin: 20, cancelled: false },
      ] }), { status: 200, headers: { 'Content-Type': 'application/json' } });
    }
    pushes.push({ url: u, opts });
    return new Response('', { status: 201 });
  };
  try {
    const inst = new PushStoreDO(makeCtx(), {});
    const call = (path, method, body, token) => inst.fetch(new Request('https://reskoll-push.internal' + path, {
      method,
      headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: 'Bearer ' + token } : {}) },
      body: body ? JSON.stringify(body) : undefined,
    }));

    // VAPID public key endpoint (self-provisioned inside the DO).
    const vapidResp = await call('/vapid-public-key', 'GET');
    const vapidBody = await vapidResp.json();
    assert.equal(vapidResp.status, 200);
    assert.equal(b64urlLen(vapidBody.publicKey), 65);

    // Subscribe.
    const keys = await makeKeys();
    const subResp = await call('/subscriptions', 'POST', {
      subscription: { endpoint: 'https://push.example/device1', keys }, lang: 'sv',
    });
    assert.equal(subResp.status, 201);
    const { token } = await subResp.json();
    assert.match(token, /^[0-9a-f]{64}$/);

    // Bad token is refused.
    assert.equal((await call('/subscriptions/me', 'GET', null, 'deadbeef')).status, 401);

    // Add a watch for a departure 30 min from "now" in fixture time.
    // The DO uses real Date.now(); use a departure relative to it.
    const sched = new Date(Date.now() + 30 * 60000);
    const watchResp = await call('/subscriptions/me/watches', 'POST', {
      key: 'se|buses|centralen|D1', country: 'se', mode: 'buses', query: 'Centralen',
      stopId: 'S1', stopName: 'Centralen', id: 'D1', line: '401', destination: 'Centrum',
      scheduledTime: sched.toISOString(), time: sched.toISOString(),
      track: null, status: 'On time', delayMin: 0, cancelled: false, thresholdMin: 10,
    }, token);
    assert.equal(watchResp.status, 201);

    const me = await (await call('/subscriptions/me', 'GET', null, token)).json();
    assert.equal(me.watches.length, 1);
    assert.equal(me.watches[0].key, 'se|buses|centralen|D1');

    // Test push reaches the (mock) push service, VAPID-signed.
    const tp = await call('/subscriptions/me/test-push', 'POST', {}, token);
    assert.equal((await tp.json()).ok, true);
    assert.equal(pushes.length, 1);
    assert.match(pushes[0].opts.headers['Authorization'], /^vapid t=/);

    // A check cycle: the fixture board says +20 min -> one alert push.
    const check = await (await call('/__check', 'POST')).json();
    assert.equal(check.ok, true);
    assert.equal(check.alerts, 1);
    assert.equal(pushes.length, 2);

    // A second cycle with the same board state: no repeat alert
    // (snapshot already carries the 20 min delay; no growth).
    const check2 = await (await call('/__check', 'POST')).json();
    assert.equal(check2.alerts, 0);
    assert.equal(pushes.length, 2);

    // Status reports counts only.
    const status = await (await call('/status', 'GET')).json();
    assert.equal(status.subscriptions, 1);
    assert.equal(status.watches, 1);
    assert.equal(status.pushesSentTotal, 1);

    // Remove the watch, then unsubscribe entirely.
    const del = await (await call('/subscriptions/me/watches/' + encodeURIComponent('se|buses|centralen|D1'), 'DELETE', null, token)).json();
    assert.equal(del.removed, 1);
    await call('/subscriptions/me', 'DELETE', null, token);
    const status2 = await (await call('/status', 'GET')).json();
    assert.equal(status2.subscriptions, 0);
    assert.equal(status2.watches, 0);
  } finally {
    globalThis.fetch = realFetch;
  }
});

function b64urlLen(s) {
  const pad = s + '='.repeat((4 - (s.length % 4)) % 4);
  return Buffer.from(pad.replace(/-/g, '+').replace(/_/g, '/'), 'base64').length;
}
