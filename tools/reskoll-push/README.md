# reskoll-push

Standalone Cloudflare Worker that gives Reskoll's watches (Mina
bevakningar) **real alarms**: it re-checks watched departures
server-side and sends a Web Push even when the app is closed.

Until now a watch only lived inside the open page — `app.js`
re-polled the boards on an interval and notified through the page's
own `Notification` API, so closing the app killed the watch. This
Worker is the server half. The client half (subscribing, mirroring
watches here, rendering pushes in the service worker) is v137; the
exact contract it must implement is below.

## How it works

- Devices register an **anonymous** push subscription (endpoint +
  keys) and get back a random bearer token. No accounts, no email
  addresses — the token is the only identity, and it never leaves
  the device except as an `Authorization: Bearer` header to this
  Worker.
- Each watch mirrors the client's own watch object (country, mode,
  query/stopId, departure id, line, destination, scheduled time,
  initial snapshot) plus an alert threshold (default **10 min**).
- A **cron every 5 minutes** runs the checker inside the Durable
  Object: due watches are grouped by departure board, each board is
  fetched **once** from the app's own production endpoint
  (`https://reskoll.app/api/departures`, the same URLs the client
  builds), each watch is diffed against its stored snapshot, and a
  push is sent on a significant change.
- Alert rules are the client's own (`diffWatch`/`isSignificant`)
  with the delay floor replaced by the watch's threshold:
  **becomes cancelled → always alert; track/platform change →
  always alert; delay ≥ threshold and still growing → alert.**
  Everything else updates the snapshot silently.
- The push payload is **keys + data** (change codes, the new
  snapshot, the watch identity, the watch's language) so the app's
  service worker renders the text in the user's language. A plain
  fallback title/body in the watch's language (sv/fi/nb/da/en, else
  English) rides along for renderers that cannot localise.
- Watches **expire on their own**: the stored expiry follows the
  latest known effective time + 45 min grace (hard cap: scheduled +
  12 h), and a departure that vanishes from the board after its
  time has passed retires the watch quietly. Push subscriptions
  that answer **404/410** are deleted with all their watches.
  Watchless subscriptions are pruned after 7 days.
- **VAPID keys self-provision**: the Durable Object generates its
  ECDSA P-256 keypair on first use (WebCrypto), stores it in its
  own storage, and serves only the public key. The private key
  never leaves the DO — there are **no dashboard secrets to set**.

## Storage choice: one SQLite Durable Object

Everything lives in a single SQLite-backed Durable Object
(subscriptions, watches, snapshots, VAPID keys, counters).

- **Why not KV:** the free tier allows only **1,000 KV writes/day**;
  every check updates a watch snapshot. KV would be exhausted by
  ~25 watches. SQLite DO storage allows ~**100k rows written/day**
  and ~**5M rows read/day** on the free tier.
- **Why a DO at all:** single-writer serialisation means the cron
  and the API can never race, and the project already runs this
  exact pattern (waltti-do). One global instance is plenty at this
  scale and keeps the checker one hop from the data.

## Quota math (free tier, Waltti lesson applied)

Design budgets: 100k Worker requests/day, 100k DO requests/day,
100k SQLite rows written/day, 5M rows read/day. Nothing here runs
per-second; the cron is the only clock.

Fixed cost, independent of users: **288 cron runs/day** = 288
Worker invocations + 288 DO requests (0.3% of the DO budget).

Per check of one watch: 1 row read + 1 row written (the snapshot /
next-check update) + a share of one board fetch (watches on the
same board share it) + a push fetch only when something changed.
Check cadence: every 30 min while the departure is >3 h out, every
5 min inside 3 h → ≈38 checks for a watch added ~4 h ahead, ≈78
for one added a full day ahead.

| Active watches/day | Checks/day | Rows written/day | vs 100k write budget |
|---|---|---|---|
| 10 | ~0.4–0.8k | ≤0.8k | <1% |
| 100 | ~4–8k | ≤8k | ≤8% |
| 1,000 | ~38–78k | ≤78k | ≤78% worst case, ~38% typical |

Rows read stay ≤2% of the 5M budget at 1,000 watches. Per-run caps
keep any single cron invocation inside the free tier's 50-subrequest
limit: at most **18 board fetches** and **24 push sends** per run;
overflow stays due and is picked up 5 minutes later. Board fetches
hit reskoll.app's `/api/departures`, which is edge-cached for 30 s,
so the Pages side barely notices.

The binding constraint at sustained >1,000 day-ahead watches would
be SQLite rows written. First lever if that day ever comes: persist
next-check times in batches. Second lever: Workers Paid removes
the ceiling. Neither is needed now.

## Client contract (for v137 — implement exactly this)

Base URL (after the Git-connect step below):
`https://reskoll-push.lidarwatch.workers.dev`

CORS is open to `https://reskoll.app` and
`https://migramus.pages.dev`. All bodies are JSON. Management calls
use `Authorization: Bearer <token>`.

### `GET /vapid-public-key`
→ `200 { "publicKey": "<base64url, 65-byte uncompressed P-256 point>" }`
Pass it to `pushManager.subscribe({ userVisibleOnly: true, applicationServerKey })`
(decoded to bytes). Cache it in the client; it never rotates unless
the DO storage is wiped.

### `POST /subscriptions`
Body: `{ "subscription": <the browser's PushSubscription.toJSON()>, "lang": "sv" }`
→ `201 { "token": "<64 hex chars>" }`. Store the token on the device
(localStorage). Re-subscribing the same endpoint rotates the token
and drops the old one's watches — subscribe first, then add watches.
Errors: `400 { "error": "..." }`.

### `GET /subscriptions/me`  (Bearer)
→ `{ "lang", "createdAt", "watches": [ <watch view>, ... ] }`
Watch view: `{ key, country, mode, query, stopId, stopName, id,
line, destination, scheduledTime, time, track, status, delayMin,
cancelled, thresholdMin, expiresAt }` — the current snapshot, so the
client can reconcile its local watches on load. `401` = token
unknown (re-subscribe).

### `PATCH /subscriptions/me`  (Bearer)
Body `{ "lang": "fi" }` → `{ "ok": true, "lang": "fi" }`.
Call when the user changes the app language.

### `DELETE /subscriptions/me`  (Bearer)
Deletes the subscription and all its watches server-side. Also call
the browser's `subscription.unsubscribe()`.

### `POST /subscriptions/me/watches`  (Bearer)
Body — the client's watch object, same field names as `app.js`
(`toggleWatch`), plus the threshold:
```json
{
  "key": "se|buses|centralen|740000053-x",   // the client's watchKey()
  "country": "se",                            // se | fi | no
  "mode": "buses",                            // trains | buses
  "query": "Centralen",
  "stopId": "740000053", "stopName": "Centralen",
  "id": "<departure id>", "line": "401", "destination": "Centrum",
  "scheduledTime": "2026-12-18T10:30:00.000Z",
  "time": "2026-12-18T10:30:00.000Z",          // effective time at add
  "track": null, "status": "On time", "delayMin": 0, "cancelled": false,
  "thresholdMin": 10                          // optional, default 10
}
```
→ `201 { "watch": <watch view> }`. Adding the same `key` again
replaces the watch (upsert). `400` on a past departure or a
non-live country.

### `DELETE /subscriptions/me/watches/<urlencoded key>`  (Bearer)
→ `{ "ok": true, "removed": 1 }`.

### `POST /subscriptions/me/test-push`  (Bearer)
Sends a test notification to this device → `{ "ok": true, "pushStatus": 201 }`.
`410` means the push service has dropped the subscription.

### `GET /status`
→ counts only, no personal data: `{ ok, subscriptions, watches,
pushesSentTotal, lastRun: { at, due, boards, checked, alerts,
pushes, expired, deadSubs, deferred, errors, prunedSubs } }`.

### Push payload (what the service worker receives)
```json
{
  "type": "watch_alert", "v": 1, "lang": "sv",
  "watchKey": "se|buses|centralen|...",
  "watch": { "line": "401", "destination": "Centrum",
             "stopName": "Centralen", "country": "se", "mode": "buses" },
  "changes": [ { "code": "delay", "delayMin": 15, "thresholdMin": 10 },
               { "code": "track", "from": "3", "to": "5" },
               { "code": "cancelled" } ],
  "snapshot": { "time": "...", "scheduledTime": "...", "track": "5",
                "status": "Delayed +15 min", "delayMin": 15, "cancelled": false },
  "title": "Reskoll: 401 → Centrum",   // fallback, watch's language
  "body": "Försenat +15 min"           // fallback, watch's language
}
```
The service worker should render from `changes` + `snapshot` with
the app's own i18n (suggested keys: `push_cancelled`, `push_delay`
with `{min}`, `push_track` with `{to}`), and may use `title`/`body`
verbatim as a fallback. Test pushes arrive as
`{ "type": "test", "v": 1, "lang", "title", "body" }`.
Notifications are sent with `TTL: 3600`, `Urgency: high` and a
per-watch `Topic`, so an undelivered "delayed" is replaced by a
later "cancelled" for the same watch instead of stacking.

Client flow, in order: when the first watch is added and no token
is stored → fetch the VAPID key, `pushManager.subscribe`, POST the
subscription, store the token → POST the watch. On every local
watch add/remove, mirror it here. On app load with a stored token,
GET `/subscriptions/me` to reconcile. Note for iOS: Web Push there
requires the app installed to the home screen (iOS 16.4+); the
client should treat an unavailable `PushManager` as "alarms only
while the app is open", exactly today's behaviour.

## Deploy (one dashboard step — the only manual part)

This Worker is deployed by Cloudflare Workers Builds from the
migramus-data GitHub repo, exactly like `waltti-do` and
`entur-reduce`:

1. Cloudflare dashboard (account lidarwatch@gmail.com) →
   **Workers & Pages** → **Create** → **Worker** →
   **Connect to Git** → repo **lidarwatch-rgb/migramus-data**.
2. Root directory: `tools/reskoll-push` (the wrangler.toml there
   names the Worker `reskoll-push`, declares the `*/5` cron and
   creates the `PushStoreDO` namespace via its `v1` migration;
   build command empty, deploy command `npx wrangler deploy` —
   the Workers Builds defaults).
3. Save and deploy. The production URL becomes
   `https://reskoll-push.lidarwatch.workers.dev`.
4. Verify: `GET /status` answers `{ "ok": true, ... }` and
   `GET /vapid-public-key` returns a key (its existence proves the
   DO self-provisioned VAPID — no secret was set anywhere).

No secrets, no env vars, no KV namespaces to create.

## Files

- `worker.js` — the whole Worker (API, Durable Object, checker,
  VAPID + RFC 8291/8292 push crypto on WebCrypto; no dependencies).
- `wrangler.toml` — name, cron, DO binding + migration.
- `test/push.test.mjs` — crypto round-trip (decrypted with an
  independent RFC 8291 implementation), VAPID JWT verification,
  change rules, and the checker against mocked boards/push
  endpoints (grouping, threshold, dead-subscription cleanup,
  expiry, cadences).
- `test/do.test.mjs` — the DO's HTTP API end to end against a real
  SQLite database, including "second identical check sends no
  repeat alert".
- `publish.py` — pushes this directory to `tools/reskoll-push/` in
  migramus-data via the GitHub API.

Run tests with `npm test`. **No live push to a real device has
been sent yet** — that needs the v137 client (a browser
subscription) to exist first.
