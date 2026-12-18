# larmkoll-push

Standalone Cloudflare Worker that gives Larmkoll its alarms: it polls
Polisens händelseregister **every minute** and sends a Web Push the
moment Polisen publishes a new event in a city a user follows — even
when the app is closed. Newspapers watch the same register and add
editorial delay on top; this worker's whole job is to have none.

The design is cloned from Reskoll's proven `reskoll-push` worker:
VAPID keys self-provision inside a single SQLite Durable Object,
RFC 8291/8292 push crypto on WebCrypto, no dependencies, no accounts,
no email addresses — a subscription is an anonymous push endpoint
plus a random bearer token the device keeps.

## How it works

- Devices register a push subscription plus a **follow list**:
  one or more cities (name + county, as in the app's GeoNames index)
  and an optional list of register types (`Brand`, `Misshandel`, …);
  an empty type list means all types.
- A **cron every minute** runs the checker inside the Durable Object:
  one fetch of `https://polisen.se/api/events` (latest 500 events),
  then a per-subscription diff **by register id** — ids grow
  monotonically with publication. An event is pushed when
  `id > watermark`, its parsed city folded-matches (å/ä/ö-insensitive)
  a followed city, and its type passes the filter.
- The **watermark** starts at the feed's current maximum when a
  subscription is created — nobody is flooded with the backlog — and
  advances only past events fully processed for that subscription,
  so a capped run defers the rest to the next minute instead of
  dropping alarms.
- Push payload: `{ type:'police_event', eventId, city, eventType,
  title: "{type} i {city}", body: <Polisen's own summary, ≤140
  chars>, url: "/?city={city}" }` — the app's service worker renders
  it verbatim. Facts are Polisen's; the worker adds nothing.
- Caps per run: **40 pushes total, 5 per subscription**, 500
  subscriptions scanned. Push subscriptions answering **404/410**
  are deleted.

## Quota math (free tier)

Fixed cost: **1,440 cron runs/day** = 1,440 Worker invocations +
1,440 DO requests (2.9% / 1.4% of the 100k daily budgets) + 1,440
fetches of polisen.se (one per run, shared by all subscriptions).
SQLite writes: one watermark row per subscription that had new
candidate events, plus one meta row per run — even with 1,000 active
followers in busy cities this stays in the low thousands per day
against a ~100k rows/day budget. Push sends are bounded by real
publication volume (~100 events/day nationally; a Stockholm follower
sees a fraction of them). Why every minute and not every 2–5: the
difference is ≤720 DO requests/day (0.7% of budget), and freshness is
the product.

## Client contract

Base URL (after the deploy step below):
`https://larmkoll-push.lidarwatch.workers.dev`

CORS is open to the origins in `APP_ORIGINS` in `worker.js`
(the Pages origin once created, plus localhost for the prototype —
update the list before deploying to a different origin). All bodies
are JSON. Management calls use `Authorization: Bearer <token>`.

### `GET /vapid-public-key`
→ `200 { "publicKey": "<base64url, 65-byte uncompressed P-256 point>" }`

### `POST /subscriptions`
Body: `{ "subscription": <PushSubscription.toJSON()>,
         "cities": [{ "name": "Skellefteå", "county": "Västerbottens län" }],
         "types": ["Brand"] }` (`types` optional)
→ `201 { "token": "<64 hex chars>" }`. Re-subscribing the same
endpoint rotates the token. The watermark starts at the current feed
maximum.

### `GET /subscriptions/me` (Bearer)
→ `{ "cities": [...], "types": [...], "createdAt": "..." }`

### `PATCH /subscriptions/me` (Bearer)
Body `{ "cities": [...] }` and/or `{ "types": [...] }` → the updated
follow list. This is what the app calls on every follow/unfollow.

### `DELETE /subscriptions/me` (Bearer)
Deletes the subscription server-side. Also call the browser's
`subscription.unsubscribe()`.

### `POST /subscriptions/me/test-push` (Bearer)
Sends a Swedish test notification → `{ "ok": true, "pushStatus": 201 }`.

### `GET /status`
→ counts only: `{ ok, subscriptions, pushesSentTotal, feedMaxId,
lastRun: { at, subs, candidates, matched, pushes, deadSubs, deferred,
errors, feedEvents } }`.

Note for iOS: Web Push requires the app installed to the home screen
(iOS 16.4+). The app treats an unavailable `PushManager` as "alarms
not available here" and says so.

## Deploy (one dashboard step — Petri-gated, not yet done)

1. Cloudflare dashboard (account lidarwatch@gmail.com) →
   **Workers & Pages** → **Create** → **Worker** → **Connect to Git**
   → the repo/folder holding this package, root directory =
   `push-worker` (the `wrangler.toml` here names the Worker
   `larmkoll-push`, declares the `* * * * *` cron and creates the
   `HandelsePushDO` namespace via its `v1` migration).
2. Save and deploy. Production URL becomes
   `https://larmkoll-push.lidarwatch.workers.dev`.
3. Verify: `GET /status` → `{ "ok": true, ... }` and
   `GET /vapid-public-key` returns a key (its existence proves the
   DO self-provisioned VAPID — no secret was set anywhere).
4. If the app's production origin is not
   `https://larmkoll.pages.dev`, add it to `APP_ORIGINS` in
   `worker.js` and confirm `pushApiBase` in the app's `config.js`.

No secrets, no env vars, no KV namespaces to create.

## Files

- `worker.js` — the whole Worker (API, Durable Object, checker,
  register parser mirror, VAPID + RFC 8291 push crypto).
- `wrangler.toml` — name, 1-minute cron, DO binding + migration.
- `test/push.test.mjs` — crypto round-trip (independent RFC 8291
  decryption), VAPID JWT verification, parser/matching, and the diff
  (watermark init, exactly-once pushes, type filter, per-sub cap
  deferral, dead-subscription cleanup).
- `test/do.test.mjs` — the DO's HTTP API end to end against a real
  SQLite database, including "second identical check sends nothing".

Run tests with `npm test`. **No live push to a real device has been
sent yet** — that needs the deployed worker and a browser
subscription, i.e. the deploy step above.
