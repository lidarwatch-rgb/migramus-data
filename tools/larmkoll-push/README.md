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

## Morning digest ("Morgonsammanfattning 07:00")

A follow entry may carry `digest: true` for a city. The same
every-minute cron then also runs `runDigestCycle` after the alarm
diff:

- **When**: due once Europe/Stockholm passes **07:00** (the window
  math is done with `Intl` in the Europe/Stockholm zone, DST-safe).
- **What**: for each digest city, the register is queried per city
  (`?locationName=…`, because the national 500 may not reach back
  over a whole busy night), results are fold-matched locally on the
  parsed city, filtered to events Polisen **published 22:00–07:00**
  and to the subscription's type filter.
- **Push**: one per digest city —
  `{ type:'morning_digest', title: "I natt i {stad}: N händelser",
  body: <up to 3 most frequent types, e.g. "2× Trafikolycka ·
  Brand">, url: "/?city={stad}" }`, sent with a per-day-per-city
  `Topic` so a duplicate would collapse at the push service.
- **Quiet night = silence.** Zero matching events sends nothing —
  but the day still counts as processed.
- **Exactly-once** per subscription per day: the
  `last_digest_date` column is written only after every digest city
  of the subscription was processed without failure. A register or
  push failure leaves the date unmarked and the next minute retries;
  a 404/410 deletes the subscription as usual.
- Caps per run: **40 digest pushes, 60 digest city fetches**;
  overflow defers (unmarked) to a later minute.
- Storage: `last_digest_date` is part of the schema for new
  databases; the DO constructor adds it via a guarded
  `ALTER TABLE` for databases created before the digest existed.

Digest fetches add at most (digest cities) register requests per
day — one per digest city per day in practice, since the guard
marks the subscription done at the first post-07:00 run.

## Follow entries v3: county follows, group filters, quiet hours

A follow entry (`cities` array) may now carry three extra fields;
legacy entries without them behave exactly as before:

- **`kind`: `"city"` (default) or `"county"`.** A county entry's
  `name` is a county name (e.g. `"Västerbottens län"`) and matches
  every event whose register county (`location.name`, exposed by
  the parser as `county`) equals it exactly. Its push payload links
  to `/?county={name}` instead of `/?city={name}`.
- **`groups`: an optional list of up to 5 group ids** —
  `brott`, `brand`, `trafik`, `ovrigt`, `vag`. When present and
  non-empty, only events whose group is listed match *for that
  entry*; absent/empty means all groups. The grouping mirrors the
  app's `feed-utils.js` exactly (ordered rules on the folded type:
  brand → trafik → brott, fallback `ovrigt`), so `Brand`/`Mordbrand`
  are fires, never robberies, and `Rattfylleri` is traffic, not
  crime. `vag` is reserved — no police type maps to it yet. The
  subscription-level `types` filter still applies globally, on top
  of every entry, in both the alarm diff and the digest.
- **`quiet`: an optional boolean.** During **quiet hours,
  23:00–06:00 Europe/Stockholm**, an event that matches only
  through `quiet: true` entries is *held* — no push — unless it is
  **major**: its group is `brand`, or its folded type contains
  `mord`, `dråp` (folded `drap`), `explosion` or `skottlossning`.
  Held events are processed, not deferred: the watermark advances
  past them, so they never arrive late after 06:00. If the same
  event also matches through a non-quiet entry it pushes normally.
  Nothing is lost for a quiet user who also has `digest: true`:
  held events published 22:00–07:00 still appear in the 07:00
  morning digest, which reads the night window itself and is not
  affected by `quiet`. Digest entries may also be county follows
  and honour the per-entry `groups` filter.

Invalid v3 values (`kind` outside `"city"`/`"county"`, a `groups`
entry outside the id set or more than 5 of them, a non-boolean
`quiet`) are rejected with a 400 by `validateFollows`.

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
maximum. A city entry may add `"digest": true` (boolean) to opt the
city into the morning digest; anything non-boolean is a 400.

### `GET /subscriptions/me` (Bearer)
→ `{ "cities": [...], "types": [...], "createdAt": "..." }` — city
entries come back verbatim, digest flags included.

### `PATCH /subscriptions/me` (Bearer)
Body `{ "cities": [...] }` and/or `{ "types": [...] }` → the updated
follow list. This is what the app calls on every follow/unfollow
and on every digest toggle.

### `DELETE /subscriptions/me` (Bearer)
Deletes the subscription server-side. Also call the browser's
`subscription.unsubscribe()`.

### `POST /subscriptions/me/test-push` (Bearer)
Sends a Swedish test notification → `{ "ok": true, "pushStatus": 201 }`.

### `GET /status`
→ counts only: `{ ok, subscriptions, pushesSentTotal,
digestsSentTotal, feedMaxId, lastRun: { at, subs, candidates,
matched, pushes, deadSubs, deferred, errors, feedEvents } }`.
`POST /__check` answers with the alarm summary plus a `digest`
summary object for the same run.

Note for iOS: Web Push requires the app installed to the home screen
(iOS 16.4+). The app treats an unavailable `PushManager` as "alarms
not available here" and says so.

## Deploy (done 2026-12-18; digest ships with the next publish)

The worker is **deployed** (git-connected from the migramus-data
repo, `tools/larmkoll-push`, root directory `push-worker`; the
`wrangler.toml` here names the Worker `larmkoll-push`, declares the
`* * * * *` cron and creates the `HandelsePushDO` namespace via its
`v1` migration) and live at
`https://larmkoll-push.lidarwatch.workers.dev`. Publishing the
morning-digest change is the same route as any worker change: copy
`worker.js` (+ tests) into `tools/larmkoll-push` in migramus-data,
commit, push — Workers Builds redeploys. The `last_digest_date`
migration runs itself in the DO constructor on first boot; no
dashboard step is needed. Verify afterwards: `GET /status` →
`{ "ok": true, ..., "digestsSentTotal": 0 }` and
`GET /vapid-public-key` returns a key.

No secrets, no env vars, no KV namespaces to create.

## Files

- `worker.js` — the whole Worker (API, Durable Object, checker,
  morning digest, register parser mirror, VAPID + RFC 8291 push
  crypto).
- `wrangler.toml` — name, 1-minute cron, DO binding + migration.
- `test/push.test.mjs` — crypto round-trip (independent RFC 8291
  decryption), VAPID JWT verification, parser/matching, the diff
  (watermark init, exactly-once pushes, type filter, per-sub cap
  deferral, dead-subscription cleanup) and the digest (due/not-due,
  window edges, quiet night, exactly-once, type filter, 410
  cleanup, failure defers).
- `test/do.test.mjs` — the DO's HTTP API end to end against a real
  SQLite database, including "second identical check sends
  nothing", the digest-flag round-trip and the pre-digest schema
  migration.

Run tests with `npm test`.
