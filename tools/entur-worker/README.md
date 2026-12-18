# entur-reduce

Standalone Cloudflare Worker that performs Reskoll's Norwegian
vehicle join OFF the Pages request path, and serves one compact
whole-country JSON:

- `GET /vehicles.json` — `{ builtAt, source: 'Entur', vehicles: [...] }`
  (app-shaped vehicles: position, line, from/to, live delay;
  ~2,400 vehicles, ~1.4 MB JSON / ~250 KB gzipped)
- `GET /delays.json` — `{ builtAt, delays: { tripId: { delaySec, cancelled } } }`
- `GET /status` — last-build diagnostics, including `mode`
  (`compact-index+tu` when TripUpdates joined, `compact-index`
  for a degraded positions-only build)

A 1-minute cron keeps the build warm; responses are also held in
the Cache API for ~30 s. If a build fails, the previous build is
served with its original `builtAt` — staleness is visible, never
hidden. The Pages adapter (`functions/adapters/entur.js` in
resrobot-web) prefers this Worker and falls back to a VP-only
in-Pages join when it is unreachable, so the app works before and
after this Worker is connected — connecting it upgrades Norway's
map with live delays.

## How the build fits the free tier (measured 2026-12-18)

The first build reused the app's generic protobuf decoder and the
eleven full trips indexes and died with Cloudflare error 1102 in
this Worker too: locally the generic TripUpdates decode took
~1.3 s and materialised ~393k stop objects (~100 MB heap), and
normalising one county index (no-ruter) took ~170 ms / ~44 MB.
The current build instead:

1. scans both feeds with a single-pass protobuf **wire scanner**
   (plain-number varints, no per-field/per-stop objects) —
   TripUpdates is reduced on the fly to per-trip delay summaries
   (trip delay, cancelled flag, first upcoming stop's delay);
2. joins against the **compact static index**
   (`dist/no-vehicle-index.json`, 5.1 MB, FNV-1a-keyed) — the same
   index the in-Pages fallback uses.

Local end-to-end build: ~0.45 s, ~34 MB heap, 2,442 vehicles,
99.4% resolved, ~1,900 with a live delay. Scanner output was
verified byte-equivalent to the old parsers on a live feed
snapshot (0 mismatches on vehicles, delays view and per-vehicle
delayMin). Trade-off: the compact index has no stop ids or
journey clock times, so `originDeparture`/`destEta` stay null —
positions, lines, from/to and delays are unaffected.

## Deploy (one dashboard step — the only manual part)

This Worker is deployed by Cloudflare Workers Builds from the
migramus-data GitHub repo, exactly like `waltti-do`:

1. Cloudflare dashboard (account lidarwatch@gmail.com) →
   **Workers & Pages** → **Create** → **Worker** →
   **Connect to Git** → repo **lidarwatch-rgb/migramus-data**.
2. Root directory: `tools/entur-worker` (the wrangler.toml there
   names the Worker `entur-reduce`; build command empty, deploy
   command `npx wrangler deploy` — the Workers Builds defaults).
3. Save and deploy. The production URL becomes
   `https://entur-reduce.lidarwatch.workers.dev` — the exact URL
   the Pages adapter already defaults to
   (`ENTUR_REDUCER_URL` env can override it).

No secrets, no bindings, no Durable Objects. Free tier is enough:
one sub-second build per minute ≈ 43k Worker invocations/month
worst case (cron) + cache-served reads.

## Files

- `worker.js` — GENERATED, do not edit by hand.
- `src-head.js` — the standalone reducer host (edit this).
- `generate.mjs` — rebuilds worker.js from src-head.js + the
  app's own gtfsrt.js/entur.js functions:
  `node generate.mjs`
- `publish.py` — pushes this directory to
  `tools/entur-worker/` in migramus-data via the GitHub API.
- `smoke.mjs` — node smoke test: the generated Worker's wire
  scanner vs the app's own parser on a real captured feed sample
  (`fixtures/entur-vp-sample.pb`), occupancy included.
  Run: `node smoke.mjs`.
