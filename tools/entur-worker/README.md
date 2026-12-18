# entur-reduce

Standalone Cloudflare Worker that performs Reskoll's Norwegian
vehicle join (Entur VehiclePositions + TripUpdates + the eleven
published NO trips indexes) OFF the Pages request path, and serves
one compact whole-country JSON:

- `GET /vehicles.json` — `{ builtAt, source: 'Entur', vehicles: [...] }`
  (app-shaped vehicles: position, line, from/to, delay, journey
  clock times; ~2,400 vehicles, ~1.6 MB JSON / ~250 KB gzipped)
- `GET /delays.json` — `{ builtAt, delays: { tripId: { delaySec, cancelled } } }`
- `GET /status` — last-build diagnostics

A 1-minute cron keeps the build warm; responses are also held in
the Cache API for ~30 s. If a build fails, the previous build is
served with its original `builtAt` — staleness is visible, never
hidden. The Pages adapter (`functions/adapters/entur.js` in
resrobot-web) prefers this Worker and falls back to a VP-only
in-Pages join when it is unreachable, so the app works before and
after this Worker is connected — connecting it only upgrades
Norway to full fidelity (delays + journey times).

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
one ~5 s build per minute ≈ 43k Worker invocations/month worst
case (cron) + cache-served reads.

## Files

- `worker.js` — GENERATED, do not edit by hand.
- `src-head.js` — the standalone reducer host (edit this).
- `generate.mjs` — rebuilds worker.js from src-head.js + the
  app's own gtfsrt.js/entur.js functions:
  `node generate.mjs`
- `publish.py` — pushes this directory to
  `tools/entur-worker/` in migramus-data via the GitHub API.
