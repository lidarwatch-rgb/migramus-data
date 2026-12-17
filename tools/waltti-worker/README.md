# waltti-do

Standalone Cloudflare Worker that hosts the `WalttiVehiclesDO` Durable Object
for Migrabot. It keeps a live MQTT connection to Digitransit (Waltti cities)
and serves vehicle positions to the migramus Pages project through the
cross-script Durable Object binding `WALTTI_VEHICLES`.

Deployed by Cloudflare Workers Builds from this directory (wrangler.toml).
The DO class namespace is created by the `v1` migration in wrangler.toml —
dashboard editor deploys do not run migrations, which is why this Worker is
Git-connected.

The DO is ON DEMAND (the free variant, since 2026-12-17): it subscribes only
to Waltti feeds covering areas actually being viewed and lets each
subscription lapse 3 minutes after the last query for its area, so the free
tier's daily Durable Object request quota survives real use. (Always-warm
burned the 100k/day quota in ~84 minutes — WebSocket messages bill as DO
requests.) A cold city needs ~6 s to warm; that trade-off is deliberate.
See the header comment in worker.js for the full design and budget.

worker.js is GENERATED — do not edit by hand. After changing
`resrobot-web/functions/adapters/waltti.js` (or `gtfsrt.js`), regenerate with
`node generate.mjs` and push the result.
