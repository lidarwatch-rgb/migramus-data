# waltti-do

Standalone Cloudflare Worker that hosts the `WalttiVehiclesDO` Durable Object
for Migrabot. It keeps a live MQTT connection to Digitransit (Waltti cities)
and serves vehicle positions to the migramus Pages project through the
cross-script Durable Object binding `WALTTI_VEHICLES`.

Deployed by Cloudflare Workers Builds from this directory (wrangler.toml).
The DO class namespace is created by the `v1` migration in wrangler.toml —
dashboard editor deploys do not run migrations, which is why this Worker is
Git-connected.

The DO is ON DEMAND with two hard quota caps (since 2026-12-18, after the
second burn of the free tier's 100k daily Durable Object requests):
it subscribes only to Waltti feeds covering areas actually being viewed
and lets each subscription lapse 3 minutes after the last query for its
area; an interest gate refuses to wake feeds for bboxes larger than
25 deg² (a country-sized view is answered from the cache but lights
nothing) and caps each query at 6 feeds; and the broker connection is
duty-cycled — it samples 15 s per minute and rests in between, serving
the cache, which divides the billed WebSocket-message volume by four.
A cold city needs ~6 s to warm; a Waltti position can be up to ~a minute
older than under continuous reception (still inside the 120 s freshness
limit, timestamps are the feed's own). See the header comment in
worker.js (SECOND BURN note) for the measured feed rates and the math.

worker.js is GENERATED — do not edit by hand. After changing
`resrobot-web/functions/adapters/waltti.js` (or `gtfsrt.js`), regenerate with
`node generate.mjs` and push the result.
