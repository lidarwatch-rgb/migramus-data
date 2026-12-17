# waltti-do

Standalone Cloudflare Worker that hosts the `WalttiVehiclesDO` Durable Object
for Migrabot. It keeps a live MQTT connection to Digitransit (Waltti cities)
and serves vehicle positions to the migramus Pages project through the
cross-script Durable Object binding `WALTTI_VEHICLES`.

Deployed by Cloudflare Workers Builds from this directory (wrangler.toml).
The DO class namespace is created by the `v1` migration in wrangler.toml —
dashboard editor deploys do not run migrations, which is why this Worker is
Git-connected.
