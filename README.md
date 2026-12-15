# migramus-data — offline GTFS precomputer for Migrabot

(The folder/repo name stays `migramus-data` — only the product
brand changed, from Migramus to **Migrabot**, by the owner's
decision on 2026-12-15.)

Builds the compact per-operator **line indexes** the Migrabot app
(`resrobot-web`) reads to draw bus lines on its map — stops, routes,
which routes serve which stop, and each route's directions with
ordered stops and shape polylines — plus a per-operator **trips
index** (each trip's origin/destination and scheduled end times,
and a stop-name map) that the app joins onto live vehicles so a
tapped bus shows its whole journey — from Trafiklab's **GTFS
Regional static** feeds (data © Samtrafiken, CC0).

## Why this exists (why not parse in the app?)

Two hard limits make request-path parsing of the static feeds the
wrong design:

1. **Quota.** The GTFS Regional *static* dataset is a separate
   Trafiklab API product whose Bronze level allows **50 downloads
   per rolling 30 days** — and HEAD, conditional and Range requests
   **count as downloads**. An app server fetching zips per request
   (the worker's range reader costs ~9 requests per feed open)
   burns the month's quota almost immediately.
2. **Size.** The biggest county feeds (Västerbotten above all)
   exceed the Cloudflare Worker's memory/read caps even streamed —
   the live feed dies with `Memory limit exceeded before EOF` no
   matter how carefully it is read.

So the feeds are parsed **here, offline, on a schedule**: one plain
download per operator per build, turned into a small JSON index
(`dist/<operator>.json`, typically a few hundred KB), committed back
to this repo. The app fetches the JSON (cached, tiny) and never
touches the zip. Feeds small enough for the worker (e.g.
Skellefteå's) keep working through the app's in-worker fallback when
an operator has no index yet.

## The quota math — why the schedule is WEEKLY and staggered

Static data is republished nightly (~03:00–07:00 Europe/Stockholm),
but timetables change slowly; a weekly index is fresh enough for
line shapes and stop→route mapping (live departures and delays come
from other APIs entirely — this index only draws lines).

- 1 download per operator per build. Weekly = ~4.3 downloads/month
  per operator.
- Current list (2 operators, staggered — Västerbotten Mondays,
  Skellefteå Thursdays): **≈ 9 downloads/month**, far inside 50.
- Headroom: ~11 weekly operators fit in Bronze (≈ 47/month).
  Every operator you add costs ~4.3/month — do the math before
  adding one, and give it its own weekday where possible.
- Daily builds of just these 2 operators would cost ~61/month —
  **over quota**. Daily only becomes possible if the Trafiklab key
  is upgraded to a higher tier; then add cron entries and set every
  operator's `weekday` accordingly.

## Layout

```
tools/build-index.mjs        the builder (Node ≥ 20, zero dependencies)
tools/select-operators.mjs   workflow helper: who builds today / on dispatch
tools/report.mjs             workflow helper: per-operator build summary
operators.json               [{ slug, weekday }] — the build list (data, not code)
.github/workflows/build-indexes.yml
dist/<operator>.json         the committed line indexes (the app's data)
dist/<operator>-trips.json   the committed trips indexes (journey ends per trip)
tests/build-index.test.mjs   synthetic-fixture test (npm test)
```

## The index format (`dist/<operator>.json`)

```json
{
  "meta":   { "operator", "operatorName", "builtAt", "source",
              "generator", "zipBytes",
              "stats": { "stops", "routes", "trips",
                         "stopTimesRows", "stopsWithRoutes" } },
  "stops":  [{ "id", "name", "lat", "lon", "parent" }],
  "routes": [{ "routeId", "shortName", "longName", "type" }],
  "stopRoutes": { "<stopId>": [{ "routeId", "headsigns": ["…"] }] },
  "routeDetails": { "<routeId>": { "directions": [
    { "directionId", "headsign", "shapeId",
      "shape": [[lat, lon], …], "shapePoints", "shapePointsShown",
      "stops": [{ "id", "name", "lat", "lon", "sequence" }] }
  ] } }
}
```

Semantics mirror the app's GTFS static adapter exactly: the
stop→routes fold is unioned across the station hierarchy
(parent ↔ platforms), a direction's stops/shape come from its
**representative trip** (most stops; ties keep trips.txt order),
its headsign is the direction's most common trip headsign (falling
back to the representative trip's last stop name), and shapes are
thinned to ~25 m spacing (endpoints kept, max 1,500 points) with
raw vs shown counts reported. The app's responses are identical in
shape whichever path serves them, and carry `indexBuiltAt` (from
`meta.builtAt`) when an index served them.

## The trips index format (`dist/<operator>-trips.json`)

```json
{
  "builtAt": "…", "operator": "<slug>",
  "trips": { "<tripId>": {
    "routeShort": "…", "routeType": 3, "mode": "bus", "headsign": "…",
    "originId": "…", "originName": "…",
    "destId": "…", "destName": "…",
    "firstDeparture": "HH:MM:SS", "lastArrival": "HH:MM:SS"
  } },
  "stopNames": { "<stopId>": "<name>" }
}
```

One record per trip, built in the same streaming pass: the origin
is the trip's lowest-`stop_sequence` stop_times row (its
`departure_time`), the destination the highest (its
`arrival_time`) — file order is never trusted. `routeType` is the
route's GTFS `route_type` verbatim (null when the feed omits it)
and `mode` is derived from it — 0 tram, 1 metro, 2 rail, 3 bus,
4 ferry, anything else `other` — because a GTFS-RT vehicle carries
only a trip_id: this join is the ONLY place a live vehicle's mode
exists (SL's VehiclePositions feed mixes buses, metro, commuter
rail, trams and ferries). Both fields are additive; older readers
ignore them. Times are the feed's
own clock strings, kept exactly as published: GTFS times past
24:00 (after-midnight services) stay `25:10:00`, never wrapped.
`stopNames` covers every stop in the feed so the app can resolve
the names of a live vehicle's upcoming stops too. The app fetches
this file per operator (cached ~1 h per isolate) only when
`MIGRAMUS_INDEX_BASE` is set; without it, vehicle panels simply
show no journey ends — nothing is invented.

## Owner setup (one time, by hand)

1. **Create the GitHub repo from this folder** (e.g. named
   `migramus-data`), public — the app reads the indexes via their
   raw URLs. Push the contents of this folder as the initial commit.
2. **Add the API key as a repo secret — by hand, never in chat or
   in any file:** repo → Settings → Secrets and variables → Actions
   → New repository secret:
   - Name: `TRAFIKLAB_GTFS_STATIC_KEY`
   - Value: the key of the **GTFS Regional** API in the Trafiklab
     project ("Migramus") — the static dataset's key (static and
     realtime are separate API products with separate keys/levels).
3. **Enable Actions** if prompted (repo → Actions → enable
   workflows). No Pages needed — commit-back + raw URLs are the
   publishing mechanism.
4. **Run it once by hand:** Actions → "Build GTFS indexes" → Run
   workflow (builds all operators; costs 1 download each). Check
   the run summary (zip size, stops/routes per operator) and that
   `dist/*.json` was committed.
5. **Point the app at the indexes:** in the `migramus` Cloudflare
   Pages project (the Migrabot app), set the environment variable
   `MIGRAMUS_INDEX_BASE` to the raw base URL of this repo's `dist/`
   folder, e.g.
   `https://raw.githubusercontent.com/<owner>/migramus-data/main/dist`
   and redeploy. From then on `/api/stop-routes` and `/api/route`
   answer from the indexes wherever one exists, and fall back to
   the in-worker zip path (small feeds) where none does — and
   `/api/vehicles` enriches live buses with journey ends from the
   `<operator>-trips.json` files wherever one exists.

## Adding an operator

Add `{ "slug": "<operator>", "weekday": <0-6> }` to
`operators.json` (slug = the GTFS Regional operator abbreviation;
weekday as a JS UTC day number, 1 = Monday). Mind the quota math
above: each weekly operator ≈ 4.3 downloads/month. Then run the
workflow manually once with that slug to build its first index.

## Local use

```sh
npm test                                   # synthetic-fixture test
node tools/build-index.mjs vasterbotten    # downloads via $TRAFIKLAB_GTFS_STATIC_KEY → dist/vasterbotten.json
node tools/build-index.mjs vasterbotten --zip ./vasterbotten.zip --out dist
node tools/build-index.mjs vasterbotten --url 'https://…/vasterbotten.zip?key=…'
```

The builder streams everything (positioned zip reads, per-entry
inflation, row-by-row CSV folds), so multi-hundred-MB feeds fit.
It prints one `SUMMARY {…}` line (zip size, counts, index size) per
build — the same numbers the workflow reports.
