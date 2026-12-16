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
tapped bus shows its whole journey — plus a per-operator
**planner dataset** (patterns, trips and services in routing form)
that Migrabot's own journey planner will consume — from
Trafiklab's **GTFS Regional static** feeds (data © Samtrafiken,
CC0).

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
tools/trim-trips.mjs         the trips index's trimmed v2 shape + v1→v2 converter
tools/select-operators.mjs   workflow helper: who builds today / on dispatch
tools/report.mjs             workflow helper: per-operator build summary
operators.json               [{ slug, weekday }] — the build list (data, not code)
.github/workflows/build-indexes.yml
dist/<operator>.json         the committed line indexes (the app's data)
dist/<operator>-trips.json   the committed trips indexes (journey ends per trip)
dist/<operator>-planner.json the committed planner datasets (routing input)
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

## The trips index format (`dist/<operator>-trips.json`) — trimmed v2

```json
{
  "builtAt": "…", "operator": "<slug>", "v": 2,
  "stops": [[ "<stopId>", "<name>" ], …],
  "trips": { "<tripId>": [
    "<routeShort>", "<routeType|null>",
    "<originStopIndex>", "<destStopIndex>",
    "<firstDeparture>", "<lastArrival>",
    "<headsign — 7th element, only when non-empty>"
  ] }
}
```

One record per trip, built in the same streaming pass: the origin
is the trip's lowest-`stop_sequence` stop_times row (its
`departure_time`), the destination the highest (its
`arrival_time`) — file order is never trusted. `routeType` is the
route's GTFS `route_type` verbatim (null when the feed omits it);
the vehicle's `mode` is derived from it by the consumer — the
basic types 0 tram, 1 metro, 2 rail, 3 bus, 4 ferry, plus the
extended-taxonomy families Swedish feeds actually use (1xx rail,
2xx coach→bus, 4xx urban rail→metro, 7xx/8xx bus, 9xx tram,
10xx ferry), anything else `other` — because a GTFS-RT vehicle
carries only a trip_id: this join is the ONLY place a live
vehicle's mode exists (SL's VehiclePositions feed mixes buses,
metro, commuter rail, trams and ferries). Times are the feed's
own clock strings, kept exactly as published: GTFS times past
24:00 (after-midnight services) stay `25:10:00`, never wrapped.
The `stops` table covers every stop in the feed, so the app can
resolve the names of a live vehicle's upcoming stops too, and
each trip's origin/destination names through its stop indices.

**Why the trimmed shape:** the original object-per-trip shape
cost ~250 bytes/trip (field names plus the origin/destination
names repeated on every trip) and put SL's index at
**28,053,953 bytes** — too big to bundle with the app. The v2
shape (positional arrays, names held once in the stop table,
mode derived rather than stored) brings SL to **7,800,352
bytes**. `tools/trim-trips.mjs` defines the shape and converts
a v1 file; the builder emits v2 directly. The app normalises v2
back to records at load and still reads v1 files unchanged.

**How the app gets the file:** this repo is **private**, so raw
URLs need auth and `MIGRAMUS_INDEX_BASE` cannot serve it. The
app therefore uses the copy **bundled with the site** at
`/data/<operator>-trips.json` (a static asset; the adapter tries
the bundled copy first and the index base second, so a future
public host slots in without code changes). To refresh the
bundle, fetch the built file from this repo and trim it if it is
ever a v1 file:

```sh
node tools/trim-trips.mjs dist/<operator>-trips.json <app>/data/<operator>-trips.json
```

(v2 files are already trimmed — copy them as-is.) Without any
index, vehicle panels simply show no journey ends — nothing is
invented.

## The planner dataset format (`dist/<operator>-planner.json`) — v1

The routing input for Migrabot's own journey planner (step 1 of
replacing the per-request ResRobot planning, whose latency is the
app's speed floor). Built in the same streaming pass as the other
two files; **nothing in the app reads it yet** — it is published
alongside them, versioned, for the planner step that follows.
Positional arrays throughout, for the same reason the trips index
went v2: field names and repeated strings are where the bytes go.

```json
{
  "builtAt": "…", "operator": "<slug>", "v": 1,
  "stops":    [[ "<stopId>", "<name>", <lat|null>, <lon|null>,
                 <parentStopIndex|null>, <locationType> ], …],
  "routes":   [[ "<routeId>", "<shortName>", "<longName>",
                 <routeType|null>, "<agencyName>" ], …],
  "services": [[ <mask>, <start>, <end>,
                 [<addedDate>, …], [<removedDate>, …] ], …],
  "patterns": [[ <routeIndex>, <direction 0|1>,
                 [<stopIndex>, …],
                 [<arrOff>, <depOff>, …],
                 "<headsign>" ], …],
  "trips":    { "<tripId>": [ <patternIndex>, <firstDepartureSec>,
                              <serviceIndex>, "<headsign>" ] },
  "footpaths": [[ <stopIndexA>, <stopIndexB>, <walkSec> ], …]
}
```

- **stops** — every stop in the feed, served or not. Beyond id
  and name, a stop row carries its coordinates (rounded to 5
  decimals, ~1 m; `null` when the feed has none), the INDEX of
  its parent station in this same table (or `null`), and its
  GTFS `location_type` — the last only when the feed gives one.
  Trailing `null`s are trimmed, so a bare stop stays
  `[id, name]` and a v1 consumer reading the first two elements
  is unaffected. The parent index + coordinates are what let a
  consumer build station groups and cross-operator links.
- **footpaths** — precomputed walking links WITHIN one station:
  every pair of stops sharing a parent (the station stop itself
  plus its platform/bay children) gets one link, because trips
  board at the children and changing vehicles at the station is
  impossible without them. `walkSec` is the haversine distance
  at 1.2 m/s clamped to [60, 300] s; when either stop lacks
  coordinates the pair gets a flat 120 s. Pairs are sorted,
  deduplicated, `stopIndexA < stopIndexB`. Links BETWEEN
  operators are not in the file — a consumer derives them from
  the stop coordinates + names (same name, a few hundred metres).

- **stops / routes** — tables the rest of the file indexes into.
  Routes carry `route_type` verbatim (extended taxonomy included);
  the mode is a pure derivation from it by the consumer, exactly
  as in the trips index. `agencyName` resolves route → `agency_id`
  → agency.txt, falling back to the feed's lone agency, then to
  the operator display name.
- **services** — the GTFS calendar, deduplicated by encoding and
  emitted only when a trip references them. `mask` bit 0 = Monday
  … bit 6 = Sunday; `start`/`end` are YYYYMMDD ints (0 = no
  window, for calendar_dates-only services); the exception lists
  are YYYYMMDD ints clipped to the service's own window when it
  has one, and are omitted from the end while empty (4th element
  present when either list is non-empty, 5th only when the
  removed list is). A service_id found in neither calendar file
  encodes as `[0, 0, 0]` — it never runs, honestly.
- **patterns** — unique stop sequences per route + direction:
  trips sharing route, direction, stop sequence AND offset
  sequence share a pattern (the common case — trips on a line
  differ only by first departure). The offsets array is flat,
  `[arrival, departure]` seconds per stop **relative to the
  trip's first departure**. The 5th element is the pattern's most
  common trip headsign (ties keep trips.txt order), present only
  when non-empty.
- **trips** — one record per trip: its pattern, its first
  departure in seconds since service-day midnight (may pass
  86400 — after-midnight services keep the feed's >24:00 clock),
  and its service. The 4th element is present ONLY when the
  trip's headsign differs from its pattern's (`""` then means the
  trip has no headsign even though the pattern does).

A stop whose arrival/departure are both absent in the feed
inherits its neighbours' times (arrival ← previous departure,
departure ← arrival), so offsets stay monotonic; a trip with no
usable time anywhere is omitted from the planner (the trips index
still lists it).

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
