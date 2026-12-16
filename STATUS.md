# migramus-data — STATUS (2026-12-15)

## Trips index — trimmed v2 shape (2026-12-15)

The GitHub workflow's first real SL build produced
`dist/sl-trips.json` in the original (v1) object shape:
**28,053,953 bytes** — 108,294 trips, 21,871 stop names. Too big
to bundle with the Migrabot site (threshold ~15 MB), and this
repo is **private**, so raw URLs need auth: the app cannot use
`MIGRAMUS_INDEX_BASE` for it. **The serving path is therefore
the bundled copy** (`data/sl-trips.json` in resrobot-web, a
static asset the adapter tries before the index base).

**Where the bytes were:** the trips section was 97.3% of the
file; the stop table only 760,124 bytes (kept whole — it also
resolves next-stop names). Per trip, field names cost ~130
bytes, and `originName`/`destName` (5.8 MB combined) were 100%
redundant: in the real file they equal `stopNames[originId]` /
`stopNames[destId]` for all 108,294 trips. `mode` duplicated
`routeType` (it is a pure derivation).

**The trimmed v2 shape** — defined by `tools/trim-trips.mjs`,
which the builder now emits directly (it assembles v1 records
in memory and converts; the CLI converts an existing v1 file):

```json
{ "builtAt": "…", "operator": "<slug>", "v": 2,
  "stops": [[ "<stopId>", "<name>" ], …],
  "trips": { "<tripId>": ["<routeShort>", <routeType|null>,
    <originStopIndex>, <destStopIndex>,
    "<firstDeparture>", "<lastArrival>",
    "<headsign — only when non-empty>"] } }
```

SL trimmed: **7,800,352 bytes** (−72%), bundled at
`resrobot-web/data/sl-trips.json`. The app normalises v2 back to
records at load and still reads v1 files unchanged (the full
shape had exactly one consumer — the app's GTFS-RT join —
verified against the adapter, this repo's tools and both test
suites before the format changed; `tools/report.mjs` only ever
read the counts and handles both shapes).

**Extended route types:** SL publishes no basic route types —
its trips carry 700 (bus), 401 (metro), 900 (tram), 100 (rail),
1000 (ferry), which the old five-type derivation stamped all
"other". `modeForRouteType` in the builder (mirrored in the
app's adapter) now maps the extended families: 1xx rail, 2xx
coach→bus, 4xx urban rail→metro, 7xx/8xx bus, 9xx tram, 10xx
ferry. The builder no longer stores `mode` in the file (the
consumer derives it from the verbatim `routeType`); the build's
TRIPS_SUMMARY line reports the derived distribution. For SL:
**bus 84,204 (77.8%) · metro 14,299 (13.2%) · tram 6,455
(6.0%) · rail 1,908 (1.8%) · ferry 1,428 (1.3%) · other 0** —
the distribution the live map will show once the bundle deploys.

Tests: **41 passed, 0 failed** — the trips checks now decode the
v2 arrays (journey ends from stop_sequence, past-24:00 times,
headsign omission, verbatim basic + extended route types, the
summary's modes tally, stop-table coverage) plus a trim-trips
CLI round-trip section.
