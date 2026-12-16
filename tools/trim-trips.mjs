#!/usr/bin/env node
// trim-trips.mjs — the trips index's TRIMMED (v2) shape, and the
// converter that produces it from the original full (v1) shape.
//
// Why a v2 shape exists: the full shape costs ~250 bytes per trip
// (long per-record field names, plus the origin/destination NAMES
// repeated on every trip). SL's index has 108,294 trips and came
// out at 28,053,953 bytes — too big to bundle with the app, and the
// repo that hosts it is private (raw URLs need auth), so the app
// serves the copy bundled at /data/<operator>-trips.json, which
// must stay small. The v2 shape carries exactly what the app's
// GTFS-RT journey join consumes, nothing else:
//
//   { "builtAt": "…", "operator": "<slug>", "v": 2,
//     "stops": [[ "<stopId>", "<name>" ], …],
//     "trips": { "<tripId>": [
//        "<routeShort>", <routeType|null>,
//        <originStopIndex>, <destStopIndex>,
//        "<firstDeparture>", "<lastArrival>",
//        "<headsign>"            // 7th element, ONLY when non-empty
//     ] } }
//
// What was dropped, and why each drop is lossless for the join:
//   * originName / destName — in the real SL file they equal
//     stopNames[originId] / stopNames[destId] for 108,294 of
//     108,294 trips; the names live ONCE in the stops table and
//     the consumer resolves them through the stop indices.
//   * mode — a pure function of routeType (the consumer derives
//     it; routeType is carried verbatim, extended GTFS types
//     included, and the derivation covers those families too).
//   * per-record field names — positional arrays instead.
//   * stopNames as an object — the same table as an array of
//     [stopId, name] pairs, so trips can reference stops by index
//     (a few bytes) instead of by 16-char stop id (~20 bytes,
//     twice per trip).
// The stops table itself is kept whole: it also resolves the
// names of a live vehicle's upcoming stops, and at ~0.76 MB for
// SL's 21,871 stops it was never the problem (the trips section
// was 97.3% of the full file).
//
// build-index.mjs emits this shape directly (it assembles the v1
// records in memory and passes them through toTrimmedTripsDoc, so
// this module is the single definition of the format). This CLI
// converts an already-built v1 file:
//
//   node tools/trim-trips.mjs <full-trips.json> <out.json>

import { readFileSync, writeFileSync } from 'node:fs';

export function toTrimmedTripsDoc(fullDoc) {
  if (!fullDoc || typeof fullDoc !== 'object' || !fullDoc.trips || typeof fullDoc.trips !== 'object') {
    throw new Error('toTrimmedTripsDoc: input is not a v1 trips doc (no trips object)');
  }
  const stopNames = fullDoc.stopNames || {};
  const stops = [];
  const stopIndex = new Map();
  const internStop = (stopId, name) => {
    let i = stopIndex.get(stopId);
    if (i === undefined) {
      i = stops.length;
      stopIndex.set(stopId, i);
      stops.push([stopId, name || '']);
    }
    return i;
  };
  for (const [stopId, name] of Object.entries(stopNames)) internStop(stopId, name);
  const trips = {};
  for (const [tripId, t] of Object.entries(fullDoc.trips)) {
    if (!t || typeof t !== 'object') continue;
    // A trip end whose stop is missing from the table is interned
    // with the record's own name — the join must never lose an end.
    const rec = [
      t.routeShort || '',
      t.routeType != null ? t.routeType : null,
      internStop(t.originId, t.originName),
      internStop(t.destId, t.destName),
      t.firstDeparture || '',
      t.lastArrival || '',
    ];
    if (t.headsign) rec.push(t.headsign);
    trips[tripId] = rec;
  }
  return { builtAt: fullDoc.builtAt || null, operator: fullDoc.operator || null, v: 2, stops, trips };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const [input, output] = process.argv.slice(2);
  if (!input || !output) {
    console.error('usage: node tools/trim-trips.mjs <full-trips.json> <out.json>');
    process.exit(2);
  }
  const fullDoc = JSON.parse(readFileSync(input, 'utf8'));
  const trimmed = toTrimmedTripsDoc(fullDoc);
  const json = JSON.stringify(trimmed);
  writeFileSync(output, json);
  console.log(`TRIM_SUMMARY ${JSON.stringify({
    operator: trimmed.operator,
    trips: Object.keys(trimmed.trips).length,
    stops: trimmed.stops.length,
    inBytes: Buffer.byteLength(JSON.stringify(fullDoc)),
    outBytes: Buffer.byteLength(json),
    out: output,
  })}`);
}
