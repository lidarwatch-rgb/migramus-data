#!/usr/bin/env node
// build-index.mjs — Migrabot offline GTFS precomputer.
//
// Downloads (or reads) ONE operator's GTFS Regional static zip and
// builds the compact JSON indexes the Migrabot app reads instead of
// the zip: dist/<operator>.json with stops, routes, the stop→routes
// fold (station-hierarchy union applied) and, per route, the
// directions with ordered stops + thinned shape polylines — plus
// dist/<operator>-trips.json, the per-trip journey index (origin /
// destination stops, scheduled first departure + last arrival, the
// route's GTFS route_type + a derived mode string, and a stop-id →
// name map) the app joins onto live vehicles by tripId so a tapped
// vehicle can show its whole journey AND its real mode (an SL
// VehiclePositions vehicle carries only a trip_id — whether it is a
// bus, metro, tram, commuter train or ferry exists nowhere else).
//
// Why offline: Trafiklab's GTFS Regional STATIC dataset is Bronze-
// quota'd at 50 downloads per rolling 30 days (HEAD and conditional/
// range requests count as downloads too), and the biggest county
// feeds exceed what the app's Cloudflare Worker can read on the
// request path. One download per operator per build, done here on a
// schedule, replaces per-request feed opens entirely.
//
// The semantics mirror functions/adapters/gtfsstatic.js in
// resrobot-web EXACTLY (same fold, same parent/child union, same
// representative-trip rule — most stops wins, ties keep trips.txt
// order — same most-common-headsign rule, same ~25 m thinning with
// endpoints kept and a 1,500-point cap, same headsign fallback to the
// representative trip's last stop name), so the app's /api/stop-routes
// and /api/route answers are identical in shape whichever path
// serves them. The ZIP/CSV code below is ported from that adapter;
// the parse is streaming throughout (positioned reads + per-entry
// streams), so multi-hundred-MB feeds fit in memory.
//
// Usage:
//   node tools/build-index.mjs <operator> [--zip <path>] [--url <url>]
//                              [--out <dir>] [--key-env <ENVNAME>]
// With neither --zip nor --url, the zip is downloaded from
// Samtrafiken using the key in env TRAFIKLAB_GTFS_STATIC_KEY
// (--key-env overrides the variable name). Node ≥ 20, no external
// dependencies. Licence of the data: CC0 (Samtrafiken).

import { createReadStream, createWriteStream } from 'node:fs';
import { open, stat, mkdir, writeFile, unlink } from 'node:fs/promises';
import { createInflateRaw, createGunzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

// GTFS Regional operator display names (mirrors GTFS_STATIC_OPERATORS
// in resrobot-web's gtfsstatic.js — keep the two in step).
const OPERATOR_NAMES = {
  sl: 'SL', ul: 'UL', sormland: 'Sörmlandstrafiken', otraf: 'Östgötatrafiken',
  jlt: 'JLT', krono: 'Länstrafiken Kronoberg', klt: 'Kalmar länstrafik (KLT)',
  gotland: 'Gotland', blekinge: 'Blekingetrafiken', skane: 'Skånetrafiken',
  halland: 'Hallandstrafiken', vt: 'Västtrafik', varm: 'Värmlandstrafik',
  orebro: 'Länstrafiken Örebro', vastmanland: 'Västmanland (VL)', dt: 'Dalatrafik',
  xt: 'X-trafik', dintur: 'Din Tur (Västernorrland)', jamtland: 'Länstrafiken Jämtland',
  vasterbotten: 'Länstrafiken Västerbotten', norrbotten: 'Länstrafiken Norrbotten',
  skelleftea: 'Skellefteåbuss', sj: 'SJ', flixbus: 'Flixbus',
};

// ---------- ZIP reading (ported from gtfsstatic.js) ----------

// Finds the End Of Central Directory record (signature 0x06054b50)
// in a byte buffer, scanning backwards over the maximum comment
// length. Returns its offset within the buffer, or -1.
function findEocd(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const scanFloor = Math.max(0, bytes.length - 22 - 65535);
  for (let i = bytes.length - 22; i >= scanFloor; i--) {
    if (view.getUint32(i, true) === 0x06054b50) return i;
  }
  return -1;
}

// Parses central-directory records out of a buffer that starts
// exactly at the central directory's first record.
function parseCentralDirectory(cdBytes, entryCount = Infinity) {
  const bytes = cdBytes instanceof Uint8Array ? cdBytes : new Uint8Array(cdBytes);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const decoder = new TextDecoder('utf-8');
  const entries = [];
  let p = 0;
  for (let n = 0; n < entryCount; n++) {
    if (p + 46 > bytes.length || view.getUint32(p, true) !== 0x02014b50) break;
    const method = view.getUint16(p + 10, true);
    const compSize = view.getUint32(p + 20, true);
    const size = view.getUint32(p + 24, true);
    const nameLen = view.getUint16(p + 28, true);
    const extraLen = view.getUint16(p + 30, true);
    const commentLen = view.getUint16(p + 32, true);
    const localOffset = view.getUint32(p + 42, true);
    const name = decoder.decode(bytes.subarray(p + 46, p + 46 + nameLen));
    entries.push({ name, method, compSize, size, localOffset, dataStart: null });
    p += 46 + nameLen + extraLen + commentLen;
  }
  return entries;
}

// Opens a zip file with positioned reads only — the archive itself is
// never held in memory. Returns { size, dir, entryStream(entry) }.
async function openZip(path) {
  const fh = await open(path, 'r');
  const { size } = await fh.stat();
  const tailLen = Math.min(size, 22 + 65535 + 4096);
  const tail = Buffer.alloc(tailLen);
  await fh.read(tail, 0, tailLen, size - tailLen);
  const eocdAt = findEocd(tail);
  if (eocdAt < 0) { await fh.close(); throw new Error('zip: end of central directory not found'); }
  const tview = new DataView(tail.buffer, tail.byteOffset, tail.byteLength);
  const entryCount = tview.getUint16(eocdAt + 10, true);
  const cdSize = tview.getUint32(eocdAt + 12, true);
  const cdOffset = tview.getUint32(eocdAt + 16, true);
  let cdBytes;
  const tailStart = size - tailLen;
  if (cdOffset >= tailStart && cdOffset + cdSize <= size) {
    cdBytes = tail.subarray(cdOffset - tailStart, cdOffset - tailStart + cdSize);
  } else {
    cdBytes = Buffer.alloc(cdSize);
    await fh.read(cdBytes, 0, cdSize, cdOffset);
  }
  const dir = new Map();
  for (const e of parseCentralDirectory(cdBytes, entryCount)) {
    if (dir.has(e.name)) continue;
    const hdr = Buffer.alloc(30);
    await fh.read(hdr, 0, 30, e.localOffset);
    const hv = new DataView(hdr.buffer, hdr.byteOffset, hdr.byteLength);
    if (hv.getUint32(0, true) !== 0x04034b50) { await fh.close(); throw new Error(`zip: bad local header for ${e.name}`); }
    e.dataStart = e.localOffset + 30 + hv.getUint16(26, true) + hv.getUint16(28, true);
    dir.set(e.name, e);
  }
  return {
    size,
    dir,
    entryStream(entry) {
      const raw = createReadStream(path, { start: entry.dataStart, end: entry.dataStart + entry.compSize - 1 });
      if (entry.method === 0) return raw;
      if (entry.method === 8) return raw.pipe(createInflateRaw());
      throw new Error(`zip: unsupported compression method ${entry.method} for ${entry.name}`);
    },
    close: () => fh.close(),
  };
}

// Samtrafiken may answer with an HTTP-level gzip body on top of the
// zip (the app unwraps the same way). Detect the gzip magic and
// unwrap to a temp file so positioned reads work on the real zip.
async function unwrapIfGzipped(path) {
  const fh = await open(path, 'r');
  const magic = Buffer.alloc(2);
  await fh.read(magic, 0, 2, 0);
  await fh.close();
  if (magic[0] !== 0x1f || magic[1] !== 0x8b) return path;
  const out = join(tmpdir(), `migramus-unwrapped-${process.pid}.zip`);
  await pipeline(createReadStream(path), createGunzip(), createWriteStream(out));
  return out;
}

// ---------- CSV streaming (ported from gtfsstatic.js) ----------

// Parses ONE logical CSV record (no unquoted newline in it) into its
// fields, with exactly the adapter's parseCsv field semantics.
function parseCsvRecord(rec) {
  if (!rec.includes('"')) {
    return rec.split(',').map(f => f.replace(/\r/g, ''));
  }
  const fields = [];
  let field = '';
  let inQuotes = false;
  let i = 0;
  while (i < rec.length) {
    const ch = rec[i];
    if (inQuotes) {
      if (ch === '"') {
        if (rec[i + 1] === '"') { field += '"'; i += 2; continue; }
        inQuotes = false; i++; continue;
      }
      field += ch; i++; continue;
    }
    if (ch === '"') { inQuotes = true; i++; continue; }
    if (ch === ',') { fields.push(field); field = ''; i++; continue; }
    if (ch === '\r') { i++; continue; }
    field += ch; i++;
  }
  fields.push(field);
  return fields;
}

// Incremental record splitter over decoded text chunks — a record
// ends at a newline OUTSIDE quotes. Ported verbatim from the adapter.
function createRecordSplitter() {
  let pending = '';
  return {
    push(text) {
      const buf = pending + text;
      const records = [];
      let inQuotes = false;
      let start = 0;
      let i = 0;
      while (i < buf.length) {
        if (inQuotes) {
          const q = buf.indexOf('"', i);
          if (q === -1) { i = buf.length; break; }
          if (q + 1 >= buf.length) break;
          if (buf[q + 1] === '"') { i = q + 2; continue; }
          inQuotes = false; i = q + 1; continue;
        }
        const nl = buf.indexOf('\n', i);
        const q = buf.indexOf('"', i);
        if (nl === -1 && q === -1) { i = buf.length; break; }
        if (nl !== -1 && (q === -1 || nl < q)) { records.push(buf.slice(start, nl)); start = nl + 1; i = start; continue; }
        inQuotes = true; i = q + 1;
      }
      pending = buf.slice(start);
      return records;
    },
    flush() {
      if (!pending) return [];
      const out = [pending];
      pending = '';
      return out;
    },
  };
}

// Async generator of row objects (header-keyed) over a byte stream —
// the Node-streams counterpart of the adapter's forEachCsvRow: BOM
// stripped, blank lines skipped, rows yielded one at a time.
async function* csvRows(byteStream) {
  const decoder = new TextDecoder('utf-8');
  const splitter = createRecordSplitter();
  let header = null;
  let bomPending = true;
  function* rowsFrom(records) {
    for (let rec of records) {
      if (bomPending) { rec = rec.replace(/^\uFEFF/, ''); bomPending = false; }
      const fields = parseCsvRecord(rec);
      if (!header) { header = fields.map(h => h.trim()); continue; }
      if (fields.length === 1 && fields[0] === '') continue; // blank line
      const obj = {};
      for (let c = 0; c < header.length; c++) obj[header[c]] = fields[c] !== undefined ? fields[c] : '';
      yield obj;
    }
  }
  for await (const chunk of byteStream) {
    const text = decoder.decode(chunk, { stream: true });
    if (text) yield* rowsFrom(splitter.push(text));
  }
  const tail = decoder.decode();
  if (tail) yield* rowsFrom(splitter.push(tail));
  yield* rowsFrom(splitter.flush());
}

// Rows of one zip entry; a missing entry is an empty file (the same
// tolerance the adapter has always had).
async function* entryRows(zip, name) {
  const entry = zip.dir.get(name);
  if (!entry) return;
  yield* csvRows(zip.entryStream(entry));
}

// ---------- shape thinning (ported from gtfsstatic.js) ----------

const round5 = (x) => Math.round(x * 1e5) / 1e5;

function haversineMeters(a, b) {
  const rad = Math.PI / 180;
  const dLat = (b[0] - a[0]) * rad;
  const dLon = (b[1] - a[1]) * rad;
  const s = Math.sin(dLat / 2) ** 2 + Math.cos(a[0] * rad) * Math.cos(b[0] * rad) * Math.sin(dLon / 2) ** 2;
  return 6371000 * 2 * Math.atan2(Math.sqrt(s), Math.sqrt(1 - s));
}

// Distance-based thinning: keep the first point, then a point only
// when it is at least minMeters from the last kept one; always keep
// the last point. A hard cap resamples evenly if a shape is huge.
function thinShape(points, minMeters = 25, cap = 1500) {
  if (!points || points.length <= 2) return points ? points.slice() : [];
  const kept = [points[0]];
  let last = points[0];
  for (let i = 1; i < points.length - 1; i++) {
    if (haversineMeters(last, points[i]) >= minMeters) { kept.push(points[i]); last = points[i]; }
  }
  kept.push(points[points.length - 1]);
  if (kept.length > cap) {
    const step = kept.length / cap;
    const out = [];
    for (let i = 0; i < cap; i++) out.push(kept[Math.floor(i * step)]);
    out.push(kept[kept.length - 1]);
    return out;
  }
  return kept;
}

// GTFS route_type → Migrabot vehicle mode. Only the five basic
// route types have a mode; everything else (extended GTFS types, a
// missing route_type, a trip whose route is absent from routes.txt)
// is "other" — the app shows such a vehicle without a mode claim
// rather than guessing one.
const MODE_BY_ROUTE_TYPE = { 0: 'tram', 1: 'metro', 2: 'rail', 3: 'bus', 4: 'ferry' };
function modeForRouteType(routeType) {
  return MODE_BY_ROUTE_TYPE[routeType] || 'other';
}

// ---------- index building (mirrors buildBaseIndex + ensureRouteData) ----------

// Unions one stop's route fold into another's (route -> headsigns).
function mergeStopFold(stopRoutes, targetId, source) {
  if (!source) return;
  let target = stopRoutes.get(targetId);
  if (!target) { target = new Map(); stopRoutes.set(targetId, target); }
  for (const [routeId, signs] of source) {
    let acc = target.get(routeId);
    if (!acc) { acc = new Set(); target.set(routeId, acc); }
    for (const h of signs) acc.add(h);
  }
}

async function buildIndex(zipPath, operator) {
  const realPath = await unwrapIfGzipped(zipPath);
  const zip = await openZip(realPath);
  try {
    const stats = { zipBytes: zip.size, stops: 0, routes: 0, trips: 0, stopTimesRows: 0, stopsWithRoutes: 0 };

    // stops
    const stopsById = new Map();
    for await (const s of entryRows(zip, 'stops.txt')) {
      if (!s.stop_id) continue;
      stopsById.set(s.stop_id, {
        id: s.stop_id,
        name: s.stop_name || '',
        lat: s.stop_lat === '' || s.stop_lat == null ? null : Number(s.stop_lat),
        lon: s.stop_lon === '' || s.stop_lon == null ? null : Number(s.stop_lon),
        parent: s.parent_station || null,
      });
    }
    stats.stops = stopsById.size;

    // routes
    const routesById = new Map();
    for await (const r of entryRows(zip, 'routes.txt')) {
      if (!r.route_id) continue;
      routesById.set(r.route_id, {
        routeId: r.route_id,
        shortName: r.route_short_name || '',
        longName: r.route_long_name || '',
        type: r.route_type === '' || r.route_type == null ? null : Number(r.route_type),
      });
    }
    stats.routes = routesById.size;

    // trips: the fold lookup, plus per-(route, direction) aggregates
    // for representative-trip selection (the adapter computes these
    // per route in /api/route's passes; here once for the whole feed).
    const tripsById = new Map();
    const routeDirs = new Map(); // routeId -> Map(directionId -> { headsignCounts, tripIds })
    for await (const t of entryRows(zip, 'trips.txt')) {
      if (!t.trip_id) continue;
      const trip = {
        routeId: t.route_id || '',
        headsign: t.trip_headsign || '',
        directionId: t.direction_id === '' || t.direction_id == null ? '0' : String(t.direction_id),
        shapeId: t.shape_id || null,
      };
      tripsById.set(t.trip_id, trip);
      let dirs = routeDirs.get(trip.routeId);
      if (!dirs) { dirs = new Map(); routeDirs.set(trip.routeId, dirs); }
      let d = dirs.get(trip.directionId);
      if (!d) { d = { headsignCounts: new Map(), tripIds: [] }; dirs.set(trip.directionId, d); }
      if (trip.headsign) d.headsignCounts.set(trip.headsign, (d.headsignCounts.get(trip.headsign) || 0) + 1);
      d.tripIds.push(t.trip_id); // trips.txt order — ties keep the first
    }
    stats.trips = tripsById.size;

    // stop_times pass 1: the stop→routes fold + per-trip stop counts
    // + per-trip journey ends (first/last row BY stop_sequence — file
    // order is not trusted) for the trips index.
    const stopRoutes = new Map(); // stopId -> Map(routeId -> Set<headsign>)
    const tripStopCounts = new Map(); // tripId -> stop count
    const tripEnds = new Map(); // tripId -> { firstSeq, firstStopId, firstDeparture, lastSeq, lastStopId, lastArrival }
    for await (const st of entryRows(zip, 'stop_times.txt')) {
      if (!st.trip_id || !st.stop_id) continue;
      const trip = tripsById.get(st.trip_id);
      if (!trip) continue;
      stats.stopTimesRows += 1;
      tripStopCounts.set(st.trip_id, (tripStopCounts.get(st.trip_id) || 0) + 1);
      const seq = Number(st.stop_sequence) || 0;
      let ends = tripEnds.get(st.trip_id);
      if (!ends) {
        ends = { firstSeq: Infinity, firstStopId: null, firstDeparture: '', lastSeq: -Infinity, lastStopId: null, lastArrival: '' };
        tripEnds.set(st.trip_id, ends);
      }
      if (seq < ends.firstSeq) {
        ends.firstSeq = seq;
        ends.firstStopId = st.stop_id;
        ends.firstDeparture = st.departure_time || st.arrival_time || '';
      }
      if (seq > ends.lastSeq) {
        ends.lastSeq = seq;
        ends.lastStopId = st.stop_id;
        ends.lastArrival = st.arrival_time || st.departure_time || '';
      }
      let byRoute = stopRoutes.get(st.stop_id);
      if (!byRoute) { byRoute = new Map(); stopRoutes.set(st.stop_id, byRoute); }
      let signs = byRoute.get(trip.routeId);
      if (!signs) { signs = new Set(); byRoute.set(trip.routeId, signs); }
      if (trip.headsign) signs.add(trip.headsign);
    }

    // Station hierarchy union: children → parent, then parent → children.
    const childrenByParent = new Map();
    for (const stop of stopsById.values()) {
      if (!stop.parent || !stopsById.has(stop.parent)) continue;
      if (!childrenByParent.has(stop.parent)) childrenByParent.set(stop.parent, []);
      childrenByParent.get(stop.parent).push(stop.id);
    }
    for (const [parentId, childIds] of childrenByParent) {
      for (const childId of childIds) mergeStopFold(stopRoutes, parentId, stopRoutes.get(childId));
    }
    for (const [parentId, childIds] of childrenByParent) {
      const parentFold = stopRoutes.get(parentId);
      if (!parentFold) continue;
      for (const childId of childIds) mergeStopFold(stopRoutes, childId, parentFold);
    }
    stats.stopsWithRoutes = stopRoutes.size;

    // Representative trip per (route, direction): most stops wins,
    // ties keep trips.txt order; direction headsign = most common.
    const winners = new Map(); // routeId -> [{ directionId, headsign, shapeId, repTripId }]
    const winnerTripIds = new Set();
    for (const [routeId, dirs] of routeDirs) {
      const list = [...dirs.keys()].sort().map((directionId) => {
        const d = dirs.get(directionId);
        let headsign = null;
        let best = 0;
        for (const [h, c] of d.headsignCounts) if (c > best) { best = c; headsign = h; }
        let repTripId = d.tripIds[0];
        let repCount = -1;
        for (const id of d.tripIds) {
          const c = tripStopCounts.get(id) || 0;
          if (c > repCount) { repCount = c; repTripId = id; }
        }
        const shapeId = tripsById.get(repTripId).shapeId;
        winnerTripIds.add(repTripId);
        return { directionId, headsign, shapeId, repTripId };
      });
      winners.set(routeId, list);
    }

    // stop_times pass 2: ordered stop lists for the winners only.
    const stopsByTrip = new Map(); // tripId -> [[stopId, seq]]
    for await (const st of entryRows(zip, 'stop_times.txt')) {
      if (!st.trip_id || !st.stop_id || !winnerTripIds.has(st.trip_id)) continue;
      if (!stopsByTrip.has(st.trip_id)) stopsByTrip.set(st.trip_id, []);
      stopsByTrip.get(st.trip_id).push([st.stop_id, Number(st.stop_sequence) || 0]);
    }
    for (const list of stopsByTrip.values()) list.sort((a, b) => a[1] - b[1]);

    // shapes: keep only the winners' shape_ids (mirrors collectShapes).
    const wantedShapes = new Set();
    for (const list of winners.values()) for (const d of list) if (d.shapeId) wantedShapes.add(d.shapeId);
    const shapeRows = new Map(); // shapeId -> [[seq, lat, lon]]
    for await (const p of entryRows(zip, 'shapes.txt')) {
      if (!p.shape_id || !wantedShapes.has(p.shape_id)) continue;
      const lat = Number(p.shape_pt_lat);
      const lon = Number(p.shape_pt_lon);
      if (!Number.isFinite(lat) || !Number.isFinite(lon)) continue;
      if (!shapeRows.has(p.shape_id)) shapeRows.set(p.shape_id, []);
      shapeRows.get(p.shape_id).push([Number(p.shape_pt_sequence) || 0, lat, lon]);
    }
    const shapes = new Map(); // shapeId -> { points (thinned), raw }
    for (const id of wantedShapes) {
      const rows = shapeRows.get(id) || [];
      rows.sort((a, b) => a[0] - b[0]);
      const rawPoints = rows.map(r => [round5(r[1]), round5(r[2])]);
      shapes.set(id, { points: thinShape(rawPoints, 25), raw: rawPoints.length });
    }

    // Assemble the document — directions in exactly the app's
    // /api/route response shape (headsign fallback included).
    const routeDetails = {};
    for (const routeId of routesById.keys()) {
      const dirs = winners.get(routeId) || [];
      routeDetails[routeId] = {
        directions: dirs.map((d) => {
          const sts = stopsByTrip.get(d.repTripId) || [];
          const stops = sts.map(([stopId, seq]) => {
            const s = stopsById.get(stopId);
            return s
              ? { id: s.id, name: s.name, lat: s.lat, lon: s.lon, sequence: seq }
              : { id: stopId, name: stopId, lat: null, lon: null, sequence: seq };
          });
          let headsign = d.headsign;
          if (!headsign && stops.length) headsign = stops[stops.length - 1].name;
          const sh = d.shapeId ? shapes.get(d.shapeId) : null;
          const shape = sh ? sh.points : [];
          return {
            directionId: d.directionId,
            headsign,
            shapeId: d.shapeId,
            shape,
            shapePoints: sh ? sh.raw : 0,
            shapePointsShown: shape.length,
            stops,
          };
        }),
      };
    }

    const stopRoutesJson = {};
    for (const [stopId, byRoute] of stopRoutes) {
      stopRoutesJson[stopId] = [...byRoute.entries()].map(([routeId, signs]) => ({
        routeId,
        headsigns: [...signs].sort(),
      }));
    }

    const builtAt = new Date().toISOString();
    const indexDoc = {
      meta: {
        operator,
        operatorName: OPERATOR_NAMES[operator] || null,
        builtAt,
        source: 'Trafiklab GTFS Regional (static GTFS)',
        generator: 'migramus-data build-index',
        zipBytes: stats.zipBytes,
        stats: {
          stops: stats.stops,
          routes: stats.routes,
          trips: stats.trips,
          stopTimesRows: stats.stopTimesRows,
          stopsWithRoutes: stats.stopsWithRoutes,
        },
      },
      stops: [...stopsById.values()],
      routes: [...routesById.values()],
      stopRoutes: stopRoutesJson,
      routeDetails,
    };

    // The trips index (dist/<operator>-trips.json): one record per
    // trip with its journey ends and its mode (routeType verbatim
    // from routes.txt + the derived mode string — additive fields;
    // older readers simply ignore them). Times are the feed's own clock
    // strings, kept exactly as published — GTFS times past 24:00
    // (after-midnight services) stay "25:10:00", never wrapped.
    // stopNames covers EVERY stop in stops.txt so the app can also
    // resolve the names of a live vehicle's upcoming stops.
    const tripsJson = {};
    for (const [tripId, trip] of tripsById) {
      const ends = tripEnds.get(tripId);
      if (!ends || !ends.firstStopId) continue;
      const route = routesById.get(trip.routeId);
      const origin = stopsById.get(ends.firstStopId);
      const dest = stopsById.get(ends.lastStopId);
      tripsJson[tripId] = {
        routeShort: route ? route.shortName : '',
        routeType: route ? route.type : null,
        mode: modeForRouteType(route ? route.type : null),
        headsign: trip.headsign || '',
        originId: ends.firstStopId,
        originName: origin ? origin.name : '',
        destId: ends.lastStopId,
        destName: dest ? dest.name : '',
        firstDeparture: ends.firstDeparture,
        lastArrival: ends.lastArrival,
      };
    }
    const stopNames = {};
    for (const s of stopsById.values()) stopNames[s.id] = s.name;
    const tripsDoc = { builtAt, operator, trips: tripsJson, stopNames };

    return { index: indexDoc, trips: tripsDoc };
  } finally {
    await zip.close();
    if (realPath !== zipPath) { try { await unlink(realPath); } catch { /* temp cleanup is best effort */ } }
  }
}

// ---------- download + CLI ----------

async function download(url, dest) {
  // Samtrafiken answers 406 without an explicit Accept-Encoding.
  const res = await fetch(url, { headers: { 'Accept-Encoding': 'gzip' } });
  if (!res.ok) throw new Error(`download failed: HTTP ${res.status} for ${url.split('?')[0]}`);
  await pipeline(Readable.fromWeb(res.body), createWriteStream(dest));
}

function parseArgs(argv) {
  const out = { operator: null, zip: null, url: null, outDir: 'dist', keyEnv: 'TRAFIKLAB_GTFS_STATIC_KEY' };
  const rest = [...argv];
  while (rest.length) {
    const a = rest.shift();
    if (a === '--zip') out.zip = rest.shift();
    else if (a === '--url') out.url = rest.shift();
    else if (a === '--out') out.outDir = rest.shift();
    else if (a === '--key-env') out.keyEnv = rest.shift();
    else if (a.startsWith('--')) throw new Error(`unknown flag ${a}`);
    else if (!out.operator) out.operator = a;
    else throw new Error(`unexpected argument ${a}`);
  }
  return out;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (!args.operator) {
    console.error('usage: node tools/build-index.mjs <operator> [--zip <path>] [--url <url>] [--out <dir>] [--key-env <ENVNAME>]');
    process.exit(2);
  }
  let zipPath = args.zip;
  let tempZip = null;
  if (!zipPath) {
    let url = args.url;
    if (!url) {
      const key = process.env[args.keyEnv];
      if (!key) {
        console.error(`no --zip/--url given and env ${args.keyEnv} is not set — nothing to download with`);
        process.exit(2);
      }
      url = `https://opendata.samtrafiken.se/gtfs/${args.operator}/${args.operator}.zip?key=${encodeURIComponent(key)}`;
    }
    tempZip = join(tmpdir(), `migramus-${args.operator}-${process.pid}.zip`);
    await download(url, tempZip);
    zipPath = tempZip;
  }
  try {
    const { index: doc, trips: tripsDoc } = await buildIndex(zipPath, args.operator);
    await mkdir(args.outDir, { recursive: true });
    const outPath = join(args.outDir, `${args.operator}.json`);
    await writeFile(outPath, JSON.stringify(doc));
    const jsonBytes = (await stat(outPath)).size;
    const s = doc.meta.stats;
    console.log(`SUMMARY ${JSON.stringify({ operator: args.operator, zipBytes: doc.meta.zipBytes, stops: s.stops, routes: s.routes, trips: s.trips, stopTimesRows: s.stopTimesRows, stopsWithRoutes: s.stopsWithRoutes, indexBytes: jsonBytes, out: outPath })}`);
    const tripsPath = join(args.outDir, `${args.operator}-trips.json`);
    await writeFile(tripsPath, JSON.stringify(tripsDoc));
    const tripsBytes = (await stat(tripsPath)).size;
    console.log(`TRIPS_SUMMARY ${JSON.stringify({ operator: args.operator, trips: Object.keys(tripsDoc.trips).length, stopNames: Object.keys(tripsDoc.stopNames).length, indexBytes: tripsBytes, out: tripsPath })}`);
  } finally {
    if (tempZip) { try { await unlink(tempZip); } catch { /* best effort */ } }
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((err) => { console.error('build-index failed:', err && err.message || err); process.exit(1); });
}

export { buildIndex, thinShape, parseCsvRecord, findEocd, parseCentralDirectory };
