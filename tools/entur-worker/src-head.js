// entur-reduce — standalone reducer Worker for Reskoll's Norwegian
// vehicle map (v127; compact build v128).
//
// WHY THIS EXISTS: the full Norwegian join (Entur VehiclePositions
// 1.4 MB + TripUpdates 14 MB protobuf + ~31 MB of published trips
// indexes, joined over ~290k trips) never completes inside one
// free-tier Pages request's CPU budget — v125/v126 answered
// /api/vehicles?country=no with HTTP 503 "error code: 1102" on
// every cold build, so the module cache never populated. This
// Worker does the join OFF the request path, on a 1-minute cron
// plus a ~30 s Cache API cycle, and serves ONE compact
// whole-country JSON that the Pages adapter fetches instead
// (~1 small fetch per vehicles call, module-cached 20 s there).
//
// WHY THE BUILD IS SHAPED THIS WAY (measured 2026-12-18): the
// first reducer build reused the app's generic protobuf decoder
// and the eleven full trips indexes, and died with the same 1102
// in this Worker — locally the generic TripUpdates decode alone
// took ~1.3 s and materialised ~393k stop objects (~100 MB heap),
// and normalising ONE county index (no-ruter) took ~170 ms and
// ~44 MB. The compact build therefore uses:
//   1. a single-pass protobuf WIRE SCANNER for both feeds — it
//      walks field boundaries with plain-number varints and
//      extracts only the scalars the join needs, allocating no
//      per-field or per-stop objects at all;
//   2. the COMPACT static join index (dist/no-vehicle-index.json,
//      5.1 MB, FNV-1a-keyed, ~33 ms to parse) instead of the
//      eleven full trips indexes — the same index the in-Pages
//      fallback joins against;
//   3. from TripUpdates, only per-trip delay summaries: the
//      trip-level delay, the cancelled flag, and the first
//      upcoming stop's delay — the full stop lists are never
//      materialised.
// The trade-off vs the original full-index design: the compact
// index carries no stop ids or journey clock times, so
// originDeparture / destEta stay null (the UI's "no realtime
// information" — never a fabricated time). Positions, lines,
// from/to and live delays are the feeds' and the published static
// data's own. Nothing is invented: a trip the index does not know
// keeps null journey fields, and a trip TripUpdates does not
// cover keeps delayMin null.
//
// Endpoints:
//   /vehicles.json  { builtAt, source: 'Entur', vehicles: [...] }
//                   app-shaped vehicle objects, nulls dropped and
//                   coordinates rounded to 5 dp (the same slimming
//                   the Pages backend applies to its HTTP response;
//                   nextStops is omitted — the backend strips it
//                   from map responses anyway).
//   /delays.json     { builtAt, delays: { tripId: { delaySec,
//                   cancelled } } } — a compact TripUpdates view
//                   for future planner annotation use.
//   /status          build diagnostics (counts, mode, last build).
//
// worker.js is GENERATED — do not edit by hand. Edit src-head.js
// (the standalone parts) or the app adapters (the copied parts),
// then run: node generate.mjs

const ENTUR_RT_BASE = 'https://api.entur.io/realtime/v1/gtfs-rt';
const ENTUR_CLIENT_NAME = 'reskoll';
const INDEX_BASE = 'https://raw.githubusercontent.com/lidarwatch-rgb/migramus-data/main/dist';
const NO_DATASETS = [
  'no-rail', 'no-ruter', 'no-skyss', 'no-atb', 'no-kolumbus',
  'no-long', 'no-north', 'no-mid', 'no-west', 'no-east', 'no-south',
];
const INDEX_TTL_MS = 3600_000;
const CACHE_TTL_S = 30;

const JOURNEY_DEFAULTS = {
  originName: null, originDeparture: null, originTimeIsEstimate: false,
  destinationName: null, destArrivalScheduled: null, destEta: null, destEtaIsEstimate: false,
  modeResolved: false,
  occupancy: null, occupancyPct: null,
};

let vehicleIndexCache = null; // { at, doc } — the compact join index
let lastBuild = null; // { at, vehiclesBody, delaysBody, stats }

// ---------- compact vehicle join index ----------
//
// dist/no-vehicle-index.json carries only what the vehicle join
// needs — line, route type, from, to, headsign, dataset — keyed
// by a 32-bit FNV-1a hash of the trip id:
//   { names: [...], lines: [[short, routeType], ...],
//     combos: [[lineIdx, fromIdx, destIdx, headsignIdx, dsIdx]],
//     hashes: [uint32 sorted], comboOf: [comboIdx parallel],
//     overflow: { tripId: comboIdx } }
// The ~30 ids whose hashes collide live verbatim in `overflow`,
// so every lookup is exact — no trip ever resolves to another
// trip's journey. (Same format and semantics as the in-Pages
// fallback's copy in resrobot-web/functions/adapters/entur.js.)
function fnv1aHash(str) {
  let h = 0x811c9dc5;
  const s = String(str || '');
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i) & 0xff;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

function vehicleIndexLookup(idx, tripId) {
  if (!idx || !tripId || !Array.isArray(idx.combos)) return null;
  let combo = null;
  if (idx.overflow && Object.prototype.hasOwnProperty.call(idx.overflow, tripId)) {
    combo = idx.combos[idx.overflow[tripId]] || null;
  } else if (Array.isArray(idx.hashes) && Array.isArray(idx.comboOf)) {
    const h = fnv1aHash(tripId);
    let lo = 0;
    let hi = idx.hashes.length - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      const v = idx.hashes[mid];
      if (v === h) { combo = idx.combos[idx.comboOf[mid]] || null; break; }
      if (v < h) lo = mid + 1; else hi = mid - 1;
    }
  }
  if (!combo) return null;
  const line = (Array.isArray(idx.lines) && idx.lines[combo[0]]) || ['', null];
  return {
    line: line[0] || '',
    routeType: line[1] != null ? line[1] : null,
    from: (idx.names && idx.names[combo[1]]) || '',
    to: (idx.names && idx.names[combo[2]]) || '',
    headsign: combo[3] >= 0 ? ((idx.names && idx.names[combo[3]]) || '') : '',
    dataset: NO_DATASETS[combo[4]] || null,
  };
}

async function loadVehicleIndex() {
  if (vehicleIndexCache && Date.now() - vehicleIndexCache.at < INDEX_TTL_MS) {
    return vehicleIndexCache.doc;
  }
  try {
    const res = await fetch(`${INDEX_BASE}/no-vehicle-index.json`);
    if (res && res.ok) {
      const doc = await res.json();
      if (doc && Array.isArray(doc.hashes) && Array.isArray(doc.combos)
        && Array.isArray(doc.names) && Array.isArray(doc.lines)) {
        vehicleIndexCache = { at: Date.now(), doc };
        return doc;
      }
    }
  } catch (e) { /* fall through to the stale copy */ }
  return vehicleIndexCache ? vehicleIndexCache.doc : null;
}

// ---------- single-pass protobuf wire scanner ----------
//
// scanFields walks the fields of one message in buf[start..end)
// and invokes cb(field, wire, valueStart, valueEnd, varintValue,
// varintLow32) for each. Length-delimited payloads are reported
// as byte ranges, never copied or decoded unless the caller asks
// for them. Varints are plain numbers: the full value (exact
// below 2^53 — every id, enum, sequence and unix timestamp here
// qualifies) and the low 32 bits, accumulated mod 2^32 at every
// step so they stay exact even for sign-extended 64-bit int32
// delays. Returning false from cb stops the walk early.
function scanFields(buf, start, end, cb) {
  let pos = start;
  while (pos < end) {
    let tag = 0;
    let mult = 1;
    let b;
    do {
      if (pos >= end) return;
      b = buf[pos++];
      tag += (b & 0x7f) * mult;
      mult *= 128;
    } while (b & 0x80);
    const field = Math.floor(tag / 8);
    const wire = tag % 8;
    if (field === 0) return;
    if (wire === 0) {
      let value = 0;
      let low = 0;
      let m = 1;
      let m32 = 1;
      do {
        if (pos >= end) return;
        b = buf[pos++];
        value += (b & 0x7f) * m;
        m *= 128;
        low = (low + (b & 0x7f) * m32) % 4294967296;
        m32 = (m32 * 128) % 4294967296;
      } while (b & 0x80);
      if (cb(field, wire, pos, pos, value, low) === false) return;
    } else if (wire === 2) {
      let len = 0;
      mult = 1;
      do {
        if (pos >= end) return;
        b = buf[pos++];
        len += (b & 0x7f) * mult;
        mult *= 128;
      } while (b & 0x80);
      const s = pos;
      const e = pos + len;
      if (e > end) return;
      pos = e;
      if (cb(field, wire, s, e, 0, 0) === false) return;
    } else if (wire === 1) {
      const s = pos;
      pos += 8;
      if (pos > end) return;
      if (cb(field, wire, s, pos, 0, 0) === false) return;
    } else if (wire === 5) {
      const s = pos;
      pos += 4;
      if (pos > end) return;
      if (cb(field, wire, s, pos, 0, 0) === false) return;
    } else {
      return; // unsupported wire type — feed shape changed; stop
    }
  }
}

// GTFS-RT int32 (delays): a negative value is sign-extended to 64
// bits on the wire; the low 32 bits reinterpreted as signed give
// the exact value, and a short varint is the value itself.
function int32FromLow(low) {
  return low >= 2147483648 ? low - 4294967296 : low;
}

// VehiclePositions, scanned. Output shape matches the app's
// parseVehiclePositionsFeed exactly (id/mode/lat/lon/bearing/
// speed in km/h/route/trip/start fields/label/updatedAt plus
// occupancy/occupancyPct via the app's occupancyFromStatus,
// copied in below by generate.mjs) so the join below — and the
// Pages adapter consuming the payload — see no difference.
// Field numbers (transit_realtime.proto):
//   FeedMessage:    header = 1, entity = 2
//   FeedEntity:     id = 1, vehicle = 4
//   VehiclePosition: trip = 1, position = 2, timestamp = 6, vehicle = 8,
//                   occupancy_status = 9, occupancy_percentage = 10
//   TripDescriptor: trip_id = 1, start_time = 2, start_date = 3,
//                   route_id = 5, direction_id = 6
//   Position:       latitude = 1, longitude = 2, bearing = 3, speed = 5
//                   (speed is m/s in GTFS-RT; normalised to km/h)
//   VehicleDescriptor: id = 1, label = 2
function scanVehiclePositionsFeed(buf) {
  const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const dec = new TextDecoder('utf-8');
  const text = (s, e) => dec.decode(buf.subarray(s, e));
  const vehicles = [];
  scanFields(buf, 0, buf.length, (field, wire, entS, entE) => {
    if (field !== 2 || wire !== 2) return;
    let entityId = null;
    let vpS = -1;
    let vpE = -1;
    scanFields(buf, entS, entE, (f, w, s, e) => {
      if (w !== 2) return;
      if (f === 1) entityId = text(s, e);
      else if (f === 4) { vpS = s; vpE = e; }
    });
    if (vpS < 0) return;
    let tripS = -1;
    let tripE = -1;
    let posS = -1;
    let posE = -1;
    let vehS = -1;
    let vehE = -1;
    let ts = 0;
    let occStatus = null;
    let occPct = null;
    scanFields(buf, vpS, vpE, (f, w, s, e, val) => {
      if (w === 2) {
        if (f === 1) { tripS = s; tripE = e; }
        else if (f === 2) { posS = s; posE = e; }
        else if (f === 8) { vehS = s; vehE = e; }
      } else if (f === 6 && w === 0) {
        ts = val;
      } else if (f === 9 && w === 0) {
        occStatus = val;
      } else if (f === 10 && w === 0) {
        occPct = val;
      }
    });
    if (posS < 0) return;
    let lat = null;
    let lon = null;
    let bearing = null;
    let speedMs = null;
    scanFields(buf, posS, posE, (f, w, s) => {
      if (w !== 5) return;
      if (f === 1) lat = view.getFloat32(s, true);
      else if (f === 2) lon = view.getFloat32(s, true);
      else if (f === 3) bearing = view.getFloat32(s, true);
      else if (f === 5) speedMs = view.getFloat32(s, true);
    });
    if (lat == null || lon == null) return; // no usable position
    let tripId = null;
    let route = null;
    let startTime = null;
    let startDate = null;
    let directionId = null;
    if (tripS >= 0) {
      scanFields(buf, tripS, tripE, (f, w, s, e, val) => {
        if (w === 2) {
          if (f === 1) tripId = text(s, e);
          else if (f === 2) startTime = text(s, e);
          else if (f === 3) startDate = text(s, e);
          else if (f === 5) route = text(s, e);
        } else if (f === 6 && w === 0) {
          directionId = val;
        }
      });
    }
    let vehicleId = null;
    let label = null;
    if (vehS >= 0) {
      scanFields(buf, vehS, vehE, (f, w, s, e) => {
        if (w !== 2) return;
        if (f === 1) vehicleId = text(s, e);
        else if (f === 2) label = text(s, e);
      });
    }
    const updatedAt = ts ? new Date(ts * 1000).toISOString() : null;
    const vehicleLabel = label || vehicleId || entityId;
    const occ = occupancyFromStatus(occStatus, occPct);
    vehicles.push({
      id: vehicleId || entityId,
      mode: 'bus',
      lat,
      lon,
      bearing,
      speed: speedMs == null ? null : Math.round(speedMs * 3.6), // km/h
      route,
      routeId: route,
      routeName: null, // GTFS-RT carries route ids, not names — never invented
      tripId,
      startTime,
      startDate,
      directionId,
      label: vehicleLabel,
      vehicleLabel,
      updatedAt,
      timestamp: updatedAt,
      occupancy: occ.occupancy,
      occupancyPct: occ.occupancyPct,
    });
  });
  return vehicles;
}

// TripUpdates, scanned down to per-trip delay summaries — the
// only facts the join and /delays.json consume:
//   delays[tripId]      { delaySec, cancelled } for /delays.json:
//                       the trip-level delay when present, else
//                       the first non-skipped stop's delay
//                       (departure-preferred) — the derivation the
//                       original build used for this view.
//   vehDelaySec         tripId -> delaySec for the vehicle join:
//                       trip-level delay, else the first upcoming
//                       (non-skipped, stop-id-carrying) stop
//                       event's delay (arrival-preferred) — the
//                       app's enrichVehicles derivation.
//   tripUpdates         how many trip updates the feed carried.
// Once both first-stop delays are known, a trip's remaining stop
// updates are boundary-walked without being opened.
//   TripUpdate:      trip = 1, stop_time_update = 2, delay = 5
//   TripDescriptor:  trip_id = 1, schedule_relationship = 4 (3 = CANCELED)
//   StopTimeUpdate:  arrival = 2, departure = 3, stop_id = 4,
//                    schedule_relationship = 5 (1 = SKIPPED)
//   StopTimeEvent:   delay = 1 (int32 seconds, may be negative)
function scanTripUpdatesFeed(buf) {
  const dec = new TextDecoder('utf-8');
  const delays = {};
  const vehDelaySec = new Map();
  let tripUpdates = 0;
  scanFields(buf, 0, buf.length, (field, wire, entS, entE) => {
    if (field !== 2 || wire !== 2) return;
    let tuS = -1;
    let tuE = -1;
    scanFields(buf, entS, entE, (f, w, s, e) => {
      if (f === 3 && w === 2) { tuS = s; tuE = e; }
    });
    if (tuS < 0) return;
    tripUpdates++;
    let tripId = null;
    let cancelled = false;
    let tripDelay = null;
    let firstVeh = null; // arrival-preferred, non-skipped stops with a stop id
    let firstView = null; // departure-preferred, any non-skipped stop
    scanFields(buf, tuS, tuE, (f, w, s, e, val, low) => {
      if (f === 1 && w === 2) {
        scanFields(buf, s, e, (f3, w3, s3, e3, v3) => {
          if (f3 === 1 && w3 === 2) tripId = dec.decode(buf.subarray(s3, e3));
          else if (f3 === 4 && w3 === 0) cancelled = v3 === 3;
        });
      } else if (f === 5 && w === 0) {
        tripDelay = int32FromLow(low);
      } else if (f === 2 && w === 2) {
        if (firstVeh != null && firstView != null) return; // stops fully summarised
        let skipped = false;
        let hasStopId = false;
        let arrDelay = null;
        let depDelay = null;
        scanFields(buf, s, e, (f3, w3, s3, e3, v3, low3) => {
          if (f3 === 4 && w3 === 2) {
            hasStopId = true;
          } else if (f3 === 5 && w3 === 0) {
            skipped = v3 === 1;
          } else if ((f3 === 2 || f3 === 3) && w3 === 2) {
            let d = null;
            scanFields(buf, s3, e3, (f4, w4, s4, e4, v4, low4) => {
              if (f4 === 1 && w4 === 0) d = int32FromLow(low4);
            });
            if (f3 === 2) arrDelay = d;
            else depDelay = d;
          }
        });
        if (!skipped) {
          if (firstView == null) {
            const d = depDelay != null ? depDelay : arrDelay;
            if (d != null) firstView = d;
          }
          if (firstVeh == null && hasStopId) {
            const d = arrDelay != null ? arrDelay : depDelay;
            if (d != null) firstVeh = d;
          }
        }
      }
    });
    if (!tripId) return;
    const viewDelay = tripDelay != null ? tripDelay : firstView;
    if (viewDelay != null || cancelled) {
      delays[tripId] = { delaySec: viewDelay, cancelled: !!cancelled };
    }
    const vehDelay = tripDelay != null ? tripDelay : firstVeh;
    if (vehDelay != null) vehDelaySec.set(tripId, vehDelay);
  });
  return { delays, vehDelaySec, tripUpdates };
}

async function fetchEnturFeedBytes(kind) {
  const res = await fetch(`${ENTUR_RT_BASE}/${kind}`, {
    headers: { 'ET-Client-Name': ENTUR_CLIENT_NAME, Accept: 'application/x-protobuf' },
  });
  if (!res || !res.ok) throw new Error(`entur ${kind}: HTTP ${res && res.status}`);
  return new Uint8Array(await res.arrayBuffer());
}

// One full build: both feeds scanned, vehicles joined against the
// compact index and the TripUpdates delay summaries. Throws when
// the positions feed cannot be read at all — the caller then
// serves the previous build (its builtAt keeps the staleness
// honest). A TripUpdates failure degrades to a positions-only
// build (delays honestly null, mode in /status says so) rather
// than taking fresh positions down with it.
async function buildAll() {
  const [vpBuf, tuBuf, vIdx] = await Promise.all([
    fetchEnturFeedBytes('vehicle-positions'),
    fetchEnturFeedBytes('trip-updates').catch(() => null),
    loadVehicleIndex(),
  ]);
  const raw = scanVehiclePositionsFeed(vpBuf);
  let tu = { delays: {}, vehDelaySec: new Map(), tripUpdates: 0 };
  let tuJoined = false;
  if (tuBuf) {
    try {
      tu = scanTripUpdatesFeed(tuBuf);
      tuJoined = true;
    } catch (e) { /* positions-only build; stats say so */ }
  }
  const joined = raw.map(v => {
    const out = {
      ...JOURNEY_DEFAULTS, ...v,
      delayMin: null, headsign: null,
      operator: 'Entur', region: null,
    };
    if (v.tripId && tu.vehDelaySec.has(v.tripId)) {
      out.delayMin = Math.round(tu.vehDelaySec.get(v.tripId) / 60);
    }
    const hit = vIdx ? vehicleIndexLookup(vIdx, v.tripId) : null;
    if (hit) {
      if (hit.routeType != null) {
        const m = modeForRouteType(hit.routeType);
        out.mode = m;
        out.modeResolved = m !== 'other';
        out.routeType = hit.routeType;
      }
      out.routeShort = hit.line || null;
      if (hit.line) out.routeName = hit.line;
      if (hit.headsign) out.headsign = hit.headsign;
      out.originName = hit.from || null;
      out.destinationName = hit.to || null;
      if (hit.dataset) out.region = hit.dataset;
    }
    if (!out.region) out.region = enturDatasetFor(v.lat, v.lon) || 'no-rail';
    return out;
  });
  // Duplicate reports of one physical vehicle (same id, several
  // candidate trips — seen live with the Flybussen AVL): keep the
  // resolved copy, then a copy carrying a delay.
  const byVehicle = new Map();
  const score = (x) => (x.routeName ? 2 : 0) + (x.delayMin != null ? 1 : 0);
  for (const v of joined) {
    const kept = byVehicle.get(v.id);
    if (!kept || score(v) > score(kept)) byVehicle.set(v.id, v);
  }
  const slim = [...byVehicle.values()].map(slimVehicle);
  const builtAt = new Date().toISOString();
  return {
    at: Date.now(),
    vehiclesBody: { builtAt, source: 'Entur', vehicles: slim },
    delaysBody: { builtAt, delays: tu.delays },
    stats: {
      builtAt,
      mode: tuJoined ? 'compact-index+tu' : 'compact-index',
      tuJoined,
      feedVehicles: raw.length,
      vehicles: slim.length,
      resolved: slim.filter(v => v.routeName).length,
      withDelay: slim.filter(v => v.delayMin != null).length,
      withOccupancy: slim.filter(v => v.occupancy).length,
      tripUpdates: tu.tripUpdates,
      delays: Object.keys(tu.delays).length,
      vehicleIndexLoaded: !!vIdx,
    },
  };
}

// The same response slimming the Pages backend applies: nulls
// dropped, coordinates at 5 dp, nextStops omitted. Two reducer-
// only trims on top: `timestamp` duplicates `updatedAt` exactly,
// and the parser's `speed` is renamed to the app-wide `speedKmh`
// every other adapter emits.
function slimVehicle(v) {
  const out = {};
  for (const k of Object.keys(v)) {
    if (k === 'nextStops' || k === 'timestamp') continue;
    const val = v[k];
    if (val === null || val === undefined) continue;
    if (k === 'speed') { out.speedKmh = val; continue; }
    out[k] = (k === 'lat' || k === 'lon') && typeof val === 'number'
      ? Math.round(val * 1e5) / 1e5
      : val;
  }
  return out;
}

async function getBuild(ctx) {
  if (lastBuild && Date.now() - lastBuild.at < CACHE_TTL_S * 1000) return lastBuild;
  try {
    lastBuild = await buildAll();
  } catch (e) {
    if (lastBuild) return lastBuild; // stale but timestamped — never fabricated
    throw e;
  }
  return lastBuild;
}

async function serveJson(request, ctx, kind) {
  const cache = (typeof caches !== 'undefined' && caches.default) || null;
  const cacheKey = new Request(new URL(request.url).origin + (kind === 'delays' ? '/delays.json' : '/vehicles.json'));
  if (cache) {
    const hit = await cache.match(cacheKey);
    if (hit) return hit;
  }
  let build;
  try {
    build = await getBuild(ctx);
  } catch (e) {
    return new Response(JSON.stringify({ error: 'build failed', detail: String(e && e.message || e) }), {
      status: 503, headers: { 'content-type': 'application/json' },
    });
  }
  const body = kind === 'delays' ? build.delaysBody : build.vehiclesBody;
  const res = new Response(JSON.stringify(body), {
    headers: { 'content-type': 'application/json', 'cache-control': `public, max-age=${CACHE_TTL_S}` },
  });
  if (cache && ctx && ctx.waitUntil) ctx.waitUntil(cache.put(cacheKey, res.clone()));
  return res;
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === '/delays.json') return serveJson(request, ctx, 'delays');
    if (url.pathname === '/vehicles.json' || url.pathname === '/') return serveJson(request, ctx, 'vehicles');
    if (url.pathname === '/status') {
      return new Response(JSON.stringify({
        ok: true, worker: 'entur-reduce', lastBuild: lastBuild ? lastBuild.stats : null,
        vehicleIndexCached: !!vehicleIndexCache,
      }), { headers: { 'content-type': 'application/json' } });
    }
    return new Response('not found', { status: 404 });
  },
  // The cron keeps the build warm so a user request never pays
  // for it: the join runs at most once a minute globally.
  async scheduled(event, env, ctx) {
    try { lastBuild = await buildAll(); } catch (e) { /* next cycle retries */ }
  },
};
