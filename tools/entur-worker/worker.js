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

// ---------- copied verbatim from resrobot-web gtfsrt.js (generate.mjs) ----------

function decodeProtobufFields(buf) {
  const bytes = buf instanceof Uint8Array ? buf : new Uint8Array(buf);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const fields = [];
  let pos = 0;
  const readVarint = () => {
    let result = 0n;
    let shift = 0n;
    for (;;) {
      if (pos >= bytes.length) throw new Error('protobuf: truncated varint');
      const b = bytes[pos++];
      result |= BigInt(b & 0x7f) << shift;
      if ((b & 0x80) === 0) return result;
      shift += 7n;
      if (shift > 70n) throw new Error('protobuf: varint too long');
    }
  };
  while (pos < bytes.length) {
    const tag = readVarint();
    const field = Number(tag >> 3n);
    const wire = Number(tag & 7n);
    if (field === 0) throw new Error('protobuf: field 0 is invalid');
    if (wire === 0) {
      fields.push({ field, wire, value: readVarint() });
    } else if (wire === 1) {
      if (pos + 8 > bytes.length) throw new Error('protobuf: truncated fixed64');
      fields.push({ field, wire, value: bytes.subarray(pos, pos + 8), double: view.getFloat64(pos, true) });
      pos += 8;
    } else if (wire === 2) {
      const len = Number(readVarint());
      if (pos + len > bytes.length) throw new Error('protobuf: truncated length-delimited field');
      fields.push({ field, wire, value: bytes.subarray(pos, pos + len) });
      pos += len;
    } else if (wire === 5) {
      if (pos + 4 > bytes.length) throw new Error('protobuf: truncated fixed32');
      fields.push({ field, wire, value: bytes.subarray(pos, pos + 4), float: view.getFloat32(pos, true) });
      pos += 4;
    } else {
      throw new Error(`protobuf: unsupported wire type ${wire}`);
    }
  }
  return fields;
}

function subFields(fields, n) {
  return fields.filter(f => f.field === n && f.wire === 2).map(f => decodeProtobufFields(f.value));
}
function firstSub(fields, n) {
  const all = subFields(fields, n);
  return all.length ? all[0] : null;
}
function stringField(fields, n) {
  const f = fields.find(f => f.field === n && f.wire === 2);
  return f ? new TextDecoder('utf-8').decode(f.value) : null;
}
function floatField(fields, n) {
  const f = fields.find(f => f.field === n && f.wire === 5);
  return f ? f.float : null;
}
function varintField(fields, n) {
  const f = fields.find(f => f.field === n && f.wire === 0);
  return f ? Number(f.value) : null;
}
// GTFS-RT int32 fields (delays) are varints too, but a negative value
// is sign-extended to 64 bits on the wire — reinterpret accordingly.
function int32Field(fields, n) {
  const f = fields.find(f => f.field === n && f.wire === 0);
  if (!f) return null;
  let v = f.value;
  if (v >= (1n << 63n)) v -= (1n << 64n);
  return Number(v);
}
function timeField(fields, n) {
  const f = fields.find(f => f.field === n && f.wire === 0);
  if (!f) return null;
  const sec = Number(f.value);
  return Number.isFinite(sec) && sec > 0 ? new Date(sec * 1000).toISOString() : null;
}

// GTFS-Realtime (transit_realtime.proto) field numbers used here:
//   FeedMessage:    header = 1, entity = 2
//   FeedEntity:     id = 1, trip_update = 3, vehicle = 4
//   VehiclePosition: trip = 1, position = 2, timestamp = 6, vehicle = 8,
//                    occupancy_status = 9, occupancy_percentage = 10
//   TripDescriptor: trip_id = 1, route_id = 5
//   Position:       latitude = 1, longitude = 2, bearing = 3, speed = 5
//                   (speed is m/s in GTFS-RT; normalised to km/h below)
//   VehicleDescriptor: id = 1, label = 2

// GTFS-RT OccupancyStatus, normalised to the app's short tokens:
//   0 EMPTY → 'empty', 1 MANY_SEATS_AVAILABLE → 'many_seats',
//   2 FEW_SEATS_AVAILABLE → 'few_seats', 3 STANDING_ROOM_ONLY and
//   4 CRUSHED_STANDING_ROOM_ONLY → 'standing', 5 FULL → 'full',
//   6 NOT_ACCEPTING_PASSENGERS and 8 NOT_BOARDABLE →
//   'not_accepting', 7 NO_DATA_AVAILABLE → null. NO_DATA is the
//   feed itself saying "no data", so it maps to null exactly like
//   an absent field: occupancy is surfaced only when a feed
//   actually reports it, and a percentage only when the feed
//   sends one (occupancy_percentage, field 10).
const OCCUPANCY_TOKENS = ['empty', 'many_seats', 'few_seats', 'standing', 'standing', 'full', 'not_accepting', null, 'not_accepting'];
function occupancyFromStatus(status, pct) {
  const token = status == null ? null : (OCCUPANCY_TOKENS[status] || null);
  return {
    occupancy: token,
    occupancyPct: token && pct != null && Number.isFinite(pct) ? pct : null,
  };
}
function parseVehiclePositionsFeed(buf) {
  const feed = decodeProtobufFields(buf);
  const vehicles = [];
  for (const entity of subFields(feed, 2)) {
    const entityId = stringField(entity, 1);
    const vp = firstSub(entity, 4);
    if (!vp) continue; // trip_update / alert entity — not a vehicle
    const pos = firstSub(vp, 2);
    if (!pos) continue;
    const lat = floatField(pos, 1);
    const lon = floatField(pos, 2);
    if (lat == null || lon == null) continue; // no usable position
    let route = null;
    let tripId = null;
    let startTime = null;
    let startDate = null;
    let directionId = null;
    const trip = firstSub(vp, 1);
    if (trip) {
      tripId = stringField(trip, 1);
      route = stringField(trip, 5);
      // TripDescriptor start_time (2), start_date (3) and
      // direction_id (6): feeds that publish no trip_id at all
      // (HSL's HFP-derived VehiclePositions) identify a trip by
      // exactly this triple, so it is surfaced for their joins.
      startTime = stringField(trip, 2);
      startDate = stringField(trip, 3);
      directionId = varintField(trip, 6);
    }
    let vehicleId = null;
    let label = null;
    const descriptor = firstSub(vp, 8);
    if (descriptor) {
      vehicleId = stringField(descriptor, 1);
      label = stringField(descriptor, 2);
    }
    const ts = varintField(vp, 6);
    const speedMs = floatField(pos, 5);
    const updatedAt = ts ? new Date(ts * 1000).toISOString() : null;
    const vehicleLabel = label || vehicleId || entityId;
    const occ = occupancyFromStatus(varintField(vp, 9), varintField(vp, 10));
    vehicles.push({
      id: vehicleId || entityId,
      mode: 'bus',
      lat,
      lon,
      bearing: floatField(pos, 3),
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
  }
  return vehicles;
}

// TripUpdate field numbers:
//   TripUpdate:           trip = 1, stop_time_update = 2, delay = 5
//   StopTimeUpdate:       stop_sequence = 1, arrival = 2, departure = 3,
//                         stop_id = 4, schedule_relationship = 5 (1 = SKIPPED)
//   StopTimeEvent:        delay = 1 (int32 seconds, may be negative),
//                         time = 2 (int64 unix seconds)
function parseTripUpdatesFeed(buf) {
  const feed = decodeProtobufFields(buf);
  const updates = [];
  for (const entity of subFields(feed, 2)) {
    const tu = firstSub(entity, 3);
    if (!tu) continue; // vehicle / alert entity — not a trip update
    const trip = firstSub(tu, 1);
    const tripId = trip ? stringField(trip, 1) : null;
    if (!tripId) continue;
    const stops = [];
    for (const stu of subFields(tu, 2)) {
      const arr = firstSub(stu, 2);
      const dep = firstSub(stu, 3);
      stops.push({
        stopId: stringField(stu, 4),
        stopSequence: varintField(stu, 1),
        arrivalDelaySec: arr ? int32Field(arr, 1) : null,
        departureDelaySec: dep ? int32Field(dep, 1) : null,
        arrivalTime: arr ? timeField(arr, 2) : null,
        departureTime: dep ? timeField(dep, 2) : null,
        skipped: varintField(stu, 5) === 1,
      });
    }
    updates.push({
      tripId,
      routeId: trip ? stringField(trip, 5) : null,
      delaySec: int32Field(tu, 5),
      // TripDescriptor.schedule_relationship (field 4): 3 = CANCELED.
      cancelled: trip ? varintField(trip, 4) === 3 : false,
      stops,
    });
  }
  return updates;
}

// ---------- GTFS clock arithmetic ----------
// Static GTFS times are clock strings "HH:MM:SS" whose hour may pass
// 24 (after-midnight services). Arithmetic stays in that same clock
// space — an ETA of "25:40:00" is honest; wrapping it to "01:40"
// would silently change the service day.
function clockToSeconds(clock) {
  const m = /^(\d{1,3}):(\d{2})(?::(\d{2}))?$/.exec(String(clock == null ? '' : clock).trim());
  if (!m) return null;
  return Number(m[1]) * 3600 + Number(m[2]) * 60 + Number(m[3] || 0);
}
function secondsToClock(total) {
  if (total == null || !Number.isFinite(total)) return null;
  const s = Math.max(0, Math.round(total));
  const p = (n) => String(n).padStart(2, '0');
  return `${p(Math.floor(s / 3600))}:${p(Math.floor((s % 3600) / 60))}:${p(s % 60)}`;
}
function addSecondsToClock(clock, sec) {
  const base = clockToSeconds(clock);
  if (base == null || sec == null || !Number.isFinite(sec)) return null;
  return secondsToClock(base + sec);
}

// The TripUpdates delay (seconds) at one end of a trip: the update
// for the named stop when the feed covers it, else the update with
// the extreme stop_sequence on that side. Departure delay is what a
// departure end means, arrival delay an arrival end; each falls back
// to the other when only one is reported. Skipped stops are ignored
// unless every stop is skipped.
function tripEndDelaySec(update, stopId, preferDeparture, first) {
  if (!update || !Array.isArray(update.stops) || !update.stops.length) return null;
  let candidates = update.stops.filter(s => !s.skipped);
  if (!candidates.length) candidates = update.stops;
  let stop = stopId ? candidates.find(s => s.stopId === stopId) : null;
  if (!stop) {
    stop = candidates.reduce((best, s) => {
      if (!best) return s;
      const bs = best.stopSequence == null ? (first ? Infinity : -Infinity) : best.stopSequence;
      const ss = s.stopSequence == null ? (first ? Infinity : -Infinity) : s.stopSequence;
      return first ? (ss < bs ? s : best) : (ss > bs ? s : best);
    }, null);
  }
  if (!stop) return null;
  const primary = preferDeparture ? stop.departureDelaySec : stop.arrivalDelaySec;
  const secondary = preferDeparture ? stop.arrivalDelaySec : stop.departureDelaySec;
  return primary != null ? primary : secondary;
}

// GTFS route_type → mode, mirroring modeForRouteType in
// migramus-data's builder. The five basic types map directly;
// Swedish feeds (SL above all) use the EXTENDED route-type
// taxonomy, whose types group into families: 1xx railway,
// 2xx coach, 4xx urban rail (401 Metro, 402 Underground, …),
// 7xx bus, 8xx trolleybus, 9xx tram, 10xx water transport —
// mapped onto the same modes (coach/trolleybus → bus, urban
// rail → metro). Anything else is "other". Used when an index
// record carries no `mode` field of its own — the trimmed (v2)
// trips index carries routeType alone, so this derivation IS
// the mode source there.
const MODE_BY_ROUTE_TYPE = { 0: 'tram', 1: 'metro', 2: 'rail', 3: 'bus', 4: 'ferry' };
function modeForRouteType(routeType) {
  if (routeType == null || typeof routeType !== 'number' || !Number.isFinite(routeType)) return 'other';
  if (MODE_BY_ROUTE_TYPE[routeType]) return MODE_BY_ROUTE_TYPE[routeType];
  if (routeType >= 100 && routeType < 200) return 'rail';
  if (routeType >= 200 && routeType < 300) return 'bus';
  if (routeType >= 400 && routeType < 500) return 'metro';
  if (routeType >= 700 && routeType < 900) return 'bus';
  if (routeType >= 900 && routeType < 1000) return 'tram';
  if (routeType >= 1000 && routeType < 1100) return 'ferry';
  return 'other';
}

// The trips index exists in two shapes. The original (v1) shape is
// { trips: { id: {routeShort, routeType, mode, headsign, originId,
// originName, destId, destName, firstDeparture, lastArrival} },
// stopNames: { stopId: name } }. The TRIMMED (v2) shape — what the
// builder emits since SL's v1 file measured 28 MB, too big to
// bundle with the site — is { v: 2, stops: [[stopId, name], …],
// trips: { id: [routeShort, routeType, originStopIndex,
// destStopIndex, firstDeparture, lastArrival, headsign?] } }:
// origin/destination names resolve through the stop table (they
// duplicate it in v1) and the mode derives from routeType.
// normaliseTripsIndex converts a v2 doc into the v1 record shape
// the join below consumes; a v1 doc passes through unchanged, and
// anything structurally unusable yields null (= no index).
function normaliseTripsIndex(doc) {
  if (!doc || typeof doc !== 'object' || !doc.trips || typeof doc.trips !== 'object') return null;
  if (doc.v !== 2) return doc;
  if (!Array.isArray(doc.stops)) return null;
  const stopNames = {};
  for (const pair of doc.stops) {
    if (Array.isArray(pair) && pair[0] != null) stopNames[pair[0]] = pair[1] || '';
  }
  const stopAt = (i) => (typeof i === 'number' && Array.isArray(doc.stops[i])) ? doc.stops[i] : null;
  const trips = {};
  for (const [tripId, rec] of Object.entries(doc.trips)) {
    if (!Array.isArray(rec)) continue;
    const origin = stopAt(rec[2]);
    const dest = stopAt(rec[3]);
    trips[tripId] = {
      routeShort: rec[0] || '',
      routeType: rec[1] != null ? rec[1] : null,
      headsign: rec[6] || '',
      originId: origin ? origin[0] : null,
      originName: origin ? (origin[1] || '') : '',
      destId: dest ? dest[0] : null,
      destName: dest ? (dest[1] || '') : '',
      firstDeparture: rec[4] || '',
      lastArrival: rec[5] || '',
    };
  }
  return { builtAt: doc.builtAt || null, operator: doc.operator || null, trips, stopNames };
}

// Join the precomputed trips index onto vehicles by tripId. Adds:
//   mode / modeResolved           the vehicle's real mode from the
//                                 trip's route_type; modeResolved is
//                                 true exactly when the index proved
//                                 a concrete mode (not "other").
//                                 HONESTY RULE for unresolved trips:
//                                 the parser's default "bus" is kept
//                                 (no "unknown" mode is invented),
//                                 modeResolved stays false, and no
//                                 line is claimed (routeName stays
//                                 null) — the UI shows the mode row
//                                 and a line name only for resolved
//                                 vehicles. For bus-only county feeds
//                                 the default is also what the feed
//                                 itself implies; for SL it is a
//                                 documented approximation (STATUS.md
//                                 has the full reasoning).
//   routeShort / routeName        the line designation (routeName
//                                 was null before: GTFS-RT carries
//                                 route ids, not names)
//   headsign                      the trip's headsign
//   originName / destinationName  (destination: trip headsign first,
//                                  the final stop's name as fallback)
//   originDeparture               scheduled first departure, adjusted
//                                 by the TripUpdates delay at the
//                                 first stop when the feed covers it
//   originTimeIsEstimate          true exactly when that adjustment
//                                 was applied (the UI labels it)
//   destArrivalScheduled          scheduled last arrival (clock)
//   destEta / destEtaIsEstimate   last arrival + the TripUpdates
//                                 delay at the last stop, else null
//   nextStops[].name              resolved from the index stopNames
// A vehicle whose trip is not in the index keeps the null defaults
// the caller sets — nothing is invented.
function enrichWithJourneyIndex(vehicles, updates, indexDoc) {
  const doc = normaliseTripsIndex(indexDoc);
  const trips = (doc && doc.trips) || {};
  const stopNames = (doc && doc.stopNames) || {};
  const byTrip = new Map();
  for (const u of updates || []) byTrip.set(u.tripId, u);
  return (vehicles || []).map(v => {
    const out = { ...v };
    if (Array.isArray(out.nextStops)) {
      out.nextStops = out.nextStops.map(s => ({ ...s, name: (s && s.stopId && stopNames[s.stopId]) || null }));
    }
    const t = v.tripId ? trips[v.tripId] : null;
    if (!t) return out;
    const u = v.tripId ? byTrip.get(v.tripId) : null;
    // Mode: only when the record actually carries type information
    // (a record with neither mode nor routeType — an index built
    // before the fields existed — changes nothing: absence of
    // evidence is not evidence of "other").
    if ((typeof t.mode === 'string' && t.mode) || t.routeType != null) {
      // An explicit mode of "other" is no information, not a
      // verdict: the index builder stamped it on every extended
      // route type (700 = bus!) in its 2026-12-16 build, so when
      // the record also carries a routeType the derivation from
      // the type wins over the meaningless label.
      const explicit = typeof t.mode === 'string' && t.mode && t.mode !== 'other' ? t.mode : null;
      const idxMode = explicit || modeForRouteType(t.routeType);
      out.mode = idxMode;
      out.modeResolved = idxMode !== 'other';
      out.routeType = t.routeType != null ? t.routeType : null;
    }
    out.routeShort = t.routeShort || null;
    if (t.routeShort) out.routeName = t.routeShort;
    if (t.headsign) out.headsign = t.headsign;
    out.originName = t.originName || null;
    out.destinationName = t.headsign || t.destName || null;
    out.destArrivalScheduled = t.lastArrival || null;
    const firstDelay = tripEndDelaySec(u, t.originId, true, true);
    if (firstDelay != null && t.firstDeparture) {
      out.originDeparture = addSecondsToClock(t.firstDeparture, firstDelay);
      out.originTimeIsEstimate = true;
    } else {
      out.originDeparture = t.firstDeparture || null;
      out.originTimeIsEstimate = false;
    }
    const lastDelay = tripEndDelaySec(u, t.destId, false, false);
    out.destEta = lastDelay != null && t.lastArrival ? addSecondsToClock(t.lastArrival, lastDelay) : null;
    out.destEtaIsEstimate = out.destEta != null;
    return out;
  });
}

// Join TripUpdates onto vehicles by tripId. Delay: the trip-level
// TripUpdate.delay when present, else the first upcoming stop event's
// delay. Next stops: the first 3 non-skipped stop updates, with the
// stop ids and times exactly as reported (GTFS-RT has no stop names).
// A vehicle whose trip has no update keeps delayMin:null — the UI
// renders that as "no realtime information", never as "on time".
function enrichVehicles(vehicles, updates) {
  const byTrip = new Map();
  for (const u of updates || []) byTrip.set(u.tripId, u);
  return vehicles.map(v => {
    const out = { ...v, delayMin: null, headsign: null, nextStops: [] };
    const u = v.tripId ? byTrip.get(v.tripId) : null;
    if (!u) return out;
    let delaySec = u.delaySec;
    const upcoming = (u.stops || []).filter(s => !s.skipped && s.stopId);
    if (delaySec == null) {
      for (const s of upcoming) {
        const d = s.arrivalDelaySec != null ? s.arrivalDelaySec : s.departureDelaySec;
        if (d != null) { delaySec = d; break; }
      }
    }
    out.delayMin = delaySec == null ? null : Math.round(delaySec / 60);
    out.nextStops = upcoming.slice(0, 3).map(s => {
      const d = s.arrivalDelaySec != null ? s.arrivalDelaySec : s.departureDelaySec;
      return {
        stopId: s.stopId,
        time: s.arrivalTime || s.departureTime || null,
        delayMin: d == null ? null : Math.round(d / 60),
      };
    });
    return out;
  });
}


// ---------- copied verbatim from resrobot-web entur.js (generate.mjs) ----------

function enturDatasetFor(lat, lon) {
  if (lat == null || lon == null || !Number.isFinite(lat) || !Number.isFinite(lon)) return null;
  if (lat >= 59.7 && lat <= 60.5 && lon >= 10.1 && lon <= 11.6) return 'no-ruter';
  if (lat >= 59.85 && lat <= 62.35 && lon >= 4.85 && lon <= 7.7) return 'no-skyss';
  if (lat >= 62.35 && lat <= 65.3 && lon >= 9.3 && lon <= 14.6) return 'no-atb';
  if (lat >= 58.65 && lat <= 59.95 && lon >= 5.1 && lon <= 7.1) return 'no-kolumbus';
  if (lat >= 65.5) return 'no-north';
  if (lat >= 62.5) return 'no-mid';
  if (lat < 59.9) return 'no-south';
  if (lon < 6.5) return 'no-west';
  return 'no-east';
}
