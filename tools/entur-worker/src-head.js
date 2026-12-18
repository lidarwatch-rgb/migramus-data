// entur-reduce — standalone reducer Worker for Reskoll's Norwegian
// vehicle map (v127).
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
// The join semantics are exactly the app's own: the GTFS-RT
// parsers and enrichment functions below are copied VERBATIM from
// resrobot-web/functions/adapters/gtfsrt.js (see generate.mjs) —
// positions + line/from/to from the published trips indexes,
// delays + journey clock times from TripUpdates, duplicate
// reports of one physical vehicle collapsed (resolved trip wins,
// then a copy carrying a delay). Nothing is invented: a trip the
// indexes do not know keeps null journey fields, and a trip the
// TripUpdates feed does not cover keeps delayMin null.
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
//   /status          build diagnostics (counts, per-dataset index
//                   state, last build time).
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
};

const indexCache = new Map(); // slug -> { at, doc } (normalised trips index)
let lastBuild = null; // { at, vehiclesBody, delaysBody, stats }

async function loadIndex(slug) {
  const hit = indexCache.get(slug);
  if (hit && Date.now() - hit.at < INDEX_TTL_MS) return hit.doc;
  try {
    const res = await fetch(`${INDEX_BASE}/${slug}-trips.json`);
    if (!res || !res.ok) return hit ? hit.doc : null;
    const doc = normaliseTripsIndex(await res.json());
    if (doc) {
      indexCache.set(slug, { at: Date.now(), doc });
      return doc;
    }
  } catch (e) { /* fall through to the stale copy */ }
  return hit ? hit.doc : null;
}

async function fetchEnturFeed(kind, parser) {
  const res = await fetch(`${ENTUR_RT_BASE}/${kind}`, {
    headers: { 'ET-Client-Name': ENTUR_CLIENT_NAME, Accept: 'application/x-protobuf' },
  });
  if (!res || !res.ok) throw new Error(`entur ${kind}: HTTP ${res && res.status}`);
  return parser(new Uint8Array(await res.arrayBuffer()));
}

// One full build: both feeds + every trips index, joined exactly
// like the app's own adapters do it. Throws when the feeds cannot
// be read at all — the caller then serves the previous build (its
// builtAt timestamp keeps the staleness honest).
async function buildAll() {
  const [raw, updates, ...indexes] = await Promise.all([
    fetchEnturFeed('vehicle-positions', parseVehiclePositionsFeed),
    fetchEnturFeed('trip-updates', parseTripUpdatesFeed),
    ...NO_DATASETS.map(slug => loadIndex(slug)),
  ]);
  const base = enrichVehicles(raw || [], updates || []);
  // Journey join per dataset, in NO_DATASETS order: the first
  // index that resolves a vehicle's trip wins (the v125 regional
  // precedence); a vehicle no index knows keeps null fields.
  const byKey = new Map();
  for (const v of base) byKey.set(`${v.id}|${v.tripId || ''}`, v);
  let resolvedCount = 0;
  indexes.forEach((doc, i) => {
    if (!doc) return;
    for (const v of enrichWithJourneyIndex(base, updates || [], doc)) {
      if (!v.routeName) continue;
      const key = `${v.id}|${v.tripId || ''}`;
      const cur = byKey.get(key);
      if (cur && !cur.routeName) {
        v.region = NO_DATASETS[i];
        byKey.set(key, v);
        resolvedCount++;
      }
    }
  });
  const vehicles = [...byKey.values()].map(v => ({
    ...JOURNEY_DEFAULTS, ...v,
    operator: 'Entur',
    region: v.region || enturDatasetFor(v.lat, v.lon) || 'no-rail',
  }));
  // Duplicate reports of one physical vehicle (same id, several
  // candidate trips — seen live with the Flybussen AVL): keep the
  // resolved copy, then a copy carrying a delay.
  const byVehicle = new Map();
  const score = (x) => (x.routeName ? 2 : 0) + (x.delayMin != null ? 1 : 0);
  for (const v of vehicles) {
    const kept = byVehicle.get(v.id);
    if (!kept || score(v) > score(kept)) byVehicle.set(v.id, v);
  }
  const slim = [...byVehicle.values()].map(slimVehicle);
  resolvedCount = slim.filter(v => v.routeName).length;
  const delays = {};
  for (const u of updates || []) {
    let delaySec = u.delaySec;
    if (delaySec == null) {
      for (const s of (u.stops || [])) {
        if (s.skipped) continue;
        const d = s.departureDelaySec != null ? s.departureDelaySec : s.arrivalDelaySec;
        if (d != null) { delaySec = d; break; }
      }
    }
    if (delaySec != null || u.cancelled) delays[u.tripId] = { delaySec, cancelled: !!u.cancelled };
  }
  const builtAt = new Date().toISOString();
  return {
    at: Date.now(),
    vehiclesBody: { builtAt, source: 'Entur', vehicles: slim },
    delaysBody: { builtAt, delays },
    stats: {
      builtAt,
      feedVehicles: (raw || []).length,
      vehicles: slim.length,
      resolved: resolvedCount,
      tripUpdates: (updates || []).length,
      delays: Object.keys(delays).length,
      indexesLoaded: indexes.filter(Boolean).length,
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
      const stats = lastBuild ? lastBuild.stats : null;
      return new Response(JSON.stringify({
        ok: true, worker: 'entur-reduce', lastBuild: stats,
        indexesCached: [...indexCache.keys()],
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
