// waltti-worker — standalone Cloudflare Worker hosting the
// WalttiVehiclesDO Durable Object class for Migrabot.
//
// WHY THIS EXISTS: the Migrabot Pages project (Direct Upload) exports
// WalttiVehiclesDO from its _worker.js, but a Pages upload never runs
// a Durable Object migration, so the class namespace was never
// created and the dashboard binding dropdown stays empty. Deploying
// THIS worker (dashboard code editor) registers the class in the
// account; the Pages project can then bind to it cross-script as
// env.WALTTI_VEHICLES — exactly the binding name the Pages worker's
// digitraffic.js already queries (stub.fetch('/vehicles?bbox=…') on
// the 'waltti-global' instance).
//
// The fetch handler below is a stub: this Worker receives no real
// traffic. Only the exported class matters.
//
// GENERATED FILE — do not edit by hand. Contents, in order:
//   1. decodeProtobufFields, verbatim from
//      resrobot-web/functions/adapters/gtfsrt.js (the only import
//      waltti.js had; inlined here).
//   2. resrobot-web/functions/adapters/waltti.js, verbatim except
//      its single import line (satisfied by section 1).
//   3. An appended default export (the stub fetch handler) — the
//      only code not present in the app sources.

export function decodeProtobufFields(buf) {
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

// Waltti city bus positions (Finland) via the Digitransit MQTT broker.
// Tampere (Nysse), Turku (Föli) and the HSL region already have their
// own sources in digitraffic.js — this module covers the OTHER
// Waltti cities whose positions Digitransit republishes keylessly:
//
//   broker   mqtt.digitransit.fi — MQTT over secure WebSocket,
//            wss://mqtt.digitransit.fi/ (port 443, root path),
//            anonymous, MQTT 3.1.1. (Docs:
//            digitransit.fi/en/developers/apis/5-realtime-api/
//            vehicle-positions/digitransit-mqtt/ — the docs table
//            prints the wss port as "433", evidently a typo for 443;
//            the /mqtt path is refused by the server, root works.)
//   topic    /gtfsrt/vp/<feed_id>/<agency_id>/<agency_name>/<mode>/
//            <route_id>/<direction_id>/<headsign>/<trip_id>/
//            <next_stop>/<start_time>/<vehicle_id>/<geohash…>/
//            <short_name>/<color>/
//   payload  one GTFS-RT FeedMessage (v1.0, DIFFERENTIAL) holding a
//            single VehiclePosition per message.
//
// Live-verified 2026-12-17 from the build sandbox (Node + the codec
// in this file): ~300 msg/s across the OULU/Lahti/Kuopio/LINKKI
// feeds, real GPS positions with the VehiclePosition timestamp in
// protobuf field 5 (the repo's HTTP parser reads field 6, which is
// congestion_level in these feeds — hence the dedicated parser
// below). The topic carries what the payload lacks: the public
// line name (short_name level) and the headsign.
//
// ARCHITECTURE — why a Durable Object: a Pages function invocation
// cannot hold a subscription between requests, so the broker
// connection lives in ONE Durable Object (class WalttiVehiclesDO,
// exported from _worker.js, binding env.WALTTI_VEHICLES). The main
// worker asks it for /vehicles?bbox=… per map viewport.
//
// ON DEMAND (the free variant, chosen 2026-12-17): the DO
// subscribes ONLY to feeds covering areas somebody is actually
// viewing, and lets each subscription lapse WALTTI_IDLE_MS after
// the last query that asked for its area; with nothing wanted it
// disconnects and stands down completely. The earlier always-warm
// design (all ~20 feeds subscribed around the clock) was
// live-proven impossible on the free plan: incoming WebSocket
// messages bill as Durable Object requests (20:1), the feeds
// together deliver ~350 msg/s, and the free tier's 100k daily DO
// requests were gone in ~84 minutes — the DO then refused every
// request until the 00:00 UTC reset. On demand, the same quota
// covers real viewing with wide headroom: a single feed runs
// ~5–100 msg/s (≈0.25–5 billed requests/s), a viewing session
// lasts minutes, and the idle tail is capped by WALTTI_IDLE_MS.
// The accepted price is a cold start: a city nobody has viewed
// lately needs ~6 s of connect + subscribe + first positions
// while the map already shows its other sources — the client's
// 1.5 s fast-start polls pick the buses up as they land, and a
// cold answer is always an honest empty, never stale or invented
// data. The wake hint is the query itself: every /vehicles?bbox=…
// call names the area being viewed, so the protocol never
// changed. MQTT keepalive pings ride on broker traffic (see
// WalttiMqttSession.handleBytes) and the one-minute alarm (armed
// only while feeds are wanted) covers quiet wires, dead-socket
// detection, interest expiry and reconnect after backoff — no
// busy timers, and an idle DO burns zero quota. The WebSocket
// hibernation API cannot help here: it covers sockets a DO
// ACCEPTS, not this outbound client connection. If the DO is
// evicted, its in-memory interest is lost; the next query
// re-registers and reconnects — the same cold start by another
// name. Positions are never cached beyond their freshness window
// or fabricated.
//
// SECOND BURN (2026-12-18) and the two hard caps it bought:
// on-demand alone was NOT enough. Real viewing is not "a few
// minutes per city": the map opens on a Sweden+Finland view, so
// one traveller's ordinary session names a country-sized bbox,
// the backend's interest union is a RECTANGLE (two cities viewed
// within two minutes subscribe everything between and around
// them), and polls every few seconds keep the 3-minute idle
// window permanently re-armed. Measured on the broker
// 2026-12-18: OULU alone runs ~120 msg/s (≈6 billed req/s),
// three mid feeds ~220 msg/s, all 20 feeds ~695 msg/s
// (≈35 billed req/s — the whole daily quota in ~48 minutes).
// The quota died again at 12:44 CET, ~11.7 h after the reset,
// on well under an hour of wide-area subscription. Two caps now
// bound the burn no matter who asks (the DO's /vehicles route is
// public, so the caps live HERE, in the DO, not in callers):
//   (a) INTEREST GATE — a /vehicles call registers interest
//       only when its bbox is at most WALTTI_MAX_INTEREST_AREA
//       deg² (25, a regional view; Finland's extent is ~113) and
//       for at most WALTTI_MAX_FEEDS_PER_QUERY feeds, largest
//       overlap first. A country-sized view is still ANSWERED
//       from the cache; it just cannot light feeds.
//   (b) DUTY CYCLE — while interest persists, the broker
//       connection samples WALTTI_SAMPLE_MS (15 s) out of every
//       WALTTI_SAMPLE_MS + WALTTI_REST_MS (60 s): it connects,
//       captures at least one update from nearly every active
//       vehicle (they publish every few seconds), then
//       disconnects and rests, serving the cache. Message
//       volume — the quota term — divides by four. The honest
//       price, stated plainly: a Waltti bus's shown position can
//       be up to ~a minute older than under continuous
//       reception (worst moment: just before the next sample),
//       still inside the 120 s freshness limit, and updatedAt
//       remains the feed's own timestamp — positions update in
//       ~1-minute steps instead of continuously. New math: the
//       worst single feed (Oulu, ~6 billed req/s) parked under
//       a viewer for 12 h costs ~66k billed requests
//       duty-cycled — under the quota on its own; today's mixed
//       real use lands near ~15k/day.
//
// EVICTION (measured 2026-12-19, the third failure mode): the
// duty cycle fixed the quota, but production probing of the DO's
// own /status surface showed the object itself being RESET
// roughly ten seconds into every duty-cycle rest — six
// consecutive lives of 33–45 s each (connect ~7 s, sample 15 s,
// disconnect, gone), the constructor's `since` changing every
// time, cache/session/interest zeroed, the 60 s alarm never
// reached. While the broker socket is open the object survives;
// once it disconnects to rest, the platform reclaims the
// connection-less object almost at once (a /status poll every
// ~4 s kept an instance alive through a whole rest; the app's
// compose cadence of ~10–15 s did not). Nothing in this file can
// stop the platform evicting the object — so the object no
// longer keeps its only copy of anything in memory: the
// position cache and the interest map are CHECKPOINTED to
// Durable Object storage (see WalttiVehiclesDO below) and
// restored on construction. An eviction now costs a reconnect,
// not the layer: the first answer from a fresh instance serves
// the restored positions (each still carrying its own feed
// timestamp, still dropped at WALTTI_MAX_AGE_MS) while the
// session reconnects behind it. Before this, every reset was a
// cold start the app-side snapshot compose could only sample at
// one instant — composes landing in a reset window (a third to
// a half of each short life) got an empty Waltti slice, which
// is why Waltti buses flapped on the map and could vanish for
// minutes at a time despite a healthy broker feed.
//
// Honesty rules (same as every Migrabot source): positions are the
// feed's real GPS (positionEstimated:false), a position older than
// WALTTI_MAX_AGE_MS is dropped rather than shown stale, feeds with
// no data contribute nothing, and Seinäjoki — a Waltti city that is
// NOT on the broker's feed list — stays timetable-only.
//
// The HTTP alternative (data.waltti.fi GTFS-RT) is registration-
// gated (HTTP 407) and deliberately NOT used: no accounts, no keys.


export const WALTTI_MQTT_URL = 'wss://mqtt.digitransit.fi/';
export const WALTTI_MAX_AGE_MS = 120_000; // drop positions older than ~2 min
export const WALTTI_IDLE_MS = 180_000; // a feed's subscription lapses 3 min after the last query for its area
export const WALTTI_TICK_MS = 60_000; // while any feed is wanted, the DO alarm wakes every minute (session upkeep + interest expiry); nothing wanted → no alarm at all
export const WALTTI_SAMPLE_MS = 15_000; // duty cycle (2026-12-18): the broker connection samples this long, then rests — see the header's SECOND BURN note
export const WALTTI_REST_MS = 45_000; // duty-cycle rest between samples; queries during the rest are served from the cache
export const WALTTI_PERSIST_MS = 10_000; // eviction checkpoints: at most one cache write per this interval outside the alarm (see WalttiVehiclesDO.persistCache)
export const WALTTI_MAX_INTEREST_AREA = 25; // deg² — a /vehicles bbox larger than this registers NO interest (it is still answered from the cache)
export const WALTTI_MAX_FEEDS_PER_QUERY = 6; // per-query interest cap; the largest bbox∩feed overlaps win
const MQTT_KEEPALIVE_SEC = 30; // Digitransit docs: keepalive < 60 s, retry ~30 s
const MQTT_RECONNECT_BACKOFF_MS = 30_000;

// Waltti feeds on the Digitransit broker (feed list: Digitransit
// MQTT docs, checked 2026-12-17). tampere and FOLI are deliberately
// absent — Nysse and Föli SIRI already cover those cities — and so
// is the digitraffic train feed (Digitraffic HTTP covers trains).
// bbox = [minLat, maxLat, minLon, maxLon], the feed's approximate
// area: it only gates WHICH feeds a viewport subscribes to —
// vehicles are always filtered by their real coordinates.
export const WALTTI_FEEDS = [
  { id: 'OULU', name: 'Oulu', bbox: [64.70, 65.35, 24.85, 26.15] },
  { id: 'LINKKI', name: 'Linkki', bbox: [62.05, 62.50, 25.45, 26.05] },
  { id: 'Lahti', name: 'Lahti', bbox: [60.80, 61.20, 25.40, 25.90] },
  { id: 'Kuopio', name: 'Kuopio', bbox: [62.75, 63.10, 27.45, 27.90] },
  { id: 'Joensuu', name: 'Joensuu', bbox: [62.55, 62.75, 29.65, 29.95] },
  { id: 'Hameenlinna', name: 'Hämeenlinna', bbox: [60.90, 61.10, 24.35, 24.60] },
  { id: 'Vaasa', name: 'Vaasa', bbox: [62.90, 63.20, 21.45, 21.80] },
  { id: 'Mikkeli', name: 'Mikkeli', bbox: [61.60, 61.80, 27.15, 27.40] },
  { id: 'Pori', name: 'Pori', bbox: [61.40, 61.60, 21.65, 21.95] },
  { id: 'Kouvola', name: 'Kouvola', bbox: [60.80, 61.00, 26.60, 26.85] },
  { id: 'Kotka', name: 'Kotka', bbox: [60.40, 60.60, 26.85, 27.10] },
  { id: 'Rovaniemi', name: 'Rovaniemi', bbox: [66.40, 66.65, 25.60, 25.90] },
  { id: 'Lappeenranta', name: 'Lappeenranta', bbox: [60.95, 61.15, 28.10, 28.35] },
  { id: 'Salo', name: 'Salo', bbox: [60.30, 60.50, 23.05, 23.25] },
  { id: 'Kajaani', name: 'Kajaani', bbox: [64.15, 64.35, 27.60, 27.85] },
  { id: 'Rauma', name: 'Rauma', bbox: [61.05, 61.25, 21.40, 21.65] },
  { id: 'VARELY', name: 'Varsinais-Suomi ELY', bbox: [60.15, 61.05, 21.45, 23.55] },
  { id: 'Harma', name: 'Härmän Liikenne', bbox: [62.85, 63.35, 22.85, 23.45] },
  { id: 'Korsisaari', name: 'Korsisaari', bbox: [60.35, 60.65, 24.65, 25.05] },
  { id: 'IngvesSvanback', name: 'Ingves & Svanbäck', bbox: [62.65, 63.15, 22.45, 23.25] },
];

function walttiBoxesTouch(a, b) {
  return a[0] <= b[1] && a[1] >= b[0] && a[2] <= b[3] && a[3] >= b[2];
}
function walttiInBbox(lat, lon, bbox) {
  return lat >= bbox[0] && lat <= bbox[1] && lon >= bbox[2] && lon <= bbox[3];
}

export function walttiFeedById(id) {
  return WALTTI_FEEDS.find(f => f.id === id) || null;
}
export function walttiFeedsForBbox(bbox) {
  if (!Array.isArray(bbox) || bbox.length !== 4) return [];
  return WALTTI_FEEDS.filter(f => walttiBoxesTouch(bbox, f.bbox));
}

// The interest gate (2026-12-18, the second burn): which of the
// feeds a bbox touches may a /vehicles call actually WAKE? A
// country-sized bbox (the map's opening view, a crawler, the
// backend's rectangle union of distant cities) touches every
// feed — letting it register interest lights ~695 msg/s of
// broker traffic (≈35 billed requests/s) and eats the free
// tier's whole day in under an hour. So: no interest at all
// from a bbox larger than WALTTI_MAX_INTEREST_AREA deg², and
// never more than WALTTI_MAX_FEEDS_PER_QUERY feeds per call,
// largest bbox∩feed overlap first (the areas the caller is
// most actually looking at). The call is still answered from
// the cache either way — the gate only governs waking.
export function walttiInterestFeeds(bbox) {
  if (!Array.isArray(bbox) || bbox.length !== 4) return [];
  const area = Math.max(0, bbox[1] - bbox[0]) * Math.max(0, bbox[3] - bbox[2]);
  if (!(area > 0) || area > WALTTI_MAX_INTEREST_AREA) return [];
  const overlap = (f) => Math.max(0, Math.min(bbox[1], f.bbox[1]) - Math.max(bbox[0], f.bbox[0]))
    * Math.max(0, Math.min(bbox[3], f.bbox[3]) - Math.max(bbox[2], f.bbox[2]));
  return walttiFeedsForBbox(bbox)
    .map(f => ({ f, a: overlap(f) }))
    .sort((x, y) => y.a - x.a)
    .slice(0, WALTTI_MAX_FEEDS_PER_QUERY)
    .map(({ f }) => f);
}

// ---------- topic parsing ----------
// /gtfsrt/vp/<feed>/<agency_id>/<agency_name>/<mode>/<route_id>/
// <direction_id>/<headsign>/<trip_id>/<next_stop>/<start_time>/
// <vehicle_id>/<geohash head>/<deg1>/<deg2>/<deg3>/<short_name>/
// <color>/ — empty levels are common (agency is usually unset).
export function parseWalttiTopic(topic) {
  if (typeof topic !== 'string') return null;
  const p = topic.split('/');
  if (p.length < 20 || p[1] !== 'gtfsrt' || p[2] !== 'vp') return null;
  const feed = p[3] || null;
  if (!feed) return null;
  const clean = (s) => (s && s.length ? s : null);
  return {
    feed,
    mode: clean(p[6]),
    routeId: clean(p[7]),
    directionId: clean(p[8]),
    headsign: clean(p[9]),
    tripId: clean(p[10]),
    nextStop: clean(p[11]),
    startTime: clean(p[12]),
    vehicleId: clean(p[13]),
    shortName: clean(p[18]),
    color: clean(p[19]),
  };
}

// ---------- GTFS-RT message parsing ----------
// FeedMessage → entity(2) → vehicle(4). VehiclePosition fields:
// trip=1, position=2, timestamp=5, stop_id=7, vehicle=8.
// TripDescriptor: trip_id=1, start_time=2, route_id=5,
// direction_id=6. VehicleDescriptor: id=1, label=2 (in these feeds
// the label carries the headsign, not a vehicle name), plate=3.
function wSub(fields, n) {
  const f = fields.find(x => x.field === n && x.wire === 2);
  return f ? decodeProtobufFields(f.value) : null;
}
function wStr(fields, n) {
  const f = fields.find(x => x.field === n && x.wire === 2);
  return f ? new TextDecoder('utf-8').decode(f.value) : null;
}
function wFloat(fields, n) {
  const f = fields.find(x => x.field === n && x.wire === 5);
  return f ? f.float : null;
}
function wVarint(fields, n) {
  const f = fields.find(x => x.field === n && x.wire === 0);
  return f ? Number(f.value) : null;
}

const WALTTI_MODE_MAP = { BUS: 'bus', TRAM: 'tram', RAIL: 'train', FERRY: 'ferry' };

// GTFS-RT OccupancyStatus (VehiclePosition field 9) → the app's
// normalised tokens — the same table as gtfsrt.js's
// occupancyFromStatus, kept local on purpose: the standalone
// Waltti worker is generated from this file verbatim (minus its
// imports), so this parser must stay self-contained. 7
// (NO_DATA_AVAILABLE) maps to null, like an absent field.
const WALTTI_OCCUPANCY_TOKENS = ['empty', 'many_seats', 'few_seats', 'standing', 'standing', 'full', 'not_accepting', null, 'not_accepting'];
function walttiOccupancyToken(status) {
  return status == null ? null : (WALTTI_OCCUPANCY_TOKENS[status] || null);
}

export function parseWalttiVehicleMessage(topic, buf) {
  const t = parseWalttiTopic(topic);
  if (!t) return null;
  let feedFields;
  try { feedFields = decodeProtobufFields(buf); } catch (e) { return null; }
  const header = wSub(feedFields, 1);
  const headerTs = header ? wVarint(header, 3) : null;
  const entity = feedFields.find(x => x.field === 2 && x.wire === 2);
  if (!entity) return null;
  let entityFields;
  try { entityFields = decodeProtobufFields(entity.value); } catch (e) { return null; }
  const vp = wSub(entityFields, 4);
  if (!vp) return null;
  const pos = wSub(vp, 2);
  if (!pos) return null;
  const lat = wFloat(pos, 1);
  const lon = wFloat(pos, 2);
  if (lat == null || lon == null || (lat === 0 && lon === 0)) return null;
  const trip = wSub(vp, 1);
  const desc = wSub(vp, 8);
  const feedMeta = walttiFeedById(t.feed);
  const vehicleId = (desc ? wStr(desc, 1) : null) || t.vehicleId || wStr(entityFields, 1);
  if (!vehicleId) return null;
  const tsSec = wVarint(vp, 5) ?? headerTs;
  const speedMs = wFloat(pos, 5);
  const occToken = walttiOccupancyToken(wVarint(vp, 9));
  const occPct = wVarint(vp, 10);
  return {
    id: `waltti-${t.feed}-${vehicleId}`,
    mode: WALTTI_MODE_MAP[String(t.mode || '').toUpperCase()] || 'bus',
    modeResolved: true,
    lat, lon,
    bearing: wFloat(pos, 3),
    speedKmh: speedMs == null ? null : Math.round(speedMs * 3.6),
    routeName: t.shortName || t.routeId || (trip ? wStr(trip, 5) : null),
    routeId: t.routeId || (trip ? wStr(trip, 5) : null),
    line: null,
    operator: feedMeta ? feedMeta.name : t.feed,
    vehicleLabel: (desc ? wStr(desc, 3) : null) || vehicleId,
    fromName: null,
    toName: t.headsign || (desc ? wStr(desc, 2) : null),
    tripId: t.tripId || (trip ? wStr(trip, 1) : null),
    // The topic's own direction + start levels (v130): the
    // journey join's fallback identity for feeds whose trip ids
    // do not carry the parseable skeleton parseWalttiTripKey
    // needs. Both are the feed's own published values.
    directionId: t.directionId != null && t.directionId !== '' ? Number(t.directionId)
      : (trip ? wVarint(trip, 6) : null),
    startTime: t.startTime || (trip ? wStr(trip, 2) : null),
    nextStop: wStr(vp, 7) || t.nextStop,
    // Occupancy (v141): VehiclePosition.occupancy_status (9) and
    // occupancy_percentage (10), when the feed sends them — the
    // Waltti/HFP-derived messages are GTFS-RT, so the fields are
    // read exactly as in gtfsrt.js. Absent → null, never shown.
    occupancy: occToken,
    occupancyPct: occToken && occPct != null ? occPct : null,
    updatedAt: tsSec ? new Date(tsSec * 1000).toISOString() : null,
    positionEstimated: false,
    source: 'Waltti',
  };
}

// ---------- position cache ----------
// Latest position per vehicle id. A position is served only while
// its own feed timestamp is younger than WALTTI_MAX_AGE_MS — the
// map never shows a stale Waltti bus as if it were live.
export function createWalttiCache() {
  const byId = new Map(); // id -> vehicle
  const tsOf = (v) => {
    const t = v && v.updatedAt ? Date.parse(v.updatedAt) : NaN;
    return Number.isFinite(t) ? t : null;
  };
  return {
    ingest(vehicle, nowMs = Date.now()) {
      if (!vehicle || !vehicle.id) return false;
      const ts = tsOf(vehicle);
      // A position whose own timestamp is already too old (or
      // missing) never enters the cache — no stale data, ever.
      if (ts == null || nowMs - ts > WALTTI_MAX_AGE_MS) return false;
      const prev = byId.get(vehicle.id);
      if (prev && tsOf(prev) > ts) return false; // out-of-order update
      byId.set(vehicle.id, vehicle);
      return true;
    },
    query(bbox, nowMs = Date.now()) {
      const out = [];
      for (const v of byId.values()) {
        const ts = tsOf(v);
        if (ts == null || nowMs - ts > WALTTI_MAX_AGE_MS) continue;
        if (bbox && !walttiInBbox(v.lat, v.lon, bbox)) continue;
        out.push(v);
      }
      return out;
    },
    prune(nowMs = Date.now()) {
      for (const [id, v] of byId) {
        const ts = tsOf(v);
        if (ts == null || nowMs - ts > WALTTI_MAX_AGE_MS) byId.delete(id);
      }
    },
    size() { return byId.size; },
    clear() { byId.clear(); },
  };
}

// ---------- MQTT 3.1.1 client codec (subset, over WebSocket) ----------
// Only what a subscriber needs: CONNECT, SUBSCRIBE, UNSUBSCRIBE,
// PINGREQ, DISCONNECT out; CONNACK, SUBACK, UNSUBACK, PUBLISH,
// PINGRESP in. One MQTT packet per WebSocket message on the wire
// out; the decoder tolerates packets split/coalesced by the stream.
function mqttRemainingLength(n) {
  const out = [];
  do {
    let b = n % 128;
    n = Math.floor(n / 128);
    if (n > 0) b |= 0x80;
    out.push(b);
  } while (n > 0);
  return out;
}
function mqttUtf8(s) {
  const bytes = new TextEncoder().encode(String(s));
  return [(bytes.length >> 8) & 0xff, bytes.length & 0xff, ...bytes];
}
function mqttPacket(headerByte, body) {
  return new Uint8Array([headerByte, ...mqttRemainingLength(body.length), ...body]);
}

export function mqttEncodeConnect({ clientId, keepaliveSec = MQTT_KEEPALIVE_SEC }) {
  const body = [
    ...mqttUtf8('MQTT'), 4, 0x02, // protocol, level 4, clean session
    (keepaliveSec >> 8) & 0xff, keepaliveSec & 0xff,
    ...mqttUtf8(clientId),
  ];
  return mqttPacket(0x10, body);
}
export function mqttEncodeSubscribe(packetId, topics) {
  const body = [(packetId >> 8) & 0xff, packetId & 0xff];
  for (const topic of topics) body.push(...mqttUtf8(topic), 0); // QoS 0
  return mqttPacket(0x82, body);
}
export function mqttEncodeUnsubscribe(packetId, topics) {
  const body = [(packetId >> 8) & 0xff, packetId & 0xff];
  for (const topic of topics) body.push(...mqttUtf8(topic));
  return mqttPacket(0xa2, body);
}
export function mqttEncodePingreq() { return new Uint8Array([0xc0, 0x00]); }
export function mqttEncodeDisconnect() { return new Uint8Array([0xe0, 0x00]); }

export class MqttDecoder {
  constructor() { this.buf = new Uint8Array(0); }
  push(chunk) {
    if (chunk && chunk.length) {
      const merged = new Uint8Array(this.buf.length + chunk.length);
      merged.set(this.buf, 0);
      merged.set(chunk, this.buf.length);
      this.buf = merged;
    }
    const packets = [];
    for (;;) {
      const packet = this.tryParse();
      if (!packet) break;
      packets.push(packet);
    }
    return packets;
  }
  tryParse() {
    const b = this.buf;
    if (b.length < 2) return null;
    let pos = 1;
    let remaining = 0;
    let multiplier = 1;
    for (;;) {
      if (pos >= b.length) return null;
      const byte = b[pos++];
      remaining += (byte & 0x7f) * multiplier;
      if ((byte & 0x80) === 0) break;
      multiplier *= 128;
      if (multiplier > 128 * 128 * 128) throw new Error('mqtt: remaining length overflow');
    }
    if (b.length < pos + remaining) return null;
    const headerByte = b[0];
    const body = b.subarray(pos, pos + remaining);
    this.buf = b.subarray(pos + remaining);
    const type = headerByte >> 4;
    if (type === 2) { // CONNACK
      return { type: 'connack', sessionPresent: Boolean(body[0] & 1), returnCode: body[1] };
    }
    if (type === 3) { // PUBLISH
      if (body.length < 2) return { type: 'other', packetType: type };
      const qos = (headerByte >> 1) & 3;
      const topicLen = (body[0] << 8) | body[1];
      const topic = new TextDecoder('utf-8').decode(body.subarray(2, 2 + topicLen));
      let off = 2 + topicLen;
      if (qos > 0) off += 2; // packet id
      return { type: 'publish', topic, payload: body.slice(off), qos, retain: Boolean(headerByte & 1) };
    }
    if (type === 9) return { type: 'suback', packetId: (body[0] << 8) | body[1], granted: [...body.subarray(2)] };
    if (type === 11) return { type: 'unsuback', packetId: (body[0] << 8) | body[1] };
    if (type === 13) return { type: 'pingresp' };
    return { type: 'other', packetType: type };
  }
}

// ---------- MQTT session over an injected transport ----------
// Transport contract (the Durable Object wraps a real WebSocket in
// one; tests inject a fake):
//   { send(Uint8Array), close(), setHandlers({ onOpen, onBytes, onClose }) }
export class WalttiMqttSession {
  constructor({ transportFactory, cache, clientId, url = WALTTI_MQTT_URL, keepaliveSec = MQTT_KEEPALIVE_SEC, sampleMs = WALTTI_SAMPLE_MS, restMs = WALTTI_REST_MS }) {
    this.transportFactory = transportFactory;
    this.cache = cache;
    this.clientId = clientId || ('migrabot-' + Math.random().toString(36).slice(2, 10));
    this.url = url;
    this.keepaliveSec = keepaliveSec;
    this.sampleMs = sampleMs; // duty cycle: how long one broker sample lasts
    this.restMs = restMs; // duty cycle: how long the connection then rests (cache keeps serving)
    this.sampleUntil = 0; // ms epoch the current sample ends (0 = not sampling)
    this.restUntil = 0; // ms epoch the current rest ends (0 = not resting)
    this.state = 'idle'; // idle | connecting | connected
    this.transport = null;
    this.decoder = null;
    this.interest = new Set(); // feed ids wanted
    this.subscribed = new Set(); // feed ids with a live subscription
    this.packetId = 0;
    this.connectStartedAt = 0;
    this.lastSentAt = 0;
    this.lastReceivedAt = 0;
    this.nextConnectAt = 0; // reconnect backoff deadline (ms)
    this.messagesReceived = 0;
    this.lastError = null;
  }
  get connected() { return this.state === 'connected'; }
  topicFor(feedId) { return `/gtfsrt/vp/${feedId}/#`; }
  nextPacketId() { this.packetId = (this.packetId % 65535) + 1; return this.packetId; }
  send(bytes, nowMs) {
    if (!this.transport) return;
    this.transport.send(bytes);
    this.lastSentAt = nowMs != null ? nowMs : Date.now();
  }
  ensureConnected(nowMs = Date.now()) {
    if (this.state !== 'idle') return;
    if (nowMs < this.nextConnectAt) return; // backoff — docs: retry ~30 s, never hammer
    if (nowMs < this.restUntil) return; // duty-cycle rest — the cache is serving; do not reopen the broker yet
    if (!this.interest.size) return; // nobody is watching — stay off
    let transport;
    try {
      transport = this.transportFactory(this.url);
    } catch (e) {
      this.lastError = String((e && e.message) || e);
      this.nextConnectAt = nowMs + MQTT_RECONNECT_BACKOFF_MS;
      return;
    }
    this.transport = transport;
    this.decoder = new MqttDecoder();
    this.state = 'connecting';
    this.connectStartedAt = nowMs;
    transport.setHandlers({
      onOpen: () => {
        try { this.send(mqttEncodeConnect({ clientId: this.clientId, keepaliveSec: this.keepaliveSec })); }
        catch (e) { this.handleDrop(Date.now()); }
      },
      onBytes: (bytes) => this.handleBytes(bytes),
      // Only THIS transport's close is a drop. A deliberate
      // close (duty-cycle endSample, interest-empty disconnect)
      // nulls this.transport BEFORE closing, so its close event
      // arrives stale and must not be mourned as a failure —
      // otherwise every deliberate stop would echo back as a
      // 30 s reconnect backoff (a wart the duty cycle exposed:
      // with a rest shorter than the backoff, the next sample
      // could never start on time), and a stale close could
      // even kill a freshly opened replacement connection.
      onClose: () => { if (this.transport === transport) this.handleDrop(Date.now()); },
    });
  }
  handleBytes(bytes, nowMs = Date.now()) {
    const now = nowMs;
    this.lastReceivedAt = now;
    let packets;
    try { packets = this.decoder.push(bytes); } catch (e) { this.handleDrop(now); return; }
    for (const p of packets) {
      if (p.type === 'connack') {
        if (p.returnCode !== 0) {
          this.lastError = `mqtt connack returnCode ${p.returnCode}`;
          this.handleDrop(now);
          return;
        }
        this.state = 'connected';
        // A fresh connection opens a duty-cycle sample window
        // (a reconnect after a drop inside the same window keeps
        // the original deadline — the drop already cost silence).
        if (!this.sampleUntil || now > this.sampleUntil) this.sampleUntil = now + this.sampleMs;
        this.syncSubscriptions(now);
      } else if (p.type === 'publish') {
        this.messagesReceived++;
        const vehicle = parseWalttiVehicleMessage(p.topic, p.payload);
        if (vehicle) this.cache.ingest(vehicle, now);
      }
    }
    // Keepalive rides on broker traffic: while the feeds deliver
    // (the normal state — together they send hundreds of messages
    // a second), an incoming batch is also the prompt to PINGREQ
    // before the broker's keepalive window closes, so no fast
    // timer is needed to keep the socket up between heartbeats.
    if (this.state === 'connected' && now - this.lastSentAt >= (this.keepaliveSec - 5) * 1000) {
      try { this.send(mqttEncodePingreq(), now); } catch (e) { this.handleDrop(now); }
    }
    // Duty cycle: the sample window has closed — disconnect and
    // rest. While connected the broker delivers constantly, so
    // this check rides on message traffic; the alarm's tick()
    // covers near-silent feeds. Positions keep serving from the
    // cache throughout the rest.
    if (this.state === 'connected' && this.sampleUntil && now > this.sampleUntil) {
      this.endSample(now);
    }
  }
  // End the current duty-cycle sample deliberately (NOT a
  // failure — no reconnect backoff): close the broker connection
  // and rest until restUntil. Interest is untouched; the next
  // tick or query after the rest opens the next sample.
  endSample(nowMs) {
    if (this.transport && this.state === 'connected') {
      try { this.send(mqttEncodeDisconnect(), nowMs); } catch (e) { /* closing anyway */ }
    }
    const t = this.transport;
    this.transport = null;
    this.decoder = null;
    this.state = 'idle';
    this.subscribed.clear();
    this.sampleUntil = 0;
    this.restUntil = nowMs + this.restMs;
    if (t) { try { t.close(); } catch (e) { /* already gone */ } }
  }
  syncSubscriptions(nowMs = Date.now()) {
    if (this.state !== 'connected') return;
    const want = [...this.interest].filter(id => !this.subscribed.has(id));
    const drop = [...this.subscribed].filter(id => !this.interest.has(id));
    if (want.length) {
      this.send(mqttEncodeSubscribe(this.nextPacketId(), want.map(id => this.topicFor(id))), nowMs);
      for (const id of want) this.subscribed.add(id);
    }
    if (drop.length) {
      this.send(mqttEncodeUnsubscribe(this.nextPacketId(), drop.map(id => this.topicFor(id))), nowMs);
      for (const id of drop) this.subscribed.delete(id);
    }
  }
  setInterest(feedIds, nowMs = Date.now()) {
    this.interest = new Set(feedIds);
    if (this.state === 'connected') this.syncSubscriptions(nowMs);
    if (!this.interest.size) this.disconnect();
    else this.ensureConnected(nowMs);
  }
  // Periodic maintenance, driven by the Durable Object's alarm:
  // keepalive ping when the wire has been quiet, dead-connection
  // detection, and reconnect after backoff.
  tick(nowMs = Date.now()) {
    if (this.state === 'connected') {
      if (this.sampleUntil && nowMs > this.sampleUntil) {
        this.endSample(nowMs); // duty-cycle sample over (a near-silent feed may not trip the handleBytes check)
        return;
      }
      if (nowMs - this.lastReceivedAt > this.keepaliveSec * 1500) {
        this.handleDrop(nowMs); // broker went silent past 1.5× keepalive — treat as dead
        return;
      }
      if (nowMs - this.lastSentAt >= (this.keepaliveSec - 5) * 1000) {
        try { this.send(mqttEncodePingreq(), nowMs); } catch (e) { this.handleDrop(nowMs); }
      }
    } else if (this.state === 'connecting') {
      if (nowMs - this.connectStartedAt > 20_000) this.handleDrop(nowMs); // socket never opened
    } else if (this.state === 'idle') {
      this.ensureConnected(nowMs);
    }
  }
  handleDrop(nowMs) {
    const t = this.transport;
    this.transport = null;
    this.decoder = null;
    this.state = 'idle';
    this.subscribed.clear();
    this.nextConnectAt = nowMs + MQTT_RECONNECT_BACKOFF_MS;
    if (t) { try { t.close(); } catch (e) { /* already gone */ } }
  }
  disconnect() {
    if (this.transport && this.state === 'connected') {
      try { this.send(mqttEncodeDisconnect()); } catch (e) { /* closing anyway */ }
    }
    const t = this.transport;
    this.transport = null;
    this.decoder = null;
    this.state = 'idle';
    this.subscribed.clear();
    this.sampleUntil = 0; // a deliberate stop clears the duty cycle — the next wake samples at once
    this.restUntil = 0;
    this.nextConnectAt = 0; // a deliberate idle stop is not a failure — reconnect at once when interest returns
    if (t) { try { t.close(); } catch (e) { /* already gone */ } }
  }
  status() {
    return {
      state: this.state,
      feeds: [...this.interest],
      subscribed: [...this.subscribed],
      messagesReceived: this.messagesReceived,
      lastError: this.lastError,
      sampleUntilMs: this.sampleUntil || null, // duty cycle: when the current sample ends
      restUntilMs: this.restUntil || null, // duty cycle: when the current rest ends
    };
  }
}

function walttiWebSocketTransport(url) {
  const ws = new WebSocket(url, 'mqtt');
  ws.binaryType = 'arraybuffer';
  return {
    send(bytes) { ws.send(bytes); },
    close() { try { ws.close(); } catch (e) { /* already closed */ } },
    setHandlers({ onOpen, onBytes, onClose }) {
      ws.addEventListener('open', () => onOpen());
      ws.addEventListener('message', (ev) => {
        if (ev.data instanceof ArrayBuffer) onBytes(new Uint8Array(ev.data));
        else if (ev.data && typeof ev.data.arrayBuffer === 'function') {
          ev.data.arrayBuffer().then(b => onBytes(new Uint8Array(b))).catch(() => {});
        }
      });
      ws.addEventListener('close', () => onClose());
      ws.addEventListener('error', () => onClose());
    },
  };
}

// ---------- Durable Object ----------
// One global instance ('waltti-global') holds the broker
// connection and the position cache. It is ON DEMAND (the free
// variant, see the header): a /vehicles query registers interest
// in the feeds covering the requested bbox — the bbox IS the
// wake hint, so the query protocol never changed — and each feed
// stays subscribed until WALTTI_IDLE_MS after the last query that
// asked for its area. While at least one feed is wanted, a
// one-minute alarm runs session upkeep and interest expiry; when
// nothing is wanted the session disconnects and NO alarm is
// armed, so an idle DO costs zero requests. A cold area's first
// answer is honestly empty (the app serves its other sources and
// the client's fast-start polls pick the buses up within
// seconds once the feed lands). If the DO is evicted, in-memory
// interest is lost with it; the next query re-registers and
// reconnects — the same cold start by another name. Two caps
// bound the quota regardless of caller behaviour (2026-12-18,
// see the header's SECOND BURN note): the interest gate refuses
// to wake feeds for oversized bboxes, and the session's duty
// cycle samples the broker 15 s per minute instead of holding
// the connection open.
export class WalttiVehiclesDO {
  constructor(state, env) {
    this.state = state;
    this.env = env || {};
    this.cache = createWalttiCache();
    this.session = new WalttiMqttSession({
      cache: this.cache,
      url: this.env.WALTTI_MQTT_URL || WALTTI_MQTT_URL,
      transportFactory: this.env.WALTTI_TRANSPORT_FACTORY || walttiWebSocketTransport,
    });
    this.interest = new Map(); // feedId -> ms of the last query that asked for its area
    this.nextAlarmAt = 0; // ms the armed alarm is due (in-memory mirror; avoids a storage write per query)
    this.stats = { startedAt: Date.now(), fetches: 0, alarms: 0, interestRefusals: 0 };
    // Eviction survival (2026-12-19, see the header's EVICTION
    // note): the platform resets this object seconds into a
    // duty-cycle rest, so the cache and the interest map are
    // checkpointed to DO storage and restored here. Restoration
    // is asynchronous (storage reads), so fetch()/alarm() await
    // this.ready before answering; it resolves immediately when
    // storage is unavailable (unit tests, non-DO hosts), leaving
    // the historical in-memory-only behaviour.
    this.restored = { vehicles: 0, feeds: [] }; // what the restore brought back (for /status)
    this.lastPersistAt = 0; // ms of the last cache checkpoint (throttle)
    this.ready = this.restorePersisted();
  }
  // Storage is used only through its async KV surface
  // (get/put/delete) and only when it exists — every call is
  // best-effort: a storage failure must never break the live
  // path, it just returns this instance to in-memory behaviour.
  storageKv() {
    const s = this.state && this.state.storage;
    return s && typeof s.get === 'function' && typeof s.put === 'function' ? s : null;
  }
  async restorePersisted() {
    const kv = this.storageKv();
    if (!kv) return;
    const now = Date.now();
    try {
      const savedInterest = await kv.get('waltti:interest');
      if (Array.isArray(savedInterest)) {
        for (const [id, seen] of savedInterest) {
          // Same lapse rule as live interest: a feed nobody has
          // asked for within WALTTI_IDLE_MS is not resurrected.
          if (walttiFeedById(id) && Number.isFinite(seen) && now - seen <= WALTTI_IDLE_MS) {
            this.interest.set(id, seen);
            this.restored.feeds.push(id);
          }
        }
      }
      const savedCache = await kv.get('waltti:cache');
      if (savedCache && Array.isArray(savedCache.vehicles)) {
        for (const v of savedCache.vehicles) {
          // ingest re-applies the freshness law: a position whose
          // own feed timestamp is already too old never re-enters.
          if (this.cache.ingest(v, now)) this.restored.vehicles++;
        }
      }
    } catch (e) { /* best-effort — in-memory behaviour is the fallback */ }
  }
  // Checkpoint the interest map (one small write per query that
  // registers interest — fetches already bill 1 each, and this is
  // what lets a post-eviction instance know what was wanted).
  persistInterest() {
    const kv = this.storageKv();
    if (!kv) return;
    try {
      const p = kv.put('waltti:interest', [...this.interest.entries()]);
      if (p && typeof p.catch === 'function') p.catch(() => {});
    } catch (e) { /* best-effort */ }
  }
  // Checkpoint the position cache, throttled to one write per
  // WALTTI_PERSIST_MS outside the alarm (which forces its own):
  // during a 15 s sample with queries flowing this captures the
  // sample's freshest positions within seconds; the blob is one
  // JSON value of ~200 small records — noise next to the message
  // volume the quota actually bills.
  async persistCache(nowMs, force = false) {
    const kv = this.storageKv();
    if (!kv) return;
    // The throttle keeps a busy sample from writing constantly;
    // an EMPTY cache never consumes it — with nothing to save
    // there is nothing to protect, and the first non-empty
    // checkpoint must not wait out a window an empty one opened.
    const vehicles = this.cache.query(null, nowMs);
    if (!vehicles.length) {
      if (force && typeof kv.delete === 'function') {
        try { await kv.delete('waltti:cache'); } catch (e) { /* best-effort */ }
      }
      return;
    }
    if (!force && nowMs - this.lastPersistAt < WALTTI_PERSIST_MS) return;
    this.lastPersistAt = nowMs;
    try {
      await kv.put('waltti:cache', { savedAt: nowMs, vehicles });
    } catch (e) { /* best-effort */ }
  }
  // Feeds still inside their idle window; expired entries are
  // dropped as a side effect.
  wantedFeeds(nowMs) {
    const out = [];
    for (const [id, seen] of this.interest) {
      if (nowMs - seen <= WALTTI_IDLE_MS) out.push(id);
      else this.interest.delete(id);
    }
    return out;
  }
  // Point the session at the currently wanted set: subscribes
  // new feeds, unsubscribes lapsed ones, and disconnects entirely
  // when nothing is wanted.
  applyInterest(nowMs) {
    this.session.setInterest(this.wantedFeeds(nowMs), nowMs);
  }
  // Register that someone is looking at an area: its feeds stay
  // subscribed for WALTTI_IDLE_MS from this call.
  async noteInterest(feedIds, nowMs) {
    for (const id of feedIds) {
      if (walttiFeedById(id)) this.interest.set(id, nowMs);
    }
    if (feedIds.length) this.persistInterest();
    this.applyInterest(nowMs);
    await this.armAlarm(nowMs);
  }
  // When the next upkeep alarm should fire: normally one tick
  // out — but never past the end of a duty-cycle rest. The rest
  // ends 45 s after a sample; the tick grid is 60 s, so an alarm
  // armed on the plain grid can fire just BEFORE the rest ends
  // (ensureConnected correctly refuses) and the following tick
  // then lands a full minute after the rest did — the cache
  // ages toward the 120 s drop line for no reason. Arming at
  // restUntil when it comes first keeps the cycle tight.
  nextAlarmTime(nowMs) {
    let at = nowMs + WALTTI_TICK_MS;
    const rest = this.session && this.session.restUntil;
    if (rest && rest > nowMs && rest < at) at = rest;
    return at;
  }
  // Keep an upkeep alarm armed while anything is wanted. The
  // in-memory mirror keeps this from becoming a storage write on
  // every map poll; an eviction resets the mirror, and the next
  // query (or a surviving persisted alarm) re-arms.
  async armAlarm(nowMs) {
    if (!this.interest.size) return; // nothing wanted — stand down completely
    const want = this.nextAlarmTime(nowMs);
    if (this.nextAlarmAt > nowMs && this.nextAlarmAt <= want) return;
    try {
      await this.state.storage.setAlarm(want);
      this.nextAlarmAt = want;
    } catch (e) { /* alarms are best-effort; queries still work */ }
  }
  // Approximate billed Durable Object requests since this
  // instance woke: fetches and alarms count 1:1, incoming
  // WebSocket messages are billed 20:1 by the platform.
  // In-memory counters — an eviction resets them, so read them
  // as a floor, not an account statement.
  usage() {
    const messages = this.session.messagesReceived;
    return {
      since: new Date(this.stats.startedAt).toISOString(),
      fetches: this.stats.fetches,
      alarms: this.stats.alarms,
      wsMessages: messages,
      approxBilledRequests: this.stats.fetches + this.stats.alarms + Math.ceil(messages / 20),
    };
  }
  async fetch(request) {
    const url = new URL(request.url);
    const now = Date.now();
    this.stats.fetches++;
    await this.ready; // eviction restore lands before any answer is composed
    if (url.pathname === '/vehicles') {
      const parts = String(url.searchParams.get('bbox') || '').split(',').map(Number);
      const bbox = parts.length === 4 && parts.every(Number.isFinite) ? parts : null;
      // The bbox is the wake hint: register interest in the feeds
      // it touches BEFORE answering, so this answer's `feeds`
      // names what is being warmed even when the cache is still
      // cold for them. The interest GATE (walttiInterestFeeds)
      // decides what may actually wake: an oversized bbox is
      // answered from the cache but registers nothing — the
      // 2026-12-18 burn was country-sized bboxes lighting every
      // feed at once. Refusals are counted for /status.
      const touched = bbox ? walttiFeedsForBbox(bbox) : [];
      const feeds = bbox ? walttiInterestFeeds(bbox).map(f => f.id) : [];
      if (touched.length > feeds.length) this.stats.interestRefusals++;
      await this.noteInterest(feeds, now);
      await this.persistCache(now); // throttled checkpoint — a reset after this answer loses at most seconds of positions
      const st = this.session.status();
      return new Response(JSON.stringify({
        vehicles: this.cache.query(bbox, now),
        connected: this.session.connected,
        feeds: st.feeds,
        subscribed: st.subscribed,
        cached: this.cache.size(),
      }), { headers: { 'Content-Type': 'application/json' } });
    }
    if (url.pathname === '/status') {
      return new Response(JSON.stringify({
        session: this.session.status(),
        restored: this.restored, // eviction survival: what this instance was born with (0/[] on a truly cold start)
        cached: this.cache.size(),
        interestRefusals: this.stats.interestRefusals,
        interest: [...this.interest.entries()].map(([feed, seen]) => ({
          feed, lastQuerySecAgo: Math.max(0, Math.round((now - seen) / 1000)),
        })),
        usage: this.usage(),
      }), { headers: { 'Content-Type': 'application/json' } });
    }
    return new Response('Not found', { status: 404 });
  }
  // The upkeep tick, armed only while at least one feed is
  // wanted: prune aged positions, expire lapsed interest (which
  // unsubscribes those feeds, and disconnects when none remain),
  // run session maintenance (keepalive, dead-connection
  // detection, reconnect after backoff), then re-arm — or stand
  // down completely when nothing is wanted, so an idle DO burns
  // no quota at all.
  async alarm() {
    await this.ready; // a persisted alarm can be this instance's first event after an eviction
    const now = Date.now();
    this.stats.alarms++;
    this.nextAlarmAt = 0;
    this.cache.prune(now);
    this.applyInterest(now);
    this.session.tick(now);
    // Forced checkpoint once a minute while anything is wanted:
    // the alarm is the only heartbeat a quiet-but-watched area
    // has, and this write is what the next instance restores.
    await this.persistCache(now, true);
    if (this.interest.size) {
      this.persistInterest();
      try {
        const want = this.nextAlarmTime(now);
        await this.state.storage.setAlarm(want);
        this.nextAlarmAt = want;
      } catch (e) { /* best-effort */ }
    }
  }
}

// ---------- standalone host stub (added for this Worker only) ----------
// The Pages project reaches the class through its WALTTI_VEHICLES
// Durable Object binding. This fetch handler additionally exposes
// the DO's own /status and /vehicles surfaces on the worker's
// public URL (added 2026-12-17, v101 diagnosis: the migramus side
// swallows every Waltti error, so there was NO way to tell a dead
// DO from a broken binding from outside). Read-only: both routes
// only forward to the one global DO instance.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/status' || url.pathname === '/vehicles') {
      try {
        const ns = env && env.WALTTI_VEHICLES;
        if (!ns) return new Response('{"error":"WALTTI_VEHICLES binding missing on waltti-do"}', { status: 500, headers: { 'Content-Type': 'application/json' } });
        const stub = typeof ns.getByName === 'function'
          ? ns.getByName('waltti-global')
          : ns.get(ns.idFromName('waltti-global'));
        return await stub.fetch(request);
      } catch (e) {
        return new Response(JSON.stringify({ error: String((e && e.message) || e) }), { status: 502, headers: { 'Content-Type': 'application/json' } });
      }
    }
    return new Response('waltti-do ok', {
      headers: { 'Content-Type': 'text/plain; charset=utf-8' },
    });
  },
};
