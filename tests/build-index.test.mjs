// build-index tests: a synthetic GTFS zip fixture (stored + deflated
// entries, same family as resrobot-web's tests/test-routes.mjs) is run
// through tools/build-index.mjs as a subprocess; the emitted
// dist-style JSON is asserted against the answers the Migrabot app's
// /api/stop-routes and /api/route must give for the same feed —
// station-hierarchy union, representative-trip selection (most stops
// wins), most-common headsign, headsign fallback to the last stop
// name, and ~25 m shape thinning with endpoints kept.
// Run: node tests/build-index.test.mjs
import { deflateRawSync } from 'node:zlib';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

let pass = 0, fail = 0;
function check(name, cond) {
  if (cond) { pass++; console.log('  ok', name); }
  else { fail++; console.log('  FAIL', name); }
}
const close = (a, b) => Math.abs(a - b) < 1e-4;

// ---------- ZIP fixture builder (same as resrobot-web's) ----------
function zipEntry(name, text, method) {
  const nameBytes = new TextEncoder().encode(name);
  const raw = new TextEncoder().encode(text);
  const data = method === 8 ? new Uint8Array(deflateRawSync(raw)) : raw;
  return { nameBytes, data, method, rawLen: raw.length };
}
function buildZip(entries) {
  const chunks = [];
  const central = [];
  let offset = 0;
  for (const e of entries) {
    const local = new DataView(new ArrayBuffer(30));
    local.setUint32(0, 0x04034b50, true);
    local.setUint16(4, 20, true);
    local.setUint16(8, e.method, true);
    local.setUint32(18, e.data.length, true);
    local.setUint32(22, e.rawLen, true);
    local.setUint16(26, e.nameBytes.length, true);
    chunks.push(new Uint8Array(local.buffer), e.nameBytes, e.data);
    const cd = new DataView(new ArrayBuffer(46));
    cd.setUint32(0, 0x02014b50, true);
    cd.setUint16(4, 20, true);
    cd.setUint16(6, 20, true);
    cd.setUint16(10, e.method, true);
    cd.setUint32(20, e.data.length, true);
    cd.setUint32(24, e.rawLen, true);
    cd.setUint16(28, e.nameBytes.length, true);
    cd.setUint32(42, offset, true);
    central.push(new Uint8Array(cd.buffer), e.nameBytes);
    offset += 30 + e.nameBytes.length + e.data.length;
  }
  const cdStart = offset;
  const cdSize = central.reduce((n, c) => n + c.length, 0);
  const eocd = new DataView(new ArrayBuffer(22));
  eocd.setUint32(0, 0x06054b50, true);
  eocd.setUint16(8, entries.length, true);
  eocd.setUint16(10, entries.length, true);
  eocd.setUint32(12, cdSize, true);
  eocd.setUint32(16, cdStart, true);
  const all = [...chunks, ...central, new Uint8Array(eocd.buffer)];
  const out = new Uint8Array(all.reduce((n, c) => n + c.length, 0));
  let p = 0;
  for (const c of all) { out.set(c, p); p += c.length; }
  return out;
}

// ---------- fixture feed ----------
// A station (P1) with two platforms (C1, C2) — stop_times reference
// ONLY the platforms for route 10 and ONLY the parent for route 20,
// so the hierarchy union decides what the parent query finds.
// Route 10 direction 0 has two trips: TA1 (2 stops) and TA2 (3
// stops) — the representative must be TA2, with ITS shape (SHA2, 41
// dense points). Route 20's only trip has an empty headsign — the
// direction headsign must fall back to the last stop name.
const SHA2_POINTS = [];
for (let i = 0; i <= 40; i++) {
  SHA2_POINTS.push([64.7507 - i * 0.000045, 20.9521 + i * 0.00001]); // ~5 m apart
}
const FIXTURE_ZIP = buildZip([
  zipEntry('agency.txt', 'agency_id,agency_name\nTEST,Test Operator\n', 0), // must be ignored
  zipEntry('stops.txt', [
    'stop_id,stop_name,stop_lat,stop_lon,parent_station,location_type',
    'P1,Central Station,64.7500,20.9500,,1',
    'C1,Central Station A,64.7501,20.9501,P1,0',
    'C2,Central Station B,64.7502,20.9502,P1,0',
    'N1,North End,64.7600,20.9600,,',
    'S1,South End,64.7400,20.9400,,',
  ].join('\n'), 0),
  zipEntry('routes.txt', [
    'route_id,route_short_name,route_long_name,route_type',
    'RT1,10,Central - North,3',
    'RT2,20,Central - South,3',
  ].join('\n'), 8),
  zipEntry('trips.txt', [
    'route_id,service_id,trip_id,trip_headsign,direction_id,shape_id',
    'RT1,SV,TA1,North End,0,SHA',
    'RT1,SV,TA2,North End,0,SHA2',
    'RT1,SV,TA3,Central Station,1,SHB',
    'RT2,SV,TB1,,0,SHC',
  ].join('\n'), 0),
  zipEntry('stop_times.txt', [
    'trip_id,arrival_time,departure_time,stop_id,stop_sequence',
    'TA1,08:00:00,08:00:00,C1,1',
    'TA1,08:10:00,08:10:00,N1,2',
    'TA2,09:00:00,09:00:00,C1,1',
    'TA2,09:05:00,09:05:00,C2,2',
    'TA2,09:15:00,09:15:00,N1,3',
    'TA3,10:00:00,10:00:00,N1,1',
    'TA3,10:10:00,10:10:00,C2,2',
    'TB1,11:00:00,11:00:00,P1,1',
    'TB1,11:20:00,11:20:00,S1,2',
  ].join('\n'), 8),
  zipEntry('shapes.txt', [
    'shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence',
    'SHA,64.7501,20.9501,1',
    'SHA,64.7600,20.9600,2',
    ...SHA2_POINTS.map((pt, i) => `SHA2,${pt[0].toFixed(6)},${pt[1].toFixed(6)},${i + 1}`),
    'SHB,64.7600,20.9600,1',
    'SHB,64.7550,20.9550,2',
    'SHB,64.7502,20.9502,3',
    'SHC,64.7500,20.9500,1',
    'SHC,64.7400,20.9400,2',
  ].join('\n'), 0),
]);

// ---------- run the builder ----------
const tmp = mkdtempSync(join(tmpdir(), 'migramus-data-test-'));
const zipPath = join(tmp, 'testop.zip');
writeFileSync(zipPath, FIXTURE_ZIP);
const outDir = join(tmp, 'dist');
const stdout = execFileSync('node', [join(root, 'tools/build-index.mjs'), 'testop', '--zip', zipPath, '--out', outDir], { encoding: 'utf8' });
const doc = JSON.parse(readFileSync(join(outDir, 'testop.json'), 'utf8'));

// ---------- meta / provenance ----------
check('summary line printed', stdout.includes('"operator":"testop"'));
check('meta names the operator + display name', doc.meta.operator === 'testop' && doc.meta.operatorName === null);
check('meta carries the zip size as provenance', doc.meta.zipBytes === FIXTURE_ZIP.byteLength);
check('meta carries a build timestamp', typeof doc.meta.builtAt === 'string' && !Number.isNaN(Date.parse(doc.meta.builtAt)));
check('stats count stops/routes/trips', doc.meta.stats.stops === 5 && doc.meta.stats.routes === 2 && doc.meta.stats.trips === 4);
check('stats count folded stop_times rows', doc.meta.stats.stopTimesRows === 9);
check('stats count stops with routes after the union', doc.meta.stats.stopsWithRoutes === 5);

// ---------- stops + routes ----------
check('stops keep id/name/coords/parent', doc.stops.length === 5
  && doc.stops.find(s => s.id === 'C1').parent === 'P1'
  && doc.stops.find(s => s.id === 'P1').parent === null
  && close(doc.stops.find(s => s.id === 'N1').lat, 64.76));
check('routes keep id/names/type', doc.routes.length === 2
  && doc.routes.find(r => r.routeId === 'RT1').shortName === '10'
  && doc.routes.find(r => r.routeId === 'RT2').type === 3);

// ---------- stopRoutes: the fold + hierarchy union ----------
// The app's stop-routes answer for a stop name is: resolve the stop,
// then join its fold with the route records. Mirror that join here
// for the parent station — the union must surface route 10 (recorded
// only at the platforms) AND route 20 (recorded only at the parent).
function appStopRoutes(stopId) {
  const routesById = new Map(doc.routes.map(r => [r.routeId, r]));
  return (doc.stopRoutes[stopId] || []).map(e => ({
    routeId: e.routeId,
    shortName: routesById.get(e.routeId).shortName,
    headsigns: e.headsigns,
  })).sort((a, b) => a.shortName.localeCompare(b.shortName, 'sv'));
}
{
  const atParent = appStopRoutes('P1');
  check('parent station: both routes found via the union', atParent.length === 2 && atParent[0].routeId === 'RT1' && atParent[1].routeId === 'RT2');
  check('parent station: route 10 headsigns gathered from the platform trips', JSON.stringify(atParent[0].headsigns) === JSON.stringify(['Central Station', 'North End']));
  check('parent station: route 20 has no trip headsigns (empty set, honestly)', JSON.stringify(atParent[1].headsigns) === JSON.stringify([]));
  const atPlatform = appStopRoutes('C1');
  check('platform: parent fold merged back into the child', atPlatform.length === 2 && atPlatform.some(r => r.routeId === 'RT2'));
  const atNorth = appStopRoutes('N1');
  check('terminus: only route 10', atNorth.length === 1 && atNorth[0].routeId === 'RT1');
}

// ---------- routeDetails: representative trips, headsigns, shapes ----------
{
  const dirs = doc.routeDetails.RT1.directions;
  check('route 10 has both directions, sorted', dirs.length === 2 && dirs[0].directionId === '0' && dirs[1].directionId === '1');
  const d0 = dirs[0];
  check('direction 0: representative trip is the 3-stop TA2', d0.stops.map(s => s.id).join(',') === 'C1,C2,N1');
  check('direction 0: stops carry names, coords, sequence', d0.stops[2].name === 'North End' && close(d0.stops[2].lat, 64.76) && d0.stops[0].sequence === 1);
  check('direction 0: most-common headsign wins', d0.headsign === 'North End');
  check('direction 0: the representative shape is SHA2', d0.shapeId === 'SHA2' && d0.shapePoints === 41);
  check('direction 0: dense shape thinned at ~25 m, endpoints kept', d0.shapePointsShown < 41 && d0.shape.length === d0.shapePointsShown
    && close(d0.shape[0][0], 64.7507) && close(d0.shape[d0.shape.length - 1][0], SHA2_POINTS[40][0]) && close(d0.shape[d0.shape.length - 1][1], SHA2_POINTS[40][1]));
  const d1 = dirs[1];
  check('direction 1: TA3 stops in order, headsign from the trip', d1.stops.map(s => s.id).join(',') === 'N1,C2' && d1.headsign === 'Central Station');
  check('direction 1: sparse shape kept whole', d1.shapeId === 'SHB' && d1.shapePoints === 3 && d1.shapePointsShown === 3);
}
{
  const dirs = doc.routeDetails.RT2.directions;
  check('route 20: single direction', dirs.length === 1 && dirs[0].directionId === '0');
  check('route 20: empty trip headsign falls back to the last stop name', dirs[0].headsign === 'South End');
  check('route 20: stops are the representative trip’s', dirs[0].stops.map(s => s.id).join(',') === 'P1,S1');
}

// ---------- trips index (dist/<operator>-trips.json) ----------
// A second, dedicated fixture: T1's stop_times rows are deliberately
// SHUFFLED in file order (sequence 2 first) — the journey ends must
// come from stop_sequence, never file order. T2 is an after-midnight
// service whose GTFS clock times pass 24:00 and must be kept as-is.
const FIXTURE_ZIP_2 = buildZip([
  zipEntry('stops.txt', [
    'stop_id,stop_name,stop_lat,stop_lon,parent_station',
    'A,Alpha,64.7000,20.9000,',
    'B,Beta,64.7100,20.9100,',
    'C,Gamma,64.7200,20.9200,',
  ].join('\n'), 0),
  zipEntry('routes.txt', [
    'route_id,route_short_name,route_long_name,route_type',
    'R9,9,Alpha - Gamma,3',
    'R0,0,Tram Line,0',
    'R1,1,Metro Line,1',
    'R2,2,Rail Line,2',
    'R4,4,Ferry Line,4',
    'R7,7,Funicular Line,7',
    'RX,X,Untyped Line,',
    'R401,401,Metro Ext Line,401',
    'R900,900,Tram Ext Line,900',
    'R1000,1000,Ferry Ext Line,1000',
  ].join('\n'), 0),
  zipEntry('trips.txt', [
    'route_id,service_id,trip_id,trip_headsign,direction_id,shape_id',
    'R9,SV,T1,Gamma,0,',
    'R9,SV,T2,,1,',
    'R0,SV,T0,Gamma,0,',
    'R1,SV,TM,Gamma,0,',
    'R2,SV,TR,Gamma,0,',
    'R4,SV,TF,Gamma,0,',
    'R7,SV,T7,Gamma,0,',
    'RX,SV,TX,Gamma,0,',
    'R401,SV,TE1,Gamma,0,',
    'R900,SV,TE2,Gamma,0,',
    'R1000,SV,TE3,Gamma,0,',
  ].join('\n'), 0),
  zipEntry('stop_times.txt', [
    'trip_id,arrival_time,departure_time,stop_id,stop_sequence',
    'T1,07:10:00,07:11:00,B,2',
    'T1,07:00:00,07:00:00,A,1',
    'T1,07:25:00,07:25:00,C,3',
    'T2,25:05:00,25:05:00,C,1',
    'T2,25:40:00,25:40:00,A,2',
    'T0,12:00:00,12:00:00,A,1',
    'T0,12:30:00,12:30:00,C,2',
    'TM,12:00:00,12:00:00,A,1',
    'TM,12:30:00,12:30:00,C,2',
    'TR,12:00:00,12:00:00,A,1',
    'TR,12:30:00,12:30:00,C,2',
    'TF,12:00:00,12:00:00,A,1',
    'TF,12:30:00,12:30:00,C,2',
    'T7,12:00:00,12:00:00,A,1',
    'T7,12:30:00,12:30:00,C,2',
    'TX,12:00:00,12:00:00,A,1',
    'TX,12:30:00,12:30:00,C,2',
    'TE1,12:00:00,12:00:00,A,1',
    'TE1,12:30:00,12:30:00,C,2',
    'TE2,12:00:00,12:00:00,A,1',
    'TE2,12:30:00,12:30:00,C,2',
    'TE3,12:00:00,12:00:00,A,1',
    'TE3,12:30:00,12:30:00,C,2',
  ].join('\n'), 0),
]);
{
  const zip2Path = join(tmp, 'testop2.zip');
  writeFileSync(zip2Path, FIXTURE_ZIP_2);
  const stdout2 = execFileSync('node', [join(root, 'tools/build-index.mjs'), 'testop2', '--zip', zip2Path, '--out', outDir], { encoding: 'utf8' });
  const tripsDoc = JSON.parse(readFileSync(join(outDir, 'testop2-trips.json'), 'utf8'));
  check('trips: TRIPS_SUMMARY line printed with counts', stdout2.includes('"operator":"testop2"') && stdout2.includes('TRIPS_SUMMARY') && stdout2.includes('"trips":11') && stdout2.includes('"stopNames":3'));
  check('trips: builtAt + operator provenance', tripsDoc.operator === 'testop2' && typeof tripsDoc.builtAt === 'string' && !Number.isNaN(Date.parse(tripsDoc.builtAt)));
  // The emitted shape is the TRIMMED v2 shape (tools/trim-trips.mjs):
  // positional per-trip arrays over a shared stop table. Decode a
  // record back to the journey it describes for the semantic checks.
  const decodeTrip = (doc, id) => {
    const a = doc.trips[id];
    if (!Array.isArray(a)) return null;
    const stop = (i) => (Array.isArray(doc.stops[i]) ? doc.stops[i] : [null, null]);
    return {
      routeShort: a[0], routeType: a[1],
      originId: stop(a[2])[0], originName: stop(a[2])[1],
      destId: stop(a[3])[0], destName: stop(a[3])[1],
      firstDeparture: a[4], lastArrival: a[5], headsign: a[6] || '',
      raw: a,
    };
  };
  check('trips: emitted doc is the trimmed v2 shape', tripsDoc.v === 2 && Array.isArray(tripsDoc.stops) && !('stopNames' in tripsDoc));
  const t1 = decodeTrip(tripsDoc, 'T1');
  check('trips: T1 journey ends come from stop_sequence, not file order',
    !!t1 && t1.originId === 'A' && t1.originName === 'Alpha' && t1.firstDeparture === '07:00:00'
    && t1.destId === 'C' && t1.destName === 'Gamma' && t1.lastArrival === '07:25:00');
  check('trips: T1 route short name + headsign carried', !!t1 && t1.routeShort === '9' && t1.headsign === 'Gamma' && t1.raw.length === 7);
  const t2 = decodeTrip(tripsDoc, 'T2');
  check('trips: T2 times past 24:00 kept exactly as published',
    !!t2 && t2.firstDeparture === '25:05:00' && t2.lastArrival === '25:40:00' && t2.originId === 'C' && t2.destId === 'A');
  check('trips: T2 empty headsign is omitted from the array (decodes to empty)', !!t2 && t2.raw.length === 6 && t2.headsign === '');
  // Mode classification: the emitted file carries route_type
  // VERBATIM (the mode is derived from it by the consumer); the
  // build's own derivation is reported in TRIPS_SUMMARY's modes
  // tally — the five basic types, the extended families SL uses
  // (401 metro, 900 tram, 1000 ferry), and honestly "other" for an
  // unassigned type (7) or a missing route_type.
  check('trips: route_type carried verbatim (basic types)',
    !!t1 && t1.routeType === 3
    && decodeTrip(tripsDoc, 'T0').routeType === 0 && decodeTrip(tripsDoc, 'TM').routeType === 1
    && decodeTrip(tripsDoc, 'TR').routeType === 2 && decodeTrip(tripsDoc, 'TF').routeType === 4);
  check('trips: route_type carried verbatim (extended types + untyped)',
    decodeTrip(tripsDoc, 'TE1').routeType === 401 && decodeTrip(tripsDoc, 'TE2').routeType === 900
    && decodeTrip(tripsDoc, 'TE3').routeType === 1000 && decodeTrip(tripsDoc, 'T7').routeType === 7
    && decodeTrip(tripsDoc, 'TX').routeType === null);
  check('trips: TRIPS_SUMMARY modes tally follows the derivation (extended families included)',
    stdout2.includes('"modes":{"bus":2,"tram":2,"metro":2,"rail":1,"ferry":2,"other":2}'));
  check('trips: the stop table covers every stop in the feed',
    tripsDoc.stops.length === 3
    && tripsDoc.stops.some(([id, name]) => id === 'A' && name === 'Alpha')
    && tripsDoc.stops.some(([id, name]) => id === 'B' && name === 'Beta')
    && tripsDoc.stops.some(([id, name]) => id === 'C' && name === 'Gamma'));
  const routesDoc2 = JSON.parse(readFileSync(join(outDir, 'testop2.json'), 'utf8'));
  check('trips: the routes index is still written alongside', !!routesDoc2.meta && routesDoc2.meta.operator === 'testop2');
}

// ---------- planner dataset (dist/<operator>-planner.json) ----------
// A third fixture exercising the routing dataset: two trips share
// a pattern (same stops + offsets, different departures), one trip
// differs only by a dwell (its own pattern), one runs the reverse
// direction on a weekend service, one runs on a calendar_dates-only
// service, one is an after-midnight service (first departure past
// 86400 s), one stop's arrival is absent (inherits its departure),
// and the calendar carries exceptions inside AND outside the
// service window (the outside one must be clipped). P1's rows are
// shuffled in file order — sequences come from stop_sequence.
const FIXTURE_ZIP_3 = buildZip([
  zipEntry('agency.txt', 'agency_id,agency_name\nAG1,Planner Test Transit\n', 0),
  zipEntry('stops.txt', [
    'stop_id,stop_name,stop_lat,stop_lon,parent_station',
    'A,Alpha,64.7000,20.9000,',
    'B,Beta,64.7100,20.9100,',
    'C,Gamma,64.7200,20.9200,',
    'D,Delta,64.7300,20.9300,',
  ].join('\n'), 0),
  zipEntry('routes.txt', [
    'route_id,agency_id,route_short_name,route_long_name,route_type',
    'RP,AG1,5,Alpha - Gamma,3',
  ].join('\n'), 0),
  zipEntry('calendar.txt', [
    'service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date',
    'WK,1,1,1,1,1,0,0,20260101,20261231',
    'WE,0,0,0,0,0,1,1,20260101,20261231',
  ].join('\n'), 0),
  zipEntry('calendar_dates.txt', [
    'service_id,date,exception_type',
    'WK,20261225,2',
    'WK,20261226,1',
    'WK,20270105,1',
    'DY,20260701,1',
  ].join('\n'), 0),
  zipEntry('trips.txt', [
    'route_id,service_id,trip_id,trip_headsign,direction_id,shape_id',
    'RP,WK,P1,Gamma,0,',
    'RP,WK,P2,Gamma via Beta,0,',
    'RP,WK,P3,Delta,0,',
    'RP,WE,P4,Gamma,1,',
    'RP,DY,P5,Gamma,0,',
    'RP,WK,P6,,0,',
  ].join('\n'), 0),
  zipEntry('stop_times.txt', [
    'trip_id,arrival_time,departure_time,stop_id,stop_sequence',
    'P1,08:25:00,,C,3',
    'P1,,08:00:00,A,1',
    'P1,08:10:00,08:10:00,B,2',
    'P2,,09:00:00,A,1',
    'P2,,09:10:00,B,2',
    'P2,09:25:00,,C,3',
    'P3,,08:00:00,A,1',
    'P3,08:10:00,08:13:00,B,2',
    'P3,08:28:00,,C,3',
    'P4,,10:00:00,C,1',
    'P4,10:12:00,10:12:00,B,2',
    'P4,10:25:00,,A,3',
    'P5,,12:00:00,A,1',
    'P5,12:10:00,12:10:00,B,2',
    'P5,12:25:00,,C,3',
    'P6,,25:10:00,A,1',
    'P6,25:20:00,25:20:00,B,2',
    'P6,25:35:00,,C,3',
  ].join('\n'), 0),
]);
{
  const zip3Path = join(tmp, 'testop3.zip');
  writeFileSync(zip3Path, FIXTURE_ZIP_3);
  const stdout3 = execFileSync('node', [join(root, 'tools/build-index.mjs'), 'testop3', '--zip', zip3Path, '--out', outDir], { encoding: 'utf8' });
  const plan = JSON.parse(readFileSync(join(outDir, 'testop3-planner.json'), 'utf8'));
  check('planner: PLANNER_SUMMARY printed with counts', stdout3.includes('PLANNER_SUMMARY') && stdout3.includes('"patterns":3') && stdout3.includes('"trips":6') && stdout3.includes('"services":3') && stdout3.includes('"stops":4'));
  check('planner: provenance + version', plan.operator === 'testop3' && plan.v === 1 && typeof plan.builtAt === 'string' && !Number.isNaN(Date.parse(plan.builtAt)));
  check('planner: stop table covers every stop (served or not), with coordinates',
    JSON.stringify(plan.stops) === JSON.stringify([
      ['A', 'Alpha', 64.7, 20.9], ['B', 'Beta', 64.71, 20.91],
      ['C', 'Gamma', 64.72, 20.92], ['D', 'Delta', 64.73, 20.93]]));
  check('planner: no parents in the feed → no footpaths',
    JSON.stringify(plan.footpaths) === '[]');
  check('planner: route carries id, names, verbatim type and the agency name',
    JSON.stringify(plan.routes) === JSON.stringify([['RP', '5', 'Alpha - Gamma', 3, 'Planner Test Transit']]));
  // Patterns: [routeIndex, direction, stopIndexes, flat offsets, headsign?]
  const pat0 = plan.patterns[0];
  check('planner: pattern 0 is route 0 dir 0 over A,B,C with offsets relative to first departure',
    pat0[0] === 0 && pat0[1] === 0 && JSON.stringify(pat0[2]) === '[0,1,2]'
    && JSON.stringify(pat0[3]) === '[0,0,600,600,1500,1500]');
  check('planner: pattern 0 headsign is the most common trip headsign', pat0.length === 5 && pat0[4] === 'Gamma');
  const pat1 = plan.patterns[1];
  check('planner: a different dwell makes a different pattern', pat1[0] === 0 && JSON.stringify(pat1[3]) === '[0,0,600,780,1680,1680]' && pat1[4] === 'Delta');
  const pat2 = plan.patterns[2];
  check('planner: reverse direction pattern walks C,B,A', pat2[1] === 1 && JSON.stringify(pat2[2]) === '[2,1,0]' && JSON.stringify(pat2[3]) === '[0,0,720,720,1500,1500]');
  // Trips: [patternIndex, firstDepartureSec, serviceIndex, headsign?]
  check('planner: P1 references pattern 0 + weekday service, headsign omitted (matches pattern)',
    JSON.stringify(plan.trips.P1) === '[0,28800,0]');
  check('planner: P2 shares P1’s pattern and carries its differing headsign',
    JSON.stringify(plan.trips.P2) === '[0,32400,0,"Gamma via Beta"]');
  check('planner: P3 references its own pattern', JSON.stringify(plan.trips.P3) === '[1,28800,0]');
  check('planner: P4 references the reverse pattern + weekend service', JSON.stringify(plan.trips.P4) === '[2,36000,1]');
  check('planner: P5 references pattern 0 + the dates-only service', JSON.stringify(plan.trips.P5) === '[0,43200,2]');
  check('planner: P6 after-midnight first departure stays past 86400 s, empty headsign overrides explicitly',
    JSON.stringify(plan.trips.P6) === '[0,90600,0,""]');
  // Services: [mask, start, end, added?, removed?] — bit 0 = Monday.
  check('planner: weekday service mask + window + exceptions clipped to the window',
    JSON.stringify(plan.services[0]) === '[31,20260101,20261231,[20261226],[20261225]]');
  check('planner: weekend service mask, no exception elements', JSON.stringify(plan.services[1]) === '[96,20260101,20261231]');
  check('planner: calendar_dates-only service has no window, just its added date',
    JSON.stringify(plan.services[2]) === '[0,0,0,[20260701]]');
  // Fixture 1 has no calendar/agency files at all: the planner must
  // still be emitted, its services honestly never-running, and the
  // agency name honestly empty (testop is not a known operator).
  const plan1 = JSON.parse(readFileSync(join(outDir, 'testop-planner.json'), 'utf8'));
  check('planner: a feed without calendar files still emits, services never-running',
    plan1.v === 1 && plan1.patterns.length >= 1
    && JSON.stringify(plan1.services[plan1.trips.TA1[2]]) === '[0,0,0]');
  check('planner: routes without agency_id fall back to the feed’s lone agency',
    plan1.routes.every(r => r[4] === 'Test Operator'));
  // Fixture 1's station hierarchy in planner form: stop rows
  // carry coordinates (5 decimals), the parent's INDEX and
  // location_type (trailing nulls trimmed); the station and its
  // two platforms — a few metres apart — are fully footpathed at
  // the 60 s floor.
  check('planner: stop rows carry coords, parent index and location_type',
    JSON.stringify(plan1.stops[0]) === JSON.stringify(['P1', 'Central Station', 64.75, 20.95, null, 1])
    && JSON.stringify(plan1.stops[1]) === JSON.stringify(['C1', 'Central Station A', 64.7501, 20.9501, 0, 0])
    && JSON.stringify(plan1.stops[3]) === JSON.stringify(['N1', 'North End', 64.76, 20.96]));
  check('planner: same-station footpaths link the station and both platforms',
    JSON.stringify(plan1.footpaths) === JSON.stringify([[0, 1, 60], [0, 2, 60], [1, 2, 60]]));
  check('planner: PLANNER_SUMMARY counts footpaths', stdout.includes('"footpaths":3'));
}

// ---------- planner footpaths: the walking-time rules ----------
// A fourth fixture pinning buildPlannerFootpaths' arithmetic
// through the emitted file: one station (ST, location_type 1)
// with four platforms — Q1 at the station's own coordinates
// (0 m → the 60 s floor), Q2 ~200 m north (distance / 1.2 m/s),
// Q3 with NO coordinates (flat 120 s against everyone), Q4
// ~1.1 km north (capped at 300 s) — plus DX, whose parent id is
// absent from the feed: it must get no links and a null parent.
const FIXTURE_ZIP_4 = buildZip([
  zipEntry('stops.txt', [
    'stop_id,stop_name,stop_lat,stop_lon,parent_station,location_type',
    'ST,Station,64.7500,20.9500,,1',
    'Q1,Station,64.7500,20.9500,ST,0',
    'Q2,Station,64.7518,20.9500,ST,0',
    'Q3,Station,,,ST,0',
    'Q4,Station,64.7600,20.9500,ST,0',
    'DX,Dangle,64.7000,20.9000,MISSING,',
  ].join('\n'), 0),
  zipEntry('routes.txt', [
    'route_id,route_short_name,route_long_name,route_type',
    'RF,F,Station - Station,3',
  ].join('\n'), 0),
  zipEntry('trips.txt', [
    'route_id,service_id,trip_id,trip_headsign,direction_id,shape_id',
    'RF,SV,TF1,Station,0,',
  ].join('\n'), 0),
  zipEntry('stop_times.txt', [
    'trip_id,arrival_time,departure_time,stop_id,stop_sequence',
    'TF1,08:00:00,08:00:00,ST,1',
    'TF1,08:02:00,08:02:00,Q1,2',
  ].join('\n'), 0),
]);
{
  const zip4Path = join(tmp, 'testop4.zip');
  writeFileSync(zip4Path, FIXTURE_ZIP_4);
  execFileSync('node', [join(root, 'tools/build-index.mjs'), 'testop4', '--zip', zip4Path, '--out', outDir], { encoding: 'utf8' });
  const plan4 = JSON.parse(readFileSync(join(outDir, 'testop4-planner.json'), 'utf8'));
  const walk = new Map(plan4.footpaths.map(([a, b, s]) => [`${a},${b}`, s]));
  check('footpaths: every pair within the station group is linked (10 pairs)',
    plan4.footpaths.length === 10);
  check('footpaths: zero distance floors at 60 s', walk.get('0,1') === 60);
  check('footpaths: ~200 m walks at distance / 1.2 m/s',
    walk.get('0,2') >= 160 && walk.get('0,2') <= 175 && walk.get('1,2') === walk.get('0,2'));
  check('footpaths: a stop without coordinates gets the flat 120 s',
    walk.get('0,3') === 120 && walk.get('1,3') === 120 && walk.get('2,3') === 120 && walk.get('3,4') === 120);
  check('footpaths: long walks cap at 300 s', walk.get('0,4') === 300 && walk.get('2,4') === 300);
  check('footpaths: pairs are sorted with A < B',
    plan4.footpaths.every(([a, b], i) => a < b && (i === 0 || plan4.footpaths[i - 1][0] < a || (plan4.footpaths[i - 1][0] === a && plan4.footpaths[i - 1][1] < b))));
  check('footpaths: a dangling parent yields no links and a null parent index',
    !plan4.footpaths.some(([a, b]) => a === 5 || b === 5)
    && JSON.stringify(plan4.stops[5]) === JSON.stringify(['DX', 'Dangle', 64.7, 20.9]));
  check('footpaths: a coordinate-less stop keeps null coords but its parent index',
    JSON.stringify(plan4.stops[3]) === JSON.stringify(['Q3', 'Station', null, null, 0, 0]));
}

// ---------- trim-trips CLI: v1 file → trimmed v2 file ----------
{
  const v1 = {
    builtAt: '2026-12-15T06:30:00.000Z', operator: 'trimop',
    trips: {
      X1: { routeShort: '5', routeType: 401, mode: 'other', headsign: '', originId: 'S1', originName: 'First', destId: 'S2', destName: 'Second', firstDeparture: '08:00:00', lastArrival: '08:30:00' },
      X2: { routeShort: '5', routeType: 401, mode: 'other', headsign: 'Second', originId: 'S2', originName: 'Second', destId: 'S1', destName: 'First', firstDeparture: '09:00:00', lastArrival: '09:30:00' },
    },
    stopNames: { S1: 'First', S2: 'Second' },
  };
  const v1Path = join(tmp, 'trimop-trips-v1.json');
  const v2Path = join(tmp, 'trimop-trips-v2.json');
  writeFileSync(v1Path, JSON.stringify(v1));
  const trimOut = execFileSync('node', [join(root, 'tools/trim-trips.mjs'), v1Path, v2Path], { encoding: 'utf8' });
  const v2 = JSON.parse(readFileSync(v2Path, 'utf8'));
  check('trim: CLI prints TRIM_SUMMARY with both sizes', trimOut.includes('TRIM_SUMMARY') && trimOut.includes('"trips":2') && trimOut.includes('"stops":2'));
  check('trim: output is v2 and smaller than the v1 input', v2.v === 2 && JSON.stringify(v2).length < JSON.stringify(v1).length);
  check('trim: journeys survive the conversion (names resolve via the stop table)',
    Array.isArray(v2.trips.X1) && v2.stops[v2.trips.X1[2]][1] === 'First' && v2.stops[v2.trips.X1[3]][1] === 'Second'
    && v2.trips.X1[1] === 401 && v2.trips.X1.length === 6
    && v2.trips.X2[6] === 'Second');
}

// ---------- CLI honesty: nothing to build from ----------
{
  const r = spawnSync('node', [join(root, 'tools/build-index.mjs'), 'testop'], { encoding: 'utf8', env: { ...process.env, TRAFIKLAB_GTFS_STATIC_KEY: '' } });
  check('no --zip/--url and no key → exit 2 with an explanation', r.status === 2 && r.stderr.includes('TRAFIKLAB_GTFS_STATIC_KEY'));
}

console.log(`\nbuild-index: ${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
