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
    'stop_id,stop_name,stop_lat,stop_lon,parent_station',
    'P1,Central Station,64.7500,20.9500,',
    'C1,Central Station A,64.7501,20.9501,P1',
    'C2,Central Station B,64.7502,20.9502,P1',
    'N1,North End,64.7600,20.9600,',
    'S1,South End,64.7400,20.9400,',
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
  ].join('\n'), 0),
]);
{
  const zip2Path = join(tmp, 'testop2.zip');
  writeFileSync(zip2Path, FIXTURE_ZIP_2);
  const stdout2 = execFileSync('node', [join(root, 'tools/build-index.mjs'), 'testop2', '--zip', zip2Path, '--out', outDir], { encoding: 'utf8' });
  const tripsDoc = JSON.parse(readFileSync(join(outDir, 'testop2-trips.json'), 'utf8'));
  check('trips: TRIPS_SUMMARY line printed with counts', stdout2.includes('"operator":"testop2"') && stdout2.includes('TRIPS_SUMMARY') && stdout2.includes('"trips":8') && stdout2.includes('"stopNames":3'));
  check('trips: builtAt + operator provenance', tripsDoc.operator === 'testop2' && typeof tripsDoc.builtAt === 'string' && !Number.isNaN(Date.parse(tripsDoc.builtAt)));
  const t1 = tripsDoc.trips.T1;
  check('trips: T1 journey ends come from stop_sequence, not file order',
    !!t1 && t1.originId === 'A' && t1.originName === 'Alpha' && t1.firstDeparture === '07:00:00'
    && t1.destId === 'C' && t1.destName === 'Gamma' && t1.lastArrival === '07:25:00');
  check('trips: T1 route short name + headsign carried', !!t1 && t1.routeShort === '9' && t1.headsign === 'Gamma');
  const t2 = tripsDoc.trips.T2;
  check('trips: T2 times past 24:00 kept exactly as published',
    !!t2 && t2.firstDeparture === '25:05:00' && t2.lastArrival === '25:40:00' && t2.originId === 'C' && t2.destId === 'A');
  check('trips: T2 empty headsign stays empty (honest)', !!t2 && t2.headsign === '');
  // Mode classification: route_type is carried verbatim and the
  // derived mode follows the five basic GTFS types; anything else
  // (extended type 7, a missing route_type) is honestly "other".
  check('trips: mode derived from route_type (3 → bus, verbatim type kept)',
    !!t1 && t1.routeType === 3 && t1.mode === 'bus');
  check('trips: mode 0 → tram', !!tripsDoc.trips.T0 && tripsDoc.trips.T0.routeType === 0 && tripsDoc.trips.T0.mode === 'tram');
  check('trips: mode 1 → metro', !!tripsDoc.trips.TM && tripsDoc.trips.TM.routeType === 1 && tripsDoc.trips.TM.mode === 'metro');
  check('trips: mode 2 → rail', !!tripsDoc.trips.TR && tripsDoc.trips.TR.routeType === 2 && tripsDoc.trips.TR.mode === 'rail');
  check('trips: mode 4 → ferry', !!tripsDoc.trips.TF && tripsDoc.trips.TF.routeType === 4 && tripsDoc.trips.TF.mode === 'ferry');
  check('trips: extended route_type 7 → other', !!tripsDoc.trips.T7 && tripsDoc.trips.T7.routeType === 7 && tripsDoc.trips.T7.mode === 'other');
  check('trips: missing route_type → other, type null', !!tripsDoc.trips.TX && tripsDoc.trips.TX.routeType === null && tripsDoc.trips.TX.mode === 'other');
  check('trips: stopNames covers every stop in the feed',
    tripsDoc.stopNames.A === 'Alpha' && tripsDoc.stopNames.B === 'Beta' && tripsDoc.stopNames.C === 'Gamma'
    && Object.keys(tripsDoc.stopNames).length === 3);
  const routesDoc2 = JSON.parse(readFileSync(join(outDir, 'testop2.json'), 'utf8'));
  check('trips: the routes index is still written alongside', !!routesDoc2.meta && routesDoc2.meta.operator === 'testop2');
}

// ---------- CLI honesty: nothing to build from ----------
{
  const r = spawnSync('node', [join(root, 'tools/build-index.mjs'), 'testop'], { encoding: 'utf8', env: { ...process.env, TRAFIKLAB_GTFS_STATIC_KEY: '' } });
  check('no --zip/--url and no key → exit 2 with an explanation', r.status === 2 && r.stderr.includes('TRAFIKLAB_GTFS_STATIC_KEY'));
}

console.log(`\nbuild-index: ${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
