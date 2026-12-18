#!/usr/bin/env node
// Smoke test for the entur-reduce Worker's VehiclePositions wire
// scanner, run against a REAL captured sample of Entur's live
// vehicle-positions feed (fixtures/entur-vp-sample.pb — header +
// 120 entities copied byte-for-byte from a live capture on
// 2026-12-18: the first 60 entities carrying occupancy_status and
// the first 60 positioned entities without one).
//
// The scanner functions are lifted verbatim from the GENERATED
// worker.js (the exact text Workers Builds deploys) and their
// output is compared vehicle-for-vehicle against the app's own
// parseVehiclePositionsFeed (resrobot-web gtfsrt.js) on the same
// bytes — the reducer must see exactly what the in-Pages fallback
// sees, occupancy included.
//
// Field 10 (occupancy_percentage) is proven on a hand-encoded
// synthetic entity, because Entur's feed currently sends no
// percentages (verified on the full live capture: 3,489 vehicles
// with occupancy_status, 0 with a percentage).
//
// Run: node smoke.mjs   (exit code 0 = pass)
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const workerSrc = readFileSync(join(here, 'worker.js'), 'utf8');

// Slice one top-level declaration (function or const) out of the
// generated file by brace matching — the smoke tests the shipped
// text, not a copy of it.
function sliceDecl(src, marker) {
  const at = src.indexOf(marker);
  if (at < 0) throw new Error(`marker not found in worker.js: ${marker}`);
  let i = src.indexOf('{', at);
  const arrAt = src.indexOf('[', at);
  if (arrAt >= 0 && (i < 0 || arrAt < i)) i = arrAt;
  const open = src[i];
  const close = open === '[' ? ']' : '}';
  let depth = 0;
  for (let j = i; j < src.length; j++) {
    if (src[j] === open) depth++;
    else if (src[j] === close) { depth--; if (depth === 0) return src.slice(at, j + 1); }
  }
  throw new Error(`unterminated declaration: ${marker}`);
}

const code = [
  sliceDecl(workerSrc, 'function scanFields('),
  sliceDecl(workerSrc, 'const OCCUPANCY_TOKENS'),
  sliceDecl(workerSrc, 'function occupancyFromStatus('),
  sliceDecl(workerSrc, 'function scanVehiclePositionsFeed('),
].join('\n');
const { scanVehiclePositionsFeed } = new Function(
  `${code}\nreturn { scanVehiclePositionsFeed };`,
)();

const { parseVehiclePositionsFeed } = await import(
  join(here, '..', 'resrobot-web', 'functions', 'adapters', 'gtfsrt.js')
);

let failures = 0;
function check(name, ok, detail = '') {
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${name}${detail ? ` — ${detail}` : ''}`);
  if (!ok) failures++;
}

// ---------- the real captured sample ----------
const sample = new Uint8Array(readFileSync(join(here, 'fixtures', 'entur-vp-sample.pb')));
const scanned = scanVehiclePositionsFeed(sample);
const parsed = parseVehiclePositionsFeed(sample);

check('scanner and app parser see the same vehicle count',
  scanned.length === parsed.length, `${scanned.length} vs ${parsed.length}`);

let mismatches = 0;
for (let i = 0; i < Math.min(scanned.length, parsed.length); i++) {
  const s = scanned[i], p = parsed[i];
  if (s.id !== p.id || s.occupancy !== p.occupancy || s.occupancyPct !== p.occupancyPct) {
    if (mismatches < 3) console.log('  mismatch:', JSON.stringify({ i, s: [s.id, s.occupancy, s.occupancyPct], p: [p.id, p.occupancy, p.occupancyPct] }));
    mismatches++;
  }
}
check('occupancy/occupancyPct agree with the app parser on every vehicle', mismatches === 0,
  mismatches ? `${mismatches} mismatches` : `${scanned.length} vehicles compared`);

const withOcc = scanned.filter(v => v.occupancy);
check('the sample\'s 60 occupancy entities surface a token', withOcc.length === 60,
  `${withOcc.length} with a token`);
const TOKENS = new Set(['empty', 'many_seats', 'few_seats', 'standing', 'full', 'not_accepting']);
check('every token is one of the app\'s occupancy tokens',
  withOcc.every(v => TOKENS.has(v.occupancy)));
check('no percentages on the real sample (Entur sends none today)',
  scanned.every(v => v.occupancyPct === null));
check('vehicles without field 9 stay null, never a guess',
  scanned.filter(v => !v.occupancy).every(v => v.occupancyPct === null));

// ---------- field 10, hand-encoded synthetic entity ----------
// Minimal protobuf encoder for one FeedMessage: header{version},
// one entity{id, vehicle{trip, position{lat,lon}, occupancy_status,
// occupancy_percentage, vehicle{id}}}.
function varint(n) {
  const out = [];
  do { let b = n % 128; n = Math.floor(n / 128); if (n) b |= 0x80; out.push(b); } while (n);
  return out;
}
function fieldVarint(num, v) { return [...varint(num * 8), ...varint(v)]; }
function fieldBytes(num, bytes) { return [...varint(num * 8 + 2), ...varint(bytes.length), ...bytes]; }
function fieldFixed32(num, x) {
  const b = new Uint8Array(4);
  new DataView(b.buffer).setFloat32(0, x, true);
  return [...varint(num * 8 + 5), ...b];
}
function syntheticFeed(occStatus, occPct) {
  const pos = [...fieldFixed32(1, 59.91), ...fieldFixed32(2, 10.75)];
  let vp = [
    ...fieldBytes(1, []), // empty TripDescriptor
    ...fieldBytes(2, pos),
    ...fieldVarint(9, occStatus),
  ];
  if (occPct != null) vp = [...vp, ...fieldVarint(10, occPct)];
  vp = [...vp, ...fieldBytes(8, fieldBytes(1, [...'smoke-1'].map(c => c.charCodeAt(0))))];
  const entity = [
    ...fieldBytes(1, [...'smoke-entity'].map(c => c.charCodeAt(0))),
    ...fieldBytes(4, vp),
  ];
  const header = fieldBytes(1, [...'2.0'].map(c => c.charCodeAt(0)));
  return new Uint8Array([...fieldBytes(1, header), ...fieldBytes(2, entity)]);
}

const pctCase = scanVehiclePositionsFeed(syntheticFeed(2, 37));
check('field 10: FEW_SEATS + 37% surfaces as few_seats / 37',
  pctCase.length === 1 && pctCase[0].occupancy === 'few_seats' && pctCase[0].occupancyPct === 37,
  JSON.stringify(pctCase.map(v => [v.occupancy, v.occupancyPct])));
const noDataCase = scanVehiclePositionsFeed(syntheticFeed(7, 37));
check('field 10: NO_DATA suppresses the percentage too (app semantics)',
  noDataCase.length === 1 && noDataCase[0].occupancy === null && noDataCase[0].occupancyPct === null);

console.log(failures ? `\nsmoke: ${failures} FAILURE(S)` : '\nsmoke: all checks passed');
process.exit(failures ? 1 : 0);
