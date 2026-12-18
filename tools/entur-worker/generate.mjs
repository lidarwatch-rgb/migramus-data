#!/usr/bin/env node
// Regenerate entur-worker/worker.js mechanically:
//   worker.js = src-head.js (the standalone reducer host, checked
//   in) + the GTFS-RT parsing/enrichment span of
//   resrobot-web/functions/adapters/gtfsrt.js (verbatim except the
//   `export` keywords) + enturDatasetFor from
//   resrobot-web/functions/adapters/entur.js.
// Run from anywhere: node ~/workspace/entur-worker/generate.mjs
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const appAdapters = join(here, '..', 'resrobot-web', 'functions', 'adapters');
const workerPath = join(here, 'worker.js');

const head = readFileSync(join(here, 'src-head.js'), 'utf8');

const gtfsrt = readFileSync(join(appAdapters, 'gtfsrt.js'), 'utf8');
const gStart = gtfsrt.indexOf('export function decodeProtobufFields');
const gEnd = gtfsrt.indexOf('// ---------- feed fetching with a short module-level cache ----------');
if (gStart < 0 || gEnd < 0 || gEnd <= gStart) throw new Error('gtfsrt.js span markers not found');
const gtfsrtSpan = gtfsrt.slice(gStart, gEnd).replace(/^export /gm, '');

const entur = readFileSync(join(appAdapters, 'entur.js'), 'utf8');
const eStart = entur.indexOf('export function enturDatasetFor');
if (eStart < 0) throw new Error('enturDatasetFor not found in entur.js');
let depth = 0, i = eStart;
for (; i < entur.length; i++) {
  if (entur[i] === '{') depth++;
  else if (entur[i] === '}') { depth--; if (depth === 0) { i++; break; } }
}
const datasetFn = entur.slice(eStart, i).replace(/^export /, '');

const out = head
  + '\n// ---------- copied verbatim from resrobot-web gtfsrt.js (generate.mjs) ----------\n\n'
  + gtfsrtSpan
  + '\n// ---------- copied verbatim from resrobot-web entur.js (generate.mjs) ----------\n\n'
  + datasetFn + '\n';
writeFileSync(workerPath, out);
console.log(`worker.js regenerated: ${out.length} bytes`);
