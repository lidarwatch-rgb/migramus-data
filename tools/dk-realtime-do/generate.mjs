#!/usr/bin/env node
// Regenerate dk-realtime-worker/worker.js mechanically from the
// app sources:
//   worker.js = <header comment> + dkrealtime.js (verbatim except
//   any import lines) + <standalone host stub>.
// The header and the stub are standalone-only content; they are
// carried over from the existing worker.js unchanged. Run from
// anywhere:
//   node ~/workspace/dk-realtime-worker/generate.mjs
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const appAdapters = join(here, '..', 'resrobot-web', 'functions', 'adapters');
const workerPath = join(here, 'worker.js');

const current = readFileSync(workerPath, 'utf8');
const stubMarker = '// ---------- standalone host stub';
const headerEnd = current.indexOf('export const DK_RT_HOST_DEFAULT');
const stub = current.slice(current.indexOf(stubMarker));
if (headerEnd < 0 || !stub || stub.length < 200) throw new Error('could not carve header/stub out of existing worker.js');
const header = current.slice(0, headerEnd);

const dk = readFileSync(join(appAdapters, 'dkrealtime.js'), 'utf8');
const dkBody = dk.split('\n').filter(l => !l.startsWith('import ')).join('\n');
// The adapter's own header comment duplicates the worker header;
// drop everything before the first export so the generated file
// carries one banner.
const bodyStart = dkBody.indexOf('export const DK_RT_HOST_DEFAULT');
const out = header + dkBody.slice(bodyStart) + '\n' + stub;
writeFileSync(workerPath, out);
console.log(`worker.js regenerated: ${out.length} bytes`);
