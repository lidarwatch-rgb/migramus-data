#!/usr/bin/env node
// Regenerate waltti-worker/worker.js mechanically from the app sources:
//   worker.js = <header comment> + decodeProtobufFields (verbatim from
//   resrobot-web/functions/adapters/gtfsrt.js) + waltti.js (verbatim
//   except its import line) + <standalone host stub>.
// The header and the stub are standalone-only content; they are carried
// over from the existing worker.js unchanged. Run from anywhere:
//   node ~/workspace/waltti-worker/generate.mjs
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const appAdapters = join(here, '..', 'resrobot-web', 'functions', 'adapters');
const workerPath = join(here, 'worker.js');

const current = readFileSync(workerPath, 'utf8');
const header = current.slice(0, current.indexOf('export function decodeProtobufFields'));
const stubMarker = '// ---------- standalone host stub';
const stub = current.slice(current.indexOf(stubMarker));
if (!header || !stub || stub.length < 200) throw new Error('could not carve header/stub out of existing worker.js');

const gtfsrt = readFileSync(join(appAdapters, 'gtfsrt.js'), 'utf8');
const gStart = gtfsrt.indexOf('export function decodeProtobufFields');
if (gStart < 0) throw new Error('decodeProtobufFields not found in gtfsrt.js');
let depth = 0, i = gStart;
for (; i < gtfsrt.length; i++) {
  if (gtfsrt[i] === '{') depth++;
  else if (gtfsrt[i] === '}') { depth--; if (depth === 0) { i++; break; } }
}
const decodeFn = gtfsrt.slice(gStart, i);

const waltti = readFileSync(join(appAdapters, 'waltti.js'), 'utf8');
const walttiBody = waltti.split('\n').filter(l => !l.startsWith('import ')).join('\n');

const out = header + decodeFn + '\n\n' + walttiBody + '\n' + stub;
writeFileSync(workerPath, out);
console.log(`worker.js regenerated: ${out.length} bytes`);
