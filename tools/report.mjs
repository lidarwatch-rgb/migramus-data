#!/usr/bin/env node
// report.mjs <operator> [distDir] — prints a Markdown summary of a
// built index (zip size, stop/route/trip counts, build time) for the
// workflow's step summary. Pure read of dist/<operator>.json.
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

const operator = process.argv[2];
const distDir = process.argv[3] || 'dist';
if (!operator) { console.error('usage: node tools/report.mjs <operator> [distDir]'); process.exit(2); }
const doc = JSON.parse(readFileSync(join(distDir, `${operator}.json`), 'utf8'));
const s = doc.meta.stats;
console.log(`### ${doc.meta.operator} (${doc.meta.operatorName || 'unknown operator'})`);
console.log(`- zip: ${doc.meta.zipBytes} bytes`);
console.log(`- stops: ${s.stops} · routes: ${s.routes} · trips: ${s.trips} · stop_times rows: ${s.stopTimesRows} · stops with routes: ${s.stopsWithRoutes}`);
console.log(`- built: ${doc.meta.builtAt}`);
try {
  const tripsDoc = JSON.parse(readFileSync(join(distDir, `${operator}-trips.json`), 'utf8'));
  const stopCount = Array.isArray(tripsDoc.stops) ? tripsDoc.stops.length : Object.keys(tripsDoc.stopNames || {}).length;
  console.log(`- trips index: ${Object.keys(tripsDoc.trips || {}).length} trips · ${stopCount} stop names`);
} catch { /* trips index absent — the routes index above still stands */ }
try {
  const plannerDoc = JSON.parse(readFileSync(join(distDir, `${operator}-planner.json`), 'utf8'));
  console.log(`- planner dataset: ${plannerDoc.patterns.length} patterns · ${Object.keys(plannerDoc.trips || {}).length} trips · ${plannerDoc.services.length} services · ${plannerDoc.stops.length} stops · ${(plannerDoc.footpaths || []).length} footpaths`);
} catch { /* planner dataset absent — older build, the indexes above still stand */ }
