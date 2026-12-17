#!/usr/bin/env node
// Sanity gate for the Finland nightly build: refuse to commit a
// broken refresh. Runs against the STAGED files in dist/ (after
// tools/fi/finish.py's outputs are copied over them).
//
//  1. fi-stops.json parses and holds a sane number of stops.
//  2. Every fi-*-planner.json parses and is non-empty.
//  3. fi-hsl still has plenty of trips whose service is active
//     21 days from today. The hand-built 2026-12 datasets were
//     windowed to 2027-01-06 and would have gone dark; the
//     nightly window (run date -2d .. +22d) must always cover
//     at least the next three weeks.
import fs from 'node:fs';

const fail = (m) => { console.error('SANITY FAIL: ' + m); process.exit(1); };

const stops = JSON.parse(fs.readFileSync('dist/fi-stops.json', 'utf8'));
if (!Array.isArray(stops) || stops.length < 60000 || stops.length > 90000)
  fail(`fi-stops.json has ${stops && stops.length} rows`);
for (const row of stops.slice(0, 200))
  if (!Array.isArray(row) || row.length !== 5) fail('fi-stops.json row shape changed');

const groups = ['fi-rail', 'fi-long', 'fi-hsl', 'fi-tre', 'fi-tku',
  'fi-north', 'fi-west', 'fi-east', 'fi-south', 'fi-aland'];
for (const g of groups) {
  const d = JSON.parse(fs.readFileSync(`dist/${g}-planner.json`, 'utf8'));
  if (!d.stops || !d.stops.length || !d.trips || !Object.keys(d.trips).length)
    fail(`${g}-planner.json is empty`);
}

// HSL horizon, mirroring the planner engine's service rule
// (mask bit0=Mon..bit6=Sun, removed wins, added overrides).
const hsl = JSON.parse(fs.readFileSync('dist/fi-hsl-planner.json', 'utf8'));
const D = new Date(Date.now() + 21 * 86400000);
const ymd = D.getUTCFullYear() * 10000 + (D.getUTCMonth() + 1) * 100 + D.getUTCDate();
const bit = (D.getUTCDay() + 6) % 7;
const active = (s) => {
  const mask = s[0] || 0, start = s[1] || 0, end = s[2] || 0;
  const added = s[3] || [], removed = s[4] || [];
  if (removed.includes(ymd)) return false;
  if (added.includes(ymd)) return true;
  if (!mask || ymd < start || ymd > end) return false;
  return (mask & (1 << bit)) !== 0;
};
let n = 0;
for (const t of Object.values(hsl.trips)) if (active(hsl.services[t[2]])) n++;
if (n < 1000) fail(`only ${n} fi-hsl trips active on ${ymd}`);
console.log(`sanity OK: ${stops.length} stops; ${n} fi-hsl trips active on ${ymd}`);
