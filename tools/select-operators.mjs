#!/usr/bin/env node
// select-operators.mjs — decides which operators a workflow run
// builds, from operators.json ([{ slug, weekday }], weekday as a
// JS UTC day number: 1 = Monday … 6 = Saturday, 0 = Sunday).
//
//   schedule         → the operators whose weekday is today (UTC)
//   workflow_dispatch → INPUT_OPERATORS: "all" (default) or a
//                      comma-separated slug list
//
// Writes `operators=<json array>` to $GITHUB_OUTPUT when set, and
// prints the same JSON to stdout for local use.
// Env inputs: EVENT_NAME, INPUT_OPERATORS, GITHUB_OUTPUT.
import { readFileSync, appendFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const all = JSON.parse(readFileSync(join(dirname(fileURLToPath(import.meta.url)), '..', 'operators.json'), 'utf8'));
let selected;
if (process.env.EVENT_NAME === 'workflow_dispatch') {
  const input = (process.env.INPUT_OPERATORS || 'all').trim();
  selected = input === 'all'
    ? all.map(o => o.slug)
    : input.split(',').map(s => s.trim()).filter(Boolean);
} else {
  const dow = new Date().getUTCDay();
  selected = all.filter(o => o.weekday === dow).map(o => o.slug);
}
console.log(JSON.stringify(selected));
if (process.env.GITHUB_OUTPUT) {
  appendFileSync(process.env.GITHUB_OUTPUT, `operators=${JSON.stringify(selected)}\n`);
}
