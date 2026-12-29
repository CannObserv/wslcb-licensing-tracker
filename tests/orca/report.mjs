/**
 * report.mjs — Combine the listening jobs' results into the run's summary (#361).
 *
 *   node report.mjs --runs 3 --dir results      # reads results/run-<n>/heard.json
 *
 * Printed too: the summary page isn't readable through GitHub's API, the log is.
 */
import fs from 'node:fs';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { CHECKS } from './checks.mjs';
import { report } from './judge.mjs';

const { values: args } = parseArgs({ options: { runs: { type: 'string' }, dir: { type: 'string' } } });
const runs = Array.from({ length: Number(args.runs) }, (_, i) => {
  const file = path.join(args.dir, `run-${i + 1}`, 'heard.json');
  return fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, 'utf8')) : null;
});
const { ok, text } = report(runs, CHECKS.map((c) => c.name));
console.log(text);
if (process.env.GITHUB_STEP_SUMMARY) fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, text);
process.exit(ok ? 0 : 1);
