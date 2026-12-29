/**
 * listen.mjs — One run of every check in checks.mjs, with Orca and Firefox (#361).
 *
 *   xvfb-run -a dbus-run-session -- node listen.mjs --warm-up --out warm.json
 *   xvfb-run -a dbus-run-session -- node listen.mjs --held held.json --warm warm.json --out heard.json
 *
 * From gregoryfoster/skills trial/orca/ at b7762f18, for this app's pages only.
 * No check is ever retried. It exits 0 whatever was heard: report.mjs judges the
 * runs together, and calls one where Orca didn't start "not heard".
 */
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import { parseArgs } from 'node:util';
import { CHECKS } from './checks.mjs';
import { judge, show } from './judge.mjs';

const { values: args } = parseArgs({
  options: {
    held: { type: 'string' }, // what serve.py wrote: the app's address and the seed's ids
    out: { type: 'string' },
    warm: { type: 'string' }, // what --warm-up wrote
    'warm-up': { type: 'boolean' },
  },
});
const require = createRequire(import.meta.url);
const { orca, orcaKeyCodeCommands: commands } = require('@guidepup/guidepup');
const { firefox } = require('playwright');
// guidepup's client logs each phrase as it comes. Its own capture closes after a
// second's quiet, and keeps no times.
const debug = createRequire(require.resolve('@guidepup/guidepup'))('debug');

const QUIET_MS = 2000; // a step is over when nothing was said for this long
const LONGEST_MS = 20000;
const SEARCHES = '**/search?*';
const BLANK = 'data:text/html,<!doctype html><html lang="en"><title>Blank page</title><p>.</p></html>';
const heard = [];
const log = [];
// Never startOrca's too: Orca then writes its own debug log, and goes silent on
// what it otherwise speaks, paging above all (tests/js/test_orca.js).
debug.enable('guidepup:OrcaClient');
debug.log = (first, ...rest) => {
  if (/OrcaClient speech\b/.test(first)) heard.push({ at: Date.now(), text: String(rest[0] ?? '') });
  else if (!/OrcaClient cancel\b/.test(first)) log.push([first, ...rest].join(' ').slice(0, 300));
};
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const reasons = (e) => {
  const chain = [];
  for (let at = e; at; at = at.cause) chain.push(at.message.split('\n')[0]);
  return chain.join(' < ');
};

async function listen(act) {
  heard.splice(0);
  const from = Date.now();
  await act();
  let last = Date.now();
  while (Date.now() - last < QUIET_MS && Date.now() - from < LONGEST_MS) {
    await sleep(50);
    last = Math.max(last, heard.at(-1)?.at ?? 0);
  }
  return heard.splice(0).map(({ at, text }) => ({ ms: at - from, text }));
}

/** A step in words, for the report. */
const did = (step) =>
  [
    step.load && 'open the page',
    step.offline && 'offline',
    step.focus && `focus ${step.focus}`,
    step.press && `press ${step.press}`,
    step.type && `type ${step.type}`,
    step.table && `table: ${step.table}`,
  ]
    .filter(Boolean)
    .join(', ');
const expects = (step) => [
  ...(step.hears ?? []).map(show),
  ...(step.never ?? []).map((not) => `never ${show(not)}`),
  ...(step.note ? [`(${step.note})`] : []),
];

/** Orca follows the window in front, and there is no window manager to say which. */
async function bringForward(page) {
  const title = await page.title();
  for (let n = 0; n < 10; n++) {
    const said = await listen(() => orca.perform(commands.WhereAmIPresenter.PresentTitle));
    if (said.some((s) => s.text.includes(title))) return;
    execFileSync('xdotool', ['key', '--clearmodifiers', 'alt+Tab']);
    await page.locator('body').click({ position: { x: 1, y: 1 } });
  }
  throw new Error(`Orca never named the window "${title}"`);
}

async function run(page, { name, row, url, steps }, held) {
  const at = held.url + url.replace(/\{(\w+)\}/g, (_, id) => held.ids[id]);
  const result = { name, row, steps: [], problems: [] };
  try {
    await page.goto(BLANK);
    // After a table command, Orca ignores focus that no key moved. This is a key.
    await orca.press('Escape');
    if (!steps[0].load) await listen(() => page.goto(at)); // what opening it says isn't judged
    for (const step of steps) {
      const said = await listen(async () => {
        if (step.offline) await page.route(SEARCHES, (route) => route.abort());
        if (step.load) await page.goto(at);
        if (step.focus) await page.locator(step.focus).focus({ timeout: 5000 });
        if (step.press) await orca.press(step.press);
        if (step.table) await orca.perform(commands.TableNavigator[step.table]);
        for (const letter of step.type ?? '') {
          await orca.press(letter);
          await sleep(150);
        }
      });
      const problems = judge(step, said);
      // Where focus was, to tell a silent Orca from a page where nothing happened.
      const focus = await page.evaluate(() => document.activeElement.outerHTML.slice(0, 160));
      result.steps.push({ did: did(step), expects: expects(step), said, focus, problems });
      result.problems.push(...problems);
    }
  } catch (e) {
    result.problems.push(`the check broke: ${reasons(e)}`);
  }
  await page.unrouteAll();
  return result;
}

const from = Date.now();
const out = {};
let browser;
try {
  if (args.warm && fs.existsSync(args.warm)) out.warmUp = JSON.parse(fs.readFileSync(args.warm, 'utf8')).warmUp;
  await orca.start();
  out.orca = orca.version;
  if (args['warm-up']) out.warmUp = `worked in ${Date.now() - from} ms`;
  else {
    const held = JSON.parse(fs.readFileSync(args.held, 'utf8'));
    browser = await firefox.launch({ headless: false });
    out.firefox = browser.version();
    const page = await browser.newPage();
    await page.goto(BLANK);
    await bringForward(page);
    out.checks = [];
    for (const check of CHECKS) {
      const result = await run(page, check, held);
      out.checks.push(result);
      console.log(`${result.problems.length ? 'NOT AS EXPECTED' : 'heard'}: ${result.name}`, ...result.problems);
      for (const step of result.steps) console.log(`    ${step.did} ->`, step.said.map((s) => s.text).join(' · '));
    }
  }
} catch (e) {
  const why = reasons(e);
  if (args['warm-up']) out.warmUp = `failed (${why})`;
  else {
    out.broke = why;
    out.log = log.slice(-60);
    console.log(`::warning title=Not heard::${why}`);
    console.log(out.log.join('\n'));
  }
} finally {
  await browser?.close().catch(() => {});
  await orca.stop().catch(() => {});
  out.ms = Date.now() - from;
  fs.writeFileSync(args.out, JSON.stringify(out, null, 1));
  console.log(args['warm-up'] ? `first start ${out.warmUp}` : `${out.ms} ms`);
}
process.exit(0);
