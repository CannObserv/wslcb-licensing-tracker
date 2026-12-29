/**
 * test_orca.js — The Orca run's own logic (#361): judging a step, and the report.
 *
 * Orca itself can't run here (docs/ACCESSIBILITY.md); the modules under test load
 * neither it nor Playwright, so the gate needs no `npm ci` in tests/orca.
 */

const { describe, it, before } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const said = (...texts) => texts.map((text) => ({ ms: 1, text }));

describe('judging a step', () => {
  let judge;
  before(async () => ({ judge } = await import('../orca/judge.mjs')));

  it('wants each expected text once, whatever its letter case', () => {
    const step = { press: 'Enter', hears: ['Search results', /\d+ records found/] };
    assert.deepEqual(judge(step, said('60 records found', 'search RESULTS, region')), []);
    assert.deepEqual(judge(step, said('60 records found')), ['“Search results” not spoken']);
    assert.deepEqual(judge(step, said('60 records found', 'Search results', 'Search results')), [
      '“Search results” spoken 2 times',
    ]);
  });

  it('finds words split over several utterances', () => {
    assert.deepEqual(judge({ hears: [/License Type.*collapsed/] }, said('License Type', 'button', 'collapsed')), []);
  });

  it('reads an ellipsis as Orca says it', () => {
    assert.deepEqual(judge({ hears: ['Same as…'], never: ['Not linked to…'] }, said('Same as...')), []);
    assert.deepEqual(judge({ never: ['Not linked to…'] }, said('Not linked to...')), ['“Not linked to…” spoken']);
  });

  it("doesn't take the key Orca echoes for an answer", () => {
    assert.deepEqual(judge({ press: 'Enter', hears: ['return'] }, said('return')), ['“return” not spoken']);
    assert.deepEqual(judge({ press: 'Tab', never: ['tab'] }, said('tab', 'Users link')), []);
  });

  it('says what should not have been spoken', () => {
    assert.deepEqual(judge({ never: [/current/i] }, said('Users link', 'Current page')), ['/current/i spoken']);
  });

  it('never judges a note', () => {
    assert.deepEqual(judge({ note: 'is it read' }, said()), []);
  });
});

describe('the report', () => {
  let report;
  const VERSIONS = { orca: '51.2', firefox: '162.0.1' };
  const step = (over) => ({ did: 'press Enter', expects: ['“Saved.”'], said: said('Saved.'), problems: [], ...over });
  const check = (over) => ({ name: 'banner', row: 'The admin banners', problems: [], steps: [step()], ...over });
  const heard = (...checks) => ({ ...VERSIONS, checks });
  const silent = check({ problems: ['“Saved.” not spoken'], steps: [step({ said: [], problems: ['“Saved.” not spoken'] })] });
  before(async () => ({ report } = await import('../orca/judge.mjs')));

  it('passes when every run that listened heard every check', () => {
    const { ok, text } = report([heard(check()), heard(check())], ['banner']);
    assert.equal(ok, true);
    assert.match(text, /Orca 51\.2 with Firefox 162\.0\.1/);
    assert.match(text, /\| banner \| The admin banners \| heard, 2 of 2 \|/);
    assert.match(text, /press Enter.*“Saved\.”.*Saved\./);
  });

  it('calls a run whose Orca did not start "not heard", neither passed nor failed', () => {
    const { ok, text } = report([heard(check()), { broke: 'Orca took too long' }, null], ['banner']);
    assert.equal(ok, true);
    assert.match(text, /\| banner \| The admin banners \| heard, 1 of 1 \|/);
    assert.match(text, /Run 2: \*\*not heard\*\*.*Orca took too long/);
    assert.match(text, /Run 3: \*\*not heard\*\*.*left no result/);
  });

  it('has no result when no run listened, and is red so nobody reads a pass', () => {
    const { ok, text } = report([{ broke: 'x' }, null, null], ['banner']);
    assert.equal(ok, false);
    assert.match(text, /No result/);
    assert.doesNotMatch(text, /heard, /);
  });

  it('fails a check that one listening run did not hear, and shows that run too', () => {
    const { ok, text } = report([heard(check()), heard(silent)], ['banner']);
    assert.equal(ok, false);
    assert.match(text, /\| banner \| The admin banners \| \*\*not as expected\*\*, heard in 1 of 2 \|/);
    assert.match(text, /Run 2.*“Saved\.” not spoken/);
    assert.match(text, /nothing/);
  });

  it('fails a check a run left out: a short list is not a pass', () => {
    const { ok, text } = report([heard(check()), heard()], ['banner', 'typing']);
    assert.equal(ok, false);
    assert.match(text, /\| banner .*heard in 1 of 2/);
    assert.match(text, /\| typing .*heard in 0 of 2/);
  });

  it('keeps spoken words from breaking the table', () => {
    const { text } = report([heard(check({ steps: [step({ said: said('a | b\n<i>c') })] }))], ['banner']);
    assert.match(text, /a \\\| b &lt;i>c/);
  });
});

describe('the listener', () => {
  // With guidepup's startOrca log on, Orca writes its own debug log, and then
  // it never spoke a paged result: 0 of 9, on main's pages and #356's alike.
  // Without it, 9 of 9 (#361).
  it("never turns on Orca's debug log", () => {
    const source = fs.readFileSync(path.join(__dirname, '../orca/listen.mjs'), 'utf8');
    assert.deepEqual(source.match(/debug\.enable\(.*\)/g), ["debug.enable('guidepup:OrcaClient')"]);
  });
});

describe('the checks', () => {
  let CHECKS;
  before(async () => ({ CHECKS } = await import('../orca/checks.mjs')));

  it('have names of their own, and each judges something', () => {
    assert.equal(new Set(CHECKS.map((c) => c.name)).size, CHECKS.length);
    for (const c of CHECKS) assert.ok(c.steps.some((s) => s.hears?.length), `${c.name} expects nothing`);
  });

  it('use only steps the listener knows', () => {
    const known = new Set(['load', 'focus', 'press', 'type', 'table', 'offline', 'hears', 'never', 'note']);
    for (const c of CHECKS) {
      for (const s of c.steps) assert.deepEqual(Object.keys(s).filter((k) => !known.has(k)), [], c.name);
    }
  });
});
