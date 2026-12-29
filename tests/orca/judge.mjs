/**
 * judge.mjs — Did Orca say what a step expects, and what the runs add up to (#361).
 *
 * Plain functions, tested by tests/js/test_orca.js in the local gate.
 */

// Orca echoes the key pressed: "return", "tab", "escape".
const ECHO = { Enter: 'return', ArrowDown: 'down' };

/** Orca says "…" as "...", so both sides are compared that way. */
const plain = (text) => text.replaceAll('…', '...').toLowerCase();
const matches = (want, words) => (typeof want === 'string' ? plain(words).includes(plain(want)) : want.test(words));

/** An expectation as the report shows it. */
export const show = (want) => (typeof want === 'string' ? `“${want}”` : String(want));

/** What was wrong with the words *said* in a step: an empty list is a pass. */
export function judge(step, said) {
  const echo = step.press && (ECHO[step.press] ?? step.press.toLowerCase());
  const words = said.map((s) => s.text).filter((text) => text.trim().toLowerCase() !== echo);
  const problems = [];
  for (const want of step.hears ?? []) {
    const times = words.filter((text) => matches(want, text)).length;
    // The same words may come in one utterance or in several.
    if (times === 0 && !matches(want, words.join(', '))) problems.push(`${show(want)} not spoken`);
    if (times > 1) problems.push(`${show(want)} spoken ${times} times`);
  }
  for (const not of step.never ?? []) {
    if (words.some((text) => matches(not, text))) problems.push(`${show(not)} spoken`);
  }
  return problems;
}

/** Spoken or page text, made safe for one cell of a Markdown table. */
const cell = (text) => text.replace(/\s+/g, ' ').replaceAll('|', '\\|').replaceAll('<', '&lt;');
const spoken = (step) => cell(step.said.map((s) => s.text).filter((t) => t.trim()).join(' · ')) || '*nothing*';
const steps = (check) => [
  '| Step | Expected | Spoken |',
  '|---|---|---|',
  ...check.steps.map((s) => {
    const wrong = s.problems.length ? ` **${cell(s.problems.join('; '))}**` : '';
    return `| ${cell(s.did)} | ${cell(s.expects.join(', '))}${wrong} | ${spoken(s)} |`;
  }),
];

/**
 * The runs as one Markdown report. *runs* holds one entry per job: what
 * listen.mjs wrote, or null when the job left nothing. A run that couldn't
 * listen is "not heard", which is no verdict on a page. `ok` is false when a
 * check wasn't spoken as expected, and when no run listened at all.
 */
export function report(runs, names) {
  const listened = runs.map((run, i) => ({ ...run, n: i + 1 })).filter((run) => run.checks && !run.broke);
  const lines = [];
  if (listened.length) {
    const versions = new Set(listened.map((r) => `Orca ${r.orca} with Firefox ${r.firefox}`));
    lines.push(`## ${[...versions].join('; ')}`, '');
  } else lines.push('## No result: Orca was heard in no run', '');
  runs.forEach((run, i) => {
    const first = run?.warmUp ? ` Throwaway first start: ${run.warmUp}.` : '';
    if (listened.some((r) => r.n === i + 1)) lines.push(`- Run ${i + 1}: listened.${first}`);
    else lines.push(`- Run ${i + 1}: **not heard**: ${cell(run?.broke ?? 'it left no result')}.${first}`);
  });
  if (!listened.length) return { ok: false, text: [...lines, ''].join('\n') };

  lines.push('', '| Check | Contract | Result |', '|---|---|---|');
  const detail = [];
  let ok = true;
  for (const name of names) {
    const results = listened.map((run) => ({ n: run.n, check: run.checks.find((c) => c.name === name) }));
    const good = results.filter((r) => r.check && !r.check.problems.length);
    const row = results.find((r) => r.check)?.check.row ?? '';
    const all = good.length === results.length;
    ok &&= all;
    const count = `${good.length} of ${results.length}`;
    lines.push(`| ${cell(name)} | ${cell(row)} | ${all ? `heard, ${count}` : `**not as expected**, heard in ${count}`} |`);

    // One listening run's words, and those of every run that differed.
    detail.push('', `### ${name}`);
    for (const [i, { n, check }] of results.entries()) {
      if (!check) detail.push('', `Run ${n}: never got to it.`);
      else if (i === 0 || check.problems.length) {
        const why = check.problems.length ? `: ${cell(check.problems.join('; '))}` : '';
        detail.push('', `Run ${n}${why}`, '', ...steps(check));
      }
    }
  }
  return { ok, text: [...lines, ...detail, ''].join('\n') };
}
