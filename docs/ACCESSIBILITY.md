# Accessibility

What this repo puts in front of people, the standard it meets, the rules its
templates follow, and the guard that holds each rule (#306). The
`ensuring-accessibility` skill's `style` mode keeps it current; `audit` reads
the contract below.

## Contract

Read by a script (`read-contract.sh --help` in the skill gives the grammar):
`- key: value` lines only.

<!-- a11y:contract -->
- target: WCAG 2.2 AA
- surface: jinja
- surface: htmx
- surface: cli
- guard: lint | commit | uv run pytest --no-cov tests/a11y/test_a11y_static.py
- guard: render | ship | uv run pytest --no-cov tests/a11y/test_a11y_render.py
- guard: browser | ci | A11Y_TIERS=browser uv run --group browser pytest --no-cov tests/a11y/test_a11y_axe.py
- guard: interaction | ci | A11Y_TIERS=browser uv run --group browser pytest --no-cov tests/a11y/test_opened_states.py
- guard: other | commit | uv run pytest --no-cov tests/a11y/test_a11y_cli.py
- manual: docs/ACCESSIBILITY.md#manual-checks
<!-- /a11y:contract -->

There are no `trigger:` rows and no `a11y-gate.sh`: `scripts/pre-ship.sh`
already runs the whole suite, lint, render and CLI included. The `ci` guards run
only on a PR that changes the UI ([below](#when-the-browser-checks-run)).

## Guards

| Tier | Holds | Needs |
|---|---|---|
| lint | every control in template source has a name; no `title` carries information; images have `alt` | nothing |
| render | the same names on rendered pages and htmx fragments, and every `for` / `aria-*` id resolves | test database |
| browser | axe 4.14.1 on every page: contrast, roles, names, headings, link and target rules | test database, Playwright's Chromium |
| interaction | the delete dialog, the License Type filter, banners and paging by keyboard, with axe on what is open; every page at 320 px; the fade at a table's right edge (#353); axe on the error pages and the signed-out view (#330) | as `browser` |
| CLI | `wslcb --help` prints no colour, piped or under `NO_COLOR=1` | nothing |

- **The browser and interaction tiers run in their own workflow,** `browser.yml`,
  for a UI change or [on demand](#when-the-browser-checks-run). They aren't in
  the local gate, so an attested PR still runs them. In the whole suite they skip.
- **`tests/js/test_accessibility.js` is in the local gate:** the filter, the
  result status and a failed htmx request, in jsdom.
- **The pages come from the app.** `tests/a11y/pages.py` finds every HTML GET
  route and lists the rows and query strings to show each state with. A new
  route with parameters fails until it has a row there.
- **The data comes from `tests/a11y/seed.py`,** through the app's own ingest
  and review functions, into a scratch database (`tests/scratch_db.py`). A
  state it doesn't make is a state nothing checks: add a row with a new state.
- **`test_a11y_*.py`, `a11y_html.py` and `axe_check.py` are the skill's copies.** Never edit
  them: `check-copies.sh` compares them. The floors are in `conftest.py`.

### When the browser checks run

**On a PR** that changes any of these (`on.pull_request.paths`, #360): `templates/`,
`static/`, `tailwind.config.js`, `tests/a11y/` or `.github/workflows/browser.yml`.
Once one is in the PR, every push to it runs them. Never on a push to `main`, and
never daily.

**Run them by hand** when a PR changes a page without touching that list:
- Python that changes what a page shows: a route, a template filter,
  `display.py`, a query;
- a dependency bump, Playwright's or Jinja2's above all;
- what the job itself uses: `scripts/ci_service.sh`, `tests/scratch_db.py`, the
  migrations.

Either way works:
- **In GitHub:** Actions, *Browser*, *Run workflow*, and pick the branch. That
  takes a person: this repo's PAT can't start a workflow.
- **Here:** the commands below.

**Nothing else catches a miss:**
- `main` isn't checked after a merge. Two PRs that each pass can break a page
  together, and that shows only on the next PR that touches one.
- A deploy doesn't ask for these checks.
- "Ship it" waits for them when the PR has them, and stops if they fail. A merge
  by hand doesn't. They can't be a required check: one that a path filter skips
  stays pending, and blocks the PR.

To run both browser tiers here, install its Chromium once (about 300 MB, in
`~/.cache/ms-playwright`; no apt package):

```bash
uv run --group browser playwright install --only-shell chromium
choom -n 800 -- env A11Y_TIERS=browser uv run --group browser pytest --no-cov tests/a11y/test_a11y_axe.py tests/a11y/test_opened_states.py
```

It needs the test database URL in the environment, like the other PostgreSQL
tests. Without it, or without Playwright, both fail (#357). `choom` makes
Chromium the first thing an out-of-memory kill takes: this host has no swap and
serves production.

A new browser test needs its line in `tests/ci/runner_skips.txt`, because CI's
`test` job has no browser and skips it. The local gate fails until it has one,
and prints the line to add (#357).

## Rules

The visual and markup rules are in
[`STYLE.md` § Accessibility Rules](STYLE.md#accessibility-rules): emoji, focus,
clickable rows, badges, muted text, `title`. These come on top:

| Rule | Criterion | Held by |
|---|---|---|
| Every control has a name: `<label for>`, `aria-label` or `aria-labelledby`. A placeholder isn't one | 1.3.1, 4.1.2 | lint, render |
| A control repeated down a list names its row: `aria-label="Remove {{ e.name }} from code {{ cm.code }}"` | 2.4.6 | lint for a name; which row, `tests/a11y/test_rules.py` for the lists in its `ROW_ACTIONS`: add a new list there |
| Two forms on a page with the same fields are each named by their heading: `<form aria-labelledby="…">` | 1.3.1, 2.4.6 | `tests/a11y/test_rules.py` for the entity page's two link forms: add a new pair there |
| Every `<th>` has `scope`, and no header is empty: use `sr-only` text | 1.3.1 | browser for empty; `scope`, lint (`tests/a11y/test_a11y_static.py`) |
| A table's scroll wrapper is `relative overflow-x-auto`: `sr-only` text in it otherwise widens the page, and `overflow-hidden` cuts columns off. A form opened in a row sits in the row, not over the table | 1.4.10 | `tests/a11y/test_rules.py` for `relative`; interaction |
| A table's right edge fades only while there is more to scroll to: the fade dims the text under it | 1.4.3 | interaction |
| A pager wraps (`flex-wrap`): it widens with its page numbers | 1.4.10 | interaction |
| Text is at least 4.5:1 on its own background | 1.4.3 | browser; on hover, `tests/a11y/test_rules.py` for gray-500 and red |
| A dialog is a native `<dialog>` opened with `showModal()`, and focus returns to its button | 2.1.2, 2.4.3, 4.1.2 | interaction |
| A pop-up of form controls is a disclosure button (`aria-expanded`, `aria-controls`) over a named `role="group"`. Escape closes it, and so does focus leaving it | 1.3.1, 2.4.11, 4.1.2 | `tests/js/test_accessibility.js`, interaction |
| An htmx swap announces one sentence; a failed request says so | 4.1.3 | `tests/js/test_accessibility.js` |
| A message is spoken from a `role="status"` line that was on the page before it, empty: never `role="alert"`, and never a line that arrives holding its text. Orca with Firefox speaks neither (#356) | baseline; 4.1.3 | `tests/a11y/test_rules.py`, `tests/js/test_accessibility.js` |
| A swap that removes the pressed link moves focus to the target (`tabindex="-1"`), 300 ms after the swap, and says its sentence 300 ms after that. Orca with Firefox often never names a target that gets focus sooner (#372) | 2.4.3; the waits, ours | `tests/js/test_accessibility.js`, interaction |
| A banner stays until dismissed | 2.2.1, 4.1.3 | interaction |
| A link inside a sentence is underlined, not only coloured | 1.4.1 | browser |
| Headings don't skip a level | 1.3.1 | browser |
| The first link on a page skips to `#main`: `<main>`, or an admin page's content past its side nav | 2.4.1 | `tests/a11y/test_rules.py` |
| `focus:outline-none` comes with a ring, on the control or its row | 2.4.7 | `tests/a11y/test_rules.py` |
| The admin side nav, section tabs and page numbers mark the current one with `aria-current="page"`, and a chosen filter or sort link with `"true"`, not only by colour | 1.3.1, 1.4.1 | `tests/a11y/test_rules.py` |
| `animate-*` comes with `motion-reduce:animate-none` | none at AA; ours | `tests/a11y/test_rules.py` |
| A badge says its state as a word, not only in symbols, which are hidden | 1.1.1, 1.3.1 | `tests/a11y/test_rules.py` for the outcome badges and the dashboard's scrape status: add a new kind there |
| An `<iframe>` has a `title` saying what it holds | 4.1.2 | manual |
| Back never restores a stale page: htmx keeps no history cache (#231) | 3.2.3 | `tests/js/test_htmx.js` |

## Not covered

Checked only in the state the page loads in: an open source viewer, and any
`<details>` but the endorsement list's two forms. Also unswept:

- what a screen reader says: every tier reads markup, so the manual checks stand.
  [Orca, on demand](#orca-on-demand), hears some of them;
- most colours on hover, and the contrast of a single character such as `×`:
  axe reads neither;
- FastAPI's own `/docs` and `/redoc`.

## Manual checks

Owed by a change that adds or restructures one of these, and reported as **not
done** until someone does them. A guard settles its half only for what it opens
or lists: a new dialog, menu or swap needs its own test first.

| Change | Settled by a guard | Still a person's |
|---|---|---|
| form, field, message | lint, render: names and references | keyboard and screen reader on that form |
| table, clickable row, row action | lint, render: each action has a name; `test_rules.py`: it names its row | screen reader on the table; keyboard on the actions |
| dialog | interaction: focus moves in, Tab stays out of the page behind, Escape closes, focus returns, axe while open | screen reader on open and close |
| menu, disclosure | interaction: opens by keyboard, closes when focus leaves, axe while open; `test_accessibility.js`: Escape | screen reader: expanded or collapsed is spoken |
| badge, status, icon with meaning | `test_rules.py`: the outcome and scrape-status badges hold a word | screen reader speaks the state as a word |
| live region, htmx swap | `test_accessibility.js`, interaction: one sentence, on failure too; focus kept | screen reader: it is spoken, once, and helps |
| pushed address (`hx-push-url`) | `test_htmx.js`: Back shows a fresh page | Back in a real browser, which may restore the page from memory |
| error page, signed-out view | interaction: axe | the message says what to do next |
| long or tabular CLI output | CLI: no colour when piped | screen reader in a terminal: the summary can be found |
| layout | interaction: no sideways scroll at 320 px | nothing is clipped |

A change to copy or colour alone owes none. Free pairs: VoiceOver with Safari,
NVDA with Firefox. An operator can put a check off with a `descoped until` row in
the [contract](#contract): add one only on their word.

### Orca, on demand

`.github/workflows/orca.yml` (#361) opens the seeded pages in Firefox, presses the
keys and records what Orca says. The checks are in `tests/orca/checks.mjs`: page,
keys, words expected.

**When:** a change adds or restructures something whose screen-reader check is in
the table above, and nobody is free to listen. Add or change its check first.
Nothing may wait on a run: upstream declined Orca as a guard
([skills#888](https://github.com/gregoryfoster/skills/issues/888#issuecomment-8125610240)).
It never starts on a PR, a merge or a schedule.

**How:** push the commit to a branch named `orca/…`. No checkout is needed:

```bash
git push origin "$(git commit-tree 'HEAD^{tree}' -p HEAD -m 'Orca run')":refs/heads/orca/my-change
git push origin --delete orca/my-change      # once it has run
```

That pushes the same files under a commit of their own. **Never push the commit a PR
is about to ship:** `pr-merge.sh` waits for every check on it, whichever branch
started it, so a red or unfinished Orca run would block the merge. A person can also
press *Run workflow* in GitHub; this repo's PAT can't. That runs on the branch's own
last commit, so not on a PR about to ship.

It takes about six minutes. It can't run on this host, which would need Ubuntu 26.04
or Debian 13 (#362).

**What a result means.** Three jobs listen, and `report` combines them. The run's
summary shows each check, the words expected and the words spoken; `gh run view <id>
--log` has the same text.

- **heard, 3 of 3:** write it down as "Orca with Firefox", with both versions. It
  says nothing about NVDA, JAWS or VoiceOver.
- **not heard:** Orca didn't start in that job, so it says nothing about the page.
  When no job listened, `report` is red with "No result". Run it again.
- **not as expected:** read the words before you blame the page. A fault that comes and
  goes needs more than three tries, and an old and a new page heard in the same jobs,
  as some machines miss far more than others: repeat the check in a throwaway commit
  (#372).

**What it can't tell you:**
- A text of one character isn't recorded, so a page number reads "link, (Current
  page)".
- Moving down a table column isn't checked: the key also moves Firefox's own caret,
  and Orca lands a row too far.

### Heard with Orca

Orca 51.2 with Firefox 162.0.1, 2026-12-29, on #356's pages: four runs of three
jobs ([1](https://github.com/CannObserv/wslcb-licensing-tracker/actions/runs/52424588783), [2](https://github.com/CannObserv/wslcb-licensing-tracker/actions/runs/52425424728),
[3](https://github.com/CannObserv/wslcb-licensing-tracker/actions/runs/52426307195), [4](https://github.com/CannObserv/wslcb-licensing-tracker/actions/runs/52427201015)).
The checks were corrected between runs, so each run's own report is red. Counted here
are the jobs that pressed the final keys, and their words are judged by the final checks.

| What | Spoken | Jobs |
|---|---|---|
| The delete dialog | its title and warning; on Escape, "Delete Test substance, button" again | 12 of 12 |
| The License Type filter | its name, "collapsed"; each checkbox's name and state | 12 of 12 |
| The search result line, paging included (#372) | "Search results", as focus moves there, then "60 records found — page 2 of 2" | 78 of 78 presses, below |
| The entity result line | "1 entity", once, after typing | 12 of 12 |
| The failed-request message (#356) | the sentence, once; once more when the next try fails | 12 of 12 |
| The admin banners, green and red (#356) | each once, as the page opens | 12 of 12 |
| The Rename and Remove alias forms | "expanded", then the field's name, or the question | 12 of 12 |
| The row-action names (#339) | the action and its row, for a row of each list in `ROW_ACTIONS` | 12 of 12 |
| The entity page's two link forms (#343) | "Same as…" on entering the first, "Not linked to…" on the second | 12 of 12 |
| The record tables and their rows (#306) | each cell with its column's header, left to right | 6 of 6 |
| | the row's link is the business name | 12 of 12 |
| The current page, tab, filter and sort marks (#339) | "(Current page)" or "(Current item)" on the chosen one only | 12 of 12 |

On the pages before #356, the same checks heard neither the failed request nor a red
banner, in 2 jobs of 2.

Paging was heard again after #372, with the same versions, by pressing *Next* 25 times
a job on the old script and the new one in turn ([paired](https://github.com/CannObserv/wslcb-licensing-tracker/actions/runs/52454287647),
[all checks](https://github.com/CannObserv/wslcb-licensing-tracker/actions/runs/52454286076)):

| Focus moves | Both heard |
|---|---|
| 300 ms after the swap, the count 300 ms later (now) | 78 of 78 |
| about 20 ms after the swap, with the count (before) | 493 of 524 over 24 jobs; 18 of 30 in the worst |
| just before the swap, or with it | 0 of 213 |

So never move focus sooner to save the wait. No other length was tried.
