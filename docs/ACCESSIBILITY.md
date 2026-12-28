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
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the delete dialog
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the License Type filter
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the search result line, paging included
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the entity result line
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the failed-request message
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the admin banners
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the Rename and Remove alias forms
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the row-action names (#339)
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the entity page's two link forms (#343)
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the record tables and their clickable rows (#306)
- manual: screen-reader | descoped until gregoryfoster/skills#888 | the current page, tab, filter and sort marks (#339)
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
| A swap that removes the pressed link moves focus to the target (`tabindex="-1"`) | 2.4.3 | interaction |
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

- what a screen reader says: every tier reads markup, so the manual checks stand
  ([descoped](#descoped) for now);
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
NVDA with Firefox.

### Descoped

The `descoped` rows in the [contract](#contract) are the list: **not done**, and
put off by the operator until
[skills#888](https://github.com/gregoryfoster/skills/issues/888) closes. Then
each is owed again, and its row goes. Add a row only on the operator's word. What
to press and expect is in
[a comment there](https://github.com/gregoryfoster/skills/issues/888#issuecomment-8077356488),
except for these four:

| Where | Do | Expect |
|---|---|---|
| The lists in `ROW_ACTIONS` (`tests/a11y/test_rules.py`) | move from button to button | each says its action and its row: "Rename", then the endorsement's name |
| `/entity/<id>`, signed in as an admin | move from field to field | "Same as…" on entering the first form, "Not linked to…" on the second |
| `/search`, an entity's records | move through the table by cell, then by link | each cell with its column's header; the row's link is the business name |
| Admin side nav, endorsement tabs, `/search` page numbers, `/entities` type and sort | move through the links | the chosen one, and only it, is spoken as current |
