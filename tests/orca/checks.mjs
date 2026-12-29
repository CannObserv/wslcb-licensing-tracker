/**
 * checks.mjs — What Orca is asked to read, and the words expected (#361).
 *
 * `row` is the check's line in docs/ACCESSIBILITY.md's results table. `{name}` in
 * a `url` is an id from tests/a11y/seed.py, whose rows these checks name.
 *
 * `steps` run in order, each listened to until Orca goes quiet:
 *   load      open the page, and listen from there
 *   focus     move focus to a control
 *   press     press a key, as a person would
 *   type      type letters, one by one
 *   offline   from here on, every search request fails
 *
 * `hears`: each is spoken exactly once in that step, in any letter case. `never`:
 * not at all. `note`: recorded for a person to read, never judged.
 */

const ENDORSEMENTS = '/admin/endorsements?section=';
const REVIEW = '/admin/entities/review?tab=';
const FAILED = 'That request failed, so nothing was updated. Try again.';
const CURRENT = /current/i;

const named = (tag, name) => `${tag}[aria-label="${name}"]`;
/** Focus each named control in turn with Tab, the first one directly. */
const walk = (tag, names) =>
  names.map((name, i) => ({ ...(i ? { press: 'Tab' } : { focus: named(tag, name) }), hears: [name] }));

/**
 * Orca's keys to move by table cell. Its D-Bus commands for the same read whole
 * rows: Orca knows a table move by the key it saw. A key sent this way reaches
 * Firefox too, whose caret moves on: Right stays in the cell, but Left slips one
 * cell further, from Business to Date, and Down a whole row. So a row is read to
 * the right, and moving down a column isn't checked (#361).
 */
const cell = (way) => `Shift+Alt+Arrow${way}`;

const THEATERS = 'BEER/WINE THEATER and SPIRITS/BEER/WINE THEATER';
const GROVES = 'GROVE PARTNERS INC to GROVE PARTNERS LLC, everywhere';

export const CHECKS = [
  // --- heard in the trial (gregoryfoster/skills#888) ---------------------------
  {
    name: 'delete dialog',
    row: 'The delete dialog',
    url: `${ENDORSEMENTS}substances`,
    steps: [
      { focus: named('button', 'Delete Test substance'), hears: ['Delete Test substance'] },
      { press: 'Enter', hears: ['Delete Regulated Substance'] },
      { press: 'Escape', hears: ['Delete Test substance'] },
    ],
  },
  {
    name: 'license type',
    row: 'The License Type filter',
    url: '/search',
    steps: [
      { focus: '#endorsement-toggle', hears: [/License Type.*collapsed/] },
      { press: 'Enter', note: 'is it said to be open, as focus moves into it' },
      { press: 'Tab', note: 'what each stop in the panel says' },
      { press: 'Tab', note: 'what each stop in the panel says' },
      { press: 'Tab', note: 'what each stop in the panel says' },
      { press: 'Space', hears: ['checked'] },
    ],
  },
  {
    name: 'search, then Next',
    row: 'The search result line, paging included',
    url: '/search?q=filler',
    steps: [
      { focus: 'role=link[name=/^Next/]', hears: ['Next'] },
      { press: 'Enter', hears: ['60 records found', 'Search results'] },
    ],
  },
  {
    name: 'typing in entities',
    row: 'The entity result line',
    url: '/entities',
    steps: [{ focus: 'input[name=q]' }, { type: 'lodge', hears: [/\d+ entit(y|ies)/] }],
  },

  // --- #356 ----------------------------------------------------------------------
  {
    name: 'failed request, twice',
    row: 'The failed-request message',
    url: '/search?q=filler',
    steps: [
      { focus: 'role=link[name=/^Next/]' },
      { offline: true, press: 'Enter', hears: [FAILED] },
      { press: 'Enter', hears: [FAILED] },
    ],
  },
  {
    name: 'success banner',
    row: 'The admin banners',
    url: `${ENDORSEMENTS}endorsements&flash=aliased`,
    steps: [{ load: true, hears: ['Alias saved.'] }],
  },
  {
    name: 'error banner',
    row: 'The admin banners',
    url: `${ENDORSEMENTS}substances&flash=substance_name_required`,
    steps: [{ load: true, hears: ['Substance name is required.'] }],
  },
  {
    name: 'error banner, users',
    row: 'The admin banners',
    url: '/admin/users?error=Seeded+error',
    steps: [{ load: true, hears: ['Seeded error'] }],
  },

  // --- the forms opened in a row ---------------------------------------------------
  {
    name: 'rename',
    row: 'The Rename and Remove alias forms',
    url: `${ENDORSEMENTS}endorsements`,
    steps: [
      { focus: named('summary', 'Rename CANNABIS RETAILERS'), hears: ['Rename CANNABIS RETAILERS'] },
      { press: 'Enter', note: 'is it said to be open' },
      { press: 'Tab', hears: ['New name for CANNABIS RETAILERS'] },
      { press: 'Tab', hears: ['Save new name for CANNABIS RETAILERS'] },
    ],
  },
  {
    name: 'remove alias',
    row: 'The Rename and Remove alias forms',
    url: `${ENDORSEMENTS}endorsements`,
    steps: [
      { focus: named('summary', 'Remove alias CANNABIS RETAILERS'), hears: ['Remove alias CANNABIS RETAILERS'] },
      { press: 'Enter', note: 'is it said to be open' },
      // By line, so how much of the question comes varies, and a piece may repeat.
      { press: 'ArrowDown', hears: [/Remove alias for.*RETAILERS/] },
      { press: 'Tab', hears: ['Confirm removing alias CANNABIS RETAILERS'] },
      { press: 'Tab', hears: ['Cancel removing alias CANNABIS RETAILERS'] },
    ],
  },

  // --- ROW_ACTIONS in tests/a11y/test_rules.py, list by list (#339) -------------------
  {
    name: 'row actions: aliases',
    row: 'The row-action names',
    url: `${ENDORSEMENTS}endorsements`,
    steps: walk('summary', ['Rename CANNABIS RETAILERS', 'Remove alias CANNABIS RETAILERS']),
  },
  {
    name: 'row actions: suggestions',
    row: 'The row-action names',
    url: `${ENDORSEMENTS}suggestions`,
    steps: [
      { focus: `summary[aria-label*="${THEATERS}"]`, hears: [/Accept/, THEATERS] },
      { press: 'Enter', note: 'is it said to be open' },
      { press: 'Tab', hears: ['Which is canonical? BEER/WINE THEATER or SPIRITS/BEER/WINE THEATER'] },
      { press: 'Tab', hears: [`Create alias for ${THEATERS}`] },
      { press: 'Tab', hears: [`Dismiss ${THEATERS}`] },
    ],
  },
  {
    name: 'row actions: codes',
    row: 'The row-action names',
    url: `${ENDORSEMENTS}codes`,
    steps: [
      { focus: named('summary', '+ Add endorsement to code 1'), hears: ['Add endorsement to code 1'] },
      { press: 'Tab', hears: ['Remove SPECIAL OCCASION-PER DAY-PER LOC. from code 1'] },
    ],
  },
  {
    name: 'row actions: users',
    row: 'The row-action names',
    url: '/admin/users',
    steps: walk('button', ['Remove second@example.org']),
  },
  {
    name: 'row actions: audit log',
    row: 'The row-action names',
    url: '/admin/audit-log',
    steps: [
      {
        focus: 'summary[aria-label^="View details of seed.filler on entity #59"]',
        hears: ['View details of seed.filler on entity #59'],
      },
      { press: 'Tab', hears: ['View details of seed.filler on entity #58'] },
    ],
  },
  {
    name: 'row actions: review queue',
    row: 'The row-action names',
    url: `${REVIEW}main`,
    steps: walk('button', [
      'Accept AI for JOHN DOE',
      'Accept rules for JOHN DOE',
      'Set other… classification of JOHN DOE',
      'Not a name: JOHN DOE',
    ]),
  },
  {
    name: 'row actions: links',
    row: 'The row-action names',
    url: `${REVIEW}links`,
    steps: walk('button', [`Link ${GROVES}`, `Dismiss linking ${GROVES}`]),
  },
  {
    name: 'row actions: couples',
    row: 'The row-action names',
    url: `${REVIEW}couples`,
    steps: walk('button', [
      'Save split of TERRY AND ROBIN EXAMPLE',
      'Note on keeping TERRY AND ROBIN EXAMPLE whole',
      'Keep whole: TERRY AND ROBIN EXAMPLE',
    ]),
  },
  {
    name: 'row actions: links of an entity',
    row: 'The row-action names',
    url: '/entity/{variant}?stay=1',
    steps: walk('button', ['Unlink LODGE HOLDINGS LLC, everywhere']),
  },
  {
    name: 'row actions: dismissals of an entity',
    row: 'The row-action names',
    url: '/entity/{person}',
    steps: walk('button', ['Undo dismissing JANE SMITH, everywhere']),
  },

  // --- two forms with the same fields (#343) -------------------------------------------
  {
    name: 'link forms',
    row: "The entity page's two link forms",
    url: '/entity/{variant}?stay=1',
    steps: [
      { focus: named('button', 'Unlink LODGE HOLDINGS LLC, everywhere') },
      { press: 'Tab', hears: ['Same as…', 'Target entity'], never: ['Not linked to…'] },
      { press: 'Tab', never: ['Same as…', 'Not linked to…'] },
      { focus: 'form[action$="/alias"] button' },
      { press: 'Tab', hears: ['Not linked to…', 'Target entity'], never: ['Same as…'] },
    ],
  },

  // --- the record tables (#306) ----------------------------------------------------------
  {
    name: 'record table, by cell',
    row: 'The record tables and their clickable rows',
    url: '/search?q=lodge',
    steps: [
      { focus: 'role=link[name="LODGE HALL INC"]', hears: ['Business column header', 'LODGE HALL INC'] },
      { press: cell('Left'), hears: ['Date column header', '2025-06-14'] },
      { press: cell('Right'), hears: ['Type column header', 'New Application'] },
      { press: cell('Right'), hears: ['Business column header', 'LODGE HALL INC'] },
      { press: cell('Right'), hears: ['Location column header', 'YAKIMA, 98901'] },
      { press: cell('Right'), hears: ['License Type column header', 'GROCERY STORE - BEER/WINE'] },
      { press: cell('Right'), hears: ['App Type column header', 'NEW APPLICATION'] },
      { press: cell('Right'), hears: ['Outcome column header', 'Data Unavailable'] },
      { press: cell('Right'), hears: ['License # column header', '500002'] },
    ],
  },
  {
    name: 'record table, by link',
    row: 'The record tables and their clickable rows',
    url: '/search?q=lodge',
    steps: [
      { focus: 'role=link[name="LODGE HALL INC"]', hears: ['LODGE HALL INC'] },
      { press: 'Tab', hears: ['LODGE HALL LLC'] },
    ],
  },
  {
    name: "an entity's records",
    row: 'The record tables and their clickable rows',
    url: '/entity/{variant}?stay=1',
    steps: [
      { focus: 'role=link[name="LODGE HALL INC"]', hears: ['LODGE HALL INC'] },
      { press: cell('Right'), hears: ['Location column header', 'YAKIMA, 98901'] },
    ],
  },

  // --- the current one, and only it (#339) -------------------------------------------------
  {
    name: 'current: admin nav',
    row: 'The current page, tab, filter and sort marks',
    url: '/admin/audit-log',
    steps: [
      { focus: 'aside a[href="/admin/entities/review"]', hears: ['Entity review'], never: [CURRENT] },
      { press: 'Tab', hears: ['Audit Log', 'current page'] },
      { press: 'Tab', hears: ['Users'], never: [CURRENT] },
    ],
  },
  {
    name: 'current: endorsement tabs',
    row: 'The current page, tab, filter and sort marks',
    url: `${ENDORSEMENTS}endorsements`,
    steps: [
      { focus: '#main a[href$="section=substances"]', hears: ['Regulated Substances'], never: [CURRENT] },
      { press: 'Tab', hears: ['Endorsement List', 'current page'] },
      { press: 'Tab', hears: ['Duplicate Suggestions'], never: [CURRENT] },
    ],
  },
  {
    // The numbers are missing from the record: guidepup's voice doesn't log a
    // text of one character.
    name: 'current: search pages',
    row: 'The current page, tab, filter and sort marks',
    url: '/search?page=2',
    steps: [
      { focus: '#results a[href$="page=1"]:text-is("1")', never: [CURRENT] },
      { press: 'Tab', hears: ['current page'] },
      { press: 'Tab', never: [CURRENT] },
    ],
  },
  {
    name: 'current: entity filters',
    row: 'The current page, tab, filter and sort marks',
    url: '/entities?type=person&sort=name',
    steps: [
      { focus: '#filter-form a >> nth=0', hears: ['All'], never: [CURRENT] },
      { press: 'Tab', hears: ['People', 'current item'] },
      { press: 'Tab', hears: ['Organizations'], never: [CURRENT] },
      { press: 'Tab', hears: ['Most Active'], never: [CURRENT] },
      { press: 'Tab', hears: ['A–Z', 'current item'] },
    ],
  },
];
