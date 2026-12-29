# Style Guide

Cannabis Observer brand + visual conventions for all Jinja2 templates.

## Brand Assets

| File | Purpose |
|---|---|
| `static/images/cannabis_observer-icon-square.svg` | Square icon (510×510); used in navbar (32×32) and footer (16×16) |
| `static/images/cannabis_observer-name.svg` | Stylized "cannabis OBSERVER" wordmark; available for future use |

Footer emoji triad: 🌱🏛️🔍 (seedling + classical building + magnifying glass).

## Color Palette

Defined in `tailwind.config.js`:

| Token | Hex | Usage |
|---|---|---|
| `co-green` | `#8cbe69` | Brand green (from SVG). Reserved; not currently used as UI accent |
| `co-purple` (DEFAULT/600) | `#6d4488` | **Primary UI accent** — buttons, links, active pagination, highlight panels, entity links |
| `co-purple-50` | `#f5f0f8` | Highlight panel backgrounds (Assumption "Buyer", Change of Location "New Location") |
| `co-purple-100` | `#ebe1f1` | Highlight panel borders |
| `co-purple-700` | `#5a3870` | Hover states for buttons and links |
| `co-purple-800` | `#472c59` | Available for darker emphasis |

Favicon: bright green `#17de6b` (distinct from brand palette).

## Record-Type Badges

**Semantic — do NOT change to brand colors.**

| Class | Background | Text | Used for |
|---|---|---|---|
| `.badge-new` | `#dbeafe` (blue-100) | `#1e40af` (blue-800) | New Application |
| `.badge-approved` | `#dcfce7` (green-100) | `#166534` (green-800) | Approved |
| `.badge-discontinued` | `#fee2e2` (red-100) | `#991b1b` (red-800) | Discontinued |

Fixed hex values (not Tailwind classes) — visually distinct from brand accent.

## Dashboard Stat Card Colors

**Semantic — do NOT change to brand colors.**

- **New Applications**: `border-blue-200`, `text-blue-600`/`text-blue-700`
- **Approved**: `border-green-200`, `text-green-700`
- **Discontinued**: `border-red-200`, `text-red-600`/`text-red-700`
- **Neutral** (Total Records, Unique Businesses, etc.): `border-gray-200`, `text-gray-900`

## Component Conventions

- **Buttons** (Search, submit): `bg-co-purple text-white hover:bg-co-purple-700`
- **Text links** (back links, Export CSV): `text-co-purple hover:text-co-purple-700`
- **Entity name links**: `text-co-purple hover:text-co-purple-700 hover:underline`
- **Focus rings**: `focus:border-co-purple focus:ring-1 focus:ring-co-purple`
- **Active pagination**: `bg-co-purple text-white border-co-purple`
- **Detail page accent panels** ("Buyer (New) →", "New Location →"): `bg-co-purple-50 border-co-purple-100` with `text-co-purple` header
- **Entity type badges**: `bg-co-purple-50 text-co-purple` (Organization), `bg-amber-100 text-amber-800` (Person)
- **Provenance source badges**:
  - Live Scrape: `bg-green-50 text-green-700 border-green-200`
  - CO Archive / CO Diff Archive: `bg-co-purple-50 text-co-purple border-co-purple-100`
  - Internet Archive: `bg-amber-50 text-amber-700 border-amber-200`
  - Repaired: `bg-sky-50 text-sky-700 border-sky-200`
- **Entity classification badges** (#209): macro `badge(entity)` in `partials/classification_badge.html`, built by `display.classification_badge`. Pill shape and colours reuse the source chips: **Rules** (regex) = Manual's gray, **AI · NN%** (Jev; NN = person/organization confidence) = CO Archive purple, **Reviewed** (manual) = Live Scrape green. The explanation (`title` in the dict, never the attribute) is visible on the entity page and `sr-only` in lists; it flags a Jev type whose subtype came from the rules. Public wording stays vendor-neutral: no vendor or model id in text or `data-*`. Org subtype sits inside the type chip: `Organization · Trust`. Classes come from Python, which Tailwind doesn't scan, so keep them to classes already used in a template.
- **Provenance display**: collapsed badges with count + date range; `<details>` expands when >3 sources
- **Search filter grid**: `grid-cols-1 md:grid-cols-3 lg:grid-cols-[repeat(auto-fill,minmax(9rem,1fr))]`
- **Search button**: always bottom-right of filter card (alongside "Clear filters" at bottom-left)
- **Navbar**: icon (32×32) + bold site title; nav links use `hover:text-co-purple-700`
- **Footer**: two lines — (1) "A project of [icon] Cannabis Observer 🌱🏛️🔍" → `https://cannabis.observer/`, (2) WSLCB data source attribution

## Accessibility Rules

The target, the guards and the rules on names, headers and headings: [`ACCESSIBILITY.md`](ACCESSIBILITY.md).

- **Emoji:** All decorative emojis must be wrapped in `<span aria-hidden="true">emoji</span>`.
  Never use bare emojis in template output (`tests/a11y/test_rules.py`). Exceptions: `aria-label` text, and an `<option>`, which can't hold a `<span>`.
- **Clickable rows:** The row holds a real `<a href>` (the business name, or the date) with
  `onclick="event.stopPropagation()"`; the `<tr>`'s own `onclick` is for the mouse only. Never
  `role="link"`, `tabindex` or `aria-label` on a `<tr>`: they hide the cells from a screen reader (#306).
- **Focus — interactive rows:** The `<tr>` shows its link's focus:
  `focus-within:ring-2 focus-within:ring-co-purple focus-within:ring-offset-1`.
- **Focus — inputs:** `focus:border-co-purple focus:ring-1 focus:ring-co-purple` (existing rule, now explicit).
- **HTMX live regions:** Never `aria-live` on a swap target: every row is read out (#330). Put an
  empty `<p id="x-status" role="status" class="sr-only">` before it, `data-status="x-status"` on it,
  and `data-status-text` on the one sentence inside it ("69 records found").
  `static/js/htmx-status.js` copies the sentence over, and shows a message above the target of any
  htmx request that fails. A target that holds the links that swap it (a pager) also takes
  `tabindex="-1"`, a role and a name, and gets focus when the link pressed goes (#372).
- **Status badges:** Always pair color with a shape/symbol cue inside `aria-hidden="true"`, and
  a word outside it: a screen reader reads a badge of symbols alone as empty (#348).
- **Outcome names:** Approved, Discontinued, Pending, Data Unavailable, Unknown: the same full word on
  the badge, search filter, record page and home page (#349). Badge and record page read
  the `label` of `link_records.get_outcome_status`; the other two are written in the template.
- **Muted text:** `text-gray-600` by default. `text-gray-500` only on white (4.83:1), `bg-gray-50`
  (4.63:1) or the page's `bg-slate-50`: it fails on `bg-gray-100` (4.39:1) and `bg-co-purple-50`
  (4.31:1), hover included. Never `text-gray-400` for readable text. Colored text on white or a `-50`
  tint: `text-green-700` and `text-amber-700` or darker, and `text-red-700` on `bg-red-50`.
- **`title` attributes:** Do not use — inaccessible to keyboard and touch users. Surface
  the information in visible UI instead.

## Performance Rules

- **Tailwind CSS:** Never use Play CDN (`cdn.tailwindcss.com`). Always use the pre-built
  `static/css/tailwind.css`. Run `scripts/build-css.sh` after changing templates or
  `tailwind.config.js`.
- **JavaScript:** No large inline `<script>` blocks in templates. Extract logic to
  `static/js/*.js`. Keep only small data-injection snippets inline (e.g., `const DATA = {{ data | tojson }}`).
- **Static assets:** All `/static/` responses have `Cache-Control: public, max-age=31536000`.
  Cache-bust via `?v={{ build_id }}` query param (set from the `CO_WSLCB_LICENSING_TRACKER_BUILD_ID` env var at startup).

## Responsiveness Rules

- **Tables:** Always wrap `<table>` in `<div class="relative overflow-x-auto scroll-shadow-right">`.
  The class fades the right edge only while there is more to scroll to: a fixed fade dims the last
  column's text (#353). It is a scroll-driven animation; a browser without them shows no fade.
- **Record table width:** `partials/record_table.html` fits its box on wide screens only with `px-3`
  cells and no Type column when one record type is selected (#349). Measure on live data before
  adding a column or longer text: the seeded test pages have shorter values.
- **Sticky headers:** `<thead>` on all paginated tables must have `sticky top-0 z-10 shadow-sm`.
- **Touch targets:** Interactive elements (buttons, checkbox labels, dropdown items) must have
  minimum `44px` height (`min-h-[44px]`).
- **Mobile nav:** Hamburger menu required at `<md` breakpoint in `base.html`.
- **Admin sidebar:** Must use `flex-col md:flex-row` to stack on mobile.
- **Detail grids:** 2-column detail grids must use `grid-cols-1 sm:grid-cols-2`.

## Flash Banners (Admin)

- Use the macro `flash_banner(text, tone)` in `partials/flash_banner.html`: `green` for done,
  `amber` for a note, `red` for an error. Never write the markup by hand. Every tone is a
  `role="status"` line: Orca with Firefox never speaks a `role="alert"` (#356).
- A banner stays until dismissed (#330). Never fade one out: people read at different speeds.
- `static/js/flash.js` puts the text in after load, so a screen reader reads it out, and handles
  the `×` button.
