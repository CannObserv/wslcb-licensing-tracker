# ensuring-accessibility guard asset axe_check.py v2
"""Run a vendored, SHA-pinned axe-core in every frame of a Playwright page.

Copied unedited by the ensuring-accessibility skill's `guard` mode, beside
`vendor/axe-core-<version>.min.js`, which the skill's `fetch-axe.sh` wrote
after checking it against the npm registry's integrity and the sha256 below.

- `load_axe(vendor_dir)` returns `(version, source)` and refuses a file whose
  sha256 isn't pinned here, so a tampered or half-written copy can't run;
- `tags_for(target)` maps the contract's target to axe's `runOnly` tags, plus
  `best-practice`, which a tag `runOnly` would otherwise drop;
- `axe_violations(page, source, tags)` injects axe into each frame that lacks
  it and runs it there with `iframes: false`, so every frame is scanned once
  and labelled with its URL. A frame that can't be scanned is reported as
  `frame-not-scanned`, never passed;
  Each frame is held still first (`STEADY`): axe reads a color halfway through
  a transition, or a region dimmed while its htmx request is in flight, as a
  contrast failure;
- `theme_problems(page, context, source, tags, themes)` does that once per
  theme, `{name: callable(page)}`, and returns one report per theme that has
  violations. With no theme named, the page is scanned as loaded;
- `axe_check(page, context, source, tags, themes=None)` asserts there is no
  such report. Each has one `[impact] rule — help (url)` line per violation
  and up to five `at:` selectors. The page is left in the last theme;
- `look(page)` reads the colors of the common elements, to tell whether two
  themes look different; `other_scheme_swept(...)` says whether the look the OS
  can switch a page to is one that was swept.

Duck-typed against Playwright's sync API (`page.frames`, `frame.evaluate`,
`frame.add_script_tag`, `page.emulate_media`, `page.goto`), so importing it
needs no Playwright.
`python3 axe_check.py --tags "WCAG 2.2 AA"` prints a target's tags.
"""

from __future__ import annotations

import hashlib
import re
import sys
from pathlib import Path

AXE_SHA256 = {
    "4.14.1": "29348999450cdf2849a8e70b7912fc2da85a849da39c0d0d5394f51d4a9ed95c",
}
TARGET = re.compile(r"^WCAG 2\.([012]) (A|AA|AAA)$")
FILE = re.compile(r"^axe-core-(.+)\.min\.js$")
HAS_AXE = "() => !!window.axe"
DARK = "() => matchMedia('(prefers-color-scheme: dark)').matches"
RUN = """
async (options) => {
  const r = await axe.run(document, options);
  return r.violations.map(v => ({
    id: v.id, impact: v.impact, help: v.help, helpUrl: v.helpUrl,
    nodes: v.nodes.map(n => n.target.join(' ')),
  }));
}
"""

# Holds a document still. Transitions are off, so a theme switch lands at once.
# A finite animation jumps to its end, so a fade-in is scored as it settles. An
# endless one is paused at its start or its middle, whichever is more opaque:
# cancelled, it could leave text at opacity 0, which axe skips. A region htmx
# dims while its request is in flight is scored at full opacity. An adopted
# stylesheet adds no node, and a Content-Security-Policy doesn't block it.
STEADY = """
() => {
  if (!window.__a11ySteady) {
    const sheet = new CSSStyleSheet();
    sheet.replaceSync(
      '*, *::before, *::after { transition: none !important; }' +
      '.htmx-request { opacity: 1 !important; }');
    document.adoptedStyleSheets = [...document.adoptedStyleSheets, sheet];
    window.__a11ySteady = true;
  }
  for (const a of document.getAnimations()) {
    try { a.finish(); continue; } catch { /* endless: held below */ }
    try {
      const { target, pseudoElement } = a.effect;
      const { delay, duration } = a.effect.getComputedTiming();
      const opacityAt = (part) => {
        a.currentTime = delay + part * duration;
        return Number(getComputedStyle(target, pseudoElement).opacity);
      };
      a.pause();
      const half = opacityAt(0.5);
      if (opacityAt(0) < half) opacityAt(0.5);
    } catch { /* no time to set, e.g. one driven by scrolling */ }
  }
}
"""
# Two frames, so a page that answers a theme change from a listener has done it.
# The timer is for a page that paints no frames.
SETTLE = """
() => new Promise(done => {
  requestAnimationFrame(() => requestAnimationFrame(() => done()));
  setTimeout(done, 1000);
})
"""
# The colors of the first of each of these tags. A theme that repaints none of
# them isn't seen.
PAINT = """
() => Object.fromEntries(
  ['html', 'body', 'header', 'nav', 'main', 'footer', 'section', 'article',
   'h1', 'h2', 'p', 'li', 'a', 'label', 'button', 'input', 'select', 'table', 'th'].map(tag => {
    const el = document.querySelector(tag);
    if (!el) return [tag, null];
    const s = getComputedStyle(el);
    return [tag, [s.color, s.backgroundColor, s.backgroundImage, s.borderTopColor].join(' ')];
  }))
"""


def tags_for(target: str) -> list:
    """axe `runOnly` tags for a contract target such as `WCAG 2.2 AA`."""
    m = TARGET.match(target)
    if not m:
        raise ValueError(f"target {target!r} is not 'WCAG 2.<0|1|2> <A|AA|AAA>'")
    minor, level = int(m.group(1)), m.group(2)
    tags = ["wcag2a"]
    if level != "A":
        tags.append("wcag2aa")
    if level == "AAA":
        tags.append("wcag2aaa")
    if minor >= 1:
        tags.append("wcag21a")
        if level != "A":
            tags.append("wcag21aa")
    if minor >= 2 and level != "A":
        tags.append("wcag22aa")
    return [*tags, "best-practice"]


def load_axe(vendor_dir: Path, known: dict | None = None) -> tuple:
    """`(version, source)` of the one pinned axe file in `vendor_dir`."""
    known = AXE_SHA256 if known is None else known
    found = Path(vendor_dir).glob("axe-core-*.min.js")
    files = sorted(p for p in found if FILE.match(p.name))
    if len(files) != 1:
        names = [p.name for p in files]
        want = "exactly one axe-core-<version>.min.js"
        raise RuntimeError(f"need {want} in {vendor_dir}: {names}")
    version = FILE.match(files[0].name).group(1)
    data = files[0].read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if known.get(version) != digest:
        raise RuntimeError(
            f"{files[0]} has sha256 {digest}, which this helper doesn't pin for {version}; "
            "re-run the skill's fetch-axe.sh and copy the matching axe_check.py"
        )
    return version, data.decode("utf-8")


def axe_violations(page, source: str, tags: list) -> list:
    """Violations in every frame, each with a `frame` key naming its URL."""
    options = {
        "runOnly": {"type": "tag", "values": list(tags)},
        "resultTypes": ["violations"],
        "iframes": False,
    }
    found = []
    for frame in page.frames:
        try:
            if not frame.evaluate(HAS_AXE):
                frame.add_script_tag(content=source)
            frame.evaluate(STEADY)
            result = frame.evaluate(RUN, options)
        except Exception as e:  # noqa: BLE001 - any failure leaves the frame unscanned
            result = [
                {
                    "id": "frame-not-scanned",
                    "impact": "serious",
                    "help": f"axe could not run in this frame: {e}",
                    "helpUrl": "",
                    "nodes": [],
                }
            ]
        found += [{**v, "frame": frame.url} for v in result]
    return found


def format_violations(context: str, violations: list) -> str:
    lines = [f"{len(violations)} axe violations on {context}:"]
    for v in violations:
        lines.append(f"  [{v['impact']}] {v['id']} — {v['help']} ({v['helpUrl']})")
        lines.append(f"    frame: {v['frame']}")
        lines += [f"    at: {node}" for node in v["nodes"][:5]]
    return "\n".join(lines)


def look(page) -> dict:
    """The settled colors of the main frame's common elements, by tag."""
    page.evaluate(STEADY)
    return page.evaluate(PAINT)


def each_theme(page, themes=None):
    """Set each theme in turn and yield its name; None for the page as loaded."""
    for name, set_theme in (themes or {None: None}).items():
        if set_theme is not None:
            set_theme(page)
            page.evaluate(SETTLE)
        yield name


def theme_problems(page, context, source, tags, themes=None, looks=None) -> list:
    """One report per theme with violations; the page as loaded when none is
    named. `looks`, a dict, is given each theme's `look`."""
    problems = []
    for name in each_theme(page, themes):
        if looks is not None:
            looks[name] = look(page)
        violations = axe_violations(page, source, tags)
        if violations:
            where = context if name is None else f"{context} [{name}]"
            problems.append(format_violations(where, violations))
    return problems


def axe_check(page, context: str, source: str, tags: list, themes=None) -> None:
    problems = theme_problems(page, context, source, tags, themes)
    assert not problems, "\n".join(problems)


def os_scheme(page) -> str:
    """The color scheme the browser asks for: `light`, unless the repo set it."""
    return "dark" if page.evaluate(DARK) else "light"


def other_scheme_swept(page, url: str, scheme: str, looks: dict, themes=None) -> bool:
    """Whether `url`, loaded with the OS set to the scheme it isn't, has one of
    the `looks` that were swept. Leaves the OS set to `scheme`.

    A mismatch can be content that changes between loads, not a theme, so the
    looks are then taken again, and only tags that read the same both times
    count.
    """
    page.emulate_media(color_scheme="light" if scheme == "dark" else "dark")
    page.goto(url)
    seen = look(page)
    page.emulate_media(color_scheme=scheme)
    if seen in looks.values():
        return True
    page.goto(url)
    again = {name: look(page) for name in each_theme(page, themes)}
    page.emulate_media(color_scheme=scheme)
    stable = [t for t in seen if all(looks[n][t] == again[n][t] for n in looks)]
    return any(all(seen[t] == had[t] for t in stable) for had in looks.values())


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--tags":
        try:
            print(" ".join(tags_for(sys.argv[2])))
        except ValueError as e:
            print(f"ERROR: {e}", file=sys.stderr)
            sys.exit(2)
    else:
        print('Usage: python3 axe_check.py --tags "WCAG 2.2 AA"', file=sys.stderr)
        sys.exit(2)
