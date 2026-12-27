# ensuring-accessibility guard asset test_a11y_axe.py v3
"""axe over the repo's pages in a real browser: the `browser` tier.

Copied unedited by the ensuring-accessibility skill's `guard` mode, beside
`axe_check.py` and `vendor/axe-core-<version>.min.js`. It runs only when
`A11Y_TIERS` names `browser` (the contract's guard row sets it, and
`a11y-gate.sh` runs that row at ship), and skips with the reason otherwise.
Once asked for, a missing Playwright, or a skip in a fixture or callable it
uses, is an error: a skip would leave a plain `pytest` command in CI green
(#888). A skip in an autouse fixture comes first and still skips.

Fixtures from the drafted `conftest.py`:

- `a11y_base_url`: the running app (a live server the conftest starts);
- `a11y_urls`: the paths to sweep;
- `a11y_axe_tags`: the contract target's tags (`axe_check.tags_for`);
- `a11y_prepare_page`: a callable run on each new page before the sweep (log
  in, set a cookie); a no-op when nothing is needed;
- `a11y_min_pages`: the floor; sweeping fewer pages fails as vacuous;
- `a11y_themes`, optional: `{name: callable(page)}`, every theme a person can
  have, the default included. Each page is swept once in each, set in place
  after it loads.

Leave `a11y_themes` out, or empty, for a site with one theme: each page is
swept once, as loaded. Either way each page is also loaded with the OS asking
for the other color scheme, and one that then has a look nobody swept fails.
With themes named, the sweep also fails if two of them look the same on every
page (a callable that sets nothing), or if the first one, set again after the
others, doesn't look as it did.

The page bypasses the app's Content-Security-Policy, as axe's own Playwright
bindings do: axe is injected as an inline script, which a `script-src 'self'`
or nonce policy would block in every frame. A redirect fails, because the
page reached (a login form, usually) isn't the page named.
"""

import importlib.util
import itertools
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

HERE = Path(__file__).resolve().parent


def _helper():
    name = "_a11y_axe_check"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, HERE / "axe_check.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def _themes(request) -> dict:
    """`a11y_themes`, or none for a conftest that doesn't define it."""
    try:
        return request.getfixturevalue("a11y_themes") or {}
    except pytest.FixtureLookupError as e:
        if e.argname != "a11y_themes":  # it exists, and asks for one that doesn't
            raise
        return {}


def _undo_problem(helper, page, themes: dict, looks: dict) -> str | None:
    """Whether the first theme, set again with the last one on, still looks as
    it did. One that doesn't undo the others sweeps a later page wrongly."""
    first = next(iter(themes))
    next(helper.each_theme(page, {first: themes[first]}))
    if helper.look(page) == looks[first]:
        return None
    others = ", ".join(n for n in themes if n != first)
    return (
        f"a11y_themes: set again after {others}, theme {first} looks different: "
        "it must undo the others"
    )


def _unswept(url: str, when: str, themes: dict) -> str:
    named = f"none of the themes named ({', '.join(themes)}) looks like it"
    return (
        f"{url} {when}, and that look was not swept: "
        f"{named if themes else 'no theme is named'}. "
        "Name every theme in a11y_themes (tests/a11y/conftest.py)"
    )


@pytest.fixture
def tier(request):
    """Playwright and the repo's fixtures, looked up only once asked for, so a
    skipped run never starts the live server."""
    asked = [t.strip() for t in os.environ.get("A11Y_TIERS", "").split(",")]
    if "browser" not in asked:
        pytest.skip("set A11Y_TIERS=browser to run the axe tier")
    names = ["urls", "axe_tags", "prepare_page", "min_pages", "base_url"]
    try:
        from playwright import sync_api

        t = SimpleNamespace(**{n: request.getfixturevalue(f"a11y_{n}") for n in names})
        t.themes = _themes(request)
    except (pytest.skip.Exception, ImportError) as e:
        why = f"the browser tier was asked for, and can't run: {e}"
        pytest.fail(why, pytrace=False)
    t.sync_api = sync_api
    return t


def test_pages_have_no_axe_violations(tier):
    try:
        _sweep(tier)
    except pytest.skip.Exception as e:  # from a11y_prepare_page or a theme
        pytest.fail(f"the repo's own code skipped the sweep: {e}", pytrace=False)


def _sweep(tier):
    themes = tier.themes
    only = f"a11y_themes names only {list(themes)}: name the default theme too"
    assert len(themes) != 1, only
    helper = _helper()
    _, source = helper.load_axe(HERE / "vendor")
    problems, swept, undone = [], 0, False
    alike = set(itertools.combinations(themes, 2))
    with tier.sync_api.sync_playwright() as p:
        browser = p.chromium.launch()
        try:
            page = browser.new_page(bypass_csp=True)
            tier.prepare_page(page)
            scheme = helper.os_scheme(page)
            for url in tier.urls:
                full = tier.base_url.rstrip("/") + url
                page.emulate_media(color_scheme=scheme)  # a theme may have set it
                response = page.goto(full)
                status = response.status if response else None
                if status != 200:
                    problems.append(f"{url}: status {status}, not 200")
                    continue
                if response.request.redirected_from is not None:
                    problems.append(f"{url}: redirected to {page.url}")
                    continue
                loaded, looks = helper.look(page), {}
                sweep = (page, url, source, tier.axe_tags, themes, looks)
                problems += helper.theme_problems(*sweep)
                swept += 1
                if loaded not in looks.values():
                    when = "has a look of its own as loaded"
                    problems.append(_unswept(url, when, themes))
                alike = {(a, b) for a, b in alike if looks[a] == looks[b]}
                if not undone and len({str(v) for v in looks.values()}) > 1:
                    undone = True
                    found = _undo_problem(helper, page, themes, looks)
                    problems += [found] if found else []
                if not helper.other_scheme_swept(page, full, scheme, looks, themes):
                    other = "light" if scheme == "dark" else "dark"
                    when = f"repaints when the OS asks for {other}"
                    problems.append(_unswept(url, when, themes))
            for a, b in sorted(alike) if swept else []:
                problems.append(
                    f"a11y_themes: {a} and {b} look the same on every page, so one of "
                    "them isn't being set, or is the other under a second name"
                )
        finally:
            browser.close()
    assert not problems, "\n".join(problems)
    floor = f"{swept} pages swept, below the floor of {tier.min_pages}"
    assert swept >= tier.min_pages, floor
