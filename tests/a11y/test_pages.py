"""The page list finds every router and names no dead route; every header has a scope (#306)."""

import re
from pathlib import Path

import pytest

from . import pages

ROOT = Path(__file__).resolve().parents[2]


def _templates():
    return sorted((ROOT / "templates").rglob("*.html"))


def test_every_routers_pages_are_found():
    """FastAPI nests an included router: a plain walk of app.routes missed /admin/."""
    found = pages.html_paths()
    for path in ("/", "/search", "/admin/", "/admin/endorsements", "/admin/entities/review"):
        assert path in found


def test_the_lists_name_only_live_routes():
    found = set(pages.html_paths())
    assert not (set(pages.PARAMETRISED) | set(pages.FRAGMENTS)) - found
    assert not {s.partition("?")[0] for s in pages.STATES} - found


def test_a_route_with_no_rows_fails_by_name(monkeypatch):
    monkeypatch.delitem(pages.PARAMETRISED, "/record/{record_id}")
    with pytest.raises(LookupError, match=r"/record/\{record_id\}"):
        pages.urls(fragments=False)


def test_only_the_render_tier_gets_the_fragments():
    extra = set(pages.urls(fragments=True)) - set(pages.urls(fragments=False))
    assert extra == set(pages.FRAGMENTS.values())


def test_every_header_cell_has_a_scope():
    """The copied tiers don't check it: axe has no rule for a missing scope."""
    cells = [
        (path.relative_to(ROOT), cell)
        for path in _templates()
        for cell in re.findall(r"<th(?=[\s>])[^>]*>", path.read_text(encoding="utf-8"))
    ]
    assert cells, "no <th> found: an empty scan is not a pass"
    assert not [(str(path), cell) for path, cell in cells if "scope=" not in cell]


def test_no_control_hides_its_focus():
    """`focus:outline-none` needs a ring of its own, or a row that shows one."""
    bare = [
        f"{path.relative_to(ROOT)}:{n}"
        for path in _templates()
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if "focus:outline-none" in line and "focus:ring" not in line
        if 'tabindex="-1"' not in line  # <main>: the skip link's target, not a control
        if "event.stopPropagation()" not in line  # a row's link: the <tr> shows the ring
    ]
    assert not bare


def test_every_animation_stops_for_reduced_motion():
    lines = [ln for p in _templates() for ln in p.read_text(encoding="utf-8").splitlines()]
    animated = [ln.strip() for ln in lines if re.search(r"(?<![-:\w])animate-(?!none)", ln)]
    assert animated, "no animation found: an empty scan is not a pass"
    assert not [ln for ln in animated if "motion-reduce:animate-none" not in ln]


def test_a_skip_link_comes_first_and_reaches_main(a11y_request):
    _, html = a11y_request("/")
    body = html[html.index("<body") :]
    first = re.search(r"<a [^>]*>", body).group()
    assert 'href="#main"' in first
    assert re.search(r'<main id="main"[^>]* tabindex="-1"', body)


@pytest.mark.parametrize(
    "url",
    [
        "/admin/",
        "/admin/endorsements",
        "/admin/entities/review",
        "/admin/audit-log",
        "/admin/users",
    ],
)
def test_the_admin_nav_marks_the_current_page(a11y_request, url):
    _, html = a11y_request(url)
    nav = html[html.index('aria-label="Admin navigation"') :]
    nav = nav[: nav.index("</nav>")]
    assert re.findall(r'<a href="([^"]+)"[^>]*aria-current="page"', nav) == [url]
