"""The page list finds every router and names no dead route; every header has a scope (#306)."""

import re
from pathlib import Path

import pytest

from . import pages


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
    root = Path(__file__).resolve().parents[2]
    cells = [
        (path.relative_to(root), cell)
        for path in sorted((root / "templates").rglob("*.html"))
        for cell in re.findall(r"<th(?=[\s>])[^>]*>", path.read_text(encoding="utf-8"))
    ]
    assert cells, "no <th> found: an empty scan is not a pass"
    assert not [(str(path), cell) for path, cell in cells if "scope=" not in cell]
