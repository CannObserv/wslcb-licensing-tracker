"""The page list finds every router and names no dead route (#306)."""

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
