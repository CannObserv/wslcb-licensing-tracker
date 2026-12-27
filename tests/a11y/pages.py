"""Which pages the render and browser tiers sweep (#306).

Every GET route that answers with HTML is found from the app, included routers
too, so a new page is swept without being listed. What the app can't say is
listed here: the rows that fill a route's parameters, and the query strings
that show another state. ``{name}`` in a URL is an id from ``seed.py``.
"""

from fastapi.responses import HTMLResponse
from fastapi.routing import iter_route_contexts

from wslcb_licensing_tracker.app import app

# What each parametrised page is swept with. A new HTML route with parameters
# fails the sweep until it has a line here.
PARAMETRISED = {
    "/record/{record_id}": [
        "/record/{linked}",
        "/record/{approved}",
        "/record/{assumption}",
        "/record/{location}",
        "/record/{couple}",
    ],
    "/entity/{entity_id}": [
        "/entity/{entity}",
        "/entity/{variant}?stay=1",
        "/entity/{person}",
        "/entity/{split}",
    ],
}
# States a query string picks, beyond the bare path every route is swept at.
STATES = [
    "/search?q=filler&page=2",
    "/search?section_type=new_application&state=WA",
    "/search?page=50",  # the pager at its longest (#335)
    "/search?section_type=new_application&outcome_status=discontinued",  # its badge (#348)
    "/search?q=nothing-matches-this",
    "/entities?type=organization&subtype=business&sort=name",
    "/entities?q=snoqualmie",  # a name and badges wider than a phone (#335)
    "/entities?q=nothing-matches-this",
    "/admin/audit-log?page=2",
    "/admin/audit-log?action=nothing",
    "/admin/users?error=Seeded+error",
    "/admin/endorsements?section=endorsements&flash=aliased",
    "/admin/endorsements?section=suggestions",
    "/admin/endorsements?section=codes",
    "/admin/endorsements?section=substances&selected={substance}",
    "/admin/entities/review?tab=unknown",
    "/admin/entities/review?tab=links",
    "/admin/entities/review?tab=couples",
]
# Answers to an htmx request, not pages: rendered, but nothing axe can load.
FRAGMENTS = {
    "/source/{source_id}/record/{record_id}": "/source/{source}/record/{linked}",
    "/admin/entities/lookup": "/admin/entities/lookup?q=filler",
}


def html_paths() -> list[str]:
    """Every GET route that answers with HTML.

    ``app.routes`` holds one opaque entry per included router, so a walk over
    it alone never sees an admin page.
    """
    found = []
    for route in iter_route_contexts(app.routes):
        if getattr(route, "response_class", None) is HTMLResponse and "GET" in route.methods:
            found.append(route.path)
    return found


def urls(*, fragments: bool) -> list[str]:
    """Every URL to sweep, ids unfilled; with *fragments*, the htmx answers too."""
    paths = [p for p in html_paths() if p not in FRAGMENTS]
    found = [p for p in paths if "{" not in p] + STATES
    for path in (p for p in paths if "{" in p):
        if path not in PARAMETRISED:
            msg = f"{path}: say which rows to sweep it with in PARAMETRISED (tests/a11y/pages.py)"
            raise LookupError(msg)
        found += PARAMETRISED[path]
    return found + (list(FRAGMENTS.values()) if fragments else [])
