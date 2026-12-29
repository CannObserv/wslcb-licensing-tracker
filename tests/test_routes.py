"""Tests for main public routes (/, /search).

Covers UI consistency requirements such as shared placeholder text
and dashboard section ordering.
Uses FastAPI TestClient with async queries_* functions mocked; no disk DB.
"""

import copy
import re
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from html.parser import HTMLParser
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
from bs4 import BeautifulSoup
from fastapi.testclient import TestClient

from wslcb_licensing_tracker.app import app, templates
from wslcb_licensing_tracker.config import ADMIN_DEV_EMAIL_ENV, ENABLE_PUBLIC_CSV_EXPORT_ENV
from wslcb_licensing_tracker.display import SUBTYPE_LABELS

# Autouse fixture: stamps app.state.engine for every test — routes read it
# without a lifespan (#155). Imported for its pytest side effect.
from ._support import _stamp_engine  # noqa: F401

# The canonical placeholder that both search inputs must display.
SEARCH_PLACEHOLDER = "Search business name, license #, location, applicant..."


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

# Template for an empty stats dict matching the exact shape of get_stats().
# _make_client copies this per call so tests can safely mutate their copy
# without bleeding state into other tests.
_EMPTY_STATS_TEMPLATE = {
    "total_records": 0,
    "new_application_count": 0,
    "approved_count": 0,
    "discontinued_count": 0,
    "date_range": (None, None),
    "unique_businesses": 0,
    "unique_licenses": 0,
    "unique_entities": 0,
    "last_scrape": None,
    "pipeline": {
        "total": 0,
        "pending": 0,
        "approved": 0,
        "discontinued": 0,
        "unknown": 0,
        "data_gap": 0,
    },
}

_EMPTY_FILTERS = {
    "section_types": [],
    "application_types": [],
    "endorsements": [],
    "states": [],
    "outcome_statuses": [],
    "regulated_substance": [],
}


def _async_db_ctx(mock_conn: AsyncMock):
    """Return an asynccontextmanager factory that yields mock_conn."""

    @asynccontextmanager
    async def _ctx(engine):
        yield mock_conn

    return _ctx


async def _async_empty_gen() -> AsyncGenerator[dict, None]:
    """Async generator that yields nothing (empty export cursor)."""
    return
    yield  # make it a generator


def _make_client(stats: dict | None = None, entity_result: dict | None = None):
    """Return a (client, patches) pair with async query functions mocked.

    ``stats`` defaults to a fresh copy of ``_EMPTY_STATS_TEMPLATE``;
    callers may pass a modified copy without affecting other tests.
    ``entity_result`` defaults to empty; pass ``{"entities": [...], "total": N}`` to
    populate the entities route.
    """
    if stats is None:
        stats = copy.copy(_EMPTY_STATS_TEMPLATE)
    if entity_result is None:
        entity_result = {"entities": [], "total": 0}

    mock_conn = AsyncMock()

    async def _get_stats(conn):
        return stats

    async def _search_records(conn, **kwargs):
        return [], 0

    async def _get_filter_options(conn):
        return copy.copy(_EMPTY_FILTERS)

    async def _get_cities_for_state(conn, state):
        return []

    async def _get_entities(conn, **kwargs):
        return entity_result

    # No create_engine_from_env / run_pending_migrations patches: a bare
    # TestClient(app) never drives the lifespan, so neither is ever called.
    # app.state.engine is stamped by the autouse _stamp_engine fixture.
    patches = (
        patch("wslcb_licensing_tracker.admin_auth._lookup_admin", return_value=None),
        patch("wslcb_licensing_tracker.app.get_db", side_effect=_async_db_ctx(mock_conn)),
        patch("wslcb_licensing_tracker.app.get_stats", new=_get_stats),
        patch("wslcb_licensing_tracker.app.search_records", new=_search_records),
        patch("wslcb_licensing_tracker.app.get_filter_options", new=_get_filter_options),
        patch("wslcb_licensing_tracker.app.get_cities_for_state", new=_get_cities_for_state),
        patch("wslcb_licensing_tracker.app.get_entities", new=_get_entities),
        patch("wslcb_licensing_tracker.api_routes.get_db", side_effect=_async_db_ctx(mock_conn)),
        patch(
            "wslcb_licensing_tracker.api_routes.export_records_cursor",
            return_value=_async_empty_gen(),
        ),
        patch("wslcb_licensing_tracker.api_routes.get_cities_for_state", new=_get_cities_for_state),
        patch("wslcb_licensing_tracker.api_routes.get_stats", new=_get_stats),
    )
    for p in patches:
        p.start()

    client = TestClient(app, raise_server_exceptions=True)
    return client, patches


def _party_patches(
    party: int | None = None,
    members: list | None = None,
    split: dict | None = None,
    tombstone: int | None = None,
) -> list:
    """Patches for the alias read paths (#263): not a variant, no members, by default."""
    return [
        patch(
            "wslcb_licensing_tracker.app.global_party", new_callable=AsyncMock, return_value=party
        ),
        patch(
            "wslcb_licensing_tracker.app.get_party_members",
            new_callable=AsyncMock,
            return_value=members or [],
        ),
        patch(
            "wslcb_licensing_tracker.app.split_banner", new_callable=AsyncMock, return_value=None
        ),
        patch(
            "wslcb_licensing_tracker.app.split_detail", new_callable=AsyncMock, return_value=split
        ),
        patch(
            "wslcb_licensing_tracker.app.tombstone_ids",
            new_callable=AsyncMock,
            return_value={tombstone} if tombstone is not None else set(),
        ),
        patch(
            "wslcb_licensing_tracker.app.records_naming",
            new_callable=AsyncMock,
            return_value=[1, 2, 3],
        ),
    ]


def _stop(patches):
    """Stop all patches returned by ``_make_client``."""
    for p in patches:
        p.stop()


def _html_section(html: str, start_comment: str, end_comment: str) -> str:
    """Return the HTML slice from *start_comment* up to (not including) *end_comment*.

    Both arguments must be present in *html*; raises ``ValueError`` otherwise.
    Used by layout tests to isolate a dashboard section by its HTML comment anchors.
    """
    start = html.index(start_comment)
    end = html.index(end_comment, start)
    return html[start:end]


def _card_tag(section: str, label: str) -> str:
    """Return the opening tag of the card element that directly wraps *label*.

    Walks backwards from the label text:
    1. Skips the inner label element (``<div`` or ``<span``) that contains the text.
    2. Finds the outer card wrapper (the ``<a`` or ``<div`` immediately before it).
    Returns the full opening tag string up to and including ``>``.
    """
    label_pos = section.index(label)
    # Step 1: find the inner label element opening tag
    inner_start = section.rindex("<div", 0, label_pos)
    # Step 2: find the outer card wrapper — could be <a or <div
    a_pos = section.rfind("<a ", 0, inner_start)
    div_pos = section.rfind("<div", 0, inner_start)
    card_start = max(a_pos, div_pos)
    card_end = section.index(">", card_start)
    return section[card_start : card_end + 1]


# ---------------------------------------------------------------------------
# Dashboard section-order test (#46)
# ---------------------------------------------------------------------------


class TestDashboardSectionOrder:
    """Dashboard sections must appear in the prescribed order (#46).

    Order: Search bar → Stats Cards → Application Pipeline → Last Scrape.
    We detect each section by its HTML comment anchor and assert that each
    anchor's position in the response body is strictly less than the next.
    The comment anchors are unconditional in the template so they are always
    present regardless of whether the pipeline / last-scrape data is populated.
    """

    # Canonical HTML comment anchors present in templates/index.html
    SEARCH = "<!-- Quick Search -->"
    STATS = "<!-- Stats Cards -->"
    PIPELINE = "<!-- Application Pipeline -->"
    LAST_SCRAPE = "<!-- Last Scrape Info -->"

    def _positions(self, html: str) -> dict:
        """Return byte positions of each section anchor, with clear failures."""
        result = {}
        for key, anchor in [
            ("search", self.SEARCH),
            ("stats", self.STATS),
            ("pipeline", self.PIPELINE),
            ("last_scrape", self.LAST_SCRAPE),
        ]:
            assert anchor in html, f"Section anchor missing from dashboard HTML: {anchor!r}"
            result[key] = html.index(anchor)
        return result

    def test_section_order(self):
        """Search → Stats → Application Pipeline → Last Scrape."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            pos = self._positions(resp.text)
            assert pos["search"] < pos["stats"], "Search bar must appear before Stats Cards"
            assert pos["stats"] < pos["pipeline"], (
                "Stats Cards must appear before Application Pipeline"
            )
            assert pos["pipeline"] < pos["last_scrape"], (
                "Application Pipeline must appear before Last Scrape"
            )
        finally:
            _stop(patches)


# ---------------------------------------------------------------------------
# Placeholder consistency tests (#45)
# ---------------------------------------------------------------------------


class TestSearchPlaceholder:
    """Both the Dashboard and the Search screen must show identical placeholder text."""

    def test_dashboard_search_placeholder(self):
        """The landing page (/) uses the canonical search placeholder."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            assert SEARCH_PLACEHOLDER in resp.text, (
                f"Dashboard placeholder mismatch.\n"
                f"Expected: {SEARCH_PLACEHOLDER!r}\n"
                f"Found: {[ln for ln in resp.text.splitlines() if 'placeholder' in ln.lower()]}"
            )
        finally:
            _stop(patches)

    def test_search_screen_placeholder(self):
        """The search results page (/search) uses the canonical search placeholder."""
        client, patches = _make_client()
        try:
            resp = client.get("/search")
            assert resp.status_code == 200
            assert SEARCH_PLACEHOLDER in resp.text, (
                f"Search screen placeholder mismatch.\n"
                f"Expected: {SEARCH_PLACEHOLDER!r}\n"
                f"Found: {[ln for ln in resp.text.splitlines() if 'placeholder' in ln.lower()]}"
            )
        finally:
            _stop(patches)


# ---------------------------------------------------------------------------
# Quick Search button wrapping (#47)
# ---------------------------------------------------------------------------


class TestQuickSearchButtonWrapping:
    """Quick Search form must allow the button to wrap on narrow viewports (#47).

    On mobile portrait the button was overflowing the card's right border
    because the form used ``flex`` without ``flex-wrap``.  The fix is to add
    ``flex-wrap`` to the form and ``ml-auto`` to the button so it drops to
    the next line and stays right-aligned on small screens.
    """

    def test_form_has_flex_wrap(self):
        """The Quick Search form element must carry the flex-wrap class."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            assert "flex-wrap" in resp.text, (
                "Quick Search form is missing 'flex-wrap'; "
                "the Search button will overflow on narrow mobile viewports."
            )
        finally:
            _stop(patches)

    def test_button_has_ml_auto(self):
        """The Search button must carry ml-auto so it sits at the right on a new line."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            form_html = _html_section(resp.text, "<!-- Quick Search -->", "<!-- Stats Cards -->")
            assert 'type="submit"' in form_html, "Submit button not found in Quick Search form"
            button_line_start = form_html.index('type="submit"')
            tag_start = form_html.rindex("<button", 0, button_line_start)
            tag_end = form_html.index(">", button_line_start) + 1
            button_tag = form_html[tag_start:tag_end]
            assert "ml-auto" in button_tag, (
                f"Search button tag is missing 'ml-auto'; "
                f"button will not right-align when it wraps to a new line.\n"
                f"Button tag: {button_tag!r}"
            )
        finally:
            _stop(patches)


# ---------------------------------------------------------------------------
# Stats Cards mobile 2-per-row layout (#48)
# ---------------------------------------------------------------------------


class TestStatCardsMobileLayout:
    """Stat card grids must use grid-cols-2 at mobile so cards appear 2-per-row (#48).

    Before this fix both grids used grid-cols-1 at mobile, making every card
    full-width.  The fix is to add ``flex-wrap`` to the form and ``ml-auto`` to
    the button so it drops to the next line and stays right-aligned on small screens.
    The Date Range card is the sole exception: it must span both columns at mobile
    (col-span-2) to accommodate its wider text, then revert to a single column at
    md+ (md:col-span-1).
    """

    def test_stats_cards_grid_has_grid_cols_2(self):
        """The Stats Cards outer grid must carry grid-cols-2 for mobile 2-per-row."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(resp.text, "<!-- Stats Cards -->", "<!-- Additional Stats -->")
            first_div_end = section.index(">", section.index("<div"))
            grid_div = section[section.index("<div") : first_div_end + 1]
            assert "grid-cols-2" in grid_div, (
                f"Stats Cards grid is missing 'grid-cols-2'; "
                f"cards will be full-width on mobile.\nGrid div: {grid_div!r}"
            )
        finally:
            _stop(patches)

    def test_additional_stats_grid_has_grid_cols_2(self):
        """The Additional Stats outer grid must carry grid-cols-2 for mobile 2-per-row."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(
                resp.text, "<!-- Additional Stats -->", "<!-- Application Pipeline -->"
            )
            first_div_end = section.index(">", section.index("<div"))
            grid_div = section[section.index("<div") : first_div_end + 1]
            assert "grid-cols-2" in grid_div, (
                f"Additional Stats grid is missing 'grid-cols-2'; "
                f"cards will be full-width on mobile.\nGrid div: {grid_div!r}"
            )
        finally:
            _stop(patches)

    def test_date_range_card_col_span_2(self):
        """The Date Range card must have col-span-2 so it is full-width on mobile."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(
                resp.text, "<!-- Additional Stats -->", "<!-- Application Pipeline -->"
            )
            card_div = _card_tag(section, "Date Range")
            assert "col-span-2" in card_div, (
                f"Date Range card is missing 'col-span-2'; "
                f"it will be half-width on mobile instead of full-width.\n"
                f"Card div: {card_div!r}"
            )
        finally:
            _stop(patches)

    def test_date_range_card_md_col_span_1(self):
        """The Date Range card must reset to md:col-span-1 at tablet/desktop."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(
                resp.text, "<!-- Additional Stats -->", "<!-- Application Pipeline -->"
            )
            card_div = _card_tag(section, "Date Range")
            assert "md:col-span-1" in card_div, (
                f"Date Range card is missing 'md:col-span-1'; "
                f"it will span 2 columns on tablet/desktop as well.\n"
                f"Card div: {card_div!r}"
            )
        finally:
            _stop(patches)


# ---------------------------------------------------------------------------
# Stat cards as linked anchors (#49)
# ---------------------------------------------------------------------------


class TestStatCardLinks:
    """Primary stat cards must be <a> anchors linking to search results (#49).

    Each card in Stats Cards and most Additional Stats cards should be rendered
    as a block <a> element, matching the Application Outcomes pattern.
    Exceptions that must NOT be links:
    - Date Range — static informational text.
    - Unique Entities — pending /entities landing page (#50).
    """

    # (label_text, expected_href) for every linked Stats Card.
    STATS_CARD_LINKS = [
        ("Total Records", "/search"),
        ("New Applications", "/search?section_type=new_application"),
        ("Approved", "/search?section_type=approved"),
        ("Discontinued", "/search?section_type=discontinued"),
    ]

    # (label_text, expected_href) for linked Additional Stats cards.
    ADDITIONAL_CARD_LINKS = [
        ("Unique Businesses", "/search"),
        ("Unique Licenses", "/search"),
    ]

    def test_stats_cards_are_links(self):
        """Every Stats Card (Total Records / New Apps / Approved / Discontinued) must be an <a>."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(resp.text, "<!-- Stats Cards -->", "<!-- Additional Stats -->")
            for label, href in self.STATS_CARD_LINKS:
                tag = _card_tag(section, label)
                assert tag.startswith("<a "), (
                    f"Stats Card '{label}' outer wrapper is not an <a> tag.\nTag: {tag!r}"
                )
                assert f'href="{href}"' in tag, (
                    f"Stats Card '{label}' has wrong or missing href.\n"
                    f'Expected href="{href}"\nTag: {tag!r}'
                )
        finally:
            _stop(patches)

    def test_additional_stats_cards_are_links(self):
        """Unique Businesses and Unique Licenses cards must be <a> links."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(
                resp.text, "<!-- Additional Stats -->", "<!-- Application Pipeline -->"
            )
            for label, href in self.ADDITIONAL_CARD_LINKS:
                tag = _card_tag(section, label)
                assert tag.startswith("<a "), (
                    f"Additional Stats card '{label}' outer wrapper is not an <a> tag.\n"
                    f"Tag: {tag!r}"
                )
                assert f'href="{href}"' in tag, (
                    f"Additional Stats card '{label}' has wrong or missing href.\n"
                    f'Expected href="{href}"\nTag: {tag!r}'
                )
        finally:
            _stop(patches)

    def test_date_range_card_is_not_a_link(self):
        """The Date Range card carries static text and must not be wrapped in an <a>."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(
                resp.text, "<!-- Additional Stats -->", "<!-- Application Pipeline -->"
            )
            tag = _card_tag(section, "Date Range")
            assert not tag.startswith("<a "), (
                f"Date Range card should NOT be a link but its outer wrapper is an <a>.\n"
                f"Tag: {tag!r}"
            )
        finally:
            _stop(patches)

    def test_unique_entities_card_links_to_entities(self):
        """Unique Entities card links to /entities (#50)."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(
                resp.text, "<!-- Additional Stats -->", "<!-- Application Pipeline -->"
            )
            tag = _card_tag(section, "Unique Entities")
            assert tag.startswith("<a "), (
                f"Unique Entities card should be an <a> link to /entities.\nTag: {tag!r}"
            )
            assert 'href="/entities"' in tag, (
                f"Unique Entities card href should be /entities.\nTag: {tag!r}"
            )
        finally:
            _stop(patches)


class TestAdditionalNamesNotice:
    """Detail page shows the additional-names notice when has_additional_names=1."""

    def _make_record_dict(self, record_id, has_flag, applicants="NOTICE TEST LLC"):
        return {
            "id": record_id,
            "section_type": "new_application",
            "record_date": "2025-06-01",
            "business_name": "NOTICE TEST LLC",
            "business_location": "",
            "applicants": applicants,
            "license_type": "CANNABIS RETAILER",
            "application_type": "RENEWAL",
            "license_number": "NTF001",
            "contact_phone": "",
            "city": "",
            "state": "WA",
            "zip_code": "",
            "has_additional_names": 1 if has_flag else 0,
            "endorsements": [],
            "entities": [],
            "outcome_status": None,
            "previous_business_name": "",
            "previous_applicants": "",
            "previous_business_location": "",
            "previous_city": "",
            "previous_state": "",
            "previous_zip_code": "",
            "location_id": None,
            "previous_location_id": None,
            "resolved_endorsements": "",
        }

    def _make_client_for_record(self, record_dict):
        """Return a (client, patches) pair with get_record_by_id mocked."""
        mock_conn = AsyncMock()

        async def _get_record_by_id(conn, record_id):
            return record_dict

        async def _get_related_records(conn, record):
            return []

        async def _hydrate_records(conn, rows):
            return rows

        async def _get_record_sources(conn, record_id):
            return []

        async def _get_record_link(conn, record_id):
            return None

        async def _get_reverse_link_info(conn, record):
            return None

        def _get_outcome_status(record, link):
            return {"status": None}

        @asynccontextmanager
        async def _db_ctx(eng):
            yield mock_conn

        # No create_engine_from_env / run_pending_migrations patches: a bare
        # TestClient(app) never drives the lifespan, so neither is ever called.
        # app.state.engine is stamped by the autouse _stamp_engine fixture.
        patches = (
            patch("wslcb_licensing_tracker.admin_auth._lookup_admin", return_value=None),
            patch("wslcb_licensing_tracker.app.get_db", side_effect=_db_ctx),
            patch("wslcb_licensing_tracker.app.get_record_by_id", new=_get_record_by_id),
            patch("wslcb_licensing_tracker.app.get_related_records", new=_get_related_records),
            patch("wslcb_licensing_tracker.app.hydrate_records", new=_hydrate_records),
            patch("wslcb_licensing_tracker.app.get_record_sources", new=_get_record_sources),
            patch("wslcb_licensing_tracker.app.get_record_link", new=_get_record_link),
            patch("wslcb_licensing_tracker.app.get_reverse_link_info", new=_get_reverse_link_info),
            patch("wslcb_licensing_tracker.app.get_outcome_status", new=_get_outcome_status),
        )
        for p in patches:
            p.start()

        client = TestClient(app, raise_server_exceptions=True)
        return client, patches

    def test_notice_shown_when_flag_is_set(self):
        record = self._make_record_dict(
            1, has_flag=True, applicants="NOTICE TEST LLC; JANE DOE; BOB SMITH"
        )
        client, patches = self._make_client_for_record(record)
        try:
            resp = client.get("/record/1")
            assert resp.status_code == 200
            assert "additional entities may be on file" in resp.text
        finally:
            _stop(patches)

    def test_chip_links_to_the_party_and_shows_every_spelling(self):
        """#263: one chip per party, printed spellings joined, linked to the party."""
        record = self._make_record_dict(3, has_flag=False)
        record["entities"] = {
            "applicant": [
                {
                    "id": 80,
                    "name": "RANDAL ANDERSON / RANDAL JUAN ANDERSON",
                    "names": ["RANDAL ANDERSON", "RANDAL JUAN ANDERSON"],
                    "entity_ids": [81, 80],
                }
            ],
            "previous_applicant": [],
        }
        client, patches = self._make_client_for_record(record)
        try:
            body = client.get("/record/3").text
            assert body.count('href="/entity/80"') == 1
            assert "RANDAL ANDERSON / RANDAL JUAN ANDERSON" in body
            assert 'href="/entity/81"' not in body
        finally:
            _stop(patches)

    def test_couple_chip_links_its_members(self):
        """#269: a split couple's chip keeps the printed name and links each member."""
        record = self._make_record_dict(3, has_flag=False)
        record["entities"] = {
            "applicant": [
                {
                    "id": 13439,
                    "name": "TREVOR & JAYNE BLACKWELL",
                    "names": ["TREVOR & JAYNE BLACKWELL"],
                    "entity_ids": [13439],
                    "members": [
                        {"id": 13440, "name": "TREVOR EUGENE BLACKWELL"},
                        {"id": 13436, "name": "JAYNE MARIE BLACKWELL"},
                    ],
                }
            ],
            "previous_applicant": [],
        }
        client, patches = self._make_client_for_record(record)
        try:
            body = client.get("/record/3").text
            assert "TREVOR &amp; JAYNE BLACKWELL" in body
            assert 'data-testid="couple-members"' in body
            assert 'href="/entity/13440"' in body
            assert 'href="/entity/13436"' in body
        finally:
            _stop(patches)

    def test_notice_absent_when_flag_not_set(self):
        record = self._make_record_dict(
            2, has_flag=False, applicants="NOTICE TEST LLC; JANE DOE; BOB SMITH"
        )
        client, patches = self._make_client_for_record(record)
        try:
            resp = client.get("/record/2")
            assert resp.status_code == 200
            assert "additional entities may be on file" not in resp.text
        finally:
            _stop(patches)

    def test_notice_shown_when_flag_set_and_no_entities(self):
        """Notice still appears via fallback branch when entities list is empty."""
        record = self._make_record_dict(3, has_flag=True, applicants="NOTICE TEST LLC")
        client, patches = self._make_client_for_record(record)
        try:
            resp = client.get("/record/3")
            assert resp.status_code == 200
            assert "additional entities may be on file" in resp.text
        finally:
            _stop(patches)


class TestExportCsvRoute:
    """Tests for GET /api/v1/export — streaming CSV export, open to everyone (#377)."""

    @pytest.fixture(autouse=True)
    def _public(self, monkeypatch):
        monkeypatch.setenv(ENABLE_PUBLIC_CSV_EXPORT_ENV, "true")

    def test_empty_export_returns_csv_with_header_only(self):
        """An export with no matching records returns a valid CSV with only the header row."""
        client, patches = _make_client()
        try:
            resp = client.get("/api/v1/export?section_type=approved")
            assert resp.status_code == 200
            assert resp.headers["content-type"].startswith("text/csv")
            lines = [l for l in resp.text.splitlines() if l.strip()]
            assert len(lines) == 1  # header only
            assert "section_type" in lines[0]
            assert "record_date" in lines[0]
        finally:
            _stop(patches)

    def test_export_content_disposition(self):
        """The Content-Disposition header indicates a CSV attachment."""
        client, patches = _make_client()
        try:
            resp = client.get("/api/v1/export")
            assert "attachment" in resp.headers["content-disposition"]
            assert "wslcb_records.csv" in resp.headers["content-disposition"]
        finally:
            _stop(patches)


class TestExportLink:
    """The link shows to whoever the endpoint would answer (#377)."""

    ADMIN = {"id": 1, "email": "admin@example.org", "role": "admin"}

    @pytest.mark.parametrize("hx", [False, True], ids=["page", "partial"])
    @pytest.mark.parametrize(
        ("public", "admin", "shown"),
        [(False, None, False), (False, ADMIN, True), (True, None, True)],
        ids=["off", "off-admin", "on"],
    )
    def test_shown_only_to_who_may_export(self, monkeypatch, public, admin, shown, hx):
        if public:
            monkeypatch.setenv(ENABLE_PUBLIC_CSV_EXPORT_ENV, "true")
        client, patches = _make_client()
        headers = {"X-Forwarded-Proto": "https", "X-ExeDev-Email": "someone@example.org"}
        if hx:
            headers["HX-Request"] = "true"
        try:
            with (
                patch(
                    "wslcb_licensing_tracker.admin_auth._lookup_admin",
                    new=AsyncMock(return_value=admin and dict(admin)),
                ),
                patch(
                    "wslcb_licensing_tracker.app.search_records",
                    new=AsyncMock(return_value=([], 1)),
                ),
            ):
                resp = client.get("/search?q=cafe&endorsement=A&endorsement=B", headers=headers)
        finally:
            _stop(patches)
        assert resp.status_code == 200
        assert ("Export CSV" in resp.text) is shown
        link = 'href="/api/v1/export?q=cafe&amp;'
        assert (link in resp.text) is shown
        assert ("/api/v1/export" in resp.text) is shown


class TestEntitiesRoute:
    """Tests for GET /entities landing page."""

    _ALICE = {"id": 1, "name": "ALICE JONES", "entity_type": "person", "record_count": 1}
    _BOB = {"id": 2, "name": "BOB SMITH", "entity_type": "person", "record_count": 1}
    _ACME = {"id": 3, "name": "ACME HOLDINGS LLC", "entity_type": "organization", "record_count": 1}

    def test_entities_page_renders(self):
        """GET /entities returns 200 with entity list."""
        entity_result = {
            "entities": [self._ALICE, self._BOB, self._ACME],
            "total": 3,
        }
        client, patches = _make_client(entity_result=entity_result)
        try:
            resp = client.get("/entities")
            assert resp.status_code == 200
            assert "ALICE JONES" in resp.text
            assert "BOB SMITH" in resp.text
            assert "ACME HOLDINGS LLC" in resp.text
        finally:
            _stop(patches)

    def test_entities_page_has_title(self):
        """GET /entities page has an Entities heading."""
        client, patches = _make_client()
        try:
            resp = client.get("/entities")
            assert resp.status_code == 200
            assert "Entities" in resp.text
        finally:
            _stop(patches)

    def test_htmx_returns_partial(self):
        """HX-Request header returns partial HTML without base layout."""
        entity_result = {"entities": [self._ALICE], "total": 1}
        client, patches = _make_client(entity_result=entity_result)
        try:
            resp = client.get("/entities", headers={"HX-Request": "true"})
            assert resp.status_code == 200
            # Partial should not include the full page chrome
            assert "<html" not in resp.text
            assert "ALICE JONES" in resp.text
        finally:
            _stop(patches)

    def test_search_filter(self):
        """?q= passes q arg to get_entities; route returns whatever it returns."""
        entity_result = {"entities": [self._ALICE], "total": 1}
        client, patches = _make_client(entity_result=entity_result)
        try:
            resp = client.get("/entities?q=alice", headers={"HX-Request": "true"})
            assert resp.status_code == 200
            assert "ALICE JONES" in resp.text
        finally:
            _stop(patches)

    def test_type_filter(self):
        """?type=organization passes entity_type arg; route returns whatever it returns."""
        entity_result = {"entities": [self._ACME], "total": 1}
        client, patches = _make_client(entity_result=entity_result)
        try:
            resp = client.get("/entities?type=organization", headers={"HX-Request": "true"})
            assert resp.status_code == 200
            assert "ACME HOLDINGS LLC" in resp.text
        finally:
            _stop(patches)

    def test_entities_link_to_detail(self):
        """Each entity row links to /entity/{id}."""
        entity_result = {"entities": [self._ALICE], "total": 1}
        client, patches = _make_client(entity_result=entity_result)
        try:
            resp = client.get("/entities")
            assert resp.status_code == 200
            assert "/entity/" in resp.text
        finally:
            _stop(patches)


class TestEntitySubtypeAndBadges:
    """Public subtype filter and provenance badges (#209)."""

    _TRUST = {
        "id": 4,
        "name": "SMITH FAMILY TRUST",
        "entity_type": "organization",
        "entity_subtype": "trust",
        "classification_source": "manual",
        "record_count": 2,
        "jev_confidence": 0.88,
        "jev_subtype": "business",
    }
    _TRIBE = {
        "id": 5,
        "name": "LOWER ELWHA TRIBE",
        "entity_type": "organization",
        "entity_subtype": "tribe",
        "classification_source": "jev",
        "record_count": 1,
        "jev_confidence": 0.92,
        "jev_subtype": "government",
    }

    def _list(self, url: str, *, total: int = 2, htmx: bool = False):
        client, patches = _make_client()
        spy = AsyncMock(return_value={"entities": [self._TRUST, self._TRIBE], "total": total})
        extra = patch("wslcb_licensing_tracker.app.get_entities", new=spy)
        extra.start()
        try:
            headers = {"HX-Request": "true"} if htmx else {}
            return client.get(url, headers=headers), spy
        finally:
            extra.stop()
            _stop(patches)

    def test_entities_route_passes_subtype(self):
        resp, spy = self._list("/entities?type=organization&subtype=trust")
        assert resp.status_code == 200
        assert spy.await_args.kwargs["entity_subtype"] == "trust"

        resp, spy = self._list("/entities?subtype=bogus")
        assert resp.status_code == 200
        assert spy.await_args.kwargs["entity_subtype"] is None
        assert "bogus" not in resp.text

    def test_list_shows_subtype_label_and_badge(self):
        resp, _ = self._list("/entities")
        body = resp.text
        for text in ("Trust", "Tribe", "Reviewed", "AI · 92%"):
            assert text in body, text
        assert "subtype from name-pattern rules" in body

    def test_links_keep_the_subtype(self):
        resp, _ = self._list("/entities?type=organization&subtype=tribe&sort=name", total=120)
        body = resp.text
        assert '<input type="hidden" name="subtype" value="tribe"' in body
        # Sort links and pagination carry the filter.
        assert "type=organization&amp;subtype=tribe&amp;sort=count" in body
        assert "type=organization&amp;subtype=tribe&amp;sort=name&page=2" in body
        # Organizations keeps it; People and All clear it (subtype is org-only).
        assert 'href="/entities?sort=name&amp;type=organization&amp;subtype=tribe"' in body
        assert 'href="/entities?sort=name&amp;type=person"' in body
        assert 'href="/entities?sort=name"' in body
        assert 'href="/entities?sort=name&amp;type=organization"' in body  # "All kinds"

    def test_htmx_partial_keeps_the_subtype(self):
        resp, spy = self._list("/entities?type=organization&subtype=tribe", total=120, htmx=True)
        assert "<html" not in resp.text
        assert spy.await_args.kwargs["entity_subtype"] == "tribe"
        assert "type=organization&amp;subtype=tribe&amp;sort=count&page=2" in resp.text

    def _detail(self, entity: dict):
        client, patches = _make_client()
        extra = [
            patch(
                "wslcb_licensing_tracker.app.get_entity_by_id",
                new_callable=AsyncMock,
                return_value=dict(entity, created_at=None),
            ),
            patch(
                "wslcb_licensing_tracker.app.get_entity_records",
                new_callable=AsyncMock,
                return_value=[],
            ),
            *_party_patches(),
        ]
        for p in extra:
            p.start()
        try:
            return client.get(f"/entity/{entity['id']}")
        finally:
            for p in extra:
                p.stop()
            _stop(patches)

    def test_entity_page_shows_subtype_and_badge(self):
        body = self._detail(self._TRUST).text
        assert "Trust" in body
        assert "Reviewed" in body
        assert "Reviewed by an operator" in body

    def test_entity_page_untyped_matches_list(self):
        untyped = {
            "id": 6,
            "name": "SEE ATTACHED",
            "entity_type": "",
            "entity_subtype": None,
            "classification_source": "regex",
        }
        body = self._detail(untyped).text
        assert "Unknown" in body
        assert "Rules" in body

    def test_public_pages_are_vendor_neutral(self, monkeypatch):
        monkeypatch.delenv(ADMIN_DEV_EMAIL_ENV, raising=False)
        pages = [
            self._list("/entities")[0].text,
            self._list("/entities", htmx=True)[0].text,
            self._detail(self._TRIBE).text,
            self._detail(self._TRUST).text,
        ]
        assert "AI · 92%" in pages[2]
        for body in pages:
            for banned in ("Jev", "jev", "TypeSafe", "typesafe"):
                assert banned not in body, banned


# ---------------------------------------------------------------------------
# /entities live-search filter links (#215)
# ---------------------------------------------------------------------------


class _FilterScan(HTMLParser):
    """Collect /entities links and hidden inputs, keyed by their filter region.

    A region is an element whose id is in ``_REGIONS``; ``oob`` records each
    region's ``hx-swap-oob`` attribute (None when absent).
    """

    _REGIONS = ("filter-form", "entities-sort", "entities-kinds")
    _VOID = ("input", "br", "img", "hr", "meta", "link")

    def __init__(self) -> None:
        super().__init__()
        self.oob: dict[str, str | None] = {}
        self.links: dict[str, list[dict[str, str]]] = {}
        self.hidden: dict[str, dict[str, str]] = {}
        self.ids: list[str] = []
        self.q_inputs = 0
        self._region: str | None = None
        self._depth = 0

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if "id" in a:
            self.ids.append(a["id"])
        if tag == "input" and a.get("name") == "q":
            self.q_inputs += 1
        if self._region is None and a.get("id") in self._REGIONS:
            self._region, self._depth = a["id"], 0
            self.oob[self._region] = a.get("hx-swap-oob")
            self.links.setdefault(self._region, [])
            self.hidden.setdefault(self._region, {})
        if self._region is None:
            return
        if tag == "a" and a.get("href", "").startswith("/entities?"):
            qs = parse_qs(urlsplit(a["href"]).query)
            self.links[self._region].append({k: v[0] for k, v in qs.items()})
        if tag == "input" and a.get("type") == "hidden":
            self.hidden[self._region][a["name"]] = a.get("value", "")
        if tag not in self._VOID:
            self._depth += 1

    def handle_endtag(self, tag):
        if self._region is None or tag in self._VOID:
            return
        self._depth -= 1
        if self._depth == 0:
            self._region = None


class TestEntitiesLiveSearchFilters:
    """A live search re-renders the filter links with the typed q (#215)."""

    _URL = "/entities?q=lodge&type=organization&subtype=tribe&sort=name"

    def _scan(self, url: str, *, htmx: bool) -> _FilterScan:
        client, patches = _make_client(entity_result={"entities": [], "total": 0})
        try:
            headers = {"HX-Request": "true"} if htmx else {}
            resp = client.get(url, headers=headers)
        finally:
            _stop(patches)
        assert resp.status_code == 200
        scan = _FilterScan()
        scan.feed(resp.text)
        return scan

    def _expected(self) -> dict[str, list[dict[str, str]]]:
        base = {"q": "lodge", "sort": "name"}
        org = {**base, "type": "organization"}
        return {
            "filter-form": [base, {**base, "type": "person"}, {**org, "subtype": "tribe"}],
            "entities-sort": [
                {"q": "lodge", "type": "organization", "subtype": "tribe", "sort": s}
                for s in ("count", "name")
            ],
            "entities-kinds": [org] + [{**org, "subtype": v} for v in SUBTYPE_LABELS],
        }

    def test_htmx_partial_swaps_every_filter_link_out_of_band(self):
        scan = self._scan(self._URL, htmx=True)
        assert scan.oob == dict.fromkeys(_FilterScan._REGIONS, "true")
        assert scan.links == self._expected()
        assert scan.hidden["filter-form"] == {
            "type": "organization",
            "subtype": "tribe",
            "sort": "name",
        }

    def test_htmx_partial_never_swaps_the_search_input(self):
        """Replacing the input mid-typing would drop focus and the caret."""
        assert self._scan(self._URL, htmx=True).q_inputs == 0

    def test_htmx_partial_keeps_an_empty_kind_target(self):
        """The kind row is hidden off organizations; its OOB target is not."""
        scan = self._scan("/entities?q=lodge&type=person", htmx=True)
        assert scan.oob["entities-kinds"] == "true"
        assert scan.links["entities-kinds"] == []
        carried = scan.links["filter-form"] + scan.links["entities-sort"]
        assert len(carried) == 5
        assert all(link["q"] == "lodge" for link in carried)
        assert scan.hidden["filter-form"] == {"type": "person", "subtype": "", "sort": "count"}

    def test_full_page_renders_the_same_links_without_oob(self):
        """No-JS path: plain hrefs on a full load, each region once."""
        scan = self._scan(self._URL, htmx=False)
        assert scan.oob == dict.fromkeys(_FilterScan._REGIONS)
        assert scan.links == self._expected()
        assert scan.q_inputs == 1
        for region in _FilterScan._REGIONS:
            assert scan.ids.count(region) == 1, region

    def test_search_input_targets_exist(self):
        """The input's hx-include carries type/subtype/sort; a renamed id would drop them."""
        client, patches = _make_client()
        try:
            body = client.get(self._URL).text
        finally:
            _stop(patches)
        tag = re.search(r'<input[^>]*name="q"[^>]*>', body, re.DOTALL).group(0)
        refs = dict(re.findall(r'(hx-target|hx-include|hx-indicator)="#([\w-]+)"', tag))
        assert set(refs) == {"hx-target", "hx-include", "hx-indicator"}
        scan = _FilterScan()
        scan.feed(body)
        for attr, ref in refs.items():
            assert scan.ids.count(ref) == 1, (attr, ref)
        assert refs["hx-include"] == "filter-form"
        assert set(scan.hidden["filter-form"]) == {"type", "subtype", "sort"}

    def test_full_page_keeps_the_kind_wrapper_when_hidden(self):
        scan = self._scan("/entities?q=lodge", htmx=False)
        assert scan.ids.count("entities-kinds") == 1
        assert scan.links["entities-kinds"] == []


class TestDashboardEntitiesLink:
    """Dashboard Unique Entities card links to /entities after #50 is built."""

    def test_unique_entities_card_is_a_link(self):
        """Unique Entities stat card must be an <a> linking to /entities."""
        client, patches = _make_client()
        try:
            resp = client.get("/")
            assert resp.status_code == 200
            section = _html_section(
                resp.text, "<!-- Additional Stats -->", "<!-- Application Pipeline -->"
            )
            tag = _card_tag(section, "Unique Entities")
            assert tag.startswith("<a "), (
                f"Unique Entities card should be an <a> link to /entities.\nTag: {tag!r}"
            )
            assert 'href="/entities"' in tag, (
                f"Unique Entities card href should be /entities.\nTag: {tag!r}"
            )
        finally:
            _stop(patches)


# ---------------------------------------------------------------------------
# Entity page admin classification panel (#208)
# ---------------------------------------------------------------------------


class TestEntityAdminPanel:
    """The classification panel renders for admins only."""

    _ENTITY = {
        "id": 7,
        "name": "HOPE HOUSE",
        "entity_type": "person",
        "entity_subtype": None,
        "classification_source": "manual",
        "created_at": None,
    }
    _ROW = {
        "entity_type": "organization",
        "entity_subtype": "nonprofit",
        "confidence": 0.55,
        "model": "jev-1.14.0",
        "created_at": None,
        "created_by": None,
        "note": None,
        "ignored_at": None,
    }
    _DETAIL = {
        "resolved": {
            "entity_type": "person",
            "entity_subtype": None,
            "classification_source": "manual",
        },
        "current": {
            "jev": {**_ROW, "id": 2, "source": "jev"},
            "regex": {
                **_ROW,
                "id": 1,
                "source": "regex",
                "entity_type": "person",
                "entity_subtype": None,
                "confidence": None,
                "model": "regex-1",
            },
            "manual": {
                **_ROW,
                "id": 3,
                "source": "manual",
                "entity_type": "person",
                "entity_subtype": None,
                "confidence": None,
                "model": None,
                "created_by": "admin@example.com",
                "note": "checked by hand",
            },
        },
        "history": [],
        "open_flags": [{"id": 1, "reason": "second look", "flagged_by": "x@y", "created_at": None}],
    }

    _LINKS = {"outgoing": [], "incoming": [], "dismissals": [], "licences": [], "in_manual": False}

    def _get(  # noqa: PLR0913
        self,
        *,
        admin: bool,
        monkeypatch,
        jev_enabled: bool = False,
        url: str = "/entity/7",
        party: int | None = None,
        split: dict | None = None,
        tombstone: int | None = None,
    ):
        monkeypatch.delenv(ADMIN_DEV_EMAIL_ENV, raising=False)
        env = "CO_WSLCB_LICENSING_TRACKER_ENABLE_JEV_CLASSIFICATION"
        if jev_enabled:
            monkeypatch.setenv(env, "true")
        else:
            monkeypatch.delenv(env, raising=False)
        client, patches = _make_client()
        detail = AsyncMock(return_value=self._DETAIL)
        extra = [
            patch(
                "wslcb_licensing_tracker.app.get_entity_by_id",
                new_callable=AsyncMock,
                return_value=dict(self._ENTITY),
            ),
            patch(
                "wslcb_licensing_tracker.app.get_entity_records",
                new_callable=AsyncMock,
                return_value=[],
            ),
            *_party_patches(party, split=split, tombstone=tombstone),
            patch("wslcb_licensing_tracker.app.classification_detail", new=detail),
            patch(
                "wslcb_licensing_tracker.app.links_detail",
                new_callable=AsyncMock,
                return_value=self._LINKS,
            ),
        ]
        if admin:
            extra.append(
                patch(
                    "wslcb_licensing_tracker.admin_auth._lookup_admin",
                    return_value={"id": 1, "email": "admin@example.com", "role": "admin"},
                )
            )
        for p in extra:
            p.start()
        try:
            headers = {"X-ExeDev-Email": "admin@example.com"} if admin else {}
            return client.get(url, headers=headers, follow_redirects=False), detail
        finally:
            for p in extra:
                p.stop()
            _stop(patches)

    def test_tombstone_404_for_public_banner_for_admin(self, monkeypatch):
        """#261: an operator-confirmed non-name has no public page; an admin can clear it."""
        resp, detail = self._get(admin=False, monkeypatch=monkeypatch, tombstone=7)
        assert resp.status_code == 404
        assert "HOPE HOUSE" not in resp.text
        detail.assert_not_awaited()

        resp, detail = self._get(admin=True, monkeypatch=monkeypatch, tombstone=7)
        assert resp.status_code == 200
        body = resp.text
        assert 'data-testid="tombstone-banner"' in body
        assert "3 records print this name" in body
        assert "Clear manual override" in body

        resp, _ = self._get(admin=True, monkeypatch=monkeypatch)
        assert 'data-testid="tombstone-banner"' not in resp.text

    def test_entity_page_admin_panel_for_admin_only(self, monkeypatch):
        resp, detail = self._get(admin=True, monkeypatch=monkeypatch)
        assert resp.status_code == 200
        body = resp.text
        for text in (
            "Set classification",
            "jev-1.14.0",
            "regex-1",
            "55%",
            "checked by hand",
            "second look",
            "Flag for review",
            "Clear manual override",
            'action="/admin/entities/7/classify"',
            'action="/admin/entities/7/not-a-name"',
            'value="/entity/7"',
        ):
            assert text in body, text
        assert "Re-classify with Jev" not in body  # flag off
        detail.assert_awaited_once()

        resp, detail = self._get(admin=False, monkeypatch=monkeypatch)
        assert resp.status_code == 200
        assert "Set classification" not in resp.text
        assert "jev-1.14.0" not in resp.text
        detail.assert_not_awaited()

    def test_split_panel_for_admins_on_a_couple(self, monkeypatch):
        """#269: the entity page carries the split panel, open for a couple-shaped name."""
        split = {
            "entity_id": 7,
            "name": "HOPE & JOY HOUSE",
            "entity_type": "person",
            "couple_shaped": True,
            "verdict": {
                "verdict": "split",
                "members": ["HOPE HOUSE", "JOY HOUSE"],
                "created_by": "admin@example.com",
                "created_at": None,
                "note": None,
            },
            "records": [],
            "truncated": True,
            "prefill": None,
            "fields": ["HOPE HOUSE", "JOY HOUSE"],
            "picks": [],
            "known": {},
        }
        body = self._get(admin=True, monkeypatch=monkeypatch, split=split)[0].text
        assert 'data-testid="split-panel"' in body
        assert "Possibly cut off" in body
        assert 'action="/admin/entities/7/split-clear"' in body
        assert 'value="/entity/7?stay=1"' in body

    def test_not_a_name_tombstone_hides_button(self, monkeypatch):
        """A current manual not_a_name row says it is a tombstone instead of the button (#261)."""
        manual = {**self._DETAIL["current"]["manual"], "entity_type": "not_a_name"}
        detail = {
            **self._DETAIL,
            "resolved": {**self._DETAIL["resolved"], "entity_type": "not_a_name"},
            "current": {**self._DETAIL["current"], "manual": manual},
        }
        monkeypatch.setattr(self, "_DETAIL", {**detail, "open_flags": []})
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch)
        assert resp.status_code == 200
        assert 'action="/admin/entities/7/not-a-name"' not in resp.text
        assert "Marked not a name" in resp.text
        assert "tombstone" in resp.text
        assert "Clear manual override" in resp.text
        assert "deletes" not in resp.text

        # An open flag changes nothing: a tombstone is unlinked either way.
        monkeypatch.setattr(self, "_DETAIL", detail)
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch)
        assert "Marked not a name" in resp.text
        assert "purge" not in resp.text

    def test_not_a_name_form_describes_the_tombstone(self, monkeypatch):
        """#261: the mark's confirm and help text describe what it now does."""
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch)
        assert 'action="/admin/entities/7/not-a-name"' in resp.text
        assert "Its record links are removed now" in resp.text
        assert "next reclassify deletes" not in resp.text

    def test_jev_button_only_when_enabled(self, monkeypatch):
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch, jev_enabled=True)
        assert "Re-classify with Jev" in resp.text
        assert 'action="/admin/entities/7/jev"' in resp.text

    # ── #264: the Links section ──────────────────────────────────────

    _LINKS_FULL = {
        "outgoing": [
            {
                "id": 31,
                "other_id": 38708,
                "other_name": "TYLER DAVID PENDERGRAFT",
                "scope": "355693",
                "source": "manual",
                "rule": None,
                "created_at": None,
                "created_by": "admin@example.com",
                "note": "nickname",
            }
        ],
        "incoming": [
            {
                "id": 32,
                "other_id": 24234,
                "other_name": "PENDERGRAFT, TY",
                "scope": None,
                "source": "rule",
                "rule": "format_key",
                "created_at": None,
                "created_by": None,
                "note": None,
            }
        ],
        "dismissals": [
            {
                "id": 4,
                "other_id": 99,
                "other_name": "TY SOMEONE ELSE",
                "scope": None,
                "dismissed_by": "admin@example.com",
                "dismissed_at": None,
                "note": "different person",
            }
        ],
        "licences": ["355693", "412000"],
        "in_manual": True,
    }

    def test_links_section_lists_rows_and_forms(self, monkeypatch):
        monkeypatch.setattr(self, "_LINKS", self._LINKS_FULL)
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch)
        assert resp.status_code == 200
        body = " ".join(resp.text.split())
        for text in (
            'data-testid="links-panel"',
            "TYLER DAVID PENDERGRAFT",
            'href="/entity/38708?stay=1"',
            "licence 355693",
            "nickname",
            "PENDERGRAFT, TY",
            "format_key",
            'action="/admin/entities/aliases/31/unlink"',
            'action="/admin/entities/aliases/32/unlink"',
            "TY SOMEONE ELSE",
            "different person",
            'action="/admin/entities/dismissals/4/undo"',
            'action="/admin/entities/7/alias"',
            'action="/admin/entities/7/not-linked"',
            'hx-get="/admin/entities/lookup"',
            '<option value="355693"',
            '<option value="412000"',
            'value="/entity/7?stay=1"',
        ):
            assert text in body, text
        # A rule row's Unlink warns that it writes a dismissal.
        assert "dismissal" in body
        # In a manual row: not-a-name is barred, with the reason.
        assert 'action="/admin/entities/7/not-a-name"' not in body
        assert "Unlink it before marking it not a name" in body

    def test_unlink_confirm_text_is_a_safe_js_string(self, monkeypatch):
        """CR 2: data reaches the confirm() string through tojson, not HTML escaping."""
        row = {**self._LINKS_FULL["incoming"][0], "scope": "1');alert(1);//"}
        monkeypatch.setattr(self, "_LINKS", {**self._LINKS_FULL, "incoming": [row]})
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch)
        [onclick] = re.findall(r"onclick='([^']*alert[^']*)'", resp.text)
        assert "1\\u0027);alert(1);//" in onclick
        assert "&#39;" not in onclick

    def test_links_section_without_licences_offers_everywhere_only(self, monkeypatch):
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch)
        body = resp.text
        assert 'action="/admin/entities/7/alias"' in body
        assert 'value="licence"' not in body
        assert "No links." in body

    def test_admin_stays_on_a_variant_page(self, monkeypatch):
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch, url="/entity/7?stay=1", party=8)
        assert resp.status_code == 200
        assert 'data-testid="variant-of"' in resp.text
        assert 'href="/entity/8"' in resp.text
        # CR 3: the classification forms come back to this page too.
        assert 'action="/admin/entities/7/classify"' in resp.text
        assert 'name="next" value="/entity/7"' not in resp.text
        # Without ?stay=1 an admin is redirected like anyone else.
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch, party=8)
        assert resp.status_code == 302
        resp, _ = self._get(admin=True, monkeypatch=monkeypatch, url="/entity/7?stay=0", party=8)
        assert resp.status_code == 302

    def test_public_is_redirected_even_with_stay(self, monkeypatch):
        resp, _ = self._get(admin=False, monkeypatch=monkeypatch, url="/entity/7?stay=1", party=8)
        assert resp.status_code == 302
        assert resp.headers["location"] == "/entity/8?from=7"


class TestEntityAliasPages:
    """/entity/{id} over the alias layer (#263, spec §4)."""

    _CANON = {
        "id": 27626,
        "name": "BP WEST COAST PRODUCTS, LLC",
        "entity_type": "organization",
        "entity_subtype": "business",
        "classification_source": "jev",
        "jev_confidence": 0.95,
        "created_at": None,
    }
    _RECORD = {
        "id": 501,
        "record_date": "2025-06-15",
        "section_type": "new_application",
        "business_name": "ARCO 42",
        "license_number": "355693",
        "application_type": "NEW APPLICATION",
        "license_type": "GROCERY",
        "endorsements": [],
        "outcome_status": {},
        "display_city": "SEATTLE",
        "display_zip": "98101",
    }

    def _get(self, url: str, *, party=None, members=None, records=None):
        client, patches = _make_client()
        extra = [
            patch(
                "wslcb_licensing_tracker.app.get_entity_by_id",
                new_callable=AsyncMock,
                return_value=dict(self._CANON),
            ),
            patch(
                "wslcb_licensing_tracker.app.get_entity_records",
                new_callable=AsyncMock,
                return_value=records or [],
            ),
            *_party_patches(party, members),
        ]
        for p in extra:
            p.start()
        try:
            return client.get(url, follow_redirects=False)
        finally:
            for p in extra:
                p.stop()
            _stop(patches)

    def test_global_variant_redirects_to_its_party(self):
        resp = self._get("/entity/19027", party=27626)
        assert resp.status_code == 302
        assert resp.headers["location"] == "/entity/27626?from=19027"

    def test_party_page_lists_members_and_listed_as(self):
        members = [
            {"id": 19027, "name": "BP WEST COAST PRODUCTS LLC, FRANCHISOR", "licences": None},
            {"id": 24142, "name": "TY", "licences": ["355693"]},
        ]
        resp = self._get("/entity/27626?from=19027", members=members)
        assert resp.status_code == 200
        body = resp.text
        assert 'data-testid="listed-as"' in body
        assert 'Listed as: <span class="font-medium">BP WEST COAST PRODUCTS LLC, FRANCHISOR' in body
        assert 'data-testid="also-listed-as"' in body
        assert 'href="/entity/24142"' in body  # a scoped member keeps its own page
        assert "(licence 355693)" in body
        assert 'href="/entity/19027"' not in body  # a global member would only redirect back

    def test_split_couple_page_shows_the_banner(self):
        """#269: the combined entity's page names the people WSLCB lists under it."""
        banner = [
            {"id": 13440, "name": "TREVOR EUGENE BLACKWELL"},
            {"id": 13436, "name": "JAYNE MARIE BLACKWELL"},
        ]
        with patch(
            "wslcb_licensing_tracker.app.split_banner", new_callable=AsyncMock, return_value=banner
        ):
            client, patches = _make_client()
            extra = [
                patch(
                    "wslcb_licensing_tracker.app.get_entity_by_id",
                    new_callable=AsyncMock,
                    return_value=dict(self._CANON),
                ),
                patch(
                    "wslcb_licensing_tracker.app.get_entity_records",
                    new_callable=AsyncMock,
                    return_value=[],
                ),
                # Every alias-path patch but split_banner, patched above.
                *_party_patches()[:2],
                *_party_patches()[3:],
            ]
            for p in extra:
                p.start()
            try:
                body = client.get("/entity/13439").text
            finally:
                for p in extra:
                    p.stop()
                _stop(patches)
        assert 'data-testid="split-banner"' in body
        assert "WSLCB lists 2 people under this name" in body
        assert 'href="/entity/13436"' in body

    def test_record_reached_through_a_couple_is_labelled(self):
        record = dict(self._RECORD, listed_as={"id": 13439, "name": "TREVOR & JAYNE BLACKWELL"})
        body = self._get("/entity/13436", records=[record]).text
        assert 'data-testid="listed-via"' in body
        assert "listed as TREVOR &amp; JAYNE BLACKWELL" in body

    def test_malformed_from_still_renders_the_page(self):
        """CR 2: ?from is a hint; a bad value must not turn the page into a 404."""
        resp = self._get("/entity/27626?from=abc")
        assert resp.status_code == 200
        assert "BP WEST COAST PRODUCTS, LLC" in resp.text

    def test_unknown_from_shows_no_listed_as(self):
        body = self._get("/entity/27626?from=999").text
        assert 'data-testid="listed-as"' not in body
        assert 'data-testid="also-listed-as"' not in body

    def test_scoped_variant_record_carries_the_party_note(self):
        rec = dict(self._RECORD, party_note={"id": 38708, "name": "TYLER DAVID PENDERGRAFT"})
        body = self._get("/entity/27626", records=[rec]).text
        assert 'href="/entity/38708"' in body
        assert "On licence 355693: TYLER DAVID PENDERGRAFT →" in body

    def test_licence_count_is_over_the_union(self):
        recs = [
            dict(self._RECORD, id=1, license_number="A"),
            dict(self._RECORD, id=2, license_number="B"),
            dict(self._RECORD, id=3, license_number="A"),
        ]
        body = self._get("/entity/27626", records=recs).text
        assert ">2</span> licenses" in body


class TestRecordTableTypeColumn:
    """One record type selected: every row's Type is the filter's, so the column goes (#349)."""

    @staticmethod
    def _table(**context):
        record = {**TestEntityAliasPages._RECORD, "outcome_status": {"status": "unknown"}}
        html = templates.env.get_template("partials/record_table.html").render(
            records=[record], **context
        )
        table = BeautifulSoup(html, "lxml").table
        headers = [th.get_text(strip=True) for th in table.select("th")]
        assert len(table.select("tbody tr")[0].select("td")) == len(headers)
        return headers

    @pytest.mark.parametrize("section_type", ["new_application", "approved", "discontinued"])
    def test_hidden_when_one_type_is_selected(self, section_type):
        headers = self._table(section_type=section_type)
        assert "Type" not in headers
        assert {"Date", "Business", "App Type", "License #"} <= set(headers)

    @pytest.mark.parametrize("context", [{"section_type": ""}, {}], ids=["all types", "entity"])
    def test_shown_when_rows_can_differ(self, context):
        assert "Type" in self._table(**context)
